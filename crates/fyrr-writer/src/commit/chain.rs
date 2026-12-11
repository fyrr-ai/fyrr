//! Envelope chains and where an envelope is in its lifecycle.

use super::{Taken, previous_manifest, taken};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{LastEnvelope, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::publication::*;
use fyrr_reader::embedding::digest;
use fyrr_reader::storage::{namespace_store, read_older_manifest};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::{BTreeMap, BTreeSet};

/// Where an envelope that is not [`Taken`] is in its lifecycle. The committer, cleanup, `writer
/// status` and the worker match on [`classify`], and on nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum State {
    /// The committer publishes it, or rejects it, at its next commit.
    Pending,
    /// It waits until its chain is whole, and content or a listing also until
    /// the permissions chain of its source is: its source must not publish
    /// with rights that chain may have revoked, nor skip a link of its own.
    /// All three wait on a members chain that was walked and is not whole.
    Blocked,
    /// An envelope that is not on the chain its cursor confirmed, of a lease
    /// generation not older than the cursor's: a cursor may still confirm it.
    Unconfirmed,
    /// An envelope that is not on its chain, of an older lease generation than the
    /// cursor's: nothing confirms it, ever.
    Dead,
}

/// What [`classify`] reads beside the envelope.
pub(crate) struct Facts<'a> {
    pub(crate) retired: &'a BTreeMap<String, RetiredSource>,
    /// The chains [`chains`] walked, by source and kind.
    pub(crate) chains: &'a BTreeMap<(String, SyncKind), Chain>,
}

/// What the walk of the chain of a source and kind found.
pub(crate) enum Chain {
    /// It reaches what a publication took: every link after that, and the
    /// lease generation of the cursor.
    Whole {
        ids: BTreeSet<String>,
        generation: u64,
    },
    /// It does not reach it.
    Broken,
}

/// The state of `envelope`. It is pending only on the chain its cursor
/// confirmed, and one of a retired source is pending until the committer rejects
/// it. Content and a listing, which derives deletes, wait on a broken permissions
/// chain of their source; they and permissions wait on a broken members chain,
/// which may hold a removal; members wait on nothing.
pub(crate) fn classify(envelope: &impl Link, facts: &Facts) -> State {
    let (id, source, kind) = (envelope.id(), envelope.source_id(), envelope.kind());
    let chain = |kind| facts.chains.get(&(source.to_owned(), kind));
    let own = match chain(kind) {
        _ if facts.retired.contains_key(source) => State::Pending,
        Some(Chain::Whole { ids, .. }) if ids.contains(id) => State::Pending,
        Some(Chain::Whole { generation, .. }) if envelope.lease_generation() < *generation => {
            State::Dead
        }
        Some(Chain::Broken) => State::Blocked,
        _ => State::Unconfirmed,
    };
    let broken = |kind| matches!(chain(kind), Some(Chain::Broken));
    let held = match kind {
        SyncKind::Members => false,
        SyncKind::Permissions => broken(SyncKind::Members),
        SyncKind::Content | SyncKind::Reconcile => {
            broken(SyncKind::Permissions) || broken(SyncKind::Members)
        }
    };
    if held && own == State::Pending {
        State::Blocked
    } else {
        own
    }
}

/// Whether the first publication can come of `envelope`: content with rows,
/// deletes or writes of a filter. A read that found nothing, or only documents
/// to quarantine, has none of them: before the first content it waits as
/// authorization does, and the first publication applies it.
pub(crate) fn publishes(envelope: &PreparedEnvelope) -> bool {
    matches!(&envelope.payload, EnvelopePayload::Content(p)
        if !p.documents.is_empty() || !p.fragments.is_empty() || p.filter_writes.is_some())
}

/// Whether `source` can have a members chain to verify: any listed members
/// envelope, a previously published members chain end, a configured `sync`
/// source with `intervals.members` set, or a non-API source absent from this
/// process's configuration. Configured `fixed` or non-members sources skip the
/// extra cursor GET.
fn may_have_members(
    config: &Config,
    chain_ends: &Chains,
    source: &str,
    listed_members: &BTreeSet<&str>,
) -> bool {
    listed_members.contains(source)
        || chain_ends
            .get(source)
            .is_some_and(|kinds| kinds.contains_key(&SyncKind::Members))
        || match config.sources.iter().find(|s| s.id == source) {
            Some(source) => {
                source.permissions == fyrr_core::config::PermissionsMode::Sync
                    && source.intervals.members.is_some()
            }
            None => source != fyrr_core::connector::API_SOURCE_ID,
        }
}

/// The chains the committer walks for an envelope of `kind`: its own, the
/// permissions chain of its source for content and a listing, and its members
/// chain when the source can have one ([`may_have_members`]), so nothing
/// publishes while an authorization chain's tail is missing. A listing finds no
/// rows to delete before the first content, so no rights decide it there.
pub(crate) fn chains_of(
    config: &Config,
    chain_ends: &Chains,
    kind: SyncKind,
    source: &str,
    head: &ServingHead,
    listed_members: &BTreeSet<&str>,
) -> Vec<(String, SyncKind)> {
    let mut found = vec![(source.to_owned(), kind)];
    if kind == SyncKind::Content || kind == SyncKind::Reconcile && head.content.is_some() {
        found.push((source.to_owned(), SyncKind::Permissions));
    }
    if (matches!(kind, SyncKind::Content | SyncKind::Permissions)
        || kind == SyncKind::Reconcile && head.content.is_some())
        && may_have_members(config, chain_ends, source, listed_members)
    {
        found.push((source.to_owned(), SyncKind::Members));
    }
    found
}

/// Every envelope ID that the chains of `source` name, walked from its cursors
/// whether it is retired or not: what a purge of it deletes of the envelopes
/// that do not parse.
pub(crate) async fn named_by(
    config: &Config,
    head: &ServingHead,
    source: &str,
) -> Result<BTreeSet<String>> {
    let (store, root) = namespace_store(config)?;
    let manifest = previous_manifest(store.as_ref(), &root, head).await?;
    let ends = manifest.map(|m| m.chains).unwrap_or_default();
    let source = source.to_owned();
    let mut named = BTreeSet::new();
    for kind in SyncKind::ALL {
        // A cursor that does not parse names nothing: the purge deletes it.
        let last = match crate::sync_lease::CursorLease::peek(config, &source, kind).await {
            Ok(cursor) => cursor.and_then(|state| state.last).map(|last| last.id),
            Err(WriterError::CursorInvalid) => None,
            Err(error) => return Err(error),
        };
        let end = ends.get(&source).and_then(|kinds| kinds.get(&kind));
        let (_, visited) = walk::<PreparedEnvelope>(
            config,
            store.as_ref(),
            &root,
            (&source, kind),
            last,
            end,
            &BTreeMap::new(),
        )
        .await?;
        named.extend(visited);
    }
    Ok(named)
}

/// The content, permissions, and (where enabled) members chains of each
/// configured source.
pub(crate) fn every_chain(config: &Config) -> Vec<(String, SyncKind)> {
    let mut chains = Vec::with_capacity(config.sources.len() * 3);
    for source in &config.sources {
        chains.push((source.id.clone(), SyncKind::Content));
        chains.push((source.id.clone(), SyncKind::Permissions));
        if source.permissions == fyrr_core::config::PermissionsMode::Sync
            && source.intervals.members.is_some()
        {
            chains.push((source.id.clone(), SyncKind::Members));
        }
    }
    chains
}

/// The envelopes of `pending` that [`classify`] finds pending, with the links
/// of a chain that the walk read by ID and no listing showed. The chain is read
/// by ID, never from a listing. `taken` tells what a publication took; none of
/// `pending` is. `unreadable` holds the
/// IDs of listed envelopes that do not parse: every chain is walked then, so
/// that the source whose chain names one is blocked, and only that one. One
/// that no chain names and no broken chain can hold could hide a revoke: the
/// commit fails as `publication_invalid`.
pub(crate) async fn confirmed(
    config: &Config,
    head: &ServingHead,
    policy: Option<&PolicyArtifact>,
    pending: Vec<PreparedEnvelope>,
    unreadable: &BTreeSet<String>,
    taken: &Taken,
) -> Result<Vec<PreparedEnvelope>> {
    let listed_members: BTreeSet<&str> = pending
        .iter()
        .filter(|e| e.kind == SyncKind::Members)
        .map(|e| e.source_id.as_str())
        .collect();
    let mut keys: BTreeSet<_> = pending
        .iter()
        .flat_map(|e| {
            chains_of(
                config,
                &taken.chains,
                e.kind,
                &e.source_id,
                head,
                &listed_members,
            )
        })
        .collect();
    if keys.is_empty() && unreadable.is_empty() {
        return Ok(pending);
    }
    let read;
    let policy = match policy {
        Some(policy) => policy,
        None => {
            let (store, root) = namespace_store(config)?;
            read = fyrr_reader::storage::artifact(
                config,
                store.as_ref(),
                &root,
                &head.incarnation,
                &head.policy,
            )
            .await?;
            &read
        }
    };
    if !unreadable.is_empty() {
        keys.extend(every_chain(config));
    }
    let listed: BTreeMap<_, _> = pending
        .into_iter()
        .map(|e| (e.envelope_id.clone(), e))
        .collect();
    let (chains, mut kept) =
        chains(config, &taken.chains, policy, &keys, unreadable, &listed).await?;
    kept.extend(listed.into_values());
    let facts = Facts {
        retired: &policy.retired_sources,
        chains: &chains,
    };
    kept.retain(|e| classify(e, &facts) == State::Pending);
    Ok(kept)
}

/// Walks each chain of `keys` whose source is not retired, from the newest
/// envelope its cursor confirmed back to its watermark: what each chain is, and
/// those of its links after that which it read by ID, not being in `listed`, oldest
/// first. `listed` holds envelopes the caller has
/// read that are not taken. While these name not all of `unreadable`, the members
/// and listing chains and those of the retired sources not yet purged are walked
/// too. An envelope of `unreadable` is none of a whole chain's: one that no walk
/// names, the link it stopped at included, lies behind a broken chain, whose source
/// is blocked or retired. [`WriterError::PublicationInvalid`] when none is broken.
pub(crate) async fn chains<L: Link>(
    config: &Config,
    chain_ends: &Chains,
    policy: &PolicyArtifact,
    keys: &BTreeSet<(String, SyncKind)>,
    unreadable: &BTreeSet<String>,
    listed: &BTreeMap<String, L>,
) -> Result<(BTreeMap<(String, SyncKind), Chain>, Vec<L>)> {
    let (store, root) = namespace_store(config)?;
    let retired = |source: &str| policy.retired_sources.contains_key(source);
    let keys: BTreeSet<_> = keys.iter().filter(|(s, _)| !retired(s)).cloned().collect();
    let mut found = BTreeMap::new();
    let mut unresolved = Vec::new();
    let mut named = BTreeSet::new();
    let sources = config.sources.iter().map(|source| source.id.as_str());
    let sources = sources.chain(listed.values().map(Link::source_id));
    let others = sources
        .filter(|source| !retired(source))
        .flat_map(|source| {
            [SyncKind::Members, SyncKind::Reconcile].map(|kind| (source.to_owned(), kind))
        });
    let kept = policy.retired_sources.iter();
    let kept = kept.filter(|(_, entry)| entry.purged_at.is_none());
    let kept = kept.flat_map(|(source, _)| SyncKind::ALL.map(|kind| (source.clone(), kind)));
    let others: BTreeSet<_> = others.chain(kept).collect();
    for key in keys.iter().chain(others.difference(&keys)) {
        if !keys.contains(key) && unreadable.is_subset(&named) {
            break;
        }
        let (source, kind) = (&key.0, key.1);
        let end = chain_ends.get(source).and_then(|kinds| kinds.get(&kind));
        let cursor = match crate::sync_lease::CursorLease::peek(config, source, kind).await {
            Ok(cursor) => cursor,
            // A cursor that does not parse confirms nothing: the source is
            // blocked until it is purged, and only that source.
            Err(WriterError::CursorInvalid) => {
                crate::telemetry::chain_blocked(source, kind);
                found.insert((source.clone(), kind), Chain::Broken);
                continue;
            }
            Err(error) => return Err(error),
        };
        // A missing cursor of a chain whose envelopes a worker wrote lost what
        // confirmed them: the source is blocked until its kind is read again, or
        // it is purged. The members cursor that replaces it is as good as missing
        // until a read has completed: one it confirmed no more may hold a removal.
        let lost = cursor.as_ref().is_none_or(|state| {
            kind == SyncKind::Members
                && state.rejection_generation > state.completed_generation
                && state.updated_at == chrono::DateTime::UNIX_EPOCH
        }) && listed.values().any(|link| {
            link.source_id() == source.as_str()
                && link.kind() == kind
                && link.lease_generation() > 0
        });
        let generation = cursor
            .as_ref()
            .and_then(|state| state.lease.as_ref())
            .map_or(0, |lease| lease.epoch);
        let last = cursor.and_then(|state| state.last).map(|last| last.id);
        let walked = if lost {
            None
        } else {
            let (walked, visited) = walk(
                config,
                store.as_ref(),
                &root,
                (source, kind),
                last,
                end,
                listed,
            )
            .await?;
            named.extend(visited);
            walked
        };
        let chain = match walked {
            Some(walk) => {
                unresolved.extend(walk.links);
                Chain::Whole {
                    ids: walk.ids,
                    generation,
                }
            }
            None => {
                crate::telemetry::chain_blocked(source, kind);
                Chain::Broken
            }
        };
        found.insert((source.clone(), kind), chain);
    }
    let broken = found.values().any(|chain| matches!(chain, Chain::Broken));
    if !broken && !unreadable.is_subset(&named) {
        return Err(WriterError::PublicationInvalid);
    }
    // The committer rejects what waits of a retired source, whatever its chains.
    found.retain(|(source, _), _| !retired(source));
    Ok((found, unresolved))
}

/// The links of a chain after its end, as one walk finds them.
pub(super) struct Walk<L> {
    pub(super) ids: BTreeSet<String>,
    /// The links it read by ID, which the caller did not list, oldest first.
    pub(super) links: Vec<L>,
}

/// What a walk and [`classify`] read of an envelope: the whole envelope for the
/// committer, less for a count.
pub(crate) trait Link: From<PreparedEnvelope> {
    fn id(&self) -> &str;
    fn source_id(&self) -> &str;
    fn kind(&self) -> SyncKind;
    fn previous(&self) -> Option<&String>;
    fn lease_generation(&self) -> u64;
}

impl Link for PreparedEnvelope {
    fn id(&self) -> &str {
        &self.envelope_id
    }
    fn source_id(&self) -> &str {
        &self.source_id
    }
    fn kind(&self) -> SyncKind {
        self.kind
    }
    fn previous(&self) -> Option<&String> {
        self.previous.as_ref()
    }
    fn lease_generation(&self) -> u64 {
        self.lease_generation
    }
}

/// The envelope `id` of the log, read by its ID: none when it is not there,
/// [`WriterError::PublicationInvalid`] when it does not parse or holds another.
pub(crate) async fn stored_link(
    store: &dyn ObjectStore,
    root: &Path,
    id: &str,
) -> Result<Option<PreparedEnvelope>> {
    let path = root.clone().join("envelopes").join(format!("{id}.json"));
    let object = match store.get(&path).await {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(WriterError::StorageUnavailable),
    };
    let bytes = object
        .bytes()
        .await
        .map_err(|_| WriterError::StorageUnavailable)?;
    match fyrr_core::parse_contract::<PreparedEnvelope>(&bytes) {
        Ok(envelope) if envelope.envelope_id == id => Ok(Some(envelope)),
        _ => Err(WriterError::PublicationInvalid),
    }
}

/// Walks the chain of `source` and `kind` by ID from `last`, the newest
/// envelope its cursor confirmed, back to `end`: `None` when it does not
/// reach it, or when `last` is missing while there is an `end`. The
/// source is then blocked, and nothing is skipped. A link that is not there is
/// a broken chain; a storage error is an error, to be retried.
pub(super) async fn walk<L: Link>(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    (source, kind): (&String, SyncKind),
    last: Option<String>,
    end: Option<&LastEnvelope>,
    listed: &BTreeMap<String, L>,
) -> Result<(Option<Walk<L>>, BTreeSet<String>)> {
    let mut found = Walk {
        ids: BTreeSet::new(),
        links: Vec::new(),
    };
    let Some(last) = last else {
        // No cursor, or one with no confirmed envelope, is whole only when no
        // publication took one: otherwise the chain it held is lost.
        return Ok((end.is_none().then_some(found), BTreeSet::new()));
    };
    let mut next = Some(last);
    while let Some(id) = next.take() {
        if end.is_some_and(|end| end.id == id) {
            found.links.reverse();
            let visited = found.ids.clone();
            return Ok((Some(found), visited));
        }
        if !found.ids.insert(id.clone()) {
            return Ok((None, found.ids));
        }
        // The listed links were read under their ID, of this namespace's kind.
        let mut read = None;
        let link = match listed.get(&id) {
            Some(link) => link,
            None => match stored_link(store, root, &id).await {
                Ok(Some(envelope))
                    if envelope.namespace == config.namespace.name && envelope.kind == kind =>
                {
                    read.insert(L::from(envelope))
                }
                Ok(_) | Err(WriterError::PublicationInvalid) => return Ok((None, found.ids)),
                Err(error) => return Err(error),
            },
        };
        if link.source_id() != source || link.kind() != kind || link.lease_generation() == 0 {
            return Ok((None, found.ids));
        }
        next = link.previous().cloned();
        found.links.extend(read);
    }
    // The chain starts here, so it is whole unless the publication names an end.
    if end.is_some() {
        return Ok((None, found.ids));
    }
    found.links.reverse();
    let visited = found.ids.clone();
    Ok((Some(found), visited))
}

/// The documents that the content of its source delivered to the publications since
/// the read of `listing`, by the digest of their ID: nothing when its base manifest or
/// a link of the chain is gone.
pub(crate) async fn delivered_since_read(
    config: &Config,
    head: &ServingHead,
    listing: &PreparedEnvelope,
) -> Result<BTreeSet<String>> {
    use fyrr_reader::storage::StorageError::PublicationInvalid;
    let mut delivered = BTreeSet::new();
    let (Some(now), Some(base)) = (&head.content, &listing.base_head) else {
        return Ok(delivered);
    };
    let base = &base.content_publication_id;
    if now.publication_id == *base {
        return Ok(delivered);
    }
    let (store, root) = namespace_store(config)?;
    let path = format!("publications/{base}.json");
    let base = match read_older_manifest(store.as_ref(), &root, &path, None).await {
        Ok(Some(manifest)) => Taken::of(&manifest),
        Ok(None) | Err(PublicationInvalid) => return Ok(delivered),
        Err(error) => return Err(error.into()),
    };
    let source = &listing.source_id;
    let last = taken(config, head).await?;
    let last = last.watermark(source, SyncKind::Content);
    let (walked, _) = walk::<PreparedEnvelope>(
        config,
        store.as_ref(),
        &root,
        (source, SyncKind::Content),
        last.map(|end| end.id.clone()),
        base.watermark(source, SyncKind::Content),
        &BTreeMap::new(),
    )
    .await?;
    for link in walked.into_iter().flat_map(|walk| walk.links) {
        if let EnvelopePayload::Content(p) = link.payload {
            // A delete is no delivery, also one that apply skipped.
            let content = p.documents.into_iter();
            let content = content.filter(|d| d.intent != DocumentIntent::Delete);
            delivered.extend(content.map(|d| digest(d.root_id.as_bytes())));
            delivered.extend(p.quarantined.into_iter().map(|q| q.root_digest));
        }
    }
    Ok(delivered)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prepare::put_immutable;
    use fyrr_core::write_contract;

    /// `chains_of` and `every_chain` include `SyncKind::Members`, so a missing
    /// sole `last` members envelope blocks pending content and permissions
    /// envelopes of that source, while a non-members source is unaffected.
    #[tokio::test]
    async fn missing_sole_last_members_envelope_blocks_pending_envelopes() {
        let (mut config, root) = crate::lease::tests::local_config("chain-members-missing");
        let (store, ns) = namespace_store(&config).unwrap();
        let head = crate::lease::tests::put_head(&config).await;
        let intervals = fyrr_core::config::SourceIntervals {
            members: Some(fyrr_core::units::ConfigDuration::from_secs(300)),
            ..Default::default()
        };
        config.sources.push(fyrr_core::config::SourceConfig {
            id: "source".into(),
            provider: "local_files".into(),
            permissions: fyrr_core::config::PermissionsMode::Sync,
            readers: Vec::new(),
            settings: Default::default(),
            scope: Default::default(),
            intervals,
            row_error: None,
            retention_days: None,
        });
        config.sources.push(fyrr_core::config::SourceConfig {
            id: "fixed-only".into(),
            provider: "local_files".into(),
            permissions: fyrr_core::config::PermissionsMode::Fixed,
            readers: vec!["grp:a".into()],
            settings: Default::default(),
            scope: Default::default(),
            intervals: Default::default(),
            row_error: None,
            retention_days: None,
        });
        let empty = BTreeSet::new();
        let taken = Taken::default();
        assert!(
            chains_of(
                &config,
                &taken.chains,
                SyncKind::Content,
                "source",
                &head,
                &empty,
            )
            .contains(&("source".into(), SyncKind::Members))
        );
        assert!(
            chains_of(
                &config,
                &taken.chains,
                SyncKind::Permissions,
                "source",
                &head,
                &empty,
            )
            .contains(&("source".into(), SyncKind::Members))
        );
        assert!(every_chain(&config).contains(&("source".into(), SyncKind::Members)));
        // Fixed configured sources without members skip the extra members cursor peek.
        assert!(
            !chains_of(
                &config,
                &taken.chains,
                SyncKind::Content,
                "fixed-only",
                &head,
                &empty,
            )
            .contains(&("fixed-only".into(), SyncKind::Members))
        );
        assert!(!every_chain(&config).contains(&("fixed-only".into(), SyncKind::Members)));
        // Unconfigured connector sources (standalone committer) still check members,
        // while `_api` never has a members chain.
        assert!(
            chains_of(
                &config,
                &taken.chains,
                SyncKind::Content,
                "remote-source",
                &head,
                &empty,
            )
            .contains(&("remote-source".into(), SyncKind::Members))
        );
        assert!(
            !chains_of(
                &config,
                &taken.chains,
                SyncKind::Content,
                fyrr_core::connector::API_SOURCE_ID,
                &head,
                &empty,
            )
            .contains(&(
                fyrr_core::connector::API_SOURCE_ID.into(),
                SyncKind::Members
            ))
        );

        let policy = PolicyArtifact {
            fixed_grants: Default::default(),
            row_acl_sequence: None,
            retired_sources: Default::default(),
            read_only: false,
            schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
            namespace: config.namespace.name.clone(),
            generation: 1,
            settings: crate::commit::namespace_settings(&config),
        };
        let make = |kind: SyncKind, sequence: u64| {
            let path = crate::repo().join(format!(
                "fixtures/contracts/prepared-envelope/{}.json",
                kind.as_str()
            ));
            let mut env: PreparedEnvelope =
                fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
            env.namespace.clone_from(&config.namespace.name);
            env.source_id = "source".into();
            env.rejection_generation = 0;
            env.cursor.start = None;
            env.sequence = sequence;
            env.lease_generation = 1;
            env.previous = None;
            env.envelope_id =
                leased_envelope_id(&env.namespace, "source", env.kind, sequence, 0, None, 1);
            env
        };
        let content = make(SyncKind::Content, 1);
        let perms = make(SyncKind::Permissions, 1);
        for env in [&content, &perms] {
            put_immutable(
                store.as_ref(),
                &ns.clone()
                    .join("envelopes")
                    .join(format!("{}.json", env.envelope_id)),
                env,
            )
            .await
            .unwrap();
            let mut state = crate::prepare::initial_cursor(&config, "source", env.kind);
            state.sequence = 1;
            state.last = Some(LastEnvelope {
                sequence: 1,
                id: env.envelope_id.clone(),
            });
            store
                .put(
                    &crate::sync_lease::cursor_path(&ns, "source", env.kind),
                    write_contract(&state).into(),
                )
                .await
                .unwrap();
        }
        let unreadable = BTreeSet::new();
        // Without a members cursor, a source with no published members lets content and permissions pass.
        let allowed = confirmed(
            &config,
            &head,
            Some(&policy),
            vec![content.clone(), perms.clone()],
            &unreadable,
            &taken,
        )
        .await
        .unwrap();
        assert_eq!(allowed.len(), 2);

        // A members cursor whose sole `last` envelope is missing from storage blocks both.
        let missing = make(SyncKind::Members, 1);
        let mut members_cursor =
            crate::prepare::initial_cursor(&config, "source", SyncKind::Members);
        members_cursor.sequence = 1;
        members_cursor.last = Some(LastEnvelope {
            sequence: 1,
            id: missing.envelope_id,
        });
        store
            .put(
                &crate::sync_lease::cursor_path(&ns, "source", SyncKind::Members),
                write_contract(&members_cursor).into(),
            )
            .await
            .unwrap();
        let blocked = confirmed(
            &config,
            &head,
            Some(&policy),
            vec![content, perms],
            &unreadable,
            &taken,
        )
        .await
        .unwrap();
        assert!(blocked.is_empty(), "expected both blocked, got {blocked:?}");
        std::fs::remove_dir_all(root).ok();
    }
}
