//! Envelope chains and where an envelope is in its lifecycle.

use super::{Taken, previous_manifest, taken};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{LastEnvelope, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::publication::*;
use fyrr_reader::embedding::digest;
use fyrr_storage::{namespace_store, read_older_manifest};
use object_store::ObjectStore;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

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
    if facts.retired.contains_key(source) {
        return State::Pending;
    }
    let chain = |kind| facts.chains.get(&(source.to_owned(), kind));
    let own = match chain(kind) {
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

/// The chains the committer walks for an envelope of `kind`: its own, and the
/// permissions chain of its source for content and a listing, so that they
/// never publish while its tail is missing. The
/// configuration does not decide it: a committer that does not list the
/// source walks the chain the publication applied all the same. A listing finds
/// no rows to delete before the first content, so no rights decide it there.
pub(crate) fn chains_of(
    kind: SyncKind,
    source: &str,
    head: &ServingHead,
) -> Vec<(String, SyncKind)> {
    let mut found = vec![(source.to_owned(), kind)];
    if kind == SyncKind::Content || kind == SyncKind::Reconcile && head.content.is_some() {
        found.push((source.to_owned(), SyncKind::Permissions));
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
    let ends = manifest.map_or_default(|m| m.chains);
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

/// The content and permissions chains of each configured source.
pub(crate) fn every_chain(config: &Config) -> Vec<(String, SyncKind)> {
    config
        .sources
        .iter()
        .flat_map(|source| {
            [SyncKind::Content, SyncKind::Permissions].map(|kind| (source.id.clone(), kind))
        })
        .collect()
}

/// The envelopes of `pending` that [`classify`] finds pending, with the links
/// of a chain that the walk read by ID and no listing showed. The chain is read
/// by ID, never from a listing. `taken` tells what a publication took; none of
/// `pending` is. `unreadable` holds the
/// IDs of listed envelopes that do not parse: every chain is walked then, so
/// that the source whose chain names one is blocked, and only that one. One
/// that no chain names and no broken chain can hold could hide a revoke: the
/// commit fails as `publication_invalid`.
pub(crate) async fn confirmed<L: Link>(
    config: &Config,
    head: &ServingHead,
    policy: Option<&PolicyArtifact>,
    pending: Vec<L>,
    unreadable: &BTreeSet<String>,
    taken: &Taken,
) -> Result<Vec<L>> {
    let mut keys: BTreeSet<_> = pending
        .iter()
        .flat_map(|e| chains_of(e.kind(), e.source_id(), head))
        .collect();
    if keys.is_empty() && unreadable.is_empty() {
        return Ok(pending);
    }
    let read;
    let policy = match policy {
        Some(policy) => policy,
        None => {
            read = crate::io::policy(config, head).await?;
            &read
        }
    };
    if !unreadable.is_empty() {
        keys.extend(every_chain(config));
    }
    let listed: BTreeMap<_, _> = pending
        .into_iter()
        .map(|e| (e.id().to_owned(), e))
        .collect();
    let (chains, mut kept) = chains(
        config,
        &taken.chains,
        policy,
        &keys,
        unreadable,
        &listed,
        |_| {},
    )
    .await?;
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
    mut observe: impl FnMut(&fyrr_core::connector::CursorState),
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
        let last = cursor
            .inspect(&mut observe)
            .and_then(|state| state.last)
            .map(|last| last.id);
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
/// committer, less for a count and the idle check.
pub(crate) trait Link {
    /// Of an envelope read under `config`; the rest of it is dropped.
    fn read(config: &Config, envelope: Arc<PreparedEnvelope>) -> Self;
    /// The original bytes are available when the read cache is not retaining the body.
    fn uncached(config: &Config, envelope: Arc<PreparedEnvelope>, _: &[u8]) -> Self
    where
        Self: Sized,
    {
        Self::read(config, envelope)
    }
    fn id(&self) -> &str;
    fn source_id(&self) -> &str;
    fn kind(&self) -> SyncKind;
    fn previous(&self) -> Option<&String>;
    fn lease_generation(&self) -> u64;
}

impl Link for PreparedEnvelope {
    fn read(_: &Config, envelope: Arc<PreparedEnvelope>) -> Self {
        Arc::unwrap_or_clone(envelope)
    }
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

/// What the committer and the idle check read of a waiting envelope, beyond its chain.
pub(crate) trait Waiting: Link {
    fn sequence(&self) -> u64;
    fn rejection_generation(&self) -> u32;
    fn created_at(&self) -> chrono::DateTime<chrono::Utc>;
    /// [`crate::apply::complete_read`].
    fn complete_read(&self) -> bool;
}

impl Waiting for PreparedEnvelope {
    fn sequence(&self) -> u64 {
        self.sequence
    }
    fn rejection_generation(&self) -> u32 {
        self.rejection_generation
    }
    fn created_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.created_at
    }
    fn complete_read(&self) -> bool {
        crate::apply::complete_read(self)
    }
}

impl Link for Arc<PreparedEnvelope> {
    fn read(_: &Config, envelope: Arc<PreparedEnvelope>) -> Self {
        envelope
    }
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

impl Waiting for Arc<PreparedEnvelope> {
    fn sequence(&self) -> u64 {
        self.sequence
    }
    fn rejection_generation(&self) -> u32 {
        self.rejection_generation
    }
    fn created_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.created_at
    }
    fn complete_read(&self) -> bool {
        crate::apply::complete_read(self)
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
            None => match crate::io::stored_link_bytes(store, root, &id).await {
                Ok(Some((envelope, raw)))
                    if envelope.namespace == config.namespace.name && envelope.kind == kind =>
                {
                    read.insert(L::uncached(config, Arc::new(envelope), raw.as_ref()))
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
    use fyrr_storage::StorageError::PublicationInvalid;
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
#[path = "chain_sim_tests.rs"]
mod sim_tests;
