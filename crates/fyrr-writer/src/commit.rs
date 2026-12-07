//! Single-writer publication. The serving-head CAS is the sole visibility point.

use crate::lease::LeaseGuard;
use crate::maintenance::Due;
use crate::prepare::{chunk_identity, put_immutable, store_params};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::{Config, ProcessEnvironment};
use fyrr_core::connector::{LastEnvelope, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::identity::*;
use fyrr_core::limits::{
    Json, MAX_ENVELOPE_AGE, MAX_ENVELOPE_BYTES, MAX_PENDING_CONTENT_ENVELOPES, json_len,
};
use fyrr_core::publication::*;
use fyrr_core::write_contract;
use fyrr_reader::embedding::{digest, identity};
use fyrr_reader::storage::{
    dataset_uri, hash_principal, namespace_location, namespace_store, read_older_manifest,
};
use lance::Dataset;
use lance::dataset::transaction::Operation;
use lance::index::DatasetIndexExt;
use lance::index::vector::VectorIndexParams;
use lance_index::optimize::OptimizeOptions;
use lance_index::vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams};
use lance_index::{IndexType, scalar::ScalarIndexParams};
use object_store::path::Path;
use object_store::{ObjectStore, ObjectStoreExt};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

mod copy;
pub(crate) mod direct;
mod group;
mod namespace;
mod publication;

pub use copy::copy;
pub(crate) use direct::{GAP, Queue, TURN, Write, direct};
pub(crate) use group::{
    Outcome, VECTOR_SAMPLE_RATE, add_attribute_columns, build_attribute_indexes, change_schema,
    check_schema_change, commit_as, commit_one, drop_attribute_indexes, part_before,
    vector_index_params,
};
pub use namespace::namespace_settings;
pub(crate) use namespace::sources_allowed;
pub(crate) use namespace::{configured_identity, takes_row_key};
pub use namespace::{create, delete, set_read_only, set_read_only_held};
pub(crate) use namespace::{create_with, in_use, remove};
pub(crate) use namespace::{ensure_writable, publish_policy, rewritable_policy};
pub(crate) use publication::{previous_manifest, publish, rewritable_manifest};

pub async fn pending(config: &Config, head: &ServingHead) -> Result<Vec<PreparedEnvelope>> {
    pending_of(config, head, None, &mut Read::default(), false).await
}

/// What one `commit_until_stopped`, or one turn of `writer maintain`, read of the
/// envelope log: each envelope by path, with the e-tag of the GET that read it.
/// While a listing shows its object with that e-tag
/// ([`fyrr_reader::storage::listed_as`]), one that is taken is not read again, nor, by
/// the authorization drain, one of another kind; the body of any other is held, up to
/// `READ_BYTES_MAX` of listed bytes, and not read again either. One whose read gave no
/// e-tag, and one that does not parse, is read again.
#[derive(Default)]
pub(crate) struct Read {
    envelopes: BTreeMap<Path, Entry>,
    /// The listed bytes of the bodies held.
    bytes: u64,
}

/// What [`Read`] knows of one envelope.
struct Entry {
    /// The e-tag of the GET that read it.
    e_tag: Option<String>,
    /// Its listed bytes.
    size: u64,
    kept: Kept,
}

/// What [`Read`] keeps of an envelope.
enum Kept {
    Body(Box<PreparedEnvelope>),
    /// Its body is not held: whether it is taken, and of an authorization kind.
    Passed {
        taken: bool,
        authorization: bool,
    },
}

/// Listed bytes of the bodies one [`Read`] holds; of an envelope past it, only what
/// tells whether a drain needs it.
const READ_BYTES_MAX: u64 = 64 * 1024 * 1024;

impl Read {
    /// What was read of the object a listing shows as `object`, if the listing shows it
    /// with the e-tag of that read.
    fn get(&self, object: &object_store::ObjectMeta) -> Option<&Kept> {
        (self.envelopes.get(&object.location))
            .filter(|entry| fyrr_reader::storage::listed_as(entry.e_tag.as_deref(), object))
            .map(|entry| &entry.kept)
    }

    /// Whether the envelope listed as `object` need not be read: it was, and it is taken,
    /// or the drain takes only `authorization` envelopes and it is none, or its body is held.
    fn has(&self, object: &object_store::ObjectMeta, authorization_only: bool) -> bool {
        match self.get(object) {
            Some(Kept::Body(_)) => true,
            Some(Kept::Passed {
                taken,
                authorization,
            }) => *taken || (authorization_only && !authorization),
            None => false,
        }
    }

    /// Keeps what was read of the object listed as `object`: its body, unless the drain
    /// does not need it (`passed`) or it is past the bound, and the e-tag of the read.
    fn hold(
        &mut self,
        object: &object_store::ObjectMeta,
        read: &fyrr_reader::storage::Held<PreparedEnvelope>,
        taken: bool,
        passed: bool,
    ) {
        let envelope = &read.value;
        let replaced = match self.envelopes.remove(&object.location) {
            Some(Entry {
                size,
                kept: Kept::Body(_),
                ..
            }) => size,
            _ => 0,
        };
        self.bytes -= replaced;
        let bytes = self.bytes.saturating_add(object.size);
        let held = if passed || bytes > fyrr_reader::storage::envelope_bytes_held(READ_BYTES_MAX) {
            Kept::Passed {
                taken,
                authorization: envelope.kind.is_authorization(),
            }
        } else {
            self.bytes = bytes;
            Kept::Body(Box::new(envelope.clone()))
        };
        let entry = Entry {
            e_tag: read.e_tag.clone(),
            size: object.size,
            kept: held,
        };
        (self.envelopes).insert(object.location.clone(), entry);
    }
}

/// [`pending`], with the policy of `head` when the caller has read it, reading only
/// what `read` does not tell of the listing; with `authorization`, only the
/// authorization envelopes, a partial read that leaves the pending gauge as it is.
async fn pending_of(
    config: &Config,
    head: &ServingHead,
    policy: Option<&PolicyArtifact>,
    read: &mut Read,
    authorization: bool,
) -> Result<Vec<PreparedEnvelope>> {
    let (store, root) = namespace_store(config)?;
    let known = taken(config, head).await?;
    let listed: Vec<_> = store
        .list(Some(&root.join("envelopes")))
        .try_collect()
        .await?;
    let listed: BTreeMap<_, _> = listed
        .into_iter()
        .filter(|object| !envelope_id_of(&object.location).is_some_and(|id| known.contains(id)))
        .map(|object| (object.location.clone(), object))
        .collect();
    let unread: Vec<_> = (listed.values())
        .filter(|object| !read.has(object, authorization))
        .cloned()
        .collect();
    let (fresh, unreadable) =
        read_envelopes_held(config, &unread, |path, held| (path.clone(), held)).await?;
    let mut fresh: BTreeMap<_, _> = fresh.into_iter().collect();
    let mut result = Vec::new();
    for (path, object) in &listed {
        let envelope = match fresh.remove(path) {
            Some(held) => {
                let envelope = &held.value;
                if envelope.namespace != config.namespace.name {
                    return Err(WriterError::EnvelopeNamespaceInvalid);
                }
                // One stored under another name is taken by the ID it holds.
                let taken = known.contains(&envelope.envelope_id);
                let passed = taken || (authorization && !envelope.kind.is_authorization());
                read.hold(object, &held, taken, passed);
                if passed {
                    continue;
                }
                held.value
            }
            None => match read.get(object) {
                Some(Kept::Body(envelope)) => {
                    if envelope.namespace != config.namespace.name {
                        return Err(WriterError::EnvelopeNamespaceInvalid);
                    }
                    if known.contains(&envelope.envelope_id)
                        || (authorization && !envelope.kind.is_authorization())
                    {
                        continue;
                    }
                    (**envelope).clone()
                }
                // Passed over, or it does not parse.
                _ => continue,
            },
        };
        result.push(envelope);
    }
    let mut result = confirmed(config, head, policy, result, &unreadable, &known).await?;
    result.sort_by(|a, b| (&a.source_id, a.sequence).cmp(&(&b.source_id, b.sequence)));
    if !authorization {
        crate::telemetry::pending_envelopes(&config.namespace.name, result.len());
    }
    Ok(result)
}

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
    let ends = manifest.map(|m| m.chains).unwrap_or_default();
    let source = source.to_owned();
    let mut named = BTreeSet::new();
    for kind in crate::source::KINDS {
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
pub(crate) async fn confirmed(
    config: &Config,
    head: &ServingHead,
    policy: Option<&PolicyArtifact>,
    pending: Vec<PreparedEnvelope>,
    unreadable: &BTreeSet<String>,
    taken: &Taken,
) -> Result<Vec<PreparedEnvelope>> {
    let mut keys: BTreeSet<_> = pending
        .iter()
        .flat_map(|e| chains_of(e.kind, &e.source_id, head))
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
    let kept = kept.flat_map(|(source, _)| crate::source::KINDS.map(|kind| (source.clone(), kind)));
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
struct Walk<L> {
    ids: BTreeSet<String>,
    /// The links it read by ID, which the caller did not list, oldest first.
    links: Vec<L>,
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
async fn walk<L: Link>(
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

/// What the log holds of the chain of `source` and `kind`, for a cursor that
/// is not there.
pub(crate) struct ChainLog {
    /// Whether a chain is left that its cursor confirmed: a publication applied
    /// some of it, or a chained envelope of it waits.
    pub(crate) left: bool,
    /// The highest lease generation of its envelopes: a new cursor takes one
    /// above it, so that its envelopes are never those of an older worker.
    pub(crate) generation: u64,
    /// The watermark.
    pub(crate) watermark: Option<LastEnvelope>,
    /// The highest sequence and rejection generation of its envelopes and of the
    /// watermark, which the next envelope must not go below.
    pub(crate) sequence: u64,
    pub(crate) rejection_generation: u32,
}

/// Reads the envelopes of the chain in the log one at a time, those that wait first. A
/// permissions chain that is left is read no further: it makes no new cursor.
pub(crate) async fn chain_log(config: &Config, source: &str, kind: SyncKind) -> Result<ChainLog> {
    let mut log = ChainLog {
        left: false,
        generation: 0,
        watermark: None,
        sequence: 0,
        rejection_generation: 0,
    };
    let Some(head) = fyrr_reader::storage::optional_head(config).await? else {
        return Ok(log);
    };
    let taken = taken(config, &head).await?;
    log.watermark = taken.watermark(source, kind).cloned();
    // Before the first content nothing was applied: what was refused is read again.
    log.left = log.watermark.is_some() && head.content.is_some();
    let lost = |log: &ChainLog| kind == SyncKind::Permissions && log.left;
    if lost(&log) {
        return Ok(log);
    }
    for at in (log.watermark.iter().map(|end| &end.id))
        .chain(&taken.open_rejections)
        .filter_map(|id| chain_position(id))
        .filter(|at| (at.source_id, at.kind) == (source, kind))
    {
        log.sequence = log.sequence.max(at.sequence);
        log.rejection_generation = log.rejection_generation.max(at.rejection_generation);
    }
    let mut objects = envelope_objects(config).await?;
    objects.retain(|object| {
        let at = envelope_id_of(&object.location).and_then(chain_position);
        at.is_some_and(|at| (at.source_id, at.kind) == (source, kind))
    });
    objects.sort_by_key(|object| {
        envelope_id_of(&object.location).is_some_and(|id| taken.contains(id))
    });
    for object in objects {
        // One of this chain's that does not parse may be of a generation a new cursor
        // must exceed.
        let (mut read, _) = read_envelopes(config, std::slice::from_ref(&object)).await?;
        let (_, envelope) = read.pop().ok_or(WriterError::PublicationInvalid)?;
        log.generation = log.generation.max(envelope.lease_generation);
        log.sequence = log.sequence.max(envelope.sequence);
        log.rejection_generation = log.rejection_generation.max(envelope.rejection_generation);
        log.left |= envelope.lease_generation > 0 && !taken.contains(&envelope.envelope_id);
        if lost(&log) {
            break;
        }
    }
    Ok(log)
}

/// The ID that the name of an object of the log states.
pub(crate) fn envelope_id_of(path: &Path) -> Option<&str> {
    path.filename()?.strip_suffix(".json")
}

/// The objects of the envelope log, as one listing shows them.
pub async fn envelope_objects(config: &Config) -> Result<Vec<object_store::ObjectMeta>> {
    let (store, root) = namespace_store(config)?;
    Ok(store
        .list(Some(&root.clone().join("envelopes")))
        .try_collect()
        .await?)
}

/// What the served head took of each chain, and the rejections that nothing
/// replaced.
#[derive(Debug, Default)]
pub struct Taken {
    pub(crate) chains: Chains,
    pub open_rejections: Vec<String>,
}

impl Taken {
    pub(crate) fn of(manifest: &ContentManifest) -> Self {
        Self {
            chains: manifest.chains.clone(),
            open_rejections: manifest.open_rejections.clone(),
        }
    }

    /// Before the first content, as the head holds it.
    pub(crate) fn of_head(head: &ServingHead) -> Self {
        let mut chains = Chains::new();
        advance(&mut chains, &head.rejected_envelope_ids);
        Self {
            chains,
            open_rejections: open_rejections(&head.rejected_envelope_ids, &[]),
        }
    }

    pub(crate) fn watermark(&self, source: &str, kind: SyncKind) -> Option<&LastEnvelope> {
        self.chains.get(source)?.get(&kind)
    }

    /// Whether `id` is at or below the watermark of its chain, or of an older
    /// generation than an open rejection of it, which no link above has.
    pub fn contains(&self, id: &str) -> bool {
        chain_position(id).is_some_and(|at| {
            let open = self
                .open_rejections
                .iter()
                .filter_map(|id| chain_position(id));
            self.watermark(at.source_id, at.kind)
                .is_some_and(|end| at.sequence <= end.sequence)
                || open
                    .filter(|open| (open.source_id, open.kind) == (at.source_id, at.kind))
                    .any(|open| open.rejection_generation > at.rejection_generation)
        })
    }

    /// The oldest open rejection of `source` and `kind`, where its replacement starts.
    pub(crate) fn rewind(&self, source: &str, kind: SyncKind) -> Option<&String> {
        let open = self.open_rejections.iter().filter_map(|id| {
            let at = chain_position(id)?;
            ((at.source_id, at.kind) == (source, kind)).then_some((at.sequence, id))
        });
        open.min().map(|(_, id)| id)
    }
}

/// Moves each watermark to the newest of `ids`, which a commit took. What it
/// takes of a chain is a run without a gap.
pub(super) fn advance<'a>(chains: &mut Chains, ids: impl IntoIterator<Item = &'a String>) {
    for id in ids {
        let Some(at) = chain_position(id) else {
            continue;
        };
        let kinds = chains.entry(at.source_id.to_owned()).or_default();
        if kinds
            .get(&at.kind)
            .is_none_or(|end| end.sequence < at.sequence)
        {
            let sequence = at.sequence;
            kinds.insert(
                at.kind,
                LastEnvelope {
                    sequence,
                    id: id.clone(),
                },
            );
        }
    }
}

/// The rejections of `ids` that no read of `reads` replaces, as
/// [`ContentManifest::open_rejections`] holds them: a newer generation starts where
/// the older one was left, so only the newest counts, and of that its oldest, where
/// the replacement starts, and its newest.
pub(crate) fn open_rejections<'a>(
    ids: impl IntoIterator<Item = &'a String>,
    reads: &[&PreparedEnvelope],
) -> Vec<String> {
    let mut newest = BTreeMap::<_, (u32, BTreeSet<(u64, &String)>)>::new();
    for id in ids {
        let Some(at) = chain_position(id).filter(|at| !replaced(at, reads)) else {
            continue;
        };
        let (generation, open) = newest.entry((at.source_id, at.kind)).or_default();
        if at.rejection_generation > *generation {
            (*generation, *open) = (at.rejection_generation, BTreeSet::new());
        }
        if at.rejection_generation == *generation {
            open.insert((at.sequence, id));
        }
    }
    let ends = newest.into_values().flat_map(|(_, open)| {
        let ends = [open.first().copied(), open.last().copied()];
        ends.into_iter().flatten().collect::<BTreeSet<_>>()
    });
    ends.map(|(_, id)| id.clone()).collect()
}

/// Whether a read among `reads` replaces the rejection at `rejected`: a complete
/// read of its source and kind, of a newer rejection generation. A published
/// read replaces one, never a cursor.
fn replaced(rejected: &ChainPosition, reads: &[&PreparedEnvelope]) -> bool {
    reads.iter().any(|e| {
        (e.source_id.as_str(), e.kind) == (rejected.source_id, rejected.kind)
            && e.rejection_generation > rejected.rejection_generation
            && crate::apply::complete_read(e)
    })
}

/// What this process read last of each namespace, by storage and incarnation, least
/// recently used first: a manifest is immutable, so an idle tick reads it once. A
/// process that serves many namespaces keeps the newest `TAKEN_MAX` of them.
struct Held {
    namespace: (String, String),
    manifest: String,
    /// The manifest itself, unless it holds more than `TAKEN_BYTES_KEPT`.
    served: Option<Arc<ContentManifest>>,
    taken: Arc<Taken>,
    /// [`held_bytes`] of `served` and `taken`.
    bytes: usize,
}
static TAKEN: std::sync::Mutex<Vec<Held>> = std::sync::Mutex::new(Vec::new());
const TAKEN_MAX: usize = 16;
/// Bytes the manifests and what they took hold in all: a file of a manifest
/// is about 100 bytes held.
const TAKEN_BYTES_MAX: usize = 20 * 1024 * 1024;
/// A manifest that holds more is read again for its receipt.
const TAKEN_BYTES_KEPT: usize = TAKEN_BYTES_MAX / 4;

/// What `strings` hold in memory.
fn strings_bytes(strings: &[String]) -> usize {
    strings
        .iter()
        .map(|text| std::mem::size_of::<String>() + text.len())
        .sum()
}

/// What `chains` hold in memory.
fn chains_bytes(chains: &Chains) -> usize {
    chains
        .iter()
        .map(|(source, kinds)| {
            std::mem::size_of::<String>()
                + source.len()
                + kinds
                    .values()
                    .map(|last| std::mem::size_of::<(SyncKind, LastEnvelope)>() + last.id.len())
                    .sum::<usize>()
        })
        .sum()
}

/// What `taken` holds in memory, and `manifest` beside it: its files, envelopes,
/// chains, open rejections and transactions. shortcut: its settings and indexes
/// are not counted, they are bounded by the attributes of a namespace; count
/// them if a namespace can hold many more.
fn held_bytes(manifest: Option<&ContentManifest>, taken: &Taken) -> usize {
    let taken = chains_bytes(&taken.chains) + strings_bytes(&taken.open_rejections);
    taken
        + manifest.map_or(0, |manifest| {
            manifest
                .files
                .iter()
                .map(|file| std::mem::size_of::<FileRef>() + file.path.len())
                .sum::<usize>()
                + strings_bytes(&manifest.envelope_ids)
                + chains_bytes(&manifest.chains)
                + strings_bytes(&manifest.open_rejections)
                + manifest.lineage.transactions.len()
                    * std::mem::size_of::<fyrr_core::publication::LineageTransaction>()
        })
}

/// Keeps what `served` read of `namespace`, least recently used out first, within
/// `TAKEN_MAX` and `TAKEN_BYTES_MAX`. The manifest is kept only up to
/// `TAKEN_BYTES_KEPT`.
fn hold_taken(
    cache: &mut Vec<Held>,
    namespace: (String, String),
    manifest_object: &str,
    manifest: &Arc<ContentManifest>,
    taken: &Arc<Taken>,
) {
    cache.retain(|held| held.namespace != namespace);
    let whole = held_bytes(Some(manifest), taken);
    let (served, bytes) = if whole <= TAKEN_BYTES_KEPT {
        (Some(manifest.clone()), whole)
    } else {
        (None, held_bytes(None, taken))
    };
    if bytes > TAKEN_BYTES_KEPT {
        return;
    }
    while !cache.is_empty()
        && (cache.len() >= TAKEN_MAX
            || cache.iter().map(|held| held.bytes).sum::<usize>() + bytes > TAKEN_BYTES_MAX)
    {
        cache.remove(0);
    }
    cache.push(Held {
        namespace,
        manifest: manifest_object.to_owned(),
        served,
        taken: taken.clone(),
        bytes,
    });
}

/// The manifest the head serves and what it took, read once per publication.
async fn served(
    config: &Config,
    head: &ServingHead,
    pointer: &ContentPointer,
) -> Result<(Option<Arc<ContentManifest>>, Arc<Taken>)> {
    let namespace = (namespace_location(config)?, head.incarnation.clone());
    let cache = || TAKEN.lock().map_err(|_| WriterError::RuntimeUnavailable);
    {
        let mut cache = cache()?;
        if let Some(at) = cache.iter().position(|held| held.namespace == namespace) {
            let held = cache.remove(at);
            let found = (held.served.clone(), held.taken.clone());
            let current = held.manifest == pointer.manifest;
            cache.push(held);
            if current {
                return Ok(found);
            }
        }
    }
    let (store, root) = namespace_store(config)?;
    let manifest =
        fyrr_reader::storage::read_manifest(store.as_ref(), &root, &pointer.manifest).await?;
    let taken = Arc::new(Taken::of(&manifest));
    let manifest = Arc::new(manifest);
    hold_taken(
        &mut *cache()?,
        namespace,
        &pointer.manifest,
        &manifest,
        &taken,
    );
    Ok((Some(manifest), taken))
}

/// What the served head took: its manifest tells it of every older one.
pub async fn taken(config: &Config, head: &ServingHead) -> Result<Arc<Taken>> {
    let Some(pointer) = &head.content else {
        return Ok(Arc::new(Taken::of_head(head)));
    };
    Ok(served(config, head, pointer).await?.1)
}

/// Whether a permission or member envelope waits after what `head`'s manifest took.
pub(crate) async fn authorization_pending(config: &Config, head: &ServingHead) -> Result<bool> {
    let pending = pending_of(config, head, None, &mut Read::default(), true).await?;
    Ok(pending
        .iter()
        .any(|envelope| envelope.kind.is_authorization()))
}

/// The manifest `head` serves, as [`previous_manifest`] reads it: what [`served`] holds
/// of it, or read once and held. One too large to be held is read each time.
pub(crate) async fn served_manifest(
    config: &Config,
    head: &ServingHead,
) -> Result<Option<Arc<ContentManifest>>> {
    let Some(pointer) = &head.content else {
        return Ok(None);
    };
    let Some(manifest) = served(config, head, pointer).await?.0 else {
        let (store, root) = namespace_store(config)?;
        return Ok(previous_manifest(store.as_ref(), &root, head)
            .await?
            .map(Arc::new));
    };
    if manifest.chunk_profile != chunk_identity() {
        return Err(WriterError::ChunkProfileMismatch);
    }
    Ok(Some(manifest))
}

/// Holds `manifest`, which this process wrote and published by `pointer` in `incarnation`,
/// as [`served`] holds one it read: the manifest is immutable, so the next read of it is
/// not sent.
pub(crate) fn hold_published(
    config: &Config,
    incarnation: String,
    pointer: &ContentPointer,
    manifest: ContentManifest,
) -> Result<()> {
    let namespace = (namespace_location(config)?, incarnation);
    let taken = Arc::new(Taken::of(&manifest));
    hold_taken(
        &mut *TAKEN.lock().map_err(|_| WriterError::RuntimeUnavailable)?,
        namespace,
        &pointer.manifest,
        &Arc::new(manifest),
        &taken,
    );
    Ok(())
}

/// A receipt is a projection of a published manifest, never a stored artifact.
#[derive(Debug, serde::Serialize)]
pub struct CommitReceipt {
    pub lance_version: u64,
    pub publication_id: Option<String>,
    pub envelope_ids: Vec<String>,
}

/// Recover a lost receipt even after a subsequent publication moved the head.
pub async fn receipt(config: &Config, envelope_id: &str) -> Result<CommitReceipt> {
    if chain_position(envelope_id).is_none() {
        return Err(WriterError::EnvelopeIdInvalid);
    }
    let (store, root) = namespace_store(config)?;
    let head: ServingHead =
        fyrr_reader::storage::read_contract(store.as_ref(), &root.clone().join("head.json"))
            .await?;
    if head.namespace != config.namespace.name {
        return Err(WriterError::PublicationNamespaceInvalid);
    }
    // The kept publications name the one that applied it.
    let mut oldest = None;
    let mut open = false;
    let mut chain = fyrr_reader::storage::manifest_chain(
        store,
        root,
        head.content.as_ref().map(|p| p.manifest.clone()),
    );
    while let Some(manifest) = chain.try_next().await? {
        if manifest.namespace != config.namespace.name {
            return Err(WriterError::PublicationNamespaceInvalid);
        }
        if manifest.envelope_ids.iter().any(|id| id == envelope_id) {
            return Ok(CommitReceipt {
                lance_version: manifest.lance_version,
                publication_id: Some(manifest.publication_id),
                envelope_ids: manifest.envelope_ids,
            });
        }
        open |= manifest.open_rejections.iter().any(|id| id == envelope_id);
        oldest = Some(manifest);
    }
    // What the oldest kept one had taken, a publication before it may have applied.
    let gone = oldest.is_some_and(|manifest| {
        manifest.previous_publication_id.is_some() && Taken::of(&manifest).contains(envelope_id)
    });
    Err(if gone && !open {
        WriterError::ReceiptExpired
    } else {
        WriterError::ReceiptUnpublished
    })
}

/// What one committer tick did.
#[derive(Debug)]
pub struct Tick {
    /// It took the lease and published, rather than finding nothing to commit.
    pub published: bool,
    /// What maintenance the served version shows due.
    pub(crate) maintenance: Due,
}

/// What identifies a pinned dataset: the storage, the namespace, its
/// incarnation and the Lance version its head serves.
type PinKey = (String, String, String, u64);
/// The key of the kept dataset, and the dataset, under its storage and
/// namespace. A service ticks only its configured namespace, so it holds at
/// most one entry.
type PinMap = std::collections::HashMap<(String, String), (PinKey, std::sync::Arc<Dataset>)>;

/// The pinned dataset of each namespace's served version, kept by a writer
/// service between ticks: an idle tick under the same head opens none. A
/// namespace deleted and created again has another incarnation, so it never
/// takes the handle of the one before; an entry is dropped when a tick of its
/// namespace fails.
#[derive(Debug, Default)]
pub struct Pins(tokio::sync::Mutex<PinMap>);

impl Pins {
    fn namespace(config: &Config) -> (String, String) {
        (config.storage.uri.clone(), config.namespace.name.clone())
    }

    /// The pinned dataset of `head`'s served version, opened only when it is
    /// not the one kept.
    pub(crate) async fn pinned(
        &self,
        config: &Config,
        head: &ServingHead,
    ) -> Result<std::sync::Arc<Dataset>> {
        let content = head
            .content
            .as_ref()
            .ok_or(WriterError::PublicationUnavailable)?;
        let namespace = Self::namespace(config);
        let key = (
            namespace.0.clone(),
            namespace.1.clone(),
            head.incarnation.clone(),
            content.lance_version,
        );
        let mut kept = self.0.lock().await;
        if let Some((held, dataset)) = kept.get(&namespace)
            && *held == key
        {
            return Ok(dataset.clone());
        }
        kept.remove(&namespace);
        let dataset = std::sync::Arc::new(fyrr_reader::storage::pinned(config, head).await?);
        kept.insert(namespace, (key, dataset.clone()));
        Ok(dataset)
    }

    async fn forget(&self, config: &Config) {
        self.0.lock().await.remove(&Self::namespace(config));
    }
}

/// A service stops only between fully published groups, then releases its lease.
/// The lease costs two writes of the head, so a namespace with nothing to
/// commit is looked at by reads alone: the answer says whether the lease was
/// taken.
pub async fn commit_until_stopped(
    config: &Config,
    stage_timings: bool,
    stop: Option<&std::sync::atomic::AtomicBool>,
    pins: Option<&Pins>,
) -> Result<(CommitReceipt, Tick)> {
    let result = tick(config, stage_timings, stop, pins).await;
    if result.is_err()
        && let Some(pins) = pins
    {
        pins.forget(config).await;
    }
    result
}

async fn tick(
    config: &Config,
    stage_timings: bool,
    stop: Option<&std::sync::atomic::AtomicBool>,
    pins: Option<&Pins>,
) -> Result<(CommitReceipt, Tick)> {
    let head = crate::lease::LeaseGuard::peek(config).await?;
    // Every tick takes the namespace's current settings: a long-running service
    // must not judge batches by the settings of a namespace it served before.
    let (store, root) = namespace_store(config)?;
    // An idle tick takes the policy this process holds; a commit reads it again.
    let mut policy: PolicyArtifact = (*fyrr_reader::storage::artifact::<PolicyArtifact>(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?)
        .clone();
    policy.schema_version = crate::lease::rewritten::<PolicyArtifact>(policy.schema_version)?;
    let config = &config
        .with_settings(&policy.settings)
        .ok_or(WriterError::ConfigurationInvalid)?;
    if config.namespace.settings.write_api.is_some() && !config.sources.is_empty() {
        return Err(WriterError::ApiNamespaceHasSources);
    }
    // What the idle check reads of the log, the drain need not read again.
    let mut read = Read::default();
    if group::idle(config, &head, &policy, &mut read, pins).await? {
        let (receipt, maintenance) = served_receipt(config, &head).await?;
        let tick = Tick {
            published: false,
            maintenance,
        };
        return Ok((receipt, tick));
    }
    let (receipt, maintenance) = crate::lease::LeaseGuard::with(config, |lease| async move {
        drain(
            config,
            stage_timings,
            &lease,
            stop,
            (head.policy, policy),
            &mut read,
        )
        .await
    })
    .await?;
    let tick = Tick {
        published: true,
        maintenance,
    };
    Ok((receipt, tick))
}

/// The receipt of the served publication, and what maintenance that manifest, which
/// the receipt reads anyway, shows due. It fails as a commit does
/// when the configuration no longer matches the namespace that publication
/// built.
async fn served_receipt(config: &Config, head: &ServingHead) -> Result<(CommitReceipt, Due)> {
    let manifest = match &head.content {
        Some(pointer) => match served(config, head, pointer).await?.0 {
            Some(manifest) => Some(manifest),
            // Too large to be kept: read again.
            None => {
                let (store, root) = namespace_store(config)?;
                Some(Arc::new(
                    fyrr_reader::storage::read_manifest(store.as_ref(), &root, &pointer.manifest)
                        .await?,
                ))
            }
        },
        None => None,
    };
    let Some(manifest) = manifest else {
        let receipt = CommitReceipt {
            lance_version: 0,
            publication_id: None,
            envelope_ids: Vec::new(),
        };
        return Ok((receipt, Due::default()));
    };
    if manifest.chunk_profile != chunk_identity() {
        return Err(WriterError::ChunkProfileMismatch);
    }
    crate::lease::rewritten::<ContentManifest>(manifest.schema_version)?;
    let due = crate::maintenance::due(config, &manifest);
    let receipt = CommitReceipt {
        lance_version: manifest.lance_version,
        publication_id: Some(manifest.publication_id.clone()),
        envelope_ids: manifest.envelope_ids.clone(),
    };
    Ok((receipt, due))
}

/// Maintenance services authorization at every boundary without draining
/// content backlog, until no authorization is pending.
pub(crate) async fn drain_authorization(
    config: &Config,
    lease: &LeaseGuard,
    read: &mut Read,
) -> Result<usize> {
    let mut groups = 0;
    loop {
        // As before: the links a walk read by ID may be of any kind.
        let remaining: Vec<_> = pending_of(config, &lease.head().await?, None, read, true)
            .await?
            .into_iter()
            .filter(|e| e.kind.is_authorization())
            .collect();
        if remaining.is_empty() {
            return Ok(groups);
        }
        let policy = crate::envelopes::discard_purged(config, lease).await?;
        let head = lease.head().await?;
        if head.content.is_none() {
            return Ok(groups);
        }
        let group = commit_group(config, remaining, &head, &policy).await?;
        if group.is_empty() {
            return Ok(groups);
        }
        Box::pin(commit_one(
            config,
            false,
            lease,
            group,
            &mut Default::default(),
        ))
        .await?;
        groups += 1;
    }
}

async fn drain(
    config: &Config,
    stage_timings: bool,
    lease: &LeaseGuard,
    stop: Option<&std::sync::atomic::AtomicBool>,
    (pointer, policy): (GenerationPointer, PolicyArtifact),
    read: &mut Read,
) -> Result<(CommitReceipt, Due)> {
    let known = |head: &ServingHead| (head.policy == pointer).then_some(&policy);
    let mut next = None;
    loop {
        let current = crate::envelopes::discard_purged(config, lease).await?;
        let head = lease.head().await?;
        let stopped = stop.is_some_and(|s| s.load(std::sync::atomic::Ordering::Acquire));
        let group = if stopped {
            Vec::new()
        } else {
            let envelopes = match next.take() {
                Some(envelopes) => envelopes,
                None => pending_of(config, &head, known(&head), read, false).await?,
            };
            commit_group(config, envelopes, &head, &current).await?
        };
        let empty = group.is_empty();
        if !stopped {
            commit_one(config, stage_timings, lease, group, &mut Default::default()).await?;
        }
        if stopped
            || stop.is_some_and(|s| s.load(std::sync::atomic::Ordering::Acquire))
            || empty
            || lease.head().await?.content.is_none()
            || {
                let now = lease.head().await?;
                next = Some(pending_of(config, &now, known(&now), read, false).await?);
                next.as_ref().is_some_and(Vec::is_empty)
            }
        {
            return served_receipt(config, &lease.head().await?).await;
        }
    }
}

pub(crate) async fn commit_group(
    config: &Config,
    mut pending: Vec<PreparedEnvelope>,
    head: &ServingHead,
    policy: &PolicyArtifact,
) -> Result<Vec<PreparedEnvelope>> {
    let taken = taken(config, head).await?;
    let published = &taken.open_rejections;
    // A replacement that is pending replaces a rejection for the order of its key.
    let reads: Vec<_> = pending.iter().collect();
    let unresolved = open_rejections(published, &reads);
    // Content waits for a publication that applies the replacement of a rejected
    // authorization read, as `commit_one` holds it back. A group holds one kind,
    // except before the first content, when the authorization waits in every group:
    // the replacement is committed with the content, or rejected and it waits again.
    let held_by = if head.content.is_none() {
        &unresolved
    } else {
        published
    };
    let blocked = blocked_sources(held_by, policy);
    pending.retain(|e| {
        e.kind != fyrr_core::connector::SyncKind::Content || !blocked.contains(&e.source_id)
    });
    let first = head.content.is_none()
        && pending
            .iter()
            .any(|e| matches!(&e.payload, EnvelopePayload::Content(p) if !p.fragments.is_empty()));
    let rotation = head.content.as_ref().map_or(0, |p| p.sequence);
    // Rotate source order using the published sequence; no separate fairness state.
    let order: std::collections::BTreeMap<_, _> = pending
        .iter()
        .map(|e| e.source_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .enumerate()
        .map(|(i, s)| (s, i))
        .collect();
    let count = order.len().max(1);
    // Reject over-age authorization inputs first so their rejections become visible
    // before later reads of either kind. Valid authorization reads still precede content.
    // Source fairness applies after priority; valid sequences stay ordered within a kind.
    // Keep age priorities fixed while the sorter compares envelopes. Each source
    // and kind takes the priority of its oldest envelope, so sequence orders it,
    // and an older envelope keeps its place among the other keys.
    let now = fyrr_core::clock::now();
    let mut oldest = std::collections::BTreeMap::new();
    for e in &pending {
        let priority = if e.kind.is_authorization()
            && (now - e.created_at)
                .to_std()
                .is_ok_and(|age| age > MAX_ENVELOPE_AGE)
        {
            0
        } else if unresolved
            .iter()
            .filter_map(|id| chain_position(id))
            .any(|at| {
                (at.source_id, at.kind) == (e.source_id.as_str(), e.kind)
                    && e.rejection_generation > at.rejection_generation
            })
        {
            1
        } else {
            match e.kind {
                fyrr_core::connector::SyncKind::Permissions => 2,
                fyrr_core::connector::SyncKind::Members => 3,
                fyrr_core::connector::SyncKind::Reconcile => 4,
                fyrr_core::connector::SyncKind::Content => 5,
            }
        };
        let first = oldest
            .entry((e.source_id.clone(), e.kind))
            .or_insert((e.sequence, priority));
        if e.sequence < first.0 {
            *first = (e.sequence, priority);
        }
    }
    pending.sort_by_key(|e| {
        (
            oldest[&(e.source_id.clone(), e.kind)].1,
            (order[&e.source_id] + count - (crate::narrow_usize(rotation) % count)) % count,
            e.sequence,
        )
    });
    if first {
        return Ok(pending);
    } // Only the empty namespace's first IVF training.
    // Without content to publish no manifest records an envelope as applied, so
    // all stay pending. They are judged at once, so that the newest members
    // snapshot is served, every rejection is recorded and a commit with nothing
    // else to do writes nothing.
    if head.content.is_none() && !pending.iter().any(publishes) {
        return Ok(pending);
    }
    // Content that only deletes is bounded: the authorization that waits and
    // content that publishes nothing never fill its group and are committed with
    // it, so that the group always takes an envelope that publishes. A listing
    // finds no rows to delete yet: it waits for the content.
    let waiting: Vec<_> = if head.content.is_none() {
        let (waiting, rest) = std::mem::take(&mut pending)
            .into_iter()
            .filter(|e| e.kind != SyncKind::Reconcile)
            .partition(|e| e.kind.is_authorization());
        pending = rest;
        waiting
    } else {
        Vec::new()
    };
    let weighs = |e: &PreparedEnvelope| head.content.is_some() || publishes(e);
    let mut group: Vec<PreparedEnvelope> = Vec::new();
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut envelopes = 0;
    let mut sources = BTreeSet::new();
    // Select at most one envelope per source per round. A document stays whole.
    // A round takes only from the leading run of one kind: never an envelope
    // past one of another kind that goes before it.
    while !pending.is_empty() {
        let kind = pending[0].kind;
        let position = pending
            .iter()
            .take_while(|e| e.kind == kind)
            .position(|e| !sources.contains(&e.source_id));
        let Some(position) = position else {
            sources.clear();
            continue;
        };
        if !group.is_empty() && kind != group[0].kind {
            break;
        }
        // A permission read is published whole: its oldest unpublished read,
        // the parts and the envelope that ends it, is one unit of the group. The
        // parts of a listing or of a members snapshot that wait are judged
        // together the same way.
        let mut unit = if kind == SyncKind::Permissions {
            read_of(&pending, &pending[position].source_id)
        } else {
            vec![pending[position].envelope_id.clone()]
        };
        for envelope in &pending {
            if group::part_before(envelope) == unit.last() {
                unit.push(envelope.envelope_id.clone());
            }
        }
        let (mut next_rows, mut next_bytes, mut next_envelopes, mut over) = (0u64, 0u64, 0, false);
        for envelope in pending
            .iter()
            .filter(|e| unit.contains(&e.envelope_id) && weighs(e))
        {
            let (work, size) = envelope_work(config, envelope)?;
            over |= work > fyrr_reader::storage::group_max_rows()
                || size > config.writer.commit.group_max_bytes.as_u64();
            next_rows = next_rows.saturating_add(work);
            next_bytes = next_bytes.saturating_add(size);
            next_envelopes += 1;
        }
        if over {
            // An envelope prepared under larger configured bounds is committed alone and
            // rejected (envelope_bounds_exceeded), with the rest of its read; its source
            // re-fetches it through the current bounded preparer. The group applies no
            // content; CAS publishes the rejection.
            if !group.iter().any(weighs) {
                group.extend(take(&mut pending, &unit));
            }
            break;
        }
        let fits = rows
            .checked_add(next_rows)
            .is_some_and(|n| n <= fyrr_reader::storage::group_max_rows())
            && bytes
                .checked_add(next_bytes)
                .is_some_and(|n| n <= config.writer.commit.group_max_bytes.as_u64())
            && envelopes + next_envelopes <= MAX_PENDING_CONTENT_ENVELOPES;
        // A read over the bounds of a group, each of its envelopes within them,
        // is the group alone: each envelope is applied as its own step.
        if !fits && group.iter().any(weighs) {
            break;
        }
        rows = rows.saturating_add(next_rows);
        bytes = bytes.saturating_add(next_bytes);
        envelopes += next_envelopes;
        sources.insert(pending[position].source_id.clone());
        group.extend(take(&mut pending, &unit));
        // A final listing can derive a full bounded group of deletes.
        if !fits || kind == SyncKind::Reconcile {
            break;
        }
    }
    group.extend(waiting);
    Ok(group)
}

/// The IDs of the oldest permission read of `source` in `pending`: its links
/// up to the first that ends a read.
fn read_of(pending: &[PreparedEnvelope], source: &str) -> Vec<String> {
    let mut links: Vec<_> = pending
        .iter()
        .filter(|e| e.kind == SyncKind::Permissions && e.source_id == source)
        .collect();
    links.sort_by_key(|e| e.sequence);
    let end = links
        .iter()
        .position(|e| crate::apply::complete_read(e))
        .map_or(links.len(), |i| i + 1);
    links[..end].iter().map(|e| e.envelope_id.clone()).collect()
}

/// Takes the envelopes of `ids` out of `pending`, in sequence order.
fn take(pending: &mut Vec<PreparedEnvelope>, ids: &[String]) -> Vec<PreparedEnvelope> {
    let (mut taken, rest): (Vec<_>, Vec<_>) = std::mem::take(pending)
        .into_iter()
        .partition(|e| ids.contains(&e.envelope_id));
    *pending = rest;
    taken.sort_by_key(|e| e.sequence);
    taken
}

pub(crate) async fn apply_staged(
    config: &Config,
    dataset: &mut Dataset,
    lease: &LeaseGuard,
    lineage: &mut CommitLineage,
    keys: Vec<String>,
    fragments: Vec<serde_json::Value>,
) -> Result<()> {
    if keys.is_empty() && fragments.is_empty() {
        return Ok(());
    }
    lease.head().await?;
    let before = dataset.version().version;
    let (updated_fragments, removed_fragment_ids) = if keys.is_empty() {
        (Vec::new(), Vec::new())
    } else {
        let staged =
            lance::dataset::DeleteBuilder::new(Arc::new(dataset.clone()), keys.join(" OR "))
                .execute_uncommitted()
                .await
                .map_err(|_| WriterError::DeleteStageFailed)?;
        let Operation::Delete {
            updated_fragments,
            deleted_fragment_ids,
            ..
        } = staged.transaction.operation
        else {
            return Err(WriterError::TransactionInvalid);
        };
        (updated_fragments, deleted_fragment_ids)
    };
    let new_fragments = fragments
        .into_iter()
        .map(serde_json::from_value)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| WriterError::PreparedFragmentInvalid)?;
    // Vertical Update: existing physical fields are unchanged; only delete vectors move.
    // New row values live in new_fragments, whose indexes are built as deltas.
    let fields_modified = Vec::new();
    let operation = Operation::Update {
        removed_fragment_ids,
        updated_fragments,
        new_fragments,
        fields_modified,
        compacted_sstables: Vec::new(),
        mem_wal_dir_id: None,
        fields_for_preserving_frag_bitmap: Vec::new(),
        update_mode: None,
        inserted_rows_filter: None,
        updated_fragment_offsets: None,
    };
    *dataset = native_step(
        lease,
        Dataset::commit(
            fyrr_reader::storage::dataset_uri(config).as_str(),
            operation,
            Some(before),
            Some(store_params(config)?),
            None,
            dataset.session(),
            false,
        ),
        WriterError::NativeUpdateFailed,
    )
    .await?;
    record_transaction(dataset, lineage, before).await
}

pub(crate) async fn record_transaction(
    dataset: &Dataset,
    lineage: &mut CommitLineage,
    before: u64,
) -> Result<()> {
    let version = dataset.version().version;
    if version == before {
        return Ok(());
    }
    if version != before.checked_add(1).ok_or(WriterError::LineageInvalid)? {
        return Err(WriterError::ForeignLineage);
    }
    // The transaction this commit wrote, read through the manifest in hand:
    // its UUID is what `verify_lineage` finds again at publication. Without
    // it, a version replaced after this commit by one with the same read
    // version (a namespace deleted and written again) would pass there, so
    // both reads stay.
    let tx = dataset
        .read_version_transaction(version)
        .await?
        .transaction
        .ok_or(WriterError::LineageInvalid)?;
    if tx.read_version != before {
        return Err(WriterError::ForeignLineage);
    }
    lineage.transactions.push(LineageTransaction {
        version,
        transaction_id: tx.uuid,
    });
    Ok(())
}

async fn verify_lineage(dataset: &Dataset, lineage: &CommitLineage) -> Result<()> {
    if dataset.latest_version_id().await? != dataset.version().version {
        return Err(WriterError::ForeignLineage);
    }
    let mut previous = lineage
        .recovery_version
        .map_or(lineage.base_version, |v| v - 1);
    for (position, recorded) in lineage.transactions.iter().enumerate() {
        let tx = dataset
            .read_version_transaction(recorded.version)
            .await?
            .transaction
            .ok_or(WriterError::LineageInvalid)?;
        if tx.uuid != recorded.transaction_id || tx.read_version != previous {
            return Err(WriterError::ForeignLineage);
        }
        if position == 0
            && lineage.recovery_version.is_some()
            && !matches!(tx.operation, Operation::Restore { version } if version == lineage.base_version)
        {
            return Err(WriterError::ForeignLineage);
        }
        previous = recorded.version;
    }
    Ok(())
}

fn fixed_grants(config: &Config) -> Result<std::collections::BTreeMap<String, Vec<String>>> {
    config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Fixed)
        .map(|s| {
            Ok((
                s.id.clone(),
                s.readers
                    .iter()
                    .map(|r| hash_principal(config, "tok", r))
                    .collect::<Result<Vec<_>, _>>()?,
            ))
        })
        .collect()
}

fn envelope_work(config: &Config, envelope: &PreparedEnvelope) -> Result<(u64, u64)> {
    Ok(match &envelope.payload {
        EnvelopePayload::Content(p) => {
            let rows = p.fragments.iter().try_fold(0u64, |sum, f| {
                sum.checked_add(f.rows)
                    .ok_or(WriterError::EnvelopeBoundsInvalid)
            })?;
            let bytes = p.fragments.iter().flat_map(|f| &f.files).try_fold(
                json_len(envelope, Json::Contract) as u64,
                |sum, f| {
                    sum.checked_add(f.size_bytes)
                        .ok_or(WriterError::EnvelopeBoundsInvalid)
                },
            )?;
            // A delete and a patch each touch a record that is not in a fragment,
            // and a patch is written as a whole record.
            let deletes = p
                .documents
                .iter()
                .filter(|d| d.intent != DocumentIntent::Replace)
                .count() as u64;
            let patches = p
                .documents
                .iter()
                .filter(|d| d.intent == DocumentIntent::Patch)
                .count() as u64;
            (
                rows.checked_add(deletes)
                    .ok_or(WriterError::EnvelopeBoundsInvalid)?,
                bytes.saturating_add(crate::prepare::within(
                    patches.saturating_mul(crate::prepare::patch_bound(config)),
                    config.writer.commit.group_max_bytes.as_u64(),
                    bytes,
                )),
            )
        }
        // A permission envelope is weighed by its roots: the committer rewrites
        // their rows in bounded steps, whatever they hold.
        EnvelopePayload::Permissions(p) => (
            (p.documents.len() + p.container_grants.len()) as u64,
            json_len(envelope, Json::Contract) as u64,
        ),
        EnvelopePayload::Members(p) => (p.principals, json_len(envelope, Json::Contract) as u64),
        // A listing part is weighed by its root IDs as compact JSON: never more
        // than the header its worker's batch checker bounded, whatever the
        // envelope's own encoding adds.
        EnvelopePayload::Reconcile(p) => (
            p.root_ids.len() as u64,
            json_len(&p.root_ids, Json::Compact) as u64,
        ),
    })
}

#[allow(clippy::print_stderr)]
fn stage(enabled: bool, name: &str, start: std::time::Instant) {
    if enabled {
        eprintln!(
            "writer_stage stage={name} elapsed_us={} end_us={}",
            start.elapsed().as_micros(),
            fyrr_core::clock::now().timestamp_micros()
        );
    }
}

pub(crate) async fn native_step<T>(
    lease: &LeaseGuard,
    work: impl std::future::Future<Output = lance::Result<T>>,
    error: WriterError,
) -> Result<T> {
    lease.head().await?;
    let result = work.await;
    lease.head().await?;
    result.map_err(|_| error)
}

const INDEXES: &[(&str, &str, IndexType)] = &[
    ("vector", "vector_idx", IndexType::Vector),
    ("readers", "readers_idx", IndexType::LabelList),
    ("record_id", "record_id_idx", IndexType::BTree),
    ("root_id", "root_id_idx", IndexType::BTree),
    ("source_id", "source_id_idx", IndexType::Bitmap),
    ("source_uri", "source_uri_idx", IndexType::BTree),
    ("source_type", "source_type_idx", IndexType::Bitmap),
    ("project", "project_idx", IndexType::Bitmap),
    ("author", "author_idx", IndexType::Bitmap),
    ("updated_at", "updated_at_idx", IndexType::BTree),
    ("attributes", "attributes_idx", IndexType::LabelList),
    ("searchable_text", "fts_idx", IndexType::Inverted),
];

/// The envelopes at `paths`, and the IDs of those that do not parse: an
/// envelope is attributed to its source only by the chain that names it, and
/// the walk of that chain, which reads it by ID, blocks that source alone. A
/// caller that needs every envelope fails on one that no chain can hold
/// ([`chains`]).
///
/// They are read in order, a run of them at once: at most [`crate::io::CONCURRENCY`], of
/// at most [`MAX_ENVELOPE_BYTES`] listed bytes together, but one at least. Each run is
/// judged in order, so the first error in order is the one returned, as when they were
/// read one by one.
pub(crate) async fn read_envelopes(
    config: &Config,
    listed: &[object_store::ObjectMeta],
) -> Result<(Vec<(Path, PreparedEnvelope)>, BTreeSet<String>)> {
    read_envelopes_with(config, listed, |path, envelope| (path.clone(), envelope)).await
}

/// [`read_envelopes`], keeping of each envelope what `keep` makes of it as soon as its
/// run is read: no more than one run of bodies is held at once.
pub(crate) async fn read_envelopes_with<T>(
    config: &Config,
    listed: &[object_store::ObjectMeta],
    mut keep: impl FnMut(&Path, PreparedEnvelope) -> T,
) -> Result<(Vec<T>, BTreeSet<String>)> {
    read_envelopes_held(config, listed, |path, held| keep(path, held.value)).await
}

/// [`read_envelopes_with`], each envelope with the e-tag of the GET that read it.
async fn read_envelopes_held<T>(
    config: &Config,
    listed: &[object_store::ObjectMeta],
    mut keep: impl FnMut(&Path, fyrr_reader::storage::Held<PreparedEnvelope>) -> T,
) -> Result<(Vec<T>, BTreeSet<String>)> {
    let (store, _) = namespace_store(config)?;
    let store = store.as_ref();
    let mut envelopes = Vec::new();
    let mut unreadable = BTreeSet::new();
    let mut rest = listed;
    while !rest.is_empty() {
        let (run, after) = rest.split_at(read_run(rest));
        rest = after;
        let read = futures::future::join_all(
            run.iter()
                .map(|object| fyrr_reader::storage::Held::read(store, &object.location)),
        )
        .await;
        for (object, envelope) in run.iter().zip(read) {
            let path = &object.location;
            match envelope {
                Ok(envelope) => envelopes.push(keep(path, envelope)),
                Err(fyrr_reader::storage::StorageError::PublicationInvalid) => {
                    crate::telemetry::envelope_unreadable(path);
                    if let Some(id) = envelope_id_of(path) {
                        unreadable.insert(id.to_owned());
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
    }
    Ok((envelopes, unreadable))
}

/// How many of the first of `listed` are read at once: at most
/// [`crate::io::CONCURRENCY`], of at most [`MAX_ENVELOPE_BYTES`] listed bytes together,
/// and one at least.
fn read_run(listed: &[object_store::ObjectMeta]) -> usize {
    let mut bytes = 0u64;
    let fits = listed
        .iter()
        .take(crate::io::CONCURRENCY)
        .take_while(|object| {
            bytes = bytes.saturating_add(object.size);
            bytes <= MAX_ENVELOPE_BYTES
        });
    fits.count().max(1)
}

/// The sources whose content a commit holds back, unjudged, until a read
/// replaces the authorization read that was rejected. None replaces one of a
/// retired source: its content is not held back, but refused as the rest is.
fn blocked_sources(rejections: &[String], policy: &PolicyArtifact) -> BTreeSet<String> {
    let positions = rejections.iter().filter_map(|id| chain_position(id));
    positions
        .filter(|at| at.kind.is_authorization())
        .filter(|at| !policy.retired_sources.contains_key(at.source_id))
        .map(|at| at.source_id.to_owned())
        .collect()
}

#[cfg(test)]
mod classify_tests {
    use super::*;
    use State::{Blocked, Dead, Pending, Unconfirmed};

    /// Every state of every kind: what `classify` makes of an envelope of
    /// `source`, ID `on`, lease generation 1, beside the cursor's generation 2.
    #[test]
    fn every_state_of_every_kind() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let base: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let set = |ids: &[&str]| ids.iter().map(|id| id.to_string()).collect::<BTreeSet<_>>();
        let whole = |ids: &[&str], generation| Chain::Whole {
            ids: set(ids),
            generation,
        };
        let retired = BTreeMap::from([(
            "retired".to_owned(),
            RetiredSource {
                retired_at: chrono::DateTime::UNIX_EPOCH,
                purged_at: None,
            },
        )]);
        let chains = |source: &str, chain: Option<(SyncKind, Chain)>| {
            chain
                .map(|(kind, chain)| BTreeMap::from([((source.to_owned(), kind), chain)]))
                .unwrap_or_default()
        };
        use SyncKind::{Content, Members, Permissions, Reconcile};
        let broken = |kind| Some((kind, Chain::Broken));
        let on = |kind, ids: &[&str], generation| Some((kind, whole(ids, generation)));
        // kind, source, the chain walked, state
        type Case = (SyncKind, &'static str, Option<(SyncKind, Chain)>, State);
        let cases: Vec<Case> = vec![
            (Content, "source", on(Content, &["on"], 2), Pending),
            (Content, "retired", None, Pending),
            (Reconcile, "source", on(Reconcile, &["on"], 2), Pending),
            (Reconcile, "retired", None, Pending),
            (Members, "source", on(Members, &["on"], 2), Pending),
            (Members, "retired", None, Pending),
            (Permissions, "source", on(Permissions, &["on"], 2), Pending),
            (Permissions, "retired", None, Pending),
            // A link of a broken chain waits.
            (Reconcile, "source", broken(Reconcile), Blocked),
            (Content, "source", broken(Content), Blocked),
            (Members, "source", broken(Members), Blocked),
            (Permissions, "source", broken(Permissions), Blocked),
            // An envelope off its chain never publishes.
            (Content, "source", None, Unconfirmed),
            (Content, "source", broken(Permissions), Unconfirmed),
            (Content, "source", on(Content, &["other"], 1), Unconfirmed),
            (Content, "source", on(Content, &["other"], 2), Dead),
            (Reconcile, "source", None, Unconfirmed),
            (Reconcile, "source", broken(Permissions), Unconfirmed),
            (
                Reconcile,
                "source",
                on(Reconcile, &["other"], 1),
                Unconfirmed,
            ),
            (Reconcile, "source", on(Reconcile, &["other"], 2), Dead),
            (Members, "source", None, Unconfirmed),
            (Members, "source", on(Members, &["other"], 1), Unconfirmed),
            (Members, "source", on(Members, &["other"], 2), Dead),
            (Permissions, "source", None, Unconfirmed),
            (
                Permissions,
                "source",
                on(Permissions, &["other"], 1),
                Unconfirmed,
            ),
            (Permissions, "source", on(Permissions, &["other"], 2), Dead),
        ];
        for (kind, source, chain, state) in cases {
            let mut envelope = base.clone();
            envelope.kind = kind;
            envelope.source_id = source.into();
            envelope.envelope_id = "on".into();
            envelope.lease_generation = 1;
            let chains = chains(source, chain);
            let facts = Facts {
                retired: &retired,
                chains: &chains,
            };
            assert_eq!(classify(&envelope, &facts), state, "{kind:?} of {source}");
        }
        // What an envelope on its chain does beside a broken authorization chain
        // of its source.
        for (kind, beside, state) in [
            (Content, Permissions, Blocked),
            (Content, Members, Blocked),
            (Reconcile, Permissions, Blocked),
            (Reconcile, Members, Blocked),
            (Permissions, Members, Blocked),
            (Members, Permissions, Pending),
        ] {
            let mut envelope = base.clone();
            envelope.kind = kind;
            envelope.source_id = "source".into();
            envelope.envelope_id = "on".into();
            envelope.lease_generation = 1;
            let chains = BTreeMap::from([
                (("source".to_owned(), kind), whole(&["on"], 1)),
                (("source".to_owned(), beside), Chain::Broken),
            ]);
            let facts = Facts {
                retired: &retired,
                chains: &chains,
            };
            assert_eq!(classify(&envelope, &facts), state, "{kind:?}, {beside:?}");
        }
    }
}

#[cfg(test)]
mod group_tests {
    use super::*;

    /// A group takes the envelopes of the pending bound, of all sources together, and
    /// what is left is the next one. One that publishes nothing yet is not counted.
    #[tokio::test]
    async fn a_group_takes_no_more_envelopes_than_the_pending_bound() {
        let read = |path: &str| std::fs::read(crate::repo().join("fixtures").join(path)).unwrap();
        let mut head: ServingHead =
            serde_json::from_slice(&read("contracts/serving-head/head.json")).unwrap();
        head.content = None;
        head.rejected_envelope_ids.clear();
        let mut policy: PolicyArtifact =
            serde_json::from_slice(&read("contracts/policy-artifact/valid.json")).unwrap();
        policy.retired_sources.clear();
        let config = fyrr_core::config::parse(
            "[namespace]\nname='group'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        let base: PreparedEnvelope =
            fyrr_core::parse_contract(&read("contracts/prepared-envelope/content.json")).unwrap();
        let envelope = |source: &str, sequence: u64, publishes: bool| {
            let mut envelope = base.clone();
            envelope.source_id = source.into();
            envelope.sequence = sequence;
            envelope.envelope_id = format!("{source}-{sequence}");
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                payload.fragments.clear();
                payload.documents.truncate(usize::from(publishes));
                for document in &mut payload.documents {
                    document.intent = DocumentIntent::Delete;
                }
            }
            envelope
        };
        let bound = MAX_PENDING_CONTENT_ENVELOPES;
        let mut pending = vec![envelope("a", 0, false)];
        pending.extend((1..=bound - 2).map(|sequence| envelope("a", sequence, true)));
        pending.extend((1..=3).map(|sequence| envelope("b", sequence, true)));
        let group = commit_group(&config, pending.clone(), &head, &policy)
            .await
            .unwrap();
        assert_eq!(group.len() as u64, bound + 1);
        pending.retain(|e| group.iter().all(|taken| taken.envelope_id != e.envelope_id));
        assert_eq!(pending.len(), 1);
        let group = commit_group(&config, pending, &head, &policy)
            .await
            .unwrap();
        assert_eq!(group.len(), 1);
    }
}

#[cfg(test)]
mod read_tests {
    use super::*;

    /// An envelope is held for the e-tag of the GET that read it: a listing that shows
    /// another e-tag, or a read that gave none, reads it again; another size or time of
    /// the same e-tag does not. Past the bytes bound, and of one the drain does not need,
    /// only what tells that is kept: a taken one is never read again, one of another kind
    /// not by the authorization drain, any other one is.
    #[test]
    fn a_read_envelope_is_held_for_the_e_tag_of_its_read_only() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/content.json");
        let envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let read_as = |e_tag: Option<&str>| fyrr_reader::storage::Held {
            value: envelope.clone(),
            e_tag: e_tag.map(Into::into),
        };
        let tagged = read_as(Some("tag"));
        let entry = |name: &str, size| object_store::ObjectMeta {
            location: Path::from(format!("envelopes/{name}.json")),
            last_modified: chrono::DateTime::UNIX_EPOCH,
            size,
            e_tag: Some("tag".into()),
            version: None,
        };
        let body = |read: &Read, object| matches!(read.get(object), Some(Kept::Body(_)));
        let mut read = Read::default();
        let held = entry("a", 10);
        read.hold(&held, &tagged, false, false);
        assert!(body(&read, &held) && read.has(&held, false));
        let mut other = held.clone();
        other.size = 11;
        other.last_modified = chrono::DateTime::UNIX_EPOCH + chrono::TimeDelta::seconds(1);
        other.version = Some("v2".into());
        assert!(
            body(&read, &other),
            "another size, time or version, the same e-tag"
        );
        let mut other = held.clone();
        other.e_tag = Some("other".into());
        assert!(read.get(&other).is_none(), "another e-tag");
        other.e_tag = None;
        assert!(read.get(&other).is_none(), "listed without an e-tag");
        assert!(read.get(&entry("b", 10)).is_none(), "another object");
        // A read that gave no e-tag is never known to be the listed object.
        let untagged = entry("u", 1);
        read.hold(&untagged, &read_as(None), true, true);
        assert!(read.get(&untagged).is_none() && !read.has(&untagged, false));
        // Read again under a new e-tag, it replaces the one before.
        let replaced = entry("a", READ_BYTES_MAX - 10);
        let mut replaced_as = replaced.clone();
        replaced_as.e_tag = Some("new".into());
        read.hold(&replaced_as, &read_as(Some("new")), false, false);
        assert!(body(&read, &replaced_as) && read.get(&held).is_none());
        // Past the bound: content is read again by a commit, not by the authorization drain.
        let past = entry("c", 11);
        read.hold(&past, &tagged, false, false);
        assert!(!body(&read, &past));
        assert!(!read.has(&past, false) && read.has(&past, true));
        let fits = entry("d", 10);
        read.hold(&fits, &tagged, false, false);
        assert!(body(&read, &fits));
        // A taken one is never read again, and holds no body.
        let taken = entry("e", 1);
        read.hold(&taken, &tagged, true, true);
        assert!(!body(&read, &taken) && read.has(&taken, false));
    }
}

#[cfg(test)]
mod read_run_tests {
    use super::*;

    /// A run is at most `CONCURRENCY` envelopes of at most `MAX_ENVELOPE_BYTES` listed
    /// bytes together, and one at least, however large it is.
    #[test]
    fn a_run_is_bounded_by_count_and_listed_bytes() {
        let listed = |sizes: &[u64]| -> Vec<object_store::ObjectMeta> {
            (sizes.iter().enumerate())
                .map(|(at, size)| object_store::ObjectMeta {
                    location: Path::from(format!("envelopes/{at}.json")),
                    last_modified: chrono::DateTime::UNIX_EPOCH,
                    size: *size,
                    e_tag: None,
                    version: None,
                })
                .collect()
        };
        let max = MAX_ENVELOPE_BYTES;
        for (sizes, run) in [
            (vec![1; 20], crate::io::CONCURRENCY),
            (vec![1; 3], 3),
            (vec![max / 2, max / 2, 1], 2),
            (vec![max, 1], 1),
            (vec![max + 1, 1], 1),
            (vec![1, max], 1),
        ] {
            assert_eq!(read_run(&listed(&sizes)), run, "{sizes:?}");
        }
    }
}

#[cfg(test)]
mod taken_tests {
    use super::*;

    fn at(source: &str, kind: SyncKind, sequence: u64, generation: u32) -> String {
        fyrr_core::envelope::envelope_id("acme", source, kind, sequence, generation, None)
    }

    /// A complete read of the rejected source and kind, of a newer rejection
    /// generation, replaces a rejection; nothing else does.
    #[test]
    fn only_a_complete_newer_read_of_its_key_replaces_a_rejection() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let mut read: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let mut complete = |complete, source: &str, kind, generation| {
            if let EnvelopePayload::Permissions(payload) = &mut read.payload {
                payload.complete_read = complete;
            }
            read.source_id = source.into();
            read.kind = kind;
            read.rejection_generation = generation;
            read.clone()
        };
        let open = [at("source", SyncKind::Permissions, 99, 3)];
        for (whole, source, kind, generation, replaced) in [
            (true, "other", SyncKind::Permissions, 4, false),
            (true, "source", SyncKind::Members, 4, false),
            (true, "source", SyncKind::Permissions, 2, false),
            (true, "source", SyncKind::Permissions, 3, false),
            (false, "source", SyncKind::Permissions, 4, false),
            (true, "source", SyncKind::Permissions, 4, true),
            (true, "source", SyncKind::Permissions, u32::MAX, true),
        ] {
            let read = complete(whole, source, kind, generation);
            assert_eq!(
                open_rejections(&open, &[&read]).is_empty(),
                replaced,
                "{whole} {source} {kind:?} generation={generation}"
            );
        }
        let exhausted = [at("source", SyncKind::Permissions, 99, u32::MAX)];
        let read = complete(true, "source", SyncKind::Permissions, u32::MAX);
        assert_eq!(open_rejections(&exhausted, &[&read]), exhausted);
    }

    /// Of a chain the oldest and the newest rejection of the newest generation
    /// stay open, in whatever order they come and however often they are taken
    /// over; each chain has its own.
    #[test]
    fn two_rejections_of_a_chain_stay_open_at_most() {
        use SyncKind::{Content, Permissions};
        let mut open = Vec::new();
        for (sequence, generation) in [(1, 0), (4, 0), (2, 0), (3, 0)] {
            open.push(at("a", Content, sequence, generation));
            open = open_rejections(&open, &[]);
        }
        assert_eq!(open, [at("a", Content, 1, 0), at("a", Content, 4, 0)]);
        open.push(at("a", Permissions, 9, 2));
        open.push(at("b", Content, 1, 0));
        open.push(at("a", Content, 7, 1));
        open.push(format!("env-{}", "0".repeat(32)));
        assert_eq!(
            open_rejections(&open, &[]),
            [
                at("a", Content, 7, 1),
                at("a", Permissions, 9, 2),
                at("b", Content, 1, 0)
            ]
        );
    }

    /// What a manifest holds is counted in bytes, not files: a few files of
    /// long paths are read again, and what is held stays within its bound.
    #[test]
    fn held_manifests_are_bounded_by_their_bytes() {
        let path = crate::repo().join("fixtures/contracts/content-manifest/manifest.json");
        let fixture: ContentManifest =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let sized = |paths: usize, bytes: usize| {
            let mut manifest = fixture.clone();
            manifest.files = (0..paths)
                .map(|at| FileRef {
                    path: format!("{at}{}", "p".repeat(bytes / paths)),
                    size_bytes: 1,
                })
                .collect();
            let taken = Arc::new(Taken::of(&manifest));
            (Arc::new(manifest), taken)
        };
        let mut cache = Vec::new();
        // Two files, past the bound of one manifest: what it took is held alone.
        let (manifest, taken) = sized(2, TAKEN_BYTES_KEPT + 1);
        hold_taken(
            &mut cache,
            ("s".into(), "long".into()),
            "m",
            &manifest,
            &taken,
        );
        assert_eq!(cache.len(), 1);
        assert!(cache[0].served.is_none());
        // Ten files each just within it: the newest stay within the bound of all.
        for at in 0..10 {
            let (manifest, taken) = sized(10, TAKEN_BYTES_KEPT - 4096);
            hold_taken(
                &mut cache,
                ("s".into(), format!("{at}")),
                "m",
                &manifest,
                &taken,
            );
            assert!(cache.last().unwrap().served.is_some());
        }
        let held: usize = cache.iter().map(|held| held.bytes).sum();
        assert!(held <= TAKEN_BYTES_MAX, "{held}");
        assert!(cache.len() < 10, "{}", cache.len());
    }

    /// A watermark only rises, and only for its own source and kind.
    #[test]
    fn a_watermark_tells_what_is_taken_of_its_chain_alone() {
        use SyncKind::{Content, Permissions};
        let ids = [
            at("a", Content, 5, 1),
            at("a", Content, 4, 0),
            at("a-content", Content, 2, 0),
            format!("env-{}", "0".repeat(32)),
        ];
        let mut taken = Taken::default();
        advance(&mut taken.chains, &ids);
        let watermark = taken.watermark("a", Content).unwrap();
        assert_eq!((watermark.sequence, &watermark.id), (5, &ids[0]));
        for (source, kind, sequence, expected) in [
            ("a", Content, 1, true),
            ("a", Content, 5, true),
            ("a", Content, 6, false),
            ("a", Permissions, 1, false),
            ("b", Content, 1, false),
            ("a-content", Content, 2, true),
            ("a-content", Content, 3, false),
            ("a-content", Permissions, 1, false),
        ] {
            for generation in [0, 9] {
                let id = at(source, kind, sequence, generation);
                assert_eq!(taken.contains(&id), expected, "{id}");
            }
        }
        assert!(!taken.contains(&ids[3]));
        // An older generation than an open rejection of its chain is behind it.
        taken.open_rejections = vec![at("b", Content, 1, 2)];
        for (kind, generation, expected) in [
            (Content, 1, true),
            (Content, 2, false),
            (Permissions, 1, false),
        ] {
            assert_eq!(taken.contains(&at("b", kind, 9, generation)), expected);
        }
    }
}

#[cfg(test)]
mod chain_tests {
    use super::*;

    /// An envelope of `source` and `kind` in a chain: sequence, and the one before it.
    fn link(
        config: &Config,
        kind: SyncKind,
        sequence: u64,
        previous: Option<&PreparedEnvelope>,
    ) -> PreparedEnvelope {
        let path = crate::repo().join(format!(
            "fixtures/contracts/prepared-envelope/{}.json",
            kind.as_str()
        ));
        let mut envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        envelope.namespace.clone_from(&config.namespace.name);
        envelope.source_id = "source".into();
        envelope.rejection_generation = 0;
        envelope.cursor.start = None;
        envelope.sequence = sequence;
        envelope.lease_generation = 1;
        envelope.previous = previous.map(|p| p.envelope_id.clone());
        envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &envelope.namespace,
            "source",
            envelope.kind,
            sequence,
            0,
            None,
            1,
        );
        envelope
    }

    /// Three links the cursor of `source` confirms, written to storage.
    async fn confirmed_chain(config: &Config) -> Vec<PreparedEnvelope> {
        crate::lease::tests::put_head(config).await;
        confirmed_chain_of(config, SyncKind::Permissions).await
    }

    /// [`confirmed_chain`], of `kind`, in a namespace that exists.
    async fn confirmed_chain_of(config: &Config, kind: SyncKind) -> Vec<PreparedEnvelope> {
        let (store, root) = namespace_store(config).unwrap();
        let mut links: Vec<PreparedEnvelope> = Vec::new();
        for sequence in 1..=3 {
            let envelope = link(config, kind, sequence, links.last());
            put_immutable(
                store.as_ref(),
                &root
                    .clone()
                    .join("envelopes")
                    .join(format!("{}.json", envelope.envelope_id)),
                &envelope,
            )
            .await
            .unwrap();
            links.push(envelope);
        }
        // The cursor of the worker that chained them.
        let mut state = crate::prepare::initial_cursor(config, "source", kind);
        state.sequence = 3;
        state.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: 3,
            id: links[2].envelope_id.clone(),
        });
        store
            .put(
                &crate::sync_lease::cursor_path(&root, "source", kind),
                write_contract(&state).into(),
            )
            .await
            .unwrap();
        links
    }

    /// Two first reads of a source at once: the one that found no cursor finds
    /// the other's chain in the log once that read confirmed it. The cursor is
    /// there then, so the read is busy, not lost; without it, it is lost.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chain_a_concurrent_first_read_confirmed_is_busy_not_lost_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("cursor-race");
        confirmed_chain(&config).await;
        let (store, ns) = namespace_store(&config).unwrap();
        // No publication yet, as on a first read.
        let head_path = ns.clone().join("head.json");
        let mut head: ServingHead = fyrr_reader::storage::read_contract(store.as_ref(), &head_path)
            .await
            .unwrap();
        head.content = None;
        head.rejected_envelope_ids.clear();
        store
            .put(&head_path, write_contract(&head).into())
            .await
            .unwrap();
        let path = ns.join("cursors").join("source-permissions.json");
        let new = || {
            crate::sync_lease::CursorLease::new_permissions_cursor(
                &config,
                store.as_ref(),
                &path,
                "source",
            )
        };
        assert_eq!(new().await.err(), Some(WriterError::SyncBusy));
        store.delete(&path).await.unwrap();
        assert_eq!(new().await.err(), Some(WriterError::PermissionCursorLost));
        std::fs::remove_dir_all(root).unwrap();
    }

    fn end(id: &PreparedEnvelope) -> LastEnvelope {
        LastEnvelope {
            sequence: id.sequence,
            id: id.envelope_id.clone(),
        }
    }

    /// The sequences of the links the walk read by ID, not being listed.
    async fn walk(
        config: &Config,
        applied: Option<&PreparedEnvelope>,
        listed: &[&PreparedEnvelope],
    ) -> Option<Vec<u64>> {
        let (store, root) = namespace_store(config).unwrap();
        let listed = listed
            .iter()
            .map(|e| (e.envelope_id.clone(), (*e).clone()))
            .collect();
        let source = "source".to_owned();
        let last = crate::sync_lease::CursorLease::peek(config, &source, SyncKind::Permissions)
            .await
            .unwrap()
            .and_then(|state| state.last)
            .map(|last| last.id);
        super::walk(
            config,
            store.as_ref(),
            &root,
            (&source, SyncKind::Permissions),
            last,
            applied.map(end).as_ref(),
            &listed,
        )
        .await
        .unwrap()
        .0
        .map(|walk| walk.links.into_iter().map(|e| e.sequence).collect())
    }

    /// The chain is read by ID from the cursor: an envelope that a listing shows
    /// late, or not yet, is still applied before the ones that follow it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chain_is_read_by_id_whatever_a_listing_shows_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("chain-by-id");
        let links = confirmed_chain(&config).await;
        // The listing shows the newest envelope and not the two before it, which the
        // walk reads by ID.
        assert_eq!(walk(&config, None, &[&links[2]]).await, Some(vec![1, 2]));
        // The manifest took the first: the walk stops at it.
        assert_eq!(
            walk(&config, Some(&links[0]), &[&links[2]]).await,
            Some(vec![2])
        );
        // Everything taken: nothing to do, and nothing read.
        assert_eq!(walk(&config, Some(&links[2]), &[]).await, Some(vec![]));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A chain that does not reach what the manifest applied blocks its source:
    /// nothing is skipped.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_chain_that_does_not_reach_the_applied_envelope_blocks_its_source_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("chain-blocked");
        let links = confirmed_chain(&config).await;
        let mut elsewhere = links[0].clone();
        elsewhere.envelope_id.push('0');
        assert_eq!(walk(&config, Some(&elsewhere), &[&links[2]]).await, None);
        // A link that was deleted blocks it too.
        let (store, ns) = namespace_store(&config).unwrap();
        store
            .delete(
                &ns.join("envelopes")
                    .join(format!("{}.json", links[1].envelope_id)),
            )
            .await
            .unwrap();
        assert_eq!(walk(&config, None, &[&links[2]]).await, None);
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A cursor that holds no envelope is whole only when the manifest applied
    /// none: otherwise the chain it held is lost, and the source is blocked.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cursor_without_a_confirmed_envelope_blocks_a_source_with_a_chain_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("chain-lost");
        let links = confirmed_chain(&config).await;
        let (store, ns) = namespace_store(&config).unwrap();
        let source = "source".to_owned();
        let mut found = Vec::new();
        for applied in [None, Some(&links[0])] {
            found.push(
                super::walk(
                    &config,
                    store.as_ref(),
                    &ns,
                    (&source, SyncKind::Permissions),
                    None,
                    applied.map(end).as_ref(),
                    &BTreeMap::<String, PreparedEnvelope>::new(),
                )
                .await
                .unwrap()
                .0
                .is_some(),
            );
        }
        assert_eq!(found, [true, false], "nothing applied: nothing lost");
        std::fs::remove_dir_all(root).unwrap();
    }

    /// Only a complete read of what waits sets what a namespace adds to the pending gauge. The
    /// authorization drain of maintenance reads no content: it keeps the count of the content
    /// that waits. A complete read that finds none clears it, and another namespace's stays.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_authorization_drain_keeps_the_pending_count_of_waiting_content_on_local_storage() {
        let (config, root) = crate::lease::tests::local_config("pending-drain");
        let (other, other_root) = crate::lease::tests::local_config("pending-drain-other");
        let observed = |config: &Config| crate::telemetry::pending_of(&config.namespace.name);
        let mut links = Vec::new();
        for config in [&other, &config] {
            // A namespace with a policy and no content yet.
            let (store, ns) = namespace_store(config).unwrap();
            let policy = PolicyArtifact {
                fixed_grants: Default::default(),
                row_acl_sequence: None,
                retired_sources: Default::default(),
                read_only: false,
                schema_version: <PolicyArtifact as fyrr_core::Contract>::VERSION,
                namespace: config.namespace.name.clone(),
                generation: 1,
                settings: namespace_settings(config),
            };
            let mut head = crate::lease::tests::put_head(config).await;
            head.policy = crate::prepare::put_generation(store.as_ref(), &ns, "policy", 1, &policy)
                .await
                .unwrap();
            let path = ns.join("head.json");
            store
                .put(&path, write_contract(&head).into())
                .await
                .unwrap();
            // The chain of `config`, the last one here, is the one taken away below.
            links = confirmed_chain_of(config, SyncKind::Content).await;
            assert_eq!(pending(config, &head).await.unwrap().len(), 3);
            assert_eq!(observed(config), Some(3));
        }
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let groups = drain_authorization(&config, &lease, &mut Read::default()).await;
        assert_eq!(groups, Ok(0));
        assert_eq!(
            observed(&config),
            Some(3),
            "a partial read replaced the count"
        );
        // The content no longer waits: a complete read clears the count.
        let (store, ns) = namespace_store(&config).unwrap();
        for link in &links {
            let path = ns.clone().join("envelopes");
            let path = path.join(format!("{}.json", link.envelope_id));
            store.delete(&path).await.unwrap();
        }
        assert!(
            pending(&config, &lease.head().await.unwrap())
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(observed(&config), None);
        assert_eq!(observed(&other), Some(3));
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).unwrap();
        std::fs::remove_dir_all(other_root).unwrap();
    }
}

#[cfg(test)]
mod staged_tests {
    use super::*;

    /// A prepared fragment that is not a Lance fragment is not committed.
    #[tokio::test]
    async fn a_fragment_that_is_not_one_is_not_committed() {
        let (config, root) = crate::lease::tests::created("staged-fragment").await;
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let head = lease.head().await.unwrap();
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "n",
            arrow_schema::DataType::Int32,
            false,
        )]));
        let rows = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::Int32Array::from(vec![1]))],
        )
        .unwrap();
        let table = root.with_extension("rows");
        let mut dataset = Dataset::write(
            arrow_array::RecordBatchIterator::new([Ok(rows)], schema),
            table.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        let mut lineage = crate::maintenance::lineage(&lease, &head);
        let fragments = vec![serde_json::json!({"not": "a fragment"})];
        let staged = apply_staged(
            &config,
            &mut dataset,
            &lease,
            &mut lineage,
            Vec::new(),
            fragments,
        )
        .await;
        assert_eq!(staged.err(), Some(WriterError::PreparedFragmentInvalid));
        lease.release().await.unwrap();
        std::fs::remove_dir_all(table).unwrap();
        std::fs::remove_dir_all(root).unwrap();
    }
}
