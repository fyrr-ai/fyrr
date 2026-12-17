//! The envelope log: what the committer reads of it, and how.

use super::{Waiting, confirmed, taken};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::connector::{LastEnvelope, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::limits::MAX_ENVELOPE_BYTES;
use fyrr_core::publication::*;
use fyrr_storage::namespace_store;
use object_store::ObjectStore;
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub async fn pending(config: &Config, head: &ServingHead) -> Result<Vec<PreparedEnvelope>> {
    let pending =
        pending_of::<Arc<PreparedEnvelope>>(config, head, None, &mut Read::default(), false)
            .await?;
    Ok(pending.into_iter().map(Arc::unwrap_or_clone).collect())
}

/// What one `commit_until_stopped`, or one turn of `writer maintain`, read of the
/// envelope log: each envelope by path, with the e-tag of the GET that read it.
/// While a listing shows its object with that e-tag
/// ([`fyrr_storage::listed_as`]), one that is taken is not read again, nor, by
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
pub(super) struct Entry {
    /// The e-tag of the GET that read it.
    e_tag: Option<String>,
    /// Its listed bytes.
    size: u64,
    kept: Kept,
}

/// What [`Read`] keeps of an envelope.
pub(super) enum Kept {
    Body(Arc<PreparedEnvelope>),
    /// Its body is not held: whether it is taken, and of an authorization kind.
    Passed {
        taken: bool,
        authorization: bool,
    },
}

/// Listed bytes of the bodies one [`Read`] holds; of an envelope past it, only what
/// tells whether a drain needs it.
pub(super) const READ_BYTES_MAX: u64 = 64 * 1024 * 1024;

impl Read {
    /// What was read of the object a listing shows as `object`, if the listing shows it
    /// with the e-tag of that read.
    pub(super) fn get(&self, object: &object_store::ObjectMeta) -> Option<&Kept> {
        (self.envelopes.get(&object.location))
            .filter(|entry| fyrr_storage::listed_as(entry.e_tag.as_deref(), object))
            .map(|entry| &entry.kept)
    }

    /// Whether the envelope listed as `object` need not be read: it was, and it is taken,
    /// or the drain takes only `authorization` envelopes and it is none, or its body is held.
    pub(super) fn has(&self, object: &object_store::ObjectMeta, authorization_only: bool) -> bool {
        match self.get(object) {
            Some(Kept::Body(_)) => true,
            Some(Kept::Passed {
                taken,
                authorization,
            }) => *taken || (authorization_only && !authorization),
            None => false,
        }
    }

    fn forget(&mut self, path: &Path) {
        if let Some(Entry {
            size,
            kept: Kept::Body(_),
            ..
        }) = self.envelopes.remove(path)
        {
            self.bytes -= size;
        }
    }

    /// Keeps what was read of the object listed as `object`: its body, unless the drain
    /// does not need it (`passed`) or it is past the bound, and the e-tag of the read.
    /// Returns whether the cache kept the body.
    pub(super) fn hold(
        &mut self,
        object: &object_store::ObjectMeta,
        read: &fyrr_storage::Held<Arc<PreparedEnvelope>>,
        taken: bool,
        passed: bool,
    ) -> bool {
        let envelope = &read.value;
        self.forget(&object.location);
        let bytes = self.bytes.saturating_add(object.size);
        let held = if passed || bytes > fyrr_storage::envelope_bytes_held(READ_BYTES_MAX) {
            Kept::Passed {
                taken,
                authorization: envelope.kind.is_authorization(),
            }
        } else {
            self.bytes = bytes;
            Kept::Body(Arc::clone(envelope))
        };
        let cached = matches!(held, Kept::Body(_));
        let entry = Entry {
            e_tag: read.e_tag.clone(),
            size: object.size,
            kept: held,
        };
        (self.envelopes).insert(object.location.clone(), entry);
        cached
    }
}

/// [`pending`], with the policy of `head` when the caller has read it, reading only
/// what `read` does not tell of the listing; with `authorization`, only the
/// authorization envelopes, a partial read that leaves the pending gauge as it is.
/// The drain shares cached bodies and packs uncached candidates in memory.
/// The idle check keeps only its projection beyond what `read` holds.
pub(super) async fn pending_of<L: Waiting>(
    config: &Config,
    head: &ServingHead,
    policy: Option<&PolicyArtifact>,
    read: &mut Read,
    authorization: bool,
) -> Result<Vec<L>> {
    let (store, root) = namespace_store(config)?;
    let known = taken(config, head).await?;
    let listed: Vec<_> = store
        .list(Some(&root.join("envelopes")))
        .try_collect()
        .await?;
    let listed: BTreeMap<_, _> = listed
        .into_iter()
        .filter(|object| {
            let Some(at) = envelope_id_of(&object.location).and_then(chain_position) else {
                return true;
            };
            // Only a watermark is permanent during the drain. An open rejection
            // can be replaced, so keep bodies hidden by that rejection.
            if known.applied(at) {
                read.forget(&object.location);
                return false;
            }
            !known.superseded(at)
        })
        .map(|object| (object.location.clone(), object))
        .collect();
    let unread: Vec<_> = (listed.values())
        .filter(|object| !read.has(object, authorization))
        .cloned()
        .collect();
    let mut foreign = false;
    let (fresh, unreadable) = read_envelopes_held(config, &unread, |path, held, raw| {
        let envelope = &held.value;
        // Nothing is held from the first one of another namespace on.
        foreign |= envelope.namespace != config.namespace.name;
        if foreign {
            return (path.clone(), None);
        }
        // One stored under another name is taken by the ID it holds.
        let taken = known.contains(&envelope.envelope_id);
        let passed = taken || (authorization && !envelope.kind.is_authorization());
        let held = fyrr_storage::Held {
            value: Arc::new(held.value),
            e_tag: held.e_tag,
        };
        let cached = read.hold(&listed[path], &held, taken, passed);
        let link = (!passed).then(|| {
            if cached {
                L::read(config, held.value)
            } else {
                L::uncached(config, held.value, raw)
            }
        });
        (path.clone(), link)
    })
    .await?;
    if foreign {
        return Err(WriterError::EnvelopeNamespaceInvalid);
    }
    let mut fresh: BTreeMap<_, _> = fresh.into_iter().collect();
    let mut result = Vec::new();
    for (path, object) in &listed {
        if let Some(envelope) = fresh.remove(path) {
            result.extend(envelope);
            continue;
        }
        // Passed over, or it does not parse.
        let Some(Kept::Body(envelope)) = read.get(object) else {
            continue;
        };
        if envelope.namespace != config.namespace.name {
            return Err(WriterError::EnvelopeNamespaceInvalid);
        }
        if known.contains(&envelope.envelope_id)
            || (authorization && !envelope.kind.is_authorization())
        {
            continue;
        }
        result.push(L::read(config, Arc::clone(envelope)));
    }
    let mut result = confirmed(config, head, policy, result, &unreadable, &known).await?;
    result.sort_by(|a: &L, b| (a.source_id(), a.sequence()).cmp(&(b.source_id(), b.sequence())));
    if !authorization {
        crate::telemetry::pending_envelopes(&config.namespace.name, result.len());
    }
    Ok(result)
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
    let Some(head) = fyrr_storage::optional_head(config).await? else {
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
    read_envelopes_held(config, listed, |path, held, _| keep(path, held.value)).await
}

/// [`read_envelopes_with`], each envelope with the e-tag of the GET that read it.
pub(super) async fn read_envelopes_held<T>(
    config: &Config,
    listed: &[object_store::ObjectMeta],
    mut keep: impl FnMut(&Path, fyrr_storage::Held<PreparedEnvelope>, &[u8]) -> T,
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
                .map(|object| fyrr_storage::read_held_bytes(store, &object.location)),
        )
        .await;
        for (object, envelope) in run.iter().zip(read) {
            let path = &object.location;
            let raw = envelope?;
            let bytes = raw.value.as_ref();
            match fyrr_storage::parse_stored(bytes, fyrr_storage::StorageError::PublicationInvalid)
            {
                Ok(value) => envelopes.push(keep(
                    path,
                    fyrr_storage::Held {
                        value,
                        e_tag: raw.e_tag,
                    },
                    bytes,
                )),
                Err(fyrr_storage::StorageError::PublicationInvalid) => {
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
pub(crate) fn read_run(listed: &[object_store::ObjectMeta]) -> usize {
    run_of(listed.iter().map(|object| object.size))
}

/// [`read_run`] of objects of `sizes`.
pub(crate) fn run_of(sizes: impl IntoIterator<Item = u64>) -> usize {
    let mut bytes = 0u64;
    let fits = sizes
        .into_iter()
        .take(crate::io::CONCURRENCY)
        .take_while(|size| {
            bytes = bytes.saturating_add(*size);
            bytes <= MAX_ENVELOPE_BYTES
        });
    fits.count().max(1)
}
