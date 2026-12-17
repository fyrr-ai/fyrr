//! What the served head took of each chain: its watermarks.

use super::{Read, Waiting, pending_of, previous_manifest};
use crate::prepare::chunk_identity;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{LastEnvelope, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::publication::*;
use fyrr_storage::{namespace_location, namespace_store};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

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
            open_rejections: open_rejections::<PreparedEnvelope>(&head.rejected_envelope_ids, &[]),
        }
    }

    pub(crate) fn watermark(&self, source: &str, kind: SyncKind) -> Option<&LastEnvelope> {
        self.chains.get(source)?.get(&kind)
    }

    /// Whether `id` is at or below the watermark of its chain, or of an older
    /// generation than an open rejection of it, which no link above has.
    pub fn contains(&self, id: &str) -> bool {
        chain_position(id).is_some_and(|at| self.applied(at) || self.superseded(at))
    }

    pub(super) fn applied(&self, at: ChainPosition<'_>) -> bool {
        self.watermark(at.source_id, at.kind)
            .is_some_and(|end| at.sequence <= end.sequence)
    }

    pub(super) fn superseded(&self, at: ChainPosition<'_>) -> bool {
        self.open_rejections
            .iter()
            .filter_map(|id| chain_position(id))
            .any(|open| {
                (open.source_id, open.kind) == (at.source_id, at.kind)
                    && open.rejection_generation > at.rejection_generation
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
pub(crate) fn advance<'a>(chains: &mut Chains, ids: impl IntoIterator<Item = &'a String>) {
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
pub(crate) fn open_rejections<'a, W: Waiting>(
    ids: impl IntoIterator<Item = &'a String>,
    reads: &[&W],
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
pub(super) fn replaced<W: Waiting>(rejected: &ChainPosition, reads: &[&W]) -> bool {
    reads.iter().any(|e| {
        (e.source_id(), e.kind()) == (rejected.source_id, rejected.kind)
            && e.rejection_generation() > rejected.rejection_generation
            && e.complete_read()
    })
}

/// What this process read last of each namespace, by storage and incarnation, least
/// recently used first: a manifest is immutable, so an idle tick reads it once. A
/// process that serves many namespaces keeps the newest `TAKEN_MAX` of them.
pub(super) struct Held {
    pub(super) namespace: (String, String),
    pub(super) manifest: String,
    /// The manifest itself, unless it holds more than `TAKEN_BYTES_KEPT`.
    pub(super) served: Option<Arc<ContentManifest>>,
    pub(super) taken: Arc<Taken>,
    /// [`held_bytes`] of `served` and `taken`.
    pub(super) bytes: usize,
}
pub(super) static TAKEN: std::sync::Mutex<Vec<Held>> = std::sync::Mutex::new(Vec::new());
pub(super) const TAKEN_MAX: usize = 16;
/// Bytes the manifests and what they took hold in all: a file of a manifest
/// is about 100 bytes held.
pub(super) const TAKEN_BYTES_MAX: usize = 20 * 1024 * 1024;
/// A manifest that holds more is read again for its receipt.
pub(super) const TAKEN_BYTES_KEPT: usize = TAKEN_BYTES_MAX / 4;

/// What `strings` hold in memory.
pub(super) fn strings_bytes(strings: &[String]) -> usize {
    strings
        .iter()
        .map(|text| std::mem::size_of::<String>() + text.len())
        .sum()
}

/// What `chains` hold in memory.
pub(super) fn chains_bytes(chains: &Chains) -> usize {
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
pub(super) fn held_bytes(manifest: Option<&ContentManifest>, taken: &Taken) -> usize {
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
pub(super) fn hold_taken(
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
pub(super) async fn served(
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
    let manifest = fyrr_storage::read_manifest(store.as_ref(), &root, &pointer.manifest).await?;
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
    let pending =
        pending_of::<Arc<PreparedEnvelope>>(config, head, None, &mut Read::default(), true).await?;
    Ok(pending
        .iter()
        .any(|envelope| envelope.kind.is_authorization()))
}

/// The files the manifest `head` serves lists, as a sidecar scan needs them:
/// through the cache of [`served`], so that of the scan and its caller only the
/// first reads the manifest. Of any chunk profile.
pub(crate) async fn served_files(
    config: &Config,
    head: &ServingHead,
) -> Result<Option<Arc<ContentManifest>>> {
    let Some(pointer) = &head.content else {
        return Ok(None);
    };
    if let Some(manifest) = served(config, head, pointer).await?.0 {
        return Ok(Some(manifest));
    }
    let (store, root) = namespace_store(config)?;
    let manifest = fyrr_storage::read_manifest(store.as_ref(), &root, &pointer.manifest).await?;
    Ok(Some(Arc::new(manifest)))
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

/// The sources whose content a commit holds back, unjudged, until a read
/// replaces the authorization read that was rejected. None replaces one of a
/// retired source: its content is not held back, but refused as the rest is.
pub(super) fn blocked_sources(rejections: &[String], policy: &PolicyArtifact) -> BTreeSet<String> {
    let positions = rejections.iter().filter_map(|id| chain_position(id));
    positions
        .filter(|at| at.kind.is_authorization())
        .filter(|at| !policy.retired_sources.contains_key(at.source_id))
        .map(|at| at.source_id.to_owned())
        .collect()
}
