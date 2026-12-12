//! What the served head took of each chain: its watermarks.

use super::{Read, pending_of, previous_manifest};
use crate::prepare::chunk_identity;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{LastEnvelope, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::publication::*;
use fyrr_reader::storage::{namespace_location, namespace_store};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, LazyLock};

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
pub(super) fn replaced(rejected: &ChainPosition, reads: &[&PreparedEnvelope]) -> bool {
    reads.iter().any(|e| {
        (e.source_id.as_str(), e.kind) == (rejected.source_id, rejected.kind)
            && e.rejection_generation > rejected.rejection_generation
            && crate::apply::complete_read(e)
    })
}

/// What this process read last of each namespace, by storage and incarnation, least
/// recently used first: a manifest is immutable, so an idle tick reads it once. A
/// process that serves many namespaces keeps the newest `TAKEN_MAX` of them.
pub(super) struct Held {
    pub(super) namespace: (String, String),
    pub(super) manifest: String,
    /// The manifest's sequence: a read of an older one never replaces it.
    pub(super) sequence: u64,
    /// The manifest itself, unless it holds more than `TAKEN_BYTES_KEPT`.
    pub(super) served: Option<Arc<ContentManifest>>,
    /// The e-tag of the GET that read the manifest: a read of it at the moment of
    /// a commit asks for it only if storage no longer holds these bytes.
    pub(super) e_tag: Option<String>,
    pub(super) taken: Arc<Taken>,
    /// [`held_bytes`] of `served` and `taken`.
    pub(super) bytes: usize,
}
pub(super) static TAKEN: std::sync::Mutex<Vec<Held>> = std::sync::Mutex::new(Vec::new());
pub(super) const TAKEN_MAX: usize = 16;
/// The manifest of a publication, what it took and the e-tag of its GET, or how
/// that one read failed.
type Read1 = std::result::Result<(Arc<ContentManifest>, Arc<Taken>, Option<String>), WriterError>;
/// The reads of manifests under way, by namespace and manifest: callers that miss
/// `TAKEN` together share one read, and its failure. A caller dropped while it
/// reads hands the read to the next one waiting. A caller that comes after a
/// read failed reads again.
type Reading = HashMap<((String, String), String), Arc<tokio::sync::OnceCell<Read1>>>;
static READING: LazyLock<std::sync::Mutex<Reading>> = LazyLock::new(Default::default);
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

/// What `taken` holds in memory, and `manifest` beside it: its files with their
/// digests, envelopes, chains, open rejections and transactions with their ids.
/// shortcut: its settings and indexes
/// are not counted, they are bounded by the attributes of a namespace; count
/// them if a namespace can hold many more.
pub(super) fn held_bytes(manifest: Option<&ContentManifest>, taken: &Taken) -> usize {
    let taken = chains_bytes(&taken.chains) + strings_bytes(&taken.open_rejections);
    taken
        + manifest.map_or(0, |manifest| {
            manifest
                .files
                .iter()
                .map(|file| std::mem::size_of::<FileRef>() + file.path.len() + file.digest.len())
                .sum::<usize>()
                + strings_bytes(&manifest.envelope_ids)
                + chains_bytes(&manifest.chains)
                + strings_bytes(&manifest.open_rejections)
                + manifest
                    .lineage
                    .transactions
                    .iter()
                    .map(|tx| std::mem::size_of::<LineageTransaction>() + tx.transaction_id.len())
                    .sum::<usize>()
        })
}

/// Keeps what `served` read of `namespace`, least recently used out first, within
/// `TAKEN_MAX` and `TAKEN_BYTES_MAX`. The manifest is kept only up to
/// `TAKEN_BYTES_KEPT`. A namespace holding a newer manifest keeps it.
pub(super) fn hold_taken(
    cache: &mut Vec<Held>,
    namespace: (String, String),
    manifest_object: &str,
    manifest: &Arc<ContentManifest>,
    taken: &Arc<Taken>,
    e_tag: Option<String>,
) {
    if cache
        .iter()
        .any(|held| held.namespace == namespace && held.sequence > manifest.sequence)
    {
        return;
    }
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
        sequence: manifest.sequence,
        served,
        e_tag,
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
    served_with(namespace, &pointer.manifest, || async {
        let (store, root) = namespace_store(config)?;
        let path = Path::from(format!("{root}/{}", pointer.manifest));
        let read = fyrr_reader::storage::Held::<ContentManifest>::read(store.as_ref(), &path);
        Ok(read.await?)
    })
    .await
}

/// The manifest `pointer` names, as [`served`] holds it with the e-tag of the GET
/// that read it, if it does.
pub(crate) fn held_manifest(
    config: &Config,
    head: &ServingHead,
    pointer: &ContentPointer,
) -> Result<Option<(Arc<ContentManifest>, String)>> {
    let namespace = (namespace_location(config)?, head.incarnation.clone());
    let cache = lock(&TAKEN)?;
    Ok(cache
        .iter()
        .find(|held| held.namespace == namespace && held.manifest == pointer.manifest)
        .and_then(|held| held.served.clone().zip(held.e_tag.clone())))
}

fn lock<T>(mutex: &'static std::sync::Mutex<T>) -> Result<std::sync::MutexGuard<'static, T>> {
    mutex.lock().map_err(|_| WriterError::RuntimeUnavailable)
}

/// [`served`], with `read` the one read of the manifest that misses `TAKEN`.
async fn served_with<F, Fut>(
    namespace: (String, String),
    manifest_object: &str,
    read: F,
) -> Result<(Option<Arc<ContentManifest>>, Arc<Taken>)>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<fyrr_reader::storage::Held<ContentManifest>>>,
{
    {
        let mut cache = lock(&TAKEN)?;
        if let Some(at) = cache.iter().position(|held| held.namespace == namespace) {
            let held = cache.remove(at);
            let found = (held.served.clone(), held.taken.clone());
            let current = held.manifest == manifest_object;
            cache.push(held);
            if current {
                return Ok(found);
            }
        }
    }
    let key = (namespace, manifest_object.to_owned());
    let reading = {
        let mut readings = lock(&*READING)?;
        let reading = readings.entry(key.clone()).or_default();
        if reading.get().is_some_and(|read| read.is_err()) {
            *reading = Arc::default();
        }
        reading.clone()
    };
    let found = reading
        .get_or_init(|| async move {
            let read = read().await?;
            let taken = Arc::new(Taken::of(&read.value));
            Ok((Arc::new(read.value), taken, read.e_tag))
        })
        .await
        .clone();
    // Held before the read is forgotten: a caller that comes in between finds it.
    if let Ok((manifest, taken, e_tag)) = &found {
        let namespace = key.0.clone();
        let held = &mut *lock(&TAKEN)?;
        hold_taken(held, namespace, &key.1, manifest, taken, e_tag.clone());
    }
    {
        let mut readings = lock(&*READING)?;
        if readings
            .get(&key)
            .is_some_and(|other| Arc::ptr_eq(other, &reading))
        {
            readings.remove(&key);
        }
        // Reads whose callers were all dropped: nobody waits for them.
        readings.retain(|_, other| Arc::strong_count(other) > 1);
    }
    let (manifest, taken, _) = found?;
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
    let manifest =
        fyrr_reader::storage::read_manifest(store.as_ref(), &root, &pointer.manifest).await?;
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
        &mut *lock(&TAKEN)?,
        namespace,
        &pointer.manifest,
        &Arc::new(manifest),
        &taken,
        None,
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    fn manifest() -> fyrr_reader::storage::Held<ContentManifest> {
        let path = crate::repo().join("fixtures/contracts/content-manifest/manifest.json");
        fyrr_reader::storage::Held {
            value: fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap(),
            e_tag: Some("e".to_owned()),
        }
    }

    type Found = (Option<Arc<ContentManifest>>, Arc<Taken>);

    /// When a read ends.
    enum Until {
        Notified(Arc<Notify>),
        Never,
        Now,
    }

    /// A read of `name` that counts itself in `reads`, says it began on `began`,
    /// ends as `until` says and then fails if `fails`.
    fn reading(
        name: &str,
        reads: &Arc<AtomicUsize>,
        began: &Arc<Notify>,
        until: Until,
        fails: bool,
    ) -> tokio::task::JoinHandle<Result<Found>> {
        let namespace = (format!("{name}-{}", std::process::id()), "inc".to_owned());
        let (reads, began) = (reads.clone(), began.clone());
        tokio::spawn(async move {
            served_with(namespace, "publications/p.json", || async move {
                reads.fetch_add(1, Ordering::SeqCst);
                began.notify_one();
                match until {
                    Until::Notified(end) => end.notified().await,
                    Until::Never => std::future::pending().await,
                    Until::Now => {}
                }
                if fails {
                    return Err(WriterError::StorageUnavailable);
                }
                Ok(manifest())
            })
            .await
        })
    }

    /// Callers that miss together share one read; one dropped while it reads hands
    /// the read to a caller that waits; callers waiting for a read that fails share
    /// its failure, and the next caller reads again.
    #[tokio::test]
    async fn misses_of_one_manifest_share_one_read() {
        let (reads, began, end) = <(Arc<AtomicUsize>, Arc<Notify>, Arc<Notify>)>::default();
        let first = reading(
            "shared",
            &reads,
            &began,
            Until::Notified(end.clone()),
            false,
        );
        began.notified().await;
        let second = reading("shared", &reads, &began, Until::Now, false);
        tokio::task::yield_now().await;
        end.notify_waiters();
        let (first, second) = (
            first.await.unwrap().unwrap(),
            second.await.unwrap().unwrap(),
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(&first.0.unwrap(), &second.0.unwrap()));
        assert!(Arc::ptr_eq(&first.1, &second.1));

        let (reads, began, end) = <(Arc<AtomicUsize>, Arc<Notify>, Arc<Notify>)>::default();
        let dropped = reading("dropped", &reads, &began, Until::Never, false);
        began.notified().await;
        let waiting = reading(
            "dropped",
            &reads,
            &began,
            Until::Notified(end.clone()),
            false,
        );
        tokio::task::yield_now().await;
        dropped.abort();
        assert!(dropped.await.unwrap_err().is_cancelled());
        began.notified().await;
        end.notify_one();
        assert!(waiting.await.unwrap().unwrap().0.is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 2);

        let (reads, began, end) = <(Arc<AtomicUsize>, Arc<Notify>, Arc<Notify>)>::default();
        let failing = reading("failed", &reads, &began, Until::Notified(end.clone()), true);
        began.notified().await;
        let waiting = reading("failed", &reads, &began, Until::Now, false);
        tokio::task::yield_now().await;
        end.notify_waiters();
        let failed = Some(WriterError::StorageUnavailable);
        assert_eq!(failing.await.unwrap().err(), failed);
        // It waited for the read that failed and did not read after it.
        assert_eq!(waiting.await.unwrap().err(), failed);
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        let again = reading("failed", &reads, &began, Until::Now, false);
        assert!(again.await.unwrap().unwrap().0.is_some());
        assert_eq!(reads.load(Ordering::SeqCst), 2);
        // No read stays behind for a namespace of this test.
        let ours =
            ["shared", "dropped", "failed"].map(|name| format!("{name}-{}", std::process::id()));
        let readings = lock(&*READING).unwrap();
        assert!(
            !readings
                .keys()
                .any(|((namespace, _), _)| ours.contains(namespace))
        );
    }
}
