//! Bounded read-through cache of immutable Lance files. Mutable artifacts bypass it.

use crate::embedding::digest;
use crate::error::{ReaderError, ReaderError::*};
use futures::{StreamExt, stream::BoxStream};
use fyrr_core::limits::{Json, digest_json};
use lance_io::object_store::WrappingObjectStore;
use object_store::Result;
use object_store::list::PaginatedListStore;
use object_store::{ObjectStore, ObjectStoreExt, path::Path, *};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Display, Formatter};
use std::io::{Read, Seek, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::{
    Arc, RwLock,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

/// One handle on a mirror: the Lance wrapper factory, a per-publication
/// mirror, or a store wrapped for one Lance object store. Every handle on a
/// mirror shares its [`Shared`] state; a handle holds only what tells it apart.
#[derive(Debug, Clone)]
pub(crate) struct MirrorStore {
    shared: Arc<Shared>,
    counters: Arc<std::sync::RwLock<Arc<IoCounters>>>,
    target: Option<Arc<dyn ObjectStore>>,
    prefix: String,
    /// The content publication that version manifest entries are bound to.
    publication: Option<String>,
    /// The version manifests of that publication, relative to the dataset root.
    version_manifests: Option<Arc<std::collections::BTreeSet<String>>>,
    files: Option<Arc<ManifestFiles>>,
}

#[derive(Debug)]
struct ManifestFiles {
    by_path: HashMap<String, Arc<Blob>>,
    // Leases and sparse files address the same entries by native blob name.
    by_name: BTreeMap<String, Arc<Blob>>,
    /// Stable process-local identity of this publication's pin scope.
    owner_id: u64,
    /// Active cross-process `MirrorLease` pins held on this exact manifest.
    /// Descriptors are cached only while at least one pin is active on this
    /// manifest and are evicted before its final pin closes the kernel flock.
    active_pins: AtomicUsize,
    /// Shared per-directory epoch used to evict this scope on release or drop.
    cache_epoch: Arc<AtomicU64>,
}

impl ManifestFiles {
    fn release_pin(&self) {
        if self.active_pins.fetch_sub(1, Ordering::SeqCst) == 1 {
            OpenBlobs::shared().evict_owner(self.owner_id, &self.cache_epoch);
        }
    }
}

impl Drop for ManifestFiles {
    fn drop(&mut self) {
        OpenBlobs::shared().evict_owner(self.owner_id, &self.cache_epoch);
    }
}

#[derive(Debug, Clone)]
struct Blob {
    path: PathBuf,
    // Only whole reads share identical small index files.
    alias: Option<Arc<PathBuf>>,
    expected: Option<Expected>,
}

impl Blob {
    fn whole(&self) -> &PathBuf {
        self.alias.as_deref().unwrap_or(&self.path)
    }
    fn name(&self) -> &str {
        self.path
            .file_name()
            .and_then(|name| name.to_str())
            .expect("generated ASCII blob name")
    }
}

/// What a pinned file must be: the size and the digest its manifest states.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Expected {
    size: u64,
    digest: String,
}

/// What the pins of this process state for each blob name of a directory.
type Claims = std::sync::Mutex<BTreeMap<String, Expected>>;

/// The claims of `directory`, a canonical path, shared by every mirror of
/// this process kept there.
fn directory_claims(directory: &std::path::Path) -> Arc<Claims> {
    static BY_DIRECTORY: std::sync::Mutex<BTreeMap<PathBuf, std::sync::Weak<Claims>>> =
        std::sync::Mutex::new(BTreeMap::new());
    let key = directory.to_path_buf();
    let mut known = crate::sync::lock(&BY_DIRECTORY);
    known.retain(|_, claims| claims.strong_count() > 0);
    if let Some(claims) = known.get(&key).and_then(std::sync::Weak::upgrade) {
        return claims;
    }
    let claims = Arc::default();
    known.insert(key, Arc::downgrade(&claims));
    claims
}

/// The blob names whose refused pin this process has logged.
static PIN_CONFLICTS_LOGGED: std::sync::Mutex<std::collections::BTreeSet<String>> =
    std::sync::Mutex::new(std::collections::BTreeSet::new());
/// The disk refused the latest pin, and the log says so.
static PIN_REFUSED: AtomicBool = AtomicBool::new(false);

/// What the mirror leaves free on its disk, for what no room check counts:
/// leases, checksums and the page runs of several reads at once. A sixteenth
/// of a smaller disk, but at least `MIN_DISK_RESERVE`, so that the checksums
/// of the downloads in flight leave room for a lease.
const DISK_RESERVE: u64 = 16 << 20;
const MIN_DISK_RESERVE: u64 = 1 << 20;

/// The free bytes the next questions to the disk find, for tests: each takes
/// the first, the last one stays, and with none the disk itself is asked.
#[cfg(test)]
#[derive(Debug, Default)]
struct TestDisk(std::sync::Mutex<std::collections::VecDeque<u64>>);
#[cfg(test)]
impl TestDisk {
    fn set(&self, free: impl IntoIterator<Item = u64>) {
        *crate::sync::lock(&self.0) = free.into_iter().collect();
    }
    fn free(&self) -> Option<u64> {
        let mut free = crate::sync::lock(&self.0);
        if free.len() > 1 {
            return free.pop_front();
        }
        free.front().copied()
    }
}

/// Test-only hooks and counters shared by every handle on one mirror.
#[cfg(test)]
#[derive(Debug, Default)]
struct MirrorTestHooks {
    verified_read: Arc<crate::serve::TestGate>,
    sweep_runs: Arc<AtomicU64>,
    room_probes: Arc<RoomProbes>,
    disk: TestDisk,
    /// Makes storing a fetched run of pages and writing a lease fail, for tests.
    write_fails: Arc<AtomicBool>,
    /// Holds the next write of a download until released, for tests.
    write_hold: Arc<WriteHold>,
    writeback: Arc<WriteHold>,
    /// Holds the next reservation once its file has its blocks, for tests.
    reserve_hold: Arc<WriteHold>,
    /// Holds the next sweep or eviction walk of the directory, for tests.
    walk_hold: Arc<WriteHold>,
    /// Makes reading a checksum proof fail, for tests.
    checksum_read_fails: Arc<AtomicBool>,
    /// Interrupts the next read of a file being verified once, after its first bytes, for tests.
    data_read_interrupted: Arc<AtomicBool>,
    /// The digests of files that verification computed, for tests.
    digests: Arc<AtomicU64>,
    /// Times the host lock was found held and polled again, for tests.
    host_polls: Arc<AtomicU64>,
    /// Times a per-blob download flock was found held and polled again, for tests.
    download_polls: Arc<AtomicU64>,
    /// Number of `pread` calls on `.sparse` files in `read_span`, for tests.
    sparse_reads: Arc<AtomicU64>,
    /// Number of `open(2)` calls in `open_verified_blob`, for tests.
    blob_opens: Arc<AtomicU64>,
}

/// The state every handle on one mirror shares.
#[derive(Debug)]
struct Shared {
    #[cfg(test)]
    test: MirrorTestHooks,
    directory: PathBuf,
    max_bytes: u64,
    /// [`DISK_RESERVE`], or less on a small disk.
    disk_reserve: u64,
    /// A data file up to this size is downloaded whole on its first read.
    whole_bytes: u64,
    oversized: RwLock<std::collections::BTreeSet<PathBuf>>,
    /// The in-process lock of the directory, shared by every mirror kept
    /// there and taken before the host lock: tasks of one process queue here,
    /// and only processes poll the `flock`.
    lock: Arc<tokio::sync::Mutex<()>>,
    totals: IoCounters,
    reported: Arc<ReportedBytes>,
    verified: RwLock<HashMap<PathBuf, (CachedFile, Arc<str>)>>,
    /// The counted files of the directory, shared by every mirror kept there.
    usage: Arc<std::sync::Mutex<watch::Usage>>,
    /// The native cache prefix and root of the dataset, bound once.
    dataset_cache_key: std::sync::OnceLock<(String, String)>,
    /// What the pins of every mirror of this process in the directory state
    /// for each blob name. A claim lives until a sweep finds no lease of its
    /// name, of this or another process. Reads check a handle's own `files`;
    /// this only finds two pins that disagree.
    claims: Arc<Claims>,
    /// Pages of `data/` and `_indices/` files verified in this process, by blob path.
    verified_pages: std::sync::Mutex<BTreeMap<PathBuf, range::VerifiedPages>>,
    /// In-flight remote page fetches, by blob path, so concurrent cold misses coalesce.
    page_fetches: std::sync::Mutex<BTreeMap<PathBuf, Vec<range::InFlightRun>>>,
    next_page_fetch_id: AtomicU64,
    /// Requests that hold a pin of this mirror now. Warming downloads nothing
    /// while one runs, so that its copies do not take the bandwidth and the
    /// disk the request reads from.
    requests: AtomicUsize,
    /// Per-directory invalidation epoch shared by every `Shared` pointing at
    /// `directory` so evictions in unrelated namespaces never abort caching here.
    cache_epoch: Arc<AtomicU64>,
}

impl Shared {
    fn next_owner_id() -> u64 {
        static NEXT_OWNER_ID: AtomicU64 = AtomicU64::new(1);
        NEXT_OWNER_ID.fetch_add(1, Ordering::Relaxed)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct BlobKey {
    owner: u64,
    path: PathBuf,
}

trait BlobKeyRef {
    fn parts(&self) -> (u64, &std::path::Path);
}

impl BlobKeyRef for BlobKey {
    fn parts(&self) -> (u64, &std::path::Path) {
        (self.owner, &self.path)
    }
}

impl BlobKeyRef for (u64, &std::path::Path) {
    fn parts(&self) -> (u64, &std::path::Path) {
        *self
    }
}

impl<'a> std::borrow::Borrow<dyn BlobKeyRef + 'a> for BlobKey {
    fn borrow(&self) -> &(dyn BlobKeyRef + 'a) {
        self
    }
}

impl PartialEq for dyn BlobKeyRef + '_ {
    fn eq(&self, other: &Self) -> bool {
        self.parts() == other.parts()
    }
}

impl Eq for dyn BlobKeyRef + '_ {}

impl std::hash::Hash for dyn BlobKeyRef + '_ {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.parts().hash(state);
    }
}

/// One cached read-only descriptor for a pinned, verified `.blob` file.
struct OpenBlob {
    file: Arc<std::fs::File>,
    fingerprint: CachedFile,
    digest: Arc<str>,
    accessed: AtomicBool,
}

/// Process-wide bounded cache of open verified `.blob` descriptors so warm
/// `pread` range reads avoid per-read `open`/`close` syscalls without letting
/// multiple open namespaces exhaust `RLIMIT_NOFILE` or retain deleted blobs.
struct OpenBlobs {
    entries: RwLock<crate::lru::Lru<BlobKey, Arc<OpenBlob>>>,
    dir_epochs: std::sync::Mutex<HashMap<PathBuf, std::sync::Weak<AtomicU64>>>,
    capacity: usize,
}

impl OpenBlobs {
    const MAX_ENTRIES: usize = 256;
    /// Reserve descriptors for sockets, locks, logs, and transient opens.
    const FD_HEADROOM: u64 = 256;

    fn capacity_for_nofile(soft_limit: Option<u64>) -> usize {
        let Some(soft) = soft_limit else {
            return Self::MAX_ENTRIES;
        };
        let usable = soft.saturating_sub(Self::FD_HEADROOM) / 4;
        usize::try_from(usable.min(Self::MAX_ENTRIES as u64)).unwrap_or(Self::MAX_ENTRIES)
    }

    fn default_capacity() -> usize {
        Self::capacity_for_nofile(
            rustix::process::getrlimit(rustix::process::Resource::Nofile).current,
        )
    }

    fn shared() -> &'static Self {
        static SHARED: std::sync::OnceLock<OpenBlobs> = std::sync::OnceLock::new();
        SHARED.get_or_init(|| Self {
            entries: RwLock::default(),
            dir_epochs: std::sync::Mutex::default(),
            capacity: Self::default_capacity(),
        })
    }

    fn epoch_for(&self, directory: &std::path::Path) -> Arc<AtomicU64> {
        let mut epochs = crate::sync::lock(&self.dir_epochs);
        epochs.retain(|_, weak| weak.strong_count() > 0);
        if let Some(existing) = epochs.get(directory).and_then(std::sync::Weak::upgrade) {
            return existing;
        }
        let created = Arc::new(AtomicU64::new(0));
        epochs.insert(directory.to_path_buf(), Arc::downgrade(&created));
        created
    }

    fn bump_dir_epoch(&self, directory: &std::path::Path) {
        let epochs = crate::sync::lock(&self.dir_epochs);
        if let Some(epoch) = epochs.get(directory).and_then(std::sync::Weak::upgrade) {
            epoch.fetch_add(1, Ordering::AcqRel);
        }
    }

    fn get(&self, owner: u64, path: &std::path::Path) -> Option<Arc<OpenBlob>> {
        if self.capacity == 0 {
            return None;
        }
        let entries = self.entries.read().expect("open blobs lock");
        let lookup: &(dyn BlobKeyRef + '_) = &(owner, path);
        let entry = entries.peek(lookup)?.clone();
        if !entry.accessed.load(Ordering::Relaxed) {
            entry.accessed.store(true, Ordering::Relaxed);
        }
        Some(entry)
    }

    fn insert_if_current(
        &self,
        owner: u64,
        path: PathBuf,
        entry: Arc<OpenBlob>,
        dir_epoch: &AtomicU64,
        expected_epoch: u64,
        active_pins: &AtomicUsize,
    ) {
        if self.capacity == 0 {
            return;
        }
        let evicted = {
            let mut entries = self.entries.write().expect("open blobs lock");
            if dir_epoch.load(Ordering::Acquire) != expected_epoch
                || active_pins.load(Ordering::Acquire) == 0
            {
                return;
            }
            // Recheck both the path and open inode under the write lock so a
            // concurrent unlink or replacement cannot leave a stale FD cached.
            let still_live = std::fs::symlink_metadata(&path).is_ok_and(|path_meta| {
                MirrorStore::owned_private_file(&path_meta)
                    && CachedFile::of(&path_meta) == entry.fingerprint
            }) && entry
                .file
                .metadata()
                .is_ok_and(|fd_meta| MirrorStore::owned_private_file(&fd_meta));
            if !still_live {
                return;
            }
            Self::insert_locked(&mut entries, BlobKey { owner, path }, entry, self.capacity)
        };
        drop(evicted);
    }

    fn insert_locked(
        entries: &mut crate::lru::Lru<BlobKey, Arc<OpenBlob>>,
        key: BlobKey,
        entry: Arc<OpenBlob>,
        cap: usize,
    ) -> Vec<Arc<OpenBlob>> {
        let mut evicted = Vec::new();
        if cap == 0 {
            return evicted;
        }
        if let Some(prev) = entries.remove(&key) {
            evicted.push(prev);
        }
        let limit = entries.len();
        let mut scans = 0;
        while entries.len() >= cap {
            let Some((oldest_key, oldest_val)) =
                entries.iter().next().map(|(k, v)| (k.clone(), v.clone()))
            else {
                break;
            };
            entries.pop_oldest();
            if scans < limit && oldest_val.accessed.swap(false, Ordering::Relaxed) {
                entries.insert_new(oldest_key, oldest_val);
                scans += 1;
            } else {
                evicted.push(oldest_val);
            }
        }
        entries.insert_new(key, entry);
        evicted
    }

    #[cfg(test)]
    fn insert_with_cap(&self, owner: u64, path: PathBuf, entry: Arc<OpenBlob>, cap: usize) {
        let evicted = {
            let mut entries = self.entries.write().expect("open blobs lock");
            Self::insert_locked(&mut entries, BlobKey { owner, path }, entry, cap)
        };
        drop(evicted);
    }

    fn evict(&self, path: &std::path::Path) {
        let removed: Vec<_> = {
            let mut entries = self.entries.write().expect("open blobs lock");
            if let Some(dir) = path.parent() {
                self.bump_dir_epoch(dir);
            }
            entries
                .extract_if(|key, _| key.path.as_path() == path)
                .collect()
        };
        drop(removed);
    }

    fn evict_if_same(&self, owner: u64, path: &std::path::Path, stale: &Arc<OpenBlob>) {
        let removed = {
            let mut entries = self.entries.write().expect("open blobs lock");
            let lookup: &(dyn BlobKeyRef + '_) = &(owner, path);
            if entries
                .peek(lookup)
                .is_some_and(|current| Arc::ptr_eq(current, stale))
            {
                if let Some(dir) = path.parent() {
                    self.bump_dir_epoch(dir);
                }
                entries.remove(lookup)
            } else {
                None
            }
        };
        drop(removed);
    }

    fn evict_owner(&self, owner: u64, dir_epoch: &AtomicU64) {
        let removed: Vec<_> = {
            let mut entries = self.entries.write().expect("open blobs lock");
            dir_epoch.fetch_add(1, Ordering::AcqRel);
            entries.extract_if(|key, _| key.owner == owner).collect()
        };
        drop(removed);
    }

    /// Drop any cached descriptor in `directory` whose path or inode is no
    /// longer a live private blob matching its cached fingerprint.
    /// Filesystem stats and descriptor closes run outside the global write lock.
    fn prune(&self, directory: &std::path::Path) {
        let snapshot: Vec<(BlobKey, Arc<OpenBlob>)> = {
            let entries = self.entries.read().expect("open blobs lock");
            entries
                .iter()
                .filter(|(key, _)| key.path.starts_with(directory))
                .map(|(key, entry)| (key.clone(), entry.clone()))
                .collect()
        };
        if snapshot.is_empty() {
            return;
        }
        let stale: Vec<_> = snapshot
            .into_iter()
            .filter(|(key, entry)| {
                let live = std::fs::symlink_metadata(&key.path).is_ok_and(|path_meta| {
                    MirrorStore::owned_private_file(&path_meta)
                        && CachedFile::of(&path_meta) == entry.fingerprint
                }) && entry
                    .file
                    .metadata()
                    .is_ok_and(|fd_meta| MirrorStore::owned_private_file(&fd_meta));
                !live
            })
            .collect();
        if stale.is_empty() {
            return;
        }
        let mut removed = Vec::with_capacity(stale.len());
        {
            let mut entries = self.entries.write().expect("open blobs lock");
            for (key, candidate) in &stale {
                let lookup: &(dyn BlobKeyRef + '_) = &(key.owner, key.path.as_path());
                if entries
                    .peek(lookup)
                    .is_some_and(|current| Arc::ptr_eq(current, candidate))
                    && let Some(entry) = entries.remove(lookup)
                {
                    removed.push(entry);
                }
            }
            if !removed.is_empty() {
                self.bump_dir_epoch(directory);
            }
        }
        drop(removed);
        drop(stale);
    }

    #[cfg(test)]
    fn contains(&self, owner: u64, path: &std::path::Path) -> bool {
        let lookup: &(dyn BlobKeyRef + '_) = &(owner, path);
        self.entries
            .read()
            .expect("open blobs lock")
            .peek(lookup)
            .is_some()
    }

    #[cfg(test)]
    fn count_in(&self, directory: &std::path::Path) -> usize {
        self.entries
            .read()
            .expect("open blobs lock")
            .iter()
            .filter(|(key, _)| key.path.starts_with(directory))
            .count()
    }
}

/// Holds the next write of a download, or with `publication` its next
/// publication once the checksum is written, on the thread that does it,
/// until the test releases it.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct WriteHold {
    entered: AtomicBool,
    publication: AtomicBool,
    release: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}
#[cfg(test)]
impl WriteHold {
    fn wait(&self, publication: bool) {
        if self.publication.load(Ordering::SeqCst) != publication {
            return;
        }
        let _ = self.wait_for_release();
    }

    fn wait_for_release(&self) -> std::io::Result<()> {
        let release = crate::sync::lock(&self.release).take();
        if let Some(release) = release {
            self.entered.store(true, Ordering::SeqCst);
            release.recv().map_err(std::io::Error::other)?;
        }
        Ok(())
    }
}

/// Counts the directory work of `make_room`, for tests.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct RoomProbes {
    /// Names-only directory listings of the cheap used-bytes check.
    listings: AtomicU64,
    /// Entries stat-ed because the check had not seen them before.
    stats: AtomicU64,
    /// Full directory scans: every entry stat-ed, every lease read.
    scans: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct IoSnapshot {
    pub(crate) requests: u64,
    pub(crate) bytes: u64,
    pub(crate) hits: u64,
}
impl IoSnapshot {
    pub(crate) fn saturating_sub(self, earlier: Self) -> Self {
        Self {
            requests: self.requests.saturating_sub(earlier.requests),
            bytes: self.bytes.saturating_sub(earlier.bytes),
            hits: self.hits.saturating_sub(earlier.hits),
        }
    }
}

/// Remote requests, remote bytes and local mirror hits.
#[derive(Debug, Default)]
struct IoCounters {
    requests: AtomicU64,
    bytes: AtomicU64,
    hits: AtomicU64,
}
impl IoCounters {
    fn snapshot(&self) -> IoSnapshot {
        IoSnapshot {
            requests: self.requests.load(Ordering::Relaxed),
            bytes: self.bytes.load(Ordering::Relaxed),
            hits: self.hits.load(Ordering::Relaxed),
        }
    }
}
/// The in-process lock of `directory`, shared by every mirror kept there, as
/// the host lock is: two mirrors of one directory in one process never poll
/// the `flock` against each other. `directory` is the canonical path the
/// claims are keyed by, so every path that reaches the directory gets the same
/// lock, whatever becomes of its `mirror.lock`.
fn directory_lock(directory: &std::path::Path) -> Arc<tokio::sync::Mutex<()>> {
    type Locks = BTreeMap<PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>;
    static BY_DIRECTORY: std::sync::Mutex<Locks> = std::sync::Mutex::new(BTreeMap::new());
    let key = directory.to_path_buf();
    let mut known = crate::sync::lock(&BY_DIRECTORY);
    known.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = known.get(&key).and_then(std::sync::Weak::upgrade) {
        return lock;
    }
    let lock = Arc::default();
    known.insert(key, Arc::downgrade(&lock));
    lock
}

/// The in-process lock of one blob's download path, shared by every mirror of
/// this process: tasks of one process downloading the same blob serialize here
/// without polling the `.download` flock or global directory lock.
fn blob_download_lock(path: &std::path::Path) -> Arc<tokio::sync::Mutex<()>> {
    type Locks = BTreeMap<PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>;
    static BY_BLOB: std::sync::Mutex<Locks> = std::sync::Mutex::new(BTreeMap::new());
    let key = path.to_path_buf();
    let mut known = crate::sync::lock(&BY_BLOB);
    known.retain(|_, lock| lock.strong_count() > 0);
    if let Some(lock) = known.get(&key).and_then(std::sync::Weak::upgrade) {
        return lock;
    }
    let lock = Arc::default();
    known.insert(key, Arc::downgrade(&lock));
    lock
}

/// What the mirrors of a directory last added to the size gauge; they take
/// that back when the last mirror of the directory ends.
#[derive(Debug, Default)]
struct ReportedBytes(AtomicU64);
impl ReportedBytes {
    /// The reading of `directory`, shared by every mirror kept there: each
    /// counts the whole directory, which the gauge must add up once.
    fn of(directory: &std::path::Path) -> Arc<Self> {
        static BY_DIRECTORY: std::sync::Mutex<BTreeMap<PathBuf, std::sync::Weak<ReportedBytes>>> =
            std::sync::Mutex::new(BTreeMap::new());
        let mut known = crate::sync::lock(&BY_DIRECTORY);
        known.retain(|_, reading| reading.strong_count() > 0);
        if let Some(reading) = known.get(directory).and_then(std::sync::Weak::upgrade) {
            return reading;
        }
        let reading = Arc::<Self>::default();
        known.insert(directory.to_path_buf(), Arc::downgrade(&reading));
        reading
    }
    fn set(&self, bytes: u64) {
        let before = self.0.swap(bytes, Ordering::Relaxed);
        let signed = |n| i64::try_from(n).unwrap_or(i64::MAX);
        crate::metrics::add(
            &crate::metrics::MIRROR_BYTES,
            &[],
            signed(bytes).saturating_sub(signed(before)),
        );
    }
}
impl Drop for ReportedBytes {
    fn drop(&mut self) {
        self.set(0);
    }
}

#[derive(Clone, Copy)]
enum Io {
    Request,
    Bytes,
    Hit,
}

/// A checksum verification memo; changing the local device, inode, or timestamps invalidates it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedFile {
    dev: u64,
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}
impl CachedFile {
    fn of(meta: &std::fs::Metadata) -> Self {
        Self {
            dev: meta.dev(),
            inode: meta.ino(),
            size: meta.len(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
        }
    }
}

/// `Ok(Some(digest))` when the file matches its `.checksum`, `Ok(None)` when
/// absent or corrupt, or `Err` on a transient I/O error. Returning the file's
/// own verified digest prevents handles with different expected digests from
/// cross-contaminating one another through the process-wide memo.
type VerificationResult = std::result::Result<Option<Arc<str>>, Arc<std::io::Error>>;

// Process-wide work ownership survives cancellation of every waiting caller.
struct Verification {
    file: CachedFile,
    checksum: Option<CachedFile>,
    result: tokio::sync::watch::Receiver<Option<VerificationResult>>,
}
struct Verifications {
    permits: Arc<tokio::sync::Semaphore>,
    files: std::sync::Mutex<BTreeMap<PathBuf, Verification>>,
}
impl Verifications {
    const LIMIT: usize = 2;
    fn shared() -> &'static Self {
        static SHARED: std::sync::OnceLock<Verifications> = std::sync::OnceLock::new();
        SHARED.get_or_init(|| Self {
            permits: Arc::new(tokio::sync::Semaphore::new(Self::LIMIT)),
            files: std::sync::Mutex::default(),
        })
    }
}

/// The in-process lock and the host lock of a mirror directory, held
/// together. Fields drop in order: the host lock goes first, so a task of
/// this process that takes the in-process lock next finds it free.
struct Locked {
    _host: std::fs::File,
    _lock: tokio::sync::OwnedMutexGuard<()>,
}

// Opened only while holding the global host lock. Waiters never retain an
// obsolete inode while a completed download removes its coordination pathname.
struct DownloadLock {
    mirror: MirrorStore,
    path: PathBuf,
    file: Option<std::fs::File>,
    in_process: Option<tokio::sync::OwnedMutexGuard<()>>,
}
impl DownloadLock {
    async fn finish(mut self) -> std::io::Result<()> {
        let _lock = self.mirror.shared.lock.lock().await;
        let _host = self.mirror.host_lock().await?;
        MirrorStore::remove_partial(&self.path.with_extension("partial"))?;
        MirrorStore::remove_partial(&self.path)?;
        drop(self.file.take());
        drop(_host);
        drop(_lock);
        drop(self.in_process.take());
        Ok(())
    }
}
impl Drop for DownloadLock {
    fn drop(&mut self) {
        let Some(file) = self.file.take() else {
            return;
        };
        let in_process = self.in_process.take();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let mirror = self.mirror.clone();
            let path = self.path.clone();
            // Cancellation retains exclusion until cleanup owns the global lock.
            runtime.spawn(async move {
                let _in_process = in_process;
                let mut file = Some(file);
                let _lock = mirror.shared.lock.lock().await;
                if let Ok(_host) = mirror.host_lock().await {
                    let _ = MirrorStore::remove_partial(&path.with_extension("partial"));
                    let _ = MirrorStore::remove_partial(&path);
                    drop(file.take());
                }
                drop(file);
                drop(_lock);
                drop(_in_process);
            });
        }
        // Without a live runtime, startup or sweep removes the idle lock.
    }
}

/// Derived local reference ownership, never a persistent publication authority.
#[derive(Debug)]
pub(crate) struct MirrorLease {
    mirror: Arc<MirrorStore>,
    // The kernel releases this exclusive lease on process exit, including SIGKILL.
    holder: std::sync::Mutex<Option<Arc<std::fs::File>>>,

    released: AtomicBool,
    retired: AtomicBool,
    sweep_requested: AtomicBool,
    pub(crate) expiry: tokio_util::sync::CancellationToken,
}
/// An active request retains the kernel pin independently of idle expiry.
#[derive(Debug)]
pub(crate) struct MirrorRequest {
    holder: Option<Arc<std::fs::File>>,
    lease: Arc<MirrorLease>,
}
impl Drop for MirrorRequest {
    fn drop(&mut self) {
        self.lease
            .mirror
            .shared
            .requests
            .fetch_sub(1, Ordering::AcqRel);
        let final_pin = {
            // Serialize refcount inspection and close with release() and other
            // request drops, so concurrent final drops cannot miss one another.
            let holder = crate::sync::lock(&self.lease.holder);
            let file = self.holder.take();
            let final_pin =
                holder.is_none() && file.as_ref().is_some_and(|f| Arc::strong_count(f) == 1);
            if final_pin && let Some(files) = &self.lease.mirror.files {
                files.release_pin();
            }
            drop(file);
            final_pin
        };
        if final_pin
            && (self.lease.retired.load(Ordering::SeqCst) || self.lease.expired())
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
            && !self.lease.sweep_requested.swap(true, Ordering::SeqCst)
        {
            let mirror = self.lease.mirror.clone();
            runtime.spawn(async move {
                let _ = mirror.evict_unpinned().await;
            });
        }
    }
}
impl MirrorLease {
    #[cfg(test)]
    pub(crate) fn request_count(&self) -> usize {
        crate::sync::lock(&self.holder)
            .as_ref()
            .map_or(0, |holder| Arc::strong_count(holder) - 1)
    }
    pub(crate) fn request(self: &Arc<Self>) -> Result<MirrorRequest, ReaderError> {
        let holder = self
            .holder
            .lock()
            .map_err(|_| StorageUnavailable)?
            .clone()
            .ok_or(StorageUnavailable)?;
        self.mirror.shared.requests.fetch_add(1, Ordering::AcqRel);
        Ok(MirrorRequest {
            holder: Some(holder),
            lease: self.clone(),
        })
    }
    pub(crate) fn retire(&self) {
        self.retired.store(true, Ordering::SeqCst);
    }
    pub(crate) fn expired(&self) -> bool {
        self.released.load(Ordering::SeqCst)
    }
    pub(crate) fn retired(&self) -> bool {
        self.retired.load(Ordering::SeqCst)
    }
    pub(crate) fn expire(&self, age: std::time::Duration, horizon: std::time::Duration) {
        if self.retired.load(Ordering::SeqCst) && age >= horizon {
            self.release(true);
        }
    }

    /// An expired pin cannot serve again; release its cache ownership even if preparation fails.
    fn release(&self, expired: bool) {
        if self.released.swap(true, Ordering::SeqCst) {
            return;
        }
        self.expiry.cancel();
        let final_pin = {
            let mut holder = crate::sync::lock(&self.holder);
            let file = holder.take();
            let final_pin = file.as_ref().is_some_and(|f| Arc::strong_count(f) == 1);
            if final_pin && let Some(files) = &self.mirror.files {
                files.release_pin();
            }
            drop(file);
            final_pin
        };
        // Only sweep once the lease's final kernel flock holder drops: while
        // `MirrorRequest` clones remain, the lease stays locked and its final
        // request drop will schedule the sweep. Preserve the current
        // publication's warm cache across a standalone CLI exit. A version
        // switch still has another live pin; expiry always evicts.
        if final_pin
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
            && !self.sweep_requested.swap(true, Ordering::SeqCst)
        {
            let mirror = self.mirror.clone();
            runtime.spawn(async move {
                let _ = mirror.sweep(!expired).await;
            });
        }
    }
}

impl Drop for MirrorLease {
    fn drop(&mut self) {
        // Requests retain their Arc even after retention expiry; only the final
        // reference drops the cross-process pin. Retirement is serialized.
        // Leave the immutable inventory for the next serialized sweep.
        self.release(self.expired());
    }
}

impl MirrorStore {
    fn owned_private_file(meta: &std::fs::Metadata) -> bool {
        meta.is_file()
            && !meta.file_type().is_symlink()
            && meta.nlink() == 1
            && meta.uid() == rustix::process::geteuid().as_raw()
            && meta.permissions().mode() & 0o077 == 0
    }
    fn cache_name(name: &str, suffix: &str) -> bool {
        name.strip_suffix(suffix)
            .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
    }
    /// Lance names version manifests by position (`_versions/{n}.manifest`), so a
    /// namespace recreated at the same URI reuses their names for other bytes. Their
    /// entries are bound to the content publication that pins them, and are not
    /// cached (`None`) without one. Every other immutable name is unique to the
    /// write that created it and is reached only through such a manifest.
    fn blob_name(&self, prefix: &str, path: &str) -> Option<String> {
        let key = if self.version_manifest(path) {
            format!("{prefix}:{path}:{}", self.publication.as_deref()?)
        } else {
            format!("{prefix}:{path}")
        };
        Some(format!("{}.blob", &digest(key.as_bytes())[7..]))
    }
    /// Whether `path` names a version manifest that the bound publication does
    /// not have. Lance looks for a version under its other naming scheme
    /// first, every time it opens the dataset; the publication lists the
    /// manifests of its version, so that miss needs no storage request. A
    /// publication that lists none decides nothing. Through a bound mirror
    /// no later version of the dataset is visible either.
    fn absent_version_manifest(&self, path: &str) -> bool {
        let Some(manifests) = self.version_manifests.as_ref().filter(|m| !m.is_empty()) else {
            return false;
        };
        let versions = fyrr_core::layout::NamespaceLayout::VERSIONS;
        self.shared
            .dataset_cache_key
            .get()
            .and_then(|(_, root)| path.strip_prefix(root.as_str())?.strip_prefix('/'))
            .is_some_and(|relative| relative.starts_with(versions) && !manifests.contains(relative))
    }
    fn version_manifest(&self, path: &str) -> bool {
        let versions = fyrr_core::layout::NamespaceLayout::VERSIONS;
        match self.shared.dataset_cache_key.get() {
            Some((_, root)) => path
                .strip_prefix(root.as_str())
                .and_then(|relative| relative.strip_prefix('/'))
                .is_some_and(|relative| relative.starts_with(versions)),
            None => path.contains(&format!("/{versions}")),
        }
    }
    async fn pass_through(
        &self,
        location: &Path,
        options: GetOptions,
        counters: &IoCounters,
    ) -> Result<GetResult> {
        self.record(counters, Io::Request, 1);
        let head = options.head;
        let result = self.target().get_opts(location, options).await?;
        self.record(
            counters,
            Io::Bytes,
            if head {
                0
            } else {
                result.range.end - result.range.start
            },
        );
        Ok(result)
    }

    fn record(&self, counters: &IoCounters, io: Io, amount: u64) {
        let metric = match io {
            Io::Request => &crate::metrics::OBJECT_STORE_REQUESTS,
            Io::Bytes => &crate::metrics::OBJECT_STORE_BYTES,
            Io::Hit => &crate::metrics::MIRROR_HITS,
        };
        crate::metrics::add(metric, &[], i64::try_from(amount).unwrap_or(i64::MAX));
        for counters in [counters, &self.shared.totals] {
            let counter = match io {
                Io::Request => &counters.requests,
                Io::Bytes => &counters.bytes,
                Io::Hit => &counters.hits,
            };
            counter.fetch_add(amount, Ordering::Relaxed);
        }
    }
    pub(crate) fn totals(&self) -> IoSnapshot {
        self.shared.totals.snapshot()
    }
    pub(crate) fn new(directory: PathBuf, max_bytes: u64) -> Result<Self, ReaderError> {
        fyrr_storage::private_directory(&directory).map_err(|_| StorageUnavailable)?;
        // One path for the lock, the leases and the per-directory registries:
        // a symlink above the directory retargeted later, or a relative path
        // after the working directory changes, moves none of them.
        let directory = std::fs::canonicalize(&directory).map_err(|_| StorageUnavailable)?;
        let guard = Self::private_file(&directory.join("mirror.lock"), true)
            .map_err(|_| StorageUnavailable)?;
        let lock = directory_lock(&directory);
        // Startup cleanup is optional: it runs only when no task of this
        // process holds the directory and no other process does, taking the
        // in-process lock before the `flock`, as every task does.
        let idle = lock.try_lock().ok();
        let cleanup = || -> Result<(), ReaderError> {
            for entry in std::fs::read_dir(&directory).map_err(|_| StorageUnavailable)? {
                let entry = entry.map_err(|_| StorageUnavailable)?;
                let meta = match std::fs::symlink_metadata(entry.path()) {
                    Ok(meta) => meta,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(_) => return Err(StorageUnavailable),
                };
                if !Self::owned_private_file(&meta) {
                    return Err(StorageUnavailable);
                }
                if Self::cache_name(&entry.file_name().to_string_lossy(), ".partial") {
                    Self::remove_idle_partial(&entry.path()).map_err(|_| StorageUnavailable)?;
                }
                if Self::cache_name(&entry.file_name().to_string_lossy(), ".download") {
                    Self::remove_idle_download(&entry.path()).map_err(|_| StorageUnavailable)?;
                }
                if Self::cache_name(&entry.file_name().to_string_lossy(), ".checksum")
                    || Self::cache_name(&entry.file_name().to_string_lossy(), ".proof")
                {
                    Self::remove_orphan(&entry.path()).map_err(|_| StorageUnavailable)?;
                }
            }
            Ok(())
        };
        let cleaned = match idle.as_ref().map(|_| guard.try_lock()) {
            None => Ok(()), // A task of this process owns the directory now.
            Some(Ok(())) => cleanup(),
            Some(Err(std::fs::TryLockError::WouldBlock)) => Ok(()), // A live download owns its partial.
            Some(Err(_)) => Err(StorageUnavailable),
        };
        // The flock goes before the in-process lock, on every path, so the
        // task the mutex wakes finds the flock free.
        drop(guard);
        drop(idle);
        cleaned?;
        let claims = directory_claims(&directory);
        let reported = ReportedBytes::of(&directory);
        let usage = watch::Usage::of(&directory);
        let cache_epoch = OpenBlobs::shared().epoch_for(&directory);
        let disk_reserve = rustix::fs::statvfs(&directory).map_or(DISK_RESERVE, |disk| {
            (disk.f_blocks.saturating_mul(disk.f_frsize) / 16).clamp(MIN_DISK_RESERVE, DISK_RESERVE)
        });
        Ok(Self {
            shared: Arc::new(Shared {
                #[cfg(test)]
                test: MirrorTestHooks::default(),
                directory,
                max_bytes,
                disk_reserve,
                whole_bytes: range::WHOLE_FILE_BYTES,
                oversized: RwLock::default(),
                lock,
                totals: IoCounters::default(),
                reported,
                verified: RwLock::default(),
                usage,
                dataset_cache_key: std::sync::OnceLock::new(),
                claims,
                verified_pages: std::sync::Mutex::default(),
                page_fetches: std::sync::Mutex::default(),
                next_page_fetch_id: AtomicU64::new(0),
                requests: AtomicUsize::new(0),
                cache_epoch,
            }),
            counters: Arc::default(),
            target: None,
            prefix: String::new(),
            publication: None,
            version_manifests: None,
            files: None,
        })
    }
    /// The same mirror with its version manifest entries bound to `manifest`.
    pub(crate) fn for_publication(
        &self,
        manifest: &fyrr_core::publication::ContentManifest,
    ) -> Self {
        let mut bound = self.clone();
        bound.publication = Some(digest_json(manifest, Json::Contract));
        bound.version_manifests = Some(Self::version_manifests(&manifest.files));
        bound.expecting(&manifest.files)
    }
    /// The same mirror reading `files` as what they must be, by blob name
    /// under the bound dataset: nothing is stated, and nothing can be pinned,
    /// before it is bound or for a file without a name.
    fn expecting(&self, files: &[fyrr_core::envelope::FileRef]) -> Self {
        let mut bound = self.clone();
        bound.files = self.manifest_files(files).map(Arc::new);
        bound
    }

    fn manifest_files(&self, files: &[fyrr_core::envelope::FileRef]) -> Option<ManifestFiles> {
        let (prefix, root) = self.shared.dataset_cache_key.get()?;
        let mut by_path = HashMap::with_capacity(files.len());
        let mut groups = BTreeMap::new();
        for file in files {
            let path = format!("{root}/{}", file.path);
            let name = self.blob_name(prefix, &path)?;
            if file.path.starts_with("_indices/")
                && file.size_bytes <= fyrr_core::pages::PAGE_BYTES as u64
            {
                groups
                    .entry((file.size_bytes, &file.digest))
                    .or_insert_with(Vec::new)
                    .push(path.clone());
            }
            by_path.insert(
                path,
                Arc::new(Blob {
                    path: self.shared.directory.join(name),
                    alias: None,
                    expected: Some(Expected {
                        size: file.size_bytes,
                        digest: file.digest.clone(),
                    }),
                }),
            );
        }
        // Conflicting records for a single path cannot establish equivalence.
        if by_path.len() == files.len() {
            for mut paths in groups.into_values().filter(|paths| paths.len() > 1) {
                // Prefer a warm copy on restart. This is only a hint, as
                // current_blob still verifies it against the manifest.
                let at = paths
                    .iter()
                    .position(|path| by_path[path].path.symlink_metadata().is_ok());
                let original = paths.swap_remove(at.unwrap_or(0));
                let alias = Arc::new(by_path[&original].path.clone());
                for path in paths {
                    Arc::make_mut(by_path.get_mut(&path).expect("grouped manifest path")).alias =
                        Some(alias.clone());
                }
            }
        }
        let by_name = by_path
            .values()
            .map(|blob| (blob.name().to_owned(), blob.clone()))
            .collect();
        Some(ManifestFiles {
            by_path,
            by_name,
            owner_id: Shared::next_owner_id(),
            active_pins: AtomicUsize::new(0),
            cache_epoch: self.shared.cache_epoch.clone(),
        })
    }

    fn resolve_blob(&self, prefix: &str, path: &str) -> Option<std::borrow::Cow<'_, Blob>> {
        use std::borrow::Cow;
        if let Some(files) = &self.files
            && self
                .shared
                .dataset_cache_key
                .get()
                .is_some_and(|(bound, _)| bound == prefix)
            && let Some(blob) = files.by_path.get(path)
        {
            return Some(Cow::Borrowed(blob));
        }
        let name = self.blob_name(prefix, path)?;
        if let Some(blob) = self
            .files
            .as_ref()
            .and_then(|files| files.by_name.get(&name))
        {
            return Some(Cow::Borrowed(blob));
        }
        Some(Cow::Owned(Blob {
            path: self.shared.directory.join(name),
            alias: None,
            expected: None,
        }))
    }
    /// The version manifests among a publication's files.
    fn version_manifests(
        files: &[fyrr_core::envelope::FileRef],
    ) -> Arc<std::collections::BTreeSet<String>> {
        let versions = fyrr_core::layout::NamespaceLayout::VERSIONS;
        Arc::new(
            files
                .iter()
                .filter(|file| file.path.starts_with(versions))
                .map(|file| file.path.clone())
                .collect(),
        )
    }
    /// Bind the existing native cache filename convention, including files left by an
    /// earlier process.
    pub(crate) fn bind_dataset(&self, uri: &str) -> Result<(), ReaderError> {
        let key = match uri.strip_prefix("s3://") {
            Some(rest) => rest
                .split_once('/')
                .map(|(bucket, path)| (format!("s3${bucket}"), path.to_owned())),
            // Lance roots a local store at `/` and names it by its scheme.
            None => uri.strip_prefix("file-object-store://").and_then(|path| {
                let url = url::Url::parse(&format!("file://{path}")).ok()?;
                let path = Path::from_absolute_path(url.to_file_path().ok()?).ok()?;
                Some(("file-object-store".to_owned(), path.to_string()))
            }),
        };
        let key = key.ok_or(StorageConfigurationInvalid)?;
        // A later generation binds the same dataset again; another dataset
        // would rename every file the mirror holds.
        if *self.shared.dataset_cache_key.get_or_init(|| key.clone()) != key {
            return Err(StorageConfigurationInvalid);
        }
        Ok(())
    }
    // O_NOFOLLOW and descriptor metadata checks apply to every coordination file.
    pub(crate) fn private_file(
        path: &std::path::Path,
        create: bool,
    ) -> std::io::Result<std::fs::File> {
        let file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(create)
            .mode(0o600)
            .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
            .open(path)?;
        if !Self::owned_private_file(&file.metadata()?) {
            return Err(std::io::Error::other("storage_unavailable"));
        }
        Ok(file)
    }
    async fn download_lock(&self, blob: &std::path::Path) -> std::io::Result<DownloadLock> {
        let path = blob.with_extension("download");
        let in_process = blob_download_lock(&path).lock_owned().await;
        loop {
            {
                let _lock = self.shared.lock.lock().await;
                let _host = self.host_lock().await?;
                let file = Self::private_file(&path, true)?;
                match file.try_lock() {
                    Ok(()) => {
                        let lock = DownloadLock {
                            mirror: self.clone(),
                            path,
                            file: Some(file),
                            in_process: Some(in_process),
                        };
                        // A partial found here is dead, left by a crash. It
                        // goes before a count takes it for this download's.
                        Self::remove_partial(&lock.path.with_extension("partial"))?;
                        return Ok(lock);
                    }
                    Err(std::fs::TryLockError::WouldBlock) => {
                        #[cfg(test)]
                        self.shared
                            .test
                            .download_polls
                            .fetch_add(1, Ordering::SeqCst);
                    }
                    Err(std::fs::TryLockError::Error(error)) => return Err(error),
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
    /// The `flock` of the directory, which processes share. The caller holds
    /// the in-process lock, so it waits here only for another process.
    async fn host_lock(&self) -> std::io::Result<std::fs::File> {
        let file = Self::private_file(&self.shared.directory.join("mirror.lock"), true)?;
        loop {
            match file.try_lock() {
                Ok(()) => return Ok(file),
                Err(std::fs::TryLockError::WouldBlock) => {
                    #[cfg(test)]
                    self.shared.test.host_polls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }
    }
    /// Both global locks, owned: work handed to the blocking pool takes them
    /// along, so a caller that gives up meanwhile does not release them
    /// before that work ends.
    async fn locked(&self) -> std::io::Result<Locked> {
        let lock = self.shared.lock.clone().lock_owned().await;
        let host = self.host_lock().await?;
        Ok(Locked {
            _lock: lock,
            _host: host,
        })
    }
    /// Runs `work`, which reads or changes the directory, on the blocking
    /// pool under `locked`, and hands the locks back: a directory walk or an
    /// eviction on a busy disk would hold up every request of the runtime.
    async fn under<T: Send + 'static>(
        &self,
        locked: Locked,
        work: impl FnOnce(&Self) -> T + Send + 'static,
    ) -> std::io::Result<(Locked, T)> {
        let mirror = self.clone();
        tokio::task::spawn_blocking(move || {
            let done = work(&mirror);
            (locked, done)
        })
        .await
        .map_err(std::io::Error::other)
    }
    /// A partial removed by a cancelled download may already be gone.
    fn checked_name(entry: std::fs::DirEntry) -> std::io::Result<Option<std::ffi::OsString>> {
        match entry.metadata() {
            Ok(meta) if Self::owned_private_file(&meta) => Ok(Some(entry.file_name())),
            Ok(_) => Err(std::io::Error::other("storage_unavailable")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Validate up to four batches under the directory locks. Stop at each
    /// lease so its lock is tried before looking at later directory entries.
    fn checked_batches(
        dir: &mut std::fs::ReadDir,
    ) -> Option<impl Iterator<Item = std::io::Result<std::ffi::OsString>> + use<>> {
        use std::sync::{LazyLock, Mutex};
        const BATCH: usize = 512;
        let mut batches = Vec::new();
        for i in 0..4 {
            let mut entries = Vec::new();
            let mut stop = false;
            for entry in dir.by_ref().take(BATCH) {
                stop = entry.as_ref().map_or(true, |file| {
                    file.file_name().as_encoded_bytes().ends_with(b".lease")
                });
                entries.push(entry);
                if stop {
                    break;
                }
            }
            if entries.is_empty() {
                break;
            }
            let help = !stop && entries.len() == BATCH && i < 3;
            let batch = Arc::new(LazyLock::new(move || {
                let names: Vec<_> = entries
                    .into_iter()
                    .filter_map(|entry| entry.and_then(Self::checked_name).transpose())
                    .collect();
                Mutex::new(names)
            }));
            if help {
                let weak = Arc::downgrade(&batch);
                tokio::task::spawn_blocking(move || {
                    if let Some(batch) = weak.upgrade() {
                        LazyLock::force(&batch);
                    }
                });
            }
            batches.push(batch);
            if stop {
                break;
            }
        }
        if batches.is_empty() {
            return None;
        }
        // The caller already runs on the blocking pool. Claim any work that
        // hasn't started, even if this is the only worker. Finish every stat
        // before reporting an error or releasing the directory locks.
        for batch in batches.iter().rev() {
            LazyLock::force(batch);
        }
        Some(
            batches
                .into_iter()
                .flat_map(|batch| std::mem::take(&mut *crate::sync::lock(LazyLock::force(&batch)))),
        )
    }

    /// The files pinned by live leases, and the leases that pin them.
    /// Let a sweep keep the other validated names from this same walk.
    fn live_leases(
        &self,
        mut visit: impl FnMut(std::ffi::OsString),
    ) -> std::io::Result<(HashSet<String>, Vec<PathBuf>)> {
        let mut live = HashSet::new();
        let mut leases = Vec::new();
        let mut dir = std::fs::read_dir(&self.shared.directory)?;
        for name in std::iter::from_fn(|| Self::checked_batches(&mut dir)).flatten() {
            let name = name?;
            if !name.as_encoded_bytes().ends_with(b".lease")
                || !Self::cache_name(&name.to_string_lossy(), ".lease")
            {
                visit(name);
                continue;
            }
            let path = self.shared.directory.join(name);
            let file = match Self::private_file(&path, false) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            match file.try_lock() {
                Ok(()) => std::fs::remove_file(path)?,
                Err(std::fs::TryLockError::WouldBlock) => {
                    // Immutable, derived pin inventory, never publication or authorization state.
                    let paths: Vec<String> =
                        serde_json::from_reader(std::io::BufReader::new(file))?;
                    if paths.iter().any(|p| !Self::cache_name(p, ".blob")) {
                        return Err(std::io::Error::other("storage_unavailable"));
                    }
                    live.extend(paths);
                    leases.push(path);
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }
        Ok((live, leases))
    }
    /// Pins the files of this handle's publication.
    pub(crate) async fn pin(self: &Arc<Self>) -> std::io::Result<Arc<MirrorLease>> {
        static SERIAL: AtomicU64 = AtomicU64::new(0);
        struct PinCancelGuard {
            mirror: Arc<MirrorStore>,
            cancelled: Arc<AtomicBool>,
            pinned: Arc<AtomicBool>,
            armed: bool,
        }
        impl Drop for PinCancelGuard {
            fn drop(&mut self) {
                if !self.armed {
                    return;
                }
                self.cancelled.store(true, Ordering::SeqCst);
                if self.pinned.load(Ordering::SeqCst) {
                    let mirror = self.mirror.clone();
                    tokio::spawn(async move {
                        let _ = mirror.sweep(true).await;
                    });
                }
            }
        }

        let files = self
            .files
            .clone()
            .ok_or_else(|| std::io::Error::other("storage_unavailable"))?;
        let blobs: Vec<_> = files.by_name.keys().cloned().collect();
        // Serialize before taking the global locks so the lease file is written
        // in one buffered call off the async runtime.
        let encoded = serde_json::to_vec(&blobs)?;
        let name = digest(
            format!(
                "{}:{}:{}",
                std::process::id(),
                fyrr_core::clock::now()
                    .timestamp_nanos_opt()
                    .unwrap_or_default(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            )
            .as_bytes(),
        );
        let lease_path = self.shared.directory.join(format!("{}.lease", &name[7..]));
        let cancelled = Arc::new(AtomicBool::new(false));
        let pinned = Arc::new(AtomicBool::new(false));
        let mut cancel_guard = PinCancelGuard {
            mirror: self.clone(),
            cancelled: cancelled.clone(),
            pinned: pinned.clone(),
            armed: true,
        };
        let locked = self.locked().await?;
        let (_locked, holder) = self
            .under(locked, move |mirror| -> std::io::Result<std::fs::File> {
                if cancelled.load(Ordering::SeqCst) {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "pin cancelled",
                    ));
                }
                // Names are unique per write, so two pins that state different files
                // for one name contradict each other: the second is refused.
                let mut claims = crate::sync::lock(&mirror.shared.claims);
                if let Some(name) = files
                    .by_name
                    .iter()
                    .find(|(name, blob)| {
                        claims
                            .get(*name)
                            .is_some_and(|c| Some(c) != blob.expected.as_ref())
                    })
                    .map(|(name, _)| name)
                {
                    Self::pin_conflict(name);
                    return Err(std::io::Error::other("storage_unavailable"));
                }
                let mut holder = std::fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
                    .open(&lease_path)?;
                if !Self::owned_private_file(&holder.metadata()?) {
                    return Err(std::io::Error::other("storage_unavailable"));
                }
                // Read only while this process holds its lock; after a crash the lock
                // is gone and the lease with it, so it needs no sync.
                let written = holder.lock().and_then(|()| {
                    #[cfg(test)]
                    if mirror.shared.test.write_fails.load(Ordering::Relaxed) {
                        return Err(rustix::io::Errno::NOSPC.into());
                    }
                    holder.write_all(&encoded)
                });
                if let Err(error) = written {
                    // Every version check tries again under a new name.
                    let _ = std::fs::remove_file(&lease_path);
                    return Err(error);
                }
                claims.extend(files.by_name.iter().map(|(name, blob)| {
                    (name.clone(), blob.expected.clone().expect("manifest entry"))
                }));
                pinned.store(true, Ordering::SeqCst);
                if cancelled.load(Ordering::SeqCst) {
                    drop(claims);
                    drop(holder);
                    let _ = std::fs::remove_file(&lease_path);
                    let mirror = mirror.clone();
                    tokio::spawn(async move {
                        let _ = mirror.sweep(true).await;
                    });
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "pin cancelled",
                    ));
                }
                Ok(holder)
            })
            .await?;
        let holder = holder.inspect_err(Self::pin_failed)?;
        PIN_REFUSED.store(false, Ordering::Relaxed);
        cancel_guard.armed = false;
        if let Some(files) = &self.files {
            files.active_pins.fetch_add(1, Ordering::AcqRel);
        }
        Ok(Arc::new(MirrorLease {
            mirror: self.clone(),
            holder: std::sync::Mutex::new(Some(Arc::new(holder))),
            released: AtomicBool::new(false),
            retired: AtomicBool::new(false),
            sweep_requested: AtomicBool::new(false),
            expiry: tokio_util::sync::CancellationToken::new(),
        }))
    }
    /// Logs a pin refused for `name` once per name and process.
    fn pin_conflict(name: &str) {
        if crate::sync::lock(&PIN_CONFLICTS_LOGGED).insert(name.to_owned()) {
            crate::telemetry::emit(format_args!(
                "telemetry event=mirror_pin_conflict blob={name}"
            ));
        }
    }
    /// Logs a pin the disk refused: its publication does not open. Once until
    /// a pin succeeds, as every version check tries again.
    fn pin_failed(error: &std::io::Error) {
        if let Some(code) = error.raw_os_error()
            && !PIN_REFUSED.swap(true, Ordering::Relaxed)
        {
            crate::telemetry::emit(format_args!(
                "telemetry event=mirror_pin_failed kind={:?} os_error={code}",
                error.kind()
            ));
        }
    }
    /// Logs a downloaded or streamed object whose digest disagreed with the manifest.
    fn digest_mismatch(name: &str) {
        crate::telemetry::emit(format_args!(
            "telemetry event=mirror_digest_mismatch blob={name}"
        ));
    }
    #[cfg(test)]
    pub(crate) fn sweep_runs(&self) -> u64 {
        self.shared.test.sweep_runs.load(Ordering::SeqCst)
    }

    pub(crate) async fn evict_unpinned(&self) -> std::io::Result<()> {
        self.sweep(false).await
    }
    async fn sweep(&self, preserve_last_cache: bool) -> std::io::Result<()> {
        #[cfg(test)]
        self.shared.test.sweep_runs.fetch_add(1, Ordering::SeqCst);
        let locked = self.locked().await?;
        self.under(locked, move |mirror| {
            mirror.sweep_locked(preserve_last_cache)
        })
        .await?
        .1
    }
    /// The body of [`Self::sweep`]; the caller holds the global locks.
    fn sweep_locked(&self, preserve_last_cache: bool) -> std::io::Result<()> {
        #[cfg(test)]
        self.shared.test.walk_hold.wait(false);
        let mut files = Vec::new();
        let (allowed, _) = self.live_leases(|name| {
            // Cache names are ASCII. All entries still pass the ownership check.
            if let Ok(name) = name.into_string() {
                files.push(name);
            }
        })?;
        crate::sync::lock(&self.shared.claims).retain(|name, _| allowed.contains(name));
        if preserve_last_cache && allowed.is_empty() {
            return Ok(());
        }
        crate::sync::lock(&self.shared.verified_pages).retain(|blob, _| {
            blob.file_name()
                .is_some_and(|name| allowed.contains(name.to_string_lossy().as_ref()))
        });
        // Only sidecars need to look up another file. Borrow the blob stems
        // so each checksum and proof can reuse the same lookup key.
        let blobs: HashSet<_> = files
            .iter()
            .filter_map(|name| name.strip_suffix(".blob"))
            .collect();
        let mut expired = std::collections::BTreeSet::new();
        let mut expired_pages = std::collections::BTreeSet::new();
        for name in &files {
            let path = || self.shared.directory.join(name);
            if (Self::cache_name(name, ".sparse") || Self::cache_name(name, ".map"))
                && !allowed.contains(&format!("{}.blob", &name[..64]))
            {
                expired_pages.insert(path().with_extension("blob"));
            }
            // A per-object lock protects active downloads outside the global lock.
            if Self::cache_name(name, ".partial") {
                Self::remove_idle_partial(&path())?;
            }
            if Self::cache_name(name, ".download") {
                Self::remove_idle_download(&path())?;
            }
            // Blob publication and eviction hold the same locks. Recheck a
            // missing blob on disk before removing either sidecar.
            if (Self::cache_name(name, ".checksum") || Self::cache_name(name, ".proof"))
                && !blobs.contains(&name[..64])
            {
                Self::remove_orphan(&path())?;
            }
            if Self::cache_name(name, ".blob") && !allowed.contains(name) {
                expired.insert(path());
            }
        }
        for file in expired {
            if let Ok(meta) = std::fs::symlink_metadata(&file) {
                if !Self::owned_private_file(&meta) {
                    return Err(std::io::Error::other("storage_unavailable"));
                }
                std::fs::remove_file(&file)?;
            }
            OpenBlobs::shared().evict(&file);
            Self::remove_partial(&file.with_extension("checksum"))?;
            Self::remove_partial(&file.with_extension("proof"))?;
            self.shared
                .verified
                .write()
                .expect("verified lock")
                .remove(&file);
        }
        for blob in expired_pages {
            self.remove_pages(&blob)?;
        }
        OpenBlobs::shared().prune(&self.shared.directory);
        // The gauge follows what is left, not what was last measured.
        let _ = self.used_bytes();
        Ok(())
    }
    fn remove_idle_partial(path: &std::path::Path) -> std::io::Result<()> {
        let lock = Self::private_file(&path.with_extension("download"), true)?;
        match lock.try_lock() {
            Ok(()) => {
                Self::remove_partial(path)?;
                Self::remove_partial(&path.with_extension("download"))
            }
            Err(std::fs::TryLockError::WouldBlock) => Ok(()),
            Err(std::fs::TryLockError::Error(error)) => Err(error),
        }
    }
    // Called under the global host lock, like download_lock() and finish().
    fn remove_idle_download(path: &std::path::Path) -> std::io::Result<()> {
        let file = match Self::private_file(path, false) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        match file.try_lock() {
            Ok(()) => Self::remove_partial(path),
            Err(std::fs::TryLockError::WouldBlock) => Ok(()),
            Err(std::fs::TryLockError::Error(error)) => Err(error),
        }
    }
    /// The caller holds the global locks. A checksum or proof without its
    /// blob can only be left over from an interrupted publication or removal.
    fn remove_orphan(path: &std::path::Path) -> std::io::Result<()> {
        match std::fs::symlink_metadata(path.with_extension("blob")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Self::remove_partial(path)
            }
            Err(error) => Err(error),
            Ok(_) => Ok(()),
        }
    }
    fn remove_partial(file: &std::path::Path) -> std::io::Result<()> {
        match std::fs::symlink_metadata(file) {
            Ok(meta) if Self::owned_private_file(&meta) => std::fs::remove_file(file),
            Ok(_) => Err(std::io::Error::other("storage_unavailable")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
    /// Separate a worker's counters while sharing the immutable-file miss lock.
    pub(crate) fn worker(&self) -> Self {
        let mut worker = self.clone();
        worker.counters = Arc::default();
        worker
    }
    /// Pin a clone to the current request's counter snapshot so a shared flight
    /// that outlives its initiator never credits a later request on that worker.
    pub(crate) fn for_current_request(&self) -> Self {
        let mut pinned = self.clone();
        let current = self.counters.read().expect("counter scope lock").clone();
        pinned.counters = Arc::new(std::sync::RwLock::new(current));
        pinned
    }
    /// Keep completions of earlier reads out of the next request's receipt.
    /// The receipt begins with a request if admitting it `read_storage`.
    pub(crate) fn start_request(&self, read_storage: bool) {
        *self.counters.write().expect("counter scope lock") = Arc::new(IoCounters {
            requests: u64::from(read_storage).into(),
            ..IoCounters::default()
        });
    }
    pub(crate) fn counters(&self) -> IoSnapshot {
        self.counters.read().expect("counter scope lock").snapshot()
    }
    /// Credit `delta` recorded on a shared mirror handle (such as `vector_roots`)
    /// to the calling request's counters alone; `shared.totals` and Prometheus
    /// metrics were already incremented once when the underlying read ran.
    pub(crate) fn add_request_counters(&self, delta: IoSnapshot) {
        if delta == IoSnapshot::default() {
            return;
        }
        let counters = self.counters.read().expect("counter scope lock");
        counters
            .requests
            .fetch_add(delta.requests, Ordering::Relaxed);
        counters.bytes.fetch_add(delta.bytes, Ordering::Relaxed);
        counters.hits.fetch_add(delta.hits, Ordering::Relaxed);
    }
    fn target(&self) -> &dyn ObjectStore {
        let Some(target) = self.target.as_deref() else {
            unreachable!("native storage access requires a wrapped store");
        };
        target
    }
    fn failure() -> Error {
        Error::Generic {
            store: "mirror",
            source: "storage_unavailable".into(),
        }
    }
    fn cached_digest(&self, path: &std::path::Path, fingerprint: &CachedFile) -> Option<Arc<str>> {
        let verified = self.shared.verified.read().expect("verified lock");
        let (cached, digest) = verified.get(path)?;
        (cached == fingerprint).then(|| digest.clone())
    }
    /// A hint for plans that may read a file twice. Never fetch or rehash
    /// it here. The actual read still verifies the descriptor it opens.
    pub(crate) fn has_verified_copy(&self, relative: &str) -> bool {
        let (Some((_, root)), Some(files)) = (self.shared.dataset_cache_key.get(), &self.files)
        else {
            return false;
        };
        let Some(blob) = files.by_path.get(&format!("{root}/{relative}")) else {
            return false;
        };
        let path = blob.whole();
        let Ok(Some(file)) = Self::file_fingerprint(path) else {
            return false;
        };
        blob.expected.as_ref().is_some_and(|expected| {
            file.size == expected.size
                && self.cached_digest(path, &file).as_deref() == Some(expected.digest.as_str())
        })
    }
    /// Warm local mirror reads up to this size attempt a non-blocking
    /// `preadv2(..., RWF_NOWAIT)` directly on the verified descriptor and fall
    /// back to `spawn_blocking` whenever pages are cold or unsupported.
    const INLINE_READ_BYTES: usize = 256 * 1024;
    const INLINE_READ_LIMIT: u64 = Self::INLINE_READ_BYTES as u64;
    /// Chunk size for off-runtime `spawn_blocking` reads so multi-MiB ranges
    /// stay a single blocking hop and avoid extra chunk copies.
    const OFF_RUNTIME_CHUNK_BYTES: usize = 8 * 1024 * 1024;
    const OFF_RUNTIME_CHUNK_LIMIT: u64 = Self::OFF_RUNTIME_CHUNK_BYTES as u64;

    fn try_read_nowait(file: &std::fs::File, offset: u64, len: usize) -> Option<axum::body::Bytes> {
        #[cfg(target_os = "linux")]
        {
            let mut buf = vec![0u8; len];
            let mut slice = [std::io::IoSliceMut::new(&mut buf)];
            match rustix::io::preadv2(file, &mut slice, offset, rustix::io::ReadWriteFlags::NOWAIT)
            {
                Ok(read) if read == len => Some(axum::body::Bytes::from(buf)),
                _ => None,
            }
        }
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (file, offset, len);
            None
        }
    }

    fn pinned_scope(&self, path: &std::path::Path) -> Option<&ManifestFiles> {
        let files = self.files.as_deref()?;
        if files.active_pins.load(Ordering::Acquire) == 0 {
            return None;
        }
        let name = path.file_name()?.to_str()?;
        files.by_name.contains_key(name).then_some(files)
    }

    /// The descriptor returned here is the descriptor whose fingerprint and
    /// page-tree digest were checked against `<stem>.checksum`.
    async fn open_verified_blob(
        &self,
        path: &std::path::Path,
    ) -> std::io::Result<Option<(Arc<std::fs::File>, std::fs::Metadata, Arc<str>)>> {
        if let Some(files) = self.pinned_scope(path)
            && let Some(entry) = OpenBlobs::shared().get(files.owner_id, path)
        {
            match std::fs::symlink_metadata(path) {
                Ok(metadata)
                    if Self::owned_private_file(&metadata)
                        && CachedFile::of(&metadata) == entry.fingerprint =>
                {
                    if let Some(digest) = self.cached_digest(path, &entry.fingerprint)
                        && digest.as_ref() == entry.digest.as_ref()
                    {
                        #[cfg(test)]
                        self.shared.test.verified_read.wait_once().await;
                        return Ok(Some((entry.file.clone(), metadata, digest)));
                    }
                }
                _ => OpenBlobs::shared().evict_if_same(files.owner_id, path, &entry),
            }
        }
        let cache_epoch = self.shared.cache_epoch.load(Ordering::Acquire);
        let file = match std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(
                (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
            )
            .open(path)
        {
            Ok(file) => {
                #[cfg(test)]
                self.shared.test.blob_opens.fetch_add(1, Ordering::SeqCst);
                file
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = file.metadata()?;
        if !Self::owned_private_file(&metadata) {
            return Err(std::io::Error::other("storage_unavailable"));
        }
        let fingerprint = CachedFile::of(&metadata);
        let digest = match self.cached_digest(path, &fingerprint) {
            Some(digest) => digest,
            None => {
                let Some(digest) = self.verify_blob_digest(path).await? else {
                    return Ok(None);
                };
                // Verification can join another caller's path lookup. Accept it only
                // when it verified this opened inode and it did not change meanwhile.
                let after = file.metadata()?;
                if !Self::owned_private_file(&after) {
                    return Err(std::io::Error::other("storage_unavailable"));
                }
                if CachedFile::of(&after) != fingerprint {
                    return Ok(None);
                }
                if self.cached_digest(path, &fingerprint).as_deref() != Some(&digest) {
                    return Ok(None);
                }
                digest
            }
        };
        let file = Arc::new(file);
        if let Some(files) = self.pinned_scope(path) {
            OpenBlobs::shared().insert_if_current(
                files.owner_id,
                path.to_owned(),
                Arc::new(OpenBlob {
                    file: file.clone(),
                    fingerprint,
                    digest: digest.clone(),
                    accessed: AtomicBool::new(false),
                }),
                &self.shared.cache_epoch,
                cache_epoch,
                &files.active_pins,
            );
        }
        #[cfg(test)]
        self.shared.test.verified_read.wait_once().await;
        Ok(Some((file, metadata, digest)))
    }

    fn blob_meta(location: &Path, metadata: &std::fs::Metadata) -> Result<ObjectMeta> {
        Ok(ObjectMeta {
            location: location.clone(),
            last_modified: metadata.modified().map_err(|_| Self::failure())?.into(),
            size: metadata.len(),
            e_tag: Some(fyrr_storage::local_file_e_tag(metadata)),
            version: None,
        })
    }

    fn blob_result(
        location: &Path,
        options: GetOptions,
        file: Arc<std::fs::File>,
        metadata: std::fs::Metadata,
    ) -> Result<GetResult> {
        let meta = Self::blob_meta(location, &metadata)?;
        let range = match options.range {
            Some(range) => range.as_range(meta.size).map_err(|source| Error::Generic {
                store: "fyrr immutable mirror",
                source: Box::new(source),
            })?,
            None => 0..meta.size,
        };
        let payload = if options.head || range.start == range.end {
            GetResultPayload::Stream(futures::stream::empty().boxed())
        } else {
            let len = range.end.saturating_sub(range.start);
            let inline = if len <= Self::INLINE_READ_LIMIT {
                usize::try_from(len)
                    .ok()
                    .and_then(|size| Self::try_read_nowait(&file, range.start, size))
            } else {
                None
            };
            if let Some(bytes) = inline {
                GetResultPayload::Stream(
                    futures::stream::once(futures::future::ready(Ok(bytes))).boxed(),
                )
            } else {
                let end = range.end;
                let stream =
                    futures::stream::unfold(Some((file, range.start)), move |state| async move {
                        let (file, offset) = state?;
                        if offset >= end {
                            return None;
                        }
                        let want =
                            usize::try_from((end - offset).min(Self::OFF_RUNTIME_CHUNK_LIMIT))
                                .unwrap_or(Self::OFF_RUNTIME_CHUNK_BYTES);
                        let handle = file.clone();
                        let read = tokio::task::spawn_blocking(move || {
                            let mut buf = vec![0u8; want];
                            std::os::unix::fs::FileExt::read_exact_at(&*handle, &mut buf, offset)
                                .map(|()| axum::body::Bytes::from(buf))
                        })
                        .await;
                        match read {
                            Ok(Ok(bytes)) => {
                                let next = offset.saturating_add(bytes.len() as u64);
                                Some((Ok(bytes), Some((file, next))))
                            }
                            _ => Some((Err(Self::failure()), None)),
                        }
                    });
                GetResultPayload::Stream(stream.fuse().boxed())
            }
        };
        Ok(GetResult {
            payload,
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn file_fingerprint(path: &std::path::Path) -> std::io::Result<Option<CachedFile>> {
        match std::fs::symlink_metadata(path) {
            Ok(meta) if Self::owned_private_file(&meta) => Ok(Some(CachedFile::of(&meta))),
            Ok(_) => Err(std::io::Error::other("storage_unavailable")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    fn verified_file_blocking(
        &self,
        path: &std::path::Path,
        fingerprint: &CachedFile,
        checksum: Option<&CachedFile>,
    ) -> std::io::Result<Option<Arc<str>>> {
        let file = Self::private_file(path, false)?;
        if CachedFile::of(&file.metadata()?) != *fingerprint {
            return Ok(None);
        }
        let proof = match Self::private_file(&path.with_extension("checksum"), false) {
            Ok(mut proof) => {
                let meta = proof.metadata()?;
                // A 64-byte legacy flat-SHA256 `.checksum` fails this length check
                // cleanly and triggers a verified re-download.
                if meta.len() != crate::file_digest::DIGEST_LEN as u64
                    || Some(&CachedFile::of(&meta)) != checksum
                {
                    return Ok(None);
                }
                // A proof that cannot be read is an error, not a mismatch:
                // only a computed digest that differs condemns the blob.
                let mut text = Vec::new();
                let read = proof.read_to_end(&mut text);
                #[cfg(test)]
                let read = if self.shared.test.checksum_read_fails.load(Ordering::Relaxed) {
                    Err(std::io::Error::other("injected read error"))
                } else {
                    read
                };
                read?;
                text
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        #[cfg(test)]
        self.shared.test.digests.fetch_add(1, Ordering::SeqCst);
        // An older mirror acquires a missing proof on its first full check.
        let mut hash = proof::Hash::new(fingerprint.size, || {
            path.with_extension("proof").symlink_metadata().is_err()
        });
        let reader = &file;
        #[cfg(test)]
        let reader = InterruptedOnce {
            file: reader,
            pending: self
                .shared
                .test
                .data_read_interrupted
                .swap(false, Ordering::SeqCst),
            read: false,
        };
        crate::file_digest::read_tree(&mut reader.take(fingerprint.size), &mut hash.table)?;
        if hash.table.len() != fingerprint.size {
            return Ok(None);
        }
        let (digest, parts) = hash.table.finish_sidecar();
        if proof != digest.as_bytes()
            || CachedFile::of(&file.metadata()?) != *fingerprint
            || Self::file_fingerprint(&path.with_extension("checksum"))?.as_ref() != checksum
        {
            return Ok(None);
        }
        let digest: Arc<str> = digest.into();
        self.shared
            .verified
            .write()
            .expect("verified lock")
            .insert(path.to_owned(), (fingerprint.clone(), digest.clone()));
        if let Some(parts) = parts {
            self.save_proof(path, parts, None, fingerprint);
        }
        Ok(Some(digest))
    }
    /// Verifies that `path` matches its `<stem>.checksum` page-tree digest and
    /// returns that digest (`Ok(None)` when absent or corrupt).
    async fn verify_blob_digest(
        &self,
        path: &std::path::Path,
    ) -> std::io::Result<Option<Arc<str>>> {
        loop {
            let Some(fingerprint) = Self::file_fingerprint(path)? else {
                return Ok(None);
            };
            // The common immutable-file hit never enters the blocking pool.
            if let Some(digest) = self.cached_digest(path, &fingerprint) {
                return Ok(Some(digest));
            }
            let checksum = Self::file_fingerprint(&path.with_extension("checksum"))?;
            let key = std::path::absolute(path)?;
            let (mut receiver, same_fingerprint) = {
                let pool = Verifications::shared();
                let mut files = crate::sync::lock(&pool.files);
                let existing = files.get(&key).and_then(|v| {
                    let same = v.file == fingerprint && v.checksum == checksum;
                    if same || v.result.borrow().is_none() {
                        Some((v.result.clone(), same))
                    } else {
                        None
                    }
                });
                if let Some(existing) = existing {
                    existing
                } else {
                    files.remove(&key);
                    let (sender, receiver) = tokio::sync::watch::channel(None);
                    let (mine, key_of_task) = (receiver.clone(), key.clone());
                    files.insert(
                        key,
                        Verification {
                            file: fingerprint.clone(),
                            checksum: checksum.clone(),
                            result: receiver.clone(),
                        },
                    );
                    let mirror = self.clone();
                    let path = path.to_owned();
                    let fingerprint = fingerprint.clone();
                    let checksum = checksum.clone();
                    // This task, and then the blocking task, own the work. Dropping
                    // a caller cannot release the permit or launch another hash.
                    tokio::spawn(async move {
                        let Ok(permit) = pool.permits.clone().acquire_owned().await else {
                            unreachable!("the shared verification pool is never closed");
                        };
                        let result = tokio::task::spawn_blocking(move || {
                            let _permit = permit;
                            mirror.verified_file_blocking(&path, &fingerprint, checksum.as_ref())
                        })
                        .await
                        .map_err(std::io::Error::other)
                        .and_then(|r| r)
                        .map_err(Arc::new);
                        // Remove `Ok(Some(_))` (cached in `self.shared.verified`) and
                        // `Err` (transient) before waking waiters. Keep `Ok(None)`
                        // for the same corrupt `(fingerprint, checksum)` so `populate`
                        // does not re-hash under the global lock.
                        if !matches!(result, Ok(None)) {
                            let mut files = crate::sync::lock(&pool.files);
                            if files
                                .get(&key_of_task)
                                .is_some_and(|v| v.result.same_channel(&mine))
                            {
                                files.remove(&key_of_task);
                            }
                        }
                        sender.send_replace(Some(result));
                    });
                    (receiver, true)
                }
            };
            while receiver.borrow().is_none() {
                receiver.changed().await.map_err(std::io::Error::other)?;
            }
            // A caller for a replacement joins the old task, then verifies the
            // new fingerprint rather than accepting an old result for new bytes.
            if !same_fingerprint
                || Self::file_fingerprint(path)?.as_ref() != Some(&fingerprint)
                || Self::file_fingerprint(&path.with_extension("checksum"))? != checksum
            {
                continue;
            }
            let Some(result) = receiver.borrow().clone() else {
                unreachable!("the verification task has completed");
            };
            if let Ok(Some(digest)) = &result {
                self.shared
                    .verified
                    .write()
                    .expect("verified lock")
                    .insert(path.to_owned(), (fingerprint, digest.clone()));
            }
            return result.map_err(std::io::Error::other);
        }
    }
    /// Verifies that `path` matches its `<stem>.checksum` page-tree digest and,
    /// when `expected_digest` (or this handle's manifest) states a digest for it,
    /// that the verified digest matches.
    async fn verified_file(
        &self,
        path: &std::path::Path,
        expected_digest: Option<&str>,
    ) -> std::io::Result<bool> {
        let expected = expected_digest.or_else(|| self.manifest_digest(path));
        Ok(self
            .verify_blob_digest(path)
            .await?
            .is_some_and(|digest| expected.is_none_or(|expected| digest.as_ref() == expected)))
    }
    /// Files filled at once by `prewarm`. A download streams its body to disk in
    /// chunks, so one in-flight fill holds a few buffers and a file of its own
    /// size, not the object. Sixteen streams are within what one host's
    /// network sustains (about 27 MB/s each was measured for a single stream) and
    /// within the bounded S3 client pool. The byte budget does not depend on this
    /// number: every fill reserves its length under the global locks first.
    const PREWARM_CONCURRENCY: usize = 16;

    /// Fill and verify every manifest file. At most `PREWARM_CONCURRENCY` files
    /// are filled at once. While a request holds a pin of this mirror, no
    /// download of a missing file starts: the request reads in pages, and
    /// warming stops with `Busy` once its in-flight fills finish, to run again
    /// later. New downloads of at least 1 MiB keep their slot through local
    /// writeback, after publication. The first failure stops new fills and
    /// in-flight fills finish. Fills reserve their bytes
    /// in the order their responses arrive, so under a tight budget a later
    /// file can take the room of an earlier one: a capacity failure may then
    /// be a consequence of another failure in the same batch. A failure other
    /// than capacity is therefore reported first; within one kind, the file
    /// earliest in manifest order.
    pub(crate) async fn prewarm(
        &self,
        store: Arc<dyn ObjectStore>,
        files: &[fyrr_core::envelope::FileRef],
    ) -> Result<(), ReaderError> {
        self.prewarm_with(store, files, true).await
    }
    async fn prewarm_with(
        &self,
        store: Arc<dyn ObjectStore>,
        files: &[fyrr_core::envelope::FileRef],
        warming: bool,
    ) -> Result<(), ReaderError> {
        let (prefix, root) = self
            .shared
            .dataset_cache_key
            .get()
            .ok_or(StorageUnavailable)?;
        let store = self.wrapped(prefix, store);
        let mut pending = files.iter().enumerate();
        let mut running = futures::stream::FuturesUnordered::new();
        // Ordered by (capacity failure, manifest index); the smallest wins.
        let mut first: Option<((bool, usize), ReaderError)> = None;
        loop {
            // A file without room stops warming, which evicts for later files
            // in vain; a fill that only takes free room goes on to the files
            // after it, which may fit.
            while first
                .as_ref()
                .is_none_or(|((capacity, _), _)| !warming && *capacity)
                && running.len() < Self::PREWARM_CONCURRENCY
                && let Some((index, file)) = pending.next()
            {
                if warming && self.requests() > 0 && !self.holds(prefix, root, file) {
                    // After every other failure, capacity included: it only
                    // means later.
                    first = Some(((true, usize::MAX), Busy));
                    break;
                }
                running.push(self.prewarm_file(&store, prefix, root, index, file, warming));
            }
            let Some((index, result)) = running.next().await else {
                break;
            };
            if let Err(error) = result {
                let rank = (error == MirrorCapacityExhausted, index);
                if first.as_ref().is_none_or(|(earlier, _)| rank < *earlier) {
                    first = Some((rank, error));
                }
            }
        }
        first.map_or(Ok(()), |(_, error)| Err(error))
    }
    /// Requests that hold a pin of this mirror now.
    pub(crate) fn requests(&self) -> usize {
        self.shared.requests.load(Ordering::Acquire)
    }
    /// Whether a complete copy of `file` is here: filling it verifies the
    /// copy and downloads nothing.
    fn holds(&self, prefix: &str, root: &str, file: &fyrr_core::envelope::FileRef) -> bool {
        self.resolve_blob(prefix, &format!("{root}/{}", file.path))
            .is_some_and(|blob| blob.whole().symlink_metadata().is_ok())
    }
    /// `prewarm` that reserves each missing file's room before any request,
    /// without evicting: a file the mirror has no room for costs no request and
    /// no head, and is left to be read in pages. For a caller that reads all of
    /// the files anyway and can read pages instead. A request fills through
    /// it, so requests do not stop it.
    pub(crate) async fn prewarm_if_room(
        &self,
        store: Arc<dyn ObjectStore>,
        files: &[fyrr_core::envelope::FileRef],
    ) -> Result<(), ReaderError> {
        self.prewarm_with(store, files, false).await
    }
    async fn prewarm_file(
        &self,
        store: &MirrorStore,
        prefix: &str,
        root: &str,
        index: usize,
        file: &fyrr_core::envelope::FileRef,
        evict: bool,
    ) -> (usize, Result<(), ReaderError>) {
        (
            index,
            self.fill_file(store, prefix, root, file, evict).await,
        )
    }
    async fn fill_file(
        &self,
        store: &MirrorStore,
        prefix: &str,
        root: &str,
        file: &fyrr_core::envelope::FileRef,
        evict: bool,
    ) -> Result<(), ReaderError> {
        // `root` is the text of an object path: `Path::from` would encode it again.
        let path = Path::parse(format!("{root}/{}", file.path)).map_err(|_| StorageUnavailable)?;
        let result = store
            .fill(&path, file.size_bytes, &file.digest, evict)
            .await
            .map_err(|_| StorageUnavailable)?;
        if result.meta.size != file.size_bytes {
            return Err(StorageUnavailable);
        }
        let blob = self
            .resolve_blob(prefix, path.as_ref())
            .ok_or(StorageUnavailable)?;
        if !self
            .verified_file(blob.whole(), Some(&file.digest))
            .await
            .map_err(|_| StorageUnavailable)?
        {
            return Err(MirrorCapacityExhausted);
        }
        Ok(())
    }
    fn readonly() -> Error {
        Error::NotSupported {
            source: "reader store is read-only".into(),
        }
    }
    fn immutable(&self, path: &Path) -> bool {
        if self.prefix == "control" {
            return false;
        }
        let path = path.as_ref();
        if let Some((_, root)) = self.shared.dataset_cache_key.get() {
            return path
                .strip_prefix(root)
                .and_then(|relative| relative.strip_prefix('/'))
                .is_some_and(fyrr_core::layout::NamespaceLayout::immutable_relative_path);
        }
        fyrr_core::layout::NamespaceLayout::immutable_native_path(path)
    }
}

mod backend;
mod proof;
mod range;
mod watch;

/// A file read whose second read is interrupted once, for tests.
#[cfg(test)]
struct InterruptedOnce<'a> {
    file: &'a std::fs::File,
    pending: bool,
    read: bool,
}
#[cfg(test)]
impl Read for InterruptedOnce<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.pending && self.read {
            self.pending = false;
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        self.read = true;
        self.file.read(buffer)
    }
}

#[cfg(test)]
mod sim_tests;

#[cfg(test)]
mod tests;
