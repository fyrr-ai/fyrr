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
use std::collections::BTreeMap;
use std::fmt::{Display, Formatter};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

/// One handle on a mirror: the Lance wrapper factory, a per-publication
/// mirror, or a store wrapped for one Lance object store. Every handle on a
/// mirror shares its [`Shared`] state; a handle holds only what tells it apart.
#[derive(Debug, Clone)]
pub struct MirrorStore {
    shared: Arc<Shared>,
    counters: Arc<std::sync::RwLock<Arc<IoCounters>>>,
    target: Option<Arc<dyn ObjectStore>>,
    prefix: String,
    /// The content publication that version manifest entries are bound to.
    publication: Option<String>,
    /// The version manifests of that publication, relative to the dataset root.
    version_manifests: Option<Arc<std::collections::BTreeSet<String>>>,
    /// The files of that publication, by blob name: what each must be.
    files: Option<Arc<BTreeMap<String, Expected>>>,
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

/// The state every handle on one mirror shares.
#[derive(Debug)]
struct Shared {
    #[cfg(test)]
    sample_read: Arc<crate::serve::TestGate>,
    /// Holds a read after its blob opened, for tests.
    #[cfg(test)]
    verified_read: Arc<crate::serve::TestGate>,
    #[cfg(test)]
    sweep_runs: Arc<AtomicU64>,
    #[cfg(test)]
    room_probes: Arc<RoomProbes>,
    /// Holds the next write of a download until released, for tests.
    #[cfg(test)]
    write_hold: Arc<WriteHold>,
    /// Holds the next sweep or eviction walk of the directory, for tests.
    #[cfg(test)]
    walk_hold: Arc<WriteHold>,
    /// The nodes of complete files built again, for tests.
    #[cfg(test)]
    rebuilds: AtomicU64,
    /// Fails the next read of a build of nodes as interrupted, for tests.
    #[cfg(test)]
    interrupt_rebuild: Arc<AtomicBool>,
    /// Holds the next build of nodes once its room is reserved, for tests.
    #[cfg(test)]
    rebuild_hold: crate::serve::TestGate,
    /// Removes the nodes of the next download once it is published, before
    /// it is opened, for tests.
    #[cfg(test)]
    unpublish_nodes: AtomicBool,
    /// Downloads that found their nodes gone once published, for tests.
    #[cfg(test)]
    published_misses: AtomicU64,
    /// The pages read from complete files, for tests.
    #[cfg(test)]
    pages_read: AtomicU64,
    /// Fails the next verified read of a complete file with an I/O error,
    /// for tests.
    #[cfg(test)]
    fail_verified_read: AtomicBool,
    /// Changes a byte of the nodes of the next download once it is
    /// published, before it is opened, for tests.
    #[cfg(test)]
    alter_published_nodes: AtomicBool,
    /// Callers that joined a build of nodes already running, for tests.
    #[cfg(test)]
    joins: AtomicU64,
    /// Copies hashed whole against a digest, for tests.
    #[cfg(test)]
    digests: AtomicU64,
    directory: PathBuf,
    max_bytes: u64,
    /// A data file up to this size is downloaded whole on its first read.
    whole_bytes: u64,
    oversized: std::sync::Mutex<std::collections::BTreeSet<PathBuf>>,
    /// The in-process lock of the directory, shared by every mirror kept
    /// there and taken before the host lock: tasks of one process queue here,
    /// and only processes poll the `flock`.
    lock: Arc<tokio::sync::Mutex<()>>,
    /// Times the host lock was found held and polled again, for tests.
    #[cfg(test)]
    host_polls: Arc<AtomicU64>,
    totals: IoCounters,
    reported: Arc<ReportedBytes>,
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
    /// Complete copies without valid nodes hashed whole up to a digest by
    /// this mirror, by blob path, with the digest: served as they are while
    /// they stay as they were then.
    verified: std::sync::Mutex<BTreeMap<PathBuf, (CachedFile, String)>>,
    /// Complete copies checked whole in this process, by blob path, with
    /// their nodes as they were then: a prewarm that finds both unchanged
    /// does not read the copy again.
    checked_whole: std::sync::Mutex<BTreeMap<PathBuf, (CachedFile, CachedFile)>>,
    /// Requests that hold a pin of this mirror now. Warming downloads nothing
    /// while one runs, so that its copies do not take the bandwidth and the
    /// disk the request reads from.
    requests: tokio::sync::watch::Sender<usize>,
}

/// Holds the next write of a download, or with `publication` its next
/// publication once its nodes are written, on the thread that does it,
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
        let release = crate::sync::lock(&self.release).take();
        if let Some(release) = release {
            self.entered.store(true, Ordering::SeqCst);
            let _ = release.recv();
        }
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

/// What a file was when it was looked at: a new inode, length or timestamp
/// tells a changed file apart.
#[derive(Debug, Clone, PartialEq, Eq)]
struct CachedFile {
    inode: u64,
    size: u64,
    modified: (i64, i64),
    changed: (i64, i64),
}
impl CachedFile {
    fn of(meta: &std::fs::Metadata) -> Self {
        Self {
            inode: meta.ino(),
            size: meta.len(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
        }
    }
}

/// How a build of a complete file's nodes ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Rebuilt {
    /// The nodes are there, or the file changed meanwhile: open it again.
    Again,
    /// The file is gone, or its bytes are not the digest's: take the miss
    /// path.
    Miss,
    /// No room for the nodes: the copy is checked whole instead.
    NoRoom,
}

type RebuildResult = std::result::Result<Rebuilt, Arc<std::io::Error>>;
/// The end of a build, once it is known.
type RebuildEnd = tokio::sync::watch::Receiver<Option<RebuildResult>>;

/// Builds of nodes in flight in this process, by blob and digest. A build
/// owns its work, so a caller that leaves neither stops it nor starts
/// another; at most two hash at once.
struct Rebuilds {
    permits: Arc<tokio::sync::Semaphore>,
    running: std::sync::Mutex<BTreeMap<(PathBuf, String), RebuildEnd>>,
}
/// The entry of a build in flight, removed when its task ends.
struct RebuildEntry {
    key: (PathBuf, String),
    end: RebuildEnd,
}
impl Drop for RebuildEntry {
    fn drop(&mut self) {
        let mut running = crate::sync::lock(&Rebuilds::shared().running);
        if running
            .get(&self.key)
            .is_some_and(|end| end.same_channel(&self.end))
        {
            running.remove(&self.key);
        }
    }
}
impl Rebuilds {
    const LIMIT: usize = 2;
    fn shared() -> &'static Self {
        static SHARED: std::sync::OnceLock<Rebuilds> = std::sync::OnceLock::new();
        SHARED.get_or_init(|| Self {
            permits: Arc::new(tokio::sync::Semaphore::new(Self::LIMIT)),
            running: std::sync::Mutex::default(),
        })
    }
}

type VerificationResult = std::result::Result<bool, Arc<std::io::Error>>;

// Process-wide work ownership survives cancellation of every waiting caller.
struct Verification {
    file: CachedFile,
    digest: String,
    result: tokio::sync::watch::Receiver<Option<VerificationResult>>,
}
/// Whole checks of copies without valid nodes in flight in this process, by
/// blob path, as main checks a copy against its checksum.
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
    fn forget(path: &std::path::Path) {
        if let Ok(path) = std::path::absolute(path) {
            let mut files = crate::sync::lock(&Self::shared().files);
            // A replacement must join an old hash until its blocking task ends.
            if files
                .get(&path)
                .is_some_and(|v| v.result.borrow().is_some())
            {
                files.remove(&path);
            }
        }
    }
}

/// A complete file opened with nodes whose trailer names its length and the
/// digest it is read against, or without them once checked whole.
#[derive(Debug)]
struct Opened {
    path: PathBuf,
    blob: std::fs::File,
    /// None for a copy without valid nodes, checked whole.
    nodes: Option<std::fs::File>,
    metadata: std::fs::Metadata,
    digest: String,
}
impl Opened {
    /// The copy and its nodes as they are now.
    fn fingerprints(&self) -> Option<(CachedFile, CachedFile)> {
        let blob = self.blob.metadata().ok()?;
        let nodes = self.nodes.as_ref()?.metadata().ok()?;
        Some((CachedFile::of(&blob), CachedFile::of(&nodes)))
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
}
impl DownloadLock {
    async fn finish(mut self) -> std::io::Result<()> {
        let _lock = self.mirror.shared.lock.lock().await;
        let _host = self.mirror.host_lock().await?;
        MirrorStore::remove_partial(&self.path.with_extension("partial"))?;
        MirrorStore::remove_partial(&self.path.with_extension("npartial"))?;
        MirrorStore::remove_partial(&self.path)?;
        drop(self.file.take());
        Ok(())
    }
}
impl Drop for DownloadLock {
    fn drop(&mut self) {
        let Some(file) = self.file.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let mirror = self.mirror.clone();
            let path = self.path.clone();
            // Cancellation retains exclusion until cleanup owns the global lock.
            runtime.spawn(async move {
                let _file = file;
                let _lock = mirror.shared.lock.lock().await;
                if let Ok(_host) = mirror.host_lock().await {
                    let _ = MirrorStore::remove_partial(&path.with_extension("partial"));
                    let _ = MirrorStore::remove_partial(&path.with_extension("npartial"));
                    let _ = MirrorStore::remove_partial(&path);
                }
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
        self.lease.mirror.shared.requests.send_modify(|n| *n -= 1);
        let final_pin = {
            // Serialize refcount inspection and close with release() and other
            // request drops, so concurrent final drops cannot miss one another.
            let holder = crate::sync::lock(&self.lease.holder);
            let final_pin = holder.is_none()
                && self
                    .holder
                    .as_ref()
                    .is_some_and(|file| Arc::strong_count(file) == 1);
            drop(self.holder.take());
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
        self.mirror.shared.requests.send_modify(|n| *n += 1);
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
        crate::sync::lock(&self.holder).take();
        // Preserve the current publication's warm cache across a standalone CLI
        // exit. A version switch still has another live pin; expiry always evicts.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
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
            && meta.uid() == rustix::process::getuid().as_raw()
            && meta.permissions().mode() & 0o077 == 0
    }
    fn cache_name(name: &str, suffix: &str) -> bool {
        name.strip_suffix(suffix)
            .is_some_and(|hash| hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()))
    }
    /// A partial complete file or partial nodes: alive while its download
    /// lock is held, and counted at its full length.
    fn partial_name(name: &str) -> bool {
        Self::cache_name(name, ".partial") || Self::cache_name(name, ".npartial")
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
    pub(crate) fn private_directory(directory: &std::path::Path) -> std::io::Result<()> {
        match std::fs::symlink_metadata(directory) {
            Ok(meta)
                if meta.is_dir()
                    && !meta.file_type().is_symlink()
                    && meta.uid() == rustix::process::getuid().as_raw()
                    && meta.permissions().mode() & 0o077 == 0 =>
            {
                Ok(())
            }
            Ok(_) => Err(std::io::Error::other("storage_unavailable")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                std::fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(directory)?;
                Self::private_directory(directory)
            }
            Err(error) => Err(error),
        }
    }
    pub fn new(directory: PathBuf, max_bytes: u64) -> Result<Self, ReaderError> {
        Self::private_directory(&directory).map_err(|_| StorageUnavailable)?;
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
                let name = entry.file_name().to_string_lossy().into_owned();
                if Self::partial_name(&name) {
                    Self::remove_idle_partial(&entry.path()).map_err(|_| StorageUnavailable)?;
                }
                if Self::cache_name(&name, ".download") {
                    Self::remove_idle_download(&entry.path()).map_err(|_| StorageUnavailable)?;
                }
                if Self::cache_name(&name, ".nodes") {
                    Self::remove_orphan_nodes(&entry.path()).map_err(|_| StorageUnavailable)?;
                }
                // The proofs of an earlier format: nodes replace them.
                if Self::cache_name(&name, ".checksum") {
                    Self::remove_partial(&entry.path()).map_err(|_| StorageUnavailable)?;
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
        Ok(Self {
            shared: Arc::new(Shared {
                #[cfg(test)]
                sample_read: Arc::default(),
                #[cfg(test)]
                verified_read: Arc::default(),
                #[cfg(test)]
                sweep_runs: Arc::default(),
                #[cfg(test)]
                room_probes: Arc::default(),
                #[cfg(test)]
                write_hold: Arc::default(),
                #[cfg(test)]
                walk_hold: Arc::default(),
                #[cfg(test)]
                rebuilds: AtomicU64::default(),
                #[cfg(test)]
                interrupt_rebuild: Arc::default(),
                #[cfg(test)]
                rebuild_hold: crate::serve::TestGate::default(),
                #[cfg(test)]
                unpublish_nodes: AtomicBool::default(),
                #[cfg(test)]
                published_misses: AtomicU64::default(),
                #[cfg(test)]
                pages_read: AtomicU64::default(),
                #[cfg(test)]
                fail_verified_read: AtomicBool::default(),
                #[cfg(test)]
                alter_published_nodes: AtomicBool::default(),
                #[cfg(test)]
                joins: AtomicU64::default(),
                #[cfg(test)]
                digests: AtomicU64::default(),
                directory,
                max_bytes,
                whole_bytes: range::WHOLE_FILE_BYTES,
                oversized: std::sync::Mutex::default(),
                lock,
                #[cfg(test)]
                host_polls: Arc::default(),
                totals: IoCounters::default(),
                reported,
                usage,
                dataset_cache_key: std::sync::OnceLock::new(),
                claims,
                verified_pages: std::sync::Mutex::default(),
                verified: std::sync::Mutex::default(),
                checked_whole: std::sync::Mutex::default(),
                requests: tokio::sync::watch::Sender::new(0),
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
        let key = self.shared.dataset_cache_key.get().cloned();
        let Some((prefix, root)) = key else {
            bound.files = None;
            return bound;
        };
        let files = files
            .iter()
            .map(|file| {
                let name = self.blob_name(&prefix, &format!("{root}/{}", file.path))?;
                let expected = Expected {
                    size: file.size_bytes,
                    digest: file.digest.clone(),
                };
                Some((name, expected))
            })
            .collect::<Option<BTreeMap<_, _>>>();
        bound.files = files.map(Arc::new);
        bound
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
        loop {
            {
                let _lock = self.shared.lock.lock().await;
                let _host = self.host_lock().await?;
                let file = Self::private_file(&path, true)?;
                match file.try_lock() {
                    Ok(()) => {
                        return Ok(DownloadLock {
                            mirror: self.clone(),
                            path,
                            file: Some(file),
                        });
                    }
                    Err(std::fs::TryLockError::WouldBlock) => {}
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
                    self.shared.host_polls.fetch_add(1, Ordering::SeqCst);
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
    fn live_files(&self) -> std::io::Result<std::collections::BTreeSet<String>> {
        Ok(self.live_leases()?.0)
    }
    /// The files pinned by live leases, and the leases that pin them.
    fn live_leases(&self) -> std::io::Result<(std::collections::BTreeSet<String>, Vec<PathBuf>)> {
        let mut live = std::collections::BTreeSet::new();
        let mut leases = Vec::new();
        for entry in std::fs::read_dir(&self.shared.directory)? {
            let entry = entry?;
            // A partial that a cancelled download removed may be gone by now.
            let meta = match std::fs::symlink_metadata(entry.path()) {
                Ok(meta) => meta,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if !Self::owned_private_file(&meta) {
                return Err(std::io::Error::other("storage_unavailable"));
            }
            if !Self::cache_name(&entry.file_name().to_string_lossy(), ".lease") {
                continue;
            }
            let file = match Self::private_file(&entry.path(), false) {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            match file.try_lock() {
                Ok(()) => std::fs::remove_file(entry.path())?,
                Err(std::fs::TryLockError::WouldBlock) => {
                    // Immutable, derived pin inventory, never publication or authorization state.
                    let paths: Vec<String> =
                        serde_json::from_reader(std::io::BufReader::new(file))?;
                    if paths.iter().any(|p| !Self::cache_name(p, ".blob")) {
                        return Err(std::io::Error::other("storage_unavailable"));
                    }
                    live.extend(paths);
                    leases.push(entry.path());
                }
                Err(std::fs::TryLockError::Error(error)) => return Err(error),
            }
        }
        Ok((live, leases))
    }
    /// Pins the files of this handle's publication.
    pub(crate) async fn pin(self: &Arc<Self>) -> std::io::Result<Arc<MirrorLease>> {
        static SERIAL: AtomicU64 = AtomicU64::new(0);

        let _lock = self.shared.lock.lock().await;
        let _host = self.host_lock().await?;
        let files = self
            .files
            .clone()
            .ok_or_else(|| std::io::Error::other("storage_unavailable"))?;
        let blobs: Vec<_> = files.keys().cloned().collect();
        // Names are unique per write, so two pins that state different files
        // for one name contradict each other: the second is refused.
        let mut claims = crate::sync::lock(&self.shared.claims);
        if let Some(name) = files
            .iter()
            .find(|(name, expected)| claims.get(*name).is_some_and(|c| c != *expected))
            .map(|(name, _)| name)
        {
            Self::pin_conflict(name);
            return Err(std::io::Error::other("storage_unavailable"));
        }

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
        holder.lock()?;
        // Read only while this process holds its lock; after a crash the lock
        // is gone and the lease with it, so it needs no sync.
        serde_json::to_writer(&mut holder, &blobs)?;
        claims.extend(
            files
                .iter()
                .map(|(name, expected)| (name.clone(), expected.clone())),
        );
        drop(claims);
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
    pub(crate) async fn evict_unpinned(&self) -> std::io::Result<()> {
        self.sweep(false).await
    }
    async fn sweep(&self, preserve_last_cache: bool) -> std::io::Result<()> {
        #[cfg(test)]
        self.shared.sweep_runs.fetch_add(1, Ordering::SeqCst);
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
        self.shared.walk_hold.wait(false);
        let allowed = self.live_files()?;
        crate::sync::lock(&self.shared.claims).retain(|name, _| allowed.contains(name));
        if preserve_last_cache && allowed.is_empty() {
            return Ok(());
        }
        let named = |blob: &PathBuf| {
            blob.file_name()
                .is_some_and(|name| allowed.contains(name.to_string_lossy().as_ref()))
        };
        crate::sync::lock(&self.shared.verified_pages).retain(|blob, _| named(blob));
        crate::sync::lock(&self.shared.checked_whole).retain(|blob, _| named(blob));
        crate::sync::lock(&self.shared.verified).retain(|blob, _| named(blob));
        let mut expired = std::collections::BTreeSet::new();
        let mut expired_pages = std::collections::BTreeSet::new();
        for entry in std::fs::read_dir(&self.shared.directory)? {
            let entry = entry?;
            let name = entry.file_name().to_string_lossy().to_string();
            if (Self::cache_name(&name, ".sparse") || Self::cache_name(&name, ".map"))
                && !allowed.contains(&format!("{}.blob", &name[..64]))
            {
                expired_pages.insert(entry.path().with_extension("blob"));
            }
            // A per-object lock protects active downloads outside the global lock.
            if Self::partial_name(&name) {
                Self::remove_idle_partial(&entry.path())?;
            }
            if Self::cache_name(&name, ".download") {
                Self::remove_idle_download(&entry.path())?;
            }
            if Self::cache_name(&name, ".nodes") {
                Self::remove_orphan_nodes(&entry.path())?;
            }
            if Self::cache_name(&name, ".blob") && !allowed.contains(&name) {
                expired.insert(entry.path());
            }
        }
        for file in expired {
            if let Ok(meta) = std::fs::symlink_metadata(&file) {
                if !Self::owned_private_file(&meta) {
                    return Err(std::io::Error::other("storage_unavailable"));
                }
                std::fs::remove_file(&file)?;
            }
            Verifications::forget(&file);
            Self::remove_partial(&file.with_extension("nodes"))?;
        }
        for blob in expired_pages {
            self.remove_pages(&blob)?;
        }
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
    /// Removes nodes whose blob is not there: ones a process renamed before
    /// it died, before it renamed the blob. Both renames happen under the
    /// global locks, which the caller holds, so no live download leaves them.
    fn remove_orphan_nodes(nodes: &std::path::Path) -> std::io::Result<()> {
        match std::fs::symlink_metadata(nodes.with_extension("blob")) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                Self::remove_partial(nodes)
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
    /// The gate a test holds a sampled read at.
    #[cfg(test)]
    pub(crate) fn sample_read(&self) -> Arc<crate::serve::TestGate> {
        self.shared.sample_read.clone()
    }
    /// Separate a worker's counters while sharing the immutable-file miss lock.
    pub fn worker(&self) -> Self {
        let mut worker = self.clone();
        worker.counters = Arc::default();
        worker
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
    /// A complete file of `path` and its nodes, if their trailer names the
    /// file's length and `digest`, or with no digest stated, any root. That
    /// only filters: every page a read serves is checked up to that root.
    /// A file without such nodes is opened only as this mirror checked it
    /// whole, against `digest` if one is stated, and unchanged since.
    /// Nothing is built or hashed here, so a caller that holds a lock may
    /// call it.
    async fn open_blob(
        &self,
        path: &std::path::Path,
        digest: Option<&str>,
    ) -> std::io::Result<Option<Opened>> {
        let open = |path: &std::path::Path| -> std::io::Result<Option<std::fs::File>> {
            let file = match std::fs::OpenOptions::new()
                .read(true)
                .custom_flags(
                    (rustix::fs::OFlags::NOFOLLOW | rustix::fs::OFlags::NONBLOCK).bits() as i32,
                )
                .open(path)
            {
                Ok(file) => file,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(error) => return Err(error),
            };
            if !Self::owned_private_file(&file.metadata()?) {
                return Err(std::io::Error::other("storage_unavailable"));
            }
            Ok(Some(file))
        };
        let Some(blob) = open(path)? else {
            return Ok(None);
        };
        let metadata = blob.metadata()?;
        if let Some(nodes) = open(&path.with_extension("nodes"))?
            && let Some(root) = nodes::trailer_root(&nodes, metadata.len())?
            && digest.is_none_or(|digest| digest == root)
        {
            #[cfg(test)]
            self.shared.verified_read.wait_once().await;
            return Ok(Some(Opened {
                path: path.to_owned(),
                blob,
                nodes: Some(nodes),
                metadata,
                digest: root,
            }));
        }
        // Missing or damaged nodes, or nodes of another digest, are no nodes.
        let now = CachedFile::of(&metadata);
        let checked = crate::sync::lock(&self.shared.verified)
            .get(path)
            .filter(|(then, named)| *then == now && digest.is_none_or(|digest| digest == named))
            .map(|(_, named)| named.clone());
        Ok(checked.map(|digest| Opened {
            path: path.to_owned(),
            blob,
            nodes: None,
            metadata,
            digest,
        }))
    }

    /// [`Self::open_blob`], after building the nodes of a complete file of
    /// `size` bytes that has none valid, once: only for a stated digest and
    /// size, and only by a caller that holds no lock. Without room for the
    /// nodes, the file is checked whole instead, as main checks a copy.
    async fn open_or_rebuild(
        &self,
        path: &std::path::Path,
        digest: Option<&str>,
        size: Option<u64>,
    ) -> std::io::Result<Option<Opened>> {
        let mut built = false;
        loop {
            if let Some(opened) = self.open_blob(path, digest).await? {
                return Ok(Some(opened));
            }
            let (Some(digest), Some(size), false) = (digest, size, built) else {
                return Ok(None);
            };
            if !Self::file_fingerprint(path)?.is_some_and(|file| file.size == size) {
                return Ok(None);
            }
            built = true;
            match self.rebuild(path, digest, size).await? {
                Rebuilt::Again => {}
                Rebuilt::Miss => return Ok(None),
                Rebuilt::NoRoom => {
                    if !self.verified_file(path, digest).await? {
                        return Ok(None);
                    }
                }
            }
        }
    }

    /// Builds the nodes of the complete file at `path` from its bytes, once
    /// per file and digest at a time in this process.
    async fn rebuild(
        &self,
        path: &std::path::Path,
        digest: &str,
        size: u64,
    ) -> std::io::Result<Rebuilt> {
        let key = (std::path::absolute(path)?, digest.to_owned());
        let mut receiver = {
            let pool = Rebuilds::shared();
            let mut running = crate::sync::lock(&pool.running);
            if let Some(receiver) = running.get(&key) {
                #[cfg(test)]
                self.shared.joins.fetch_add(1, Ordering::SeqCst);
                receiver.clone()
            } else {
                let (sender, receiver) = tokio::sync::watch::channel(None);
                running.insert(key.clone(), receiver.clone());
                let (mirror, path, digest) = (self.clone(), path.to_owned(), digest.to_owned());
                let mine = receiver.clone();
                // This task owns the build: a caller that leaves neither
                // stops it nor starts another.
                tokio::spawn(async move {
                    // Gone however the task ends: a task dropped before it
                    // sends fails its callers and leaves no entry.
                    let entry = RebuildEntry { key, end: mine };
                    let result = mirror
                        .build_nodes(&path, &digest, size)
                        .await
                        .map_err(Arc::new);
                    drop(entry);
                    sender.send_replace(Some(result));
                });
                receiver
            }
        };
        while receiver.borrow().is_none() {
            receiver.changed().await.map_err(std::io::Error::other)?;
        }
        let Some(result) = receiver.borrow().clone() else {
            unreachable!("the build has ended");
        };
        result.map_err(std::io::Error::other)
    }

    /// The build of [`Self::rebuild`]. The lock order is the download's:
    /// the stem's download lock, then the global locks, never the other way.
    async fn build_nodes(
        &self,
        path: &std::path::Path,
        digest: &str,
        size: u64,
    ) -> std::io::Result<Rebuilt> {
        let stem = self.download_lock(path).await?;
        let result = self.build_nodes_locked(path, digest, size).await;
        stem.finish().await?;
        result
    }

    async fn build_nodes_locked(
        &self,
        path: &std::path::Path,
        digest: &str,
        size: u64,
    ) -> std::io::Result<Rebuilt> {
        let failure = |_| std::io::Error::other("storage_unavailable");
        let temporary = path.with_extension("npartial");
        let (fingerprint, output) = {
            let locked = self.locked().await?;
            let Some(fingerprint) = Self::file_fingerprint(path)? else {
                return Ok(Rebuilt::Miss);
            };
            // Another build or download got there first, or the file changed.
            if fingerprint.size != size || self.open_blob(path, Some(digest)).await?.is_some() {
                return Ok(Rebuilt::Again);
            }
            Self::remove_partial(&temporary)?;
            // Nodes that do not open against the digest are none: their
            // room goes to the new ones.
            Self::remove_partial(&path.with_extension("nodes"))?;
            crate::sync::lock(&self.shared.checked_whole).remove(path);
            let need = nodes::nodes_len(size);
            // Nodes take only free room: a copy without them is served as
            // main serves one, so nothing is evicted for them.
            let (_locked, room) = self.room(locked, need, false).await.map_err(failure)?;
            if !room {
                return Ok(Rebuilt::NoRoom);
            }
            let output = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
                .open(&temporary)?;
            output.set_len(need)?;
            (fingerprint, output)
        };
        #[cfg(test)]
        {
            tests::pause("rebuilding");
            self.shared.rebuild_hold.wait_once().await;
        }
        let permit = Rebuilds::shared()
            .permits
            .clone()
            .acquire_owned()
            .await
            .map_err(std::io::Error::other)?;
        let source = path.to_owned();
        #[cfg(test)]
        let interrupt = self.shared.interrupt_rebuild.clone();
        #[cfg(test)]
        self.shared.rebuilds.fetch_add(1, Ordering::SeqCst);
        let (root, written) = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let file = Self::private_file(&source, false)?;
            #[cfg(test)]
            let file = tests::Interrupting { file, interrupt };
            let mut nodes = nodes::NodesWriter::new(output, size);
            let mut buffer = vec![0; 128 * 1024];
            let mut taken = 0;
            while taken < size {
                let length = usize::try_from(size - taken)
                    .unwrap_or(usize::MAX)
                    .min(buffer.len());
                // An interrupted read is read again at the same offset.
                file.read_exact_at(&mut buffer[..length], taken)?;
                nodes.update(&buffer[..length])?;
                taken += length as u64;
            }
            nodes.finish()
        })
        .await
        .map_err(std::io::Error::other)??;
        let _locked = self.locked().await?;
        let unchanged = Self::file_fingerprint(path)?.as_ref() == Some(&fingerprint);
        if !unchanged {
            Self::remove_partial(&temporary)?;
            return Ok(Rebuilt::Again);
        }
        if root != digest {
            // As a copy that fails main's check: the miss path replaces it.
            Self::remove_partial(&temporary)?;
            Self::digest_mismatch(path);
            return Ok(Rebuilt::Miss);
        }
        std::fs::rename(&temporary, path.with_extension("nodes"))?;
        // Every byte of it was just hashed up to the digest, as main takes a
        // download's checksum: nodes or a copy changed since are read again.
        crate::sync::lock(&self.shared.checked_whole).insert(
            path.to_owned(),
            (fingerprint, CachedFile::of(&written.metadata()?)),
        );
        Ok(Rebuilt::Again)
    }

    /// Hashes a complete file of `path` up to `digest` once, off the runtime,
    /// as main checks a copy against its checksum: one hash per file in this
    /// process, which every caller joins, each mirror keeping the verdict.
    async fn verified_file(&self, path: &std::path::Path, digest: &str) -> std::io::Result<bool> {
        loop {
            let Some(fingerprint) = Self::file_fingerprint(path)? else {
                return Ok(false);
            };
            let known = |verified: &BTreeMap<PathBuf, (CachedFile, String)>| {
                verified
                    .get(path)
                    .is_some_and(|(then, named)| *then == fingerprint && named == digest)
            };
            // The common hit never enters the blocking pool.
            if known(&crate::sync::lock(&self.shared.verified)) {
                return Ok(true);
            }
            let key = std::path::absolute(path)?;
            let (mut receiver, same_file) = {
                let pool = Verifications::shared();
                let mut files = crate::sync::lock(&pool.files);
                if let Some(v) = files.get(&key)
                    && (v.result.borrow().is_none()
                        || (v.file == fingerprint && v.digest == digest))
                {
                    (
                        v.result.clone(),
                        v.file == fingerprint && v.digest == digest,
                    )
                } else {
                    let (sender, receiver) = tokio::sync::watch::channel(None);
                    let (mine, key_of_task) = (receiver.clone(), key.clone());
                    files.insert(
                        key,
                        Verification {
                            file: fingerprint.clone(),
                            digest: digest.to_owned(),
                            result: receiver.clone(),
                        },
                    );
                    let mirror = self.clone();
                    let path = path.to_owned();
                    let fingerprint = fingerprint.clone();
                    let digest = digest.to_owned();
                    // This task, and then the blocking task, own the work. Dropping
                    // a caller cannot release the permit or launch another hash.
                    tokio::spawn(async move {
                        let Ok(permit) = pool.permits.clone().acquire_owned().await else {
                            unreachable!("the shared verification pool is never closed");
                        };
                        let result = tokio::task::spawn_blocking(move || {
                            let _permit = permit;
                            mirror.verified_file_blocking(&path, &fingerprint, &digest)
                        })
                        .await
                        .map_err(std::io::Error::other)
                        .and_then(|r| r)
                        .map_err(Arc::new);
                        // An error is no verdict on the file: it is not kept, so
                        // the next read verifies again, whoever still waits.
                        if result.is_err() {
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
            if !same_file || Self::file_fingerprint(path)?.as_ref() != Some(&fingerprint) {
                continue;
            }
            let Some(result) = receiver.borrow().clone() else {
                unreachable!("the verification task has completed");
            };
            if matches!(result, Ok(true)) {
                crate::sync::lock(&self.shared.verified)
                    .insert(path.to_owned(), (fingerprint, digest.to_owned()));
            }
            return result.map_err(std::io::Error::other);
        }
    }
    fn verified_file_blocking(
        &self,
        path: &std::path::Path,
        fingerprint: &CachedFile,
        digest: &str,
    ) -> std::io::Result<bool> {
        let mut file = Self::private_file(path, false)?;
        if CachedFile::of(&file.metadata()?) != *fingerprint {
            return Ok(false);
        }
        #[cfg(test)]
        self.shared.digests.fetch_add(1, Ordering::SeqCst);
        let mut table = fyrr_core::pages::Table::new();
        let mut buffer = vec![0; 128 * 1024];
        loop {
            let read = match std::io::Read::read(&mut file, &mut buffer) {
                Ok(0) => break,
                Ok(read) => read,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            };
            table.update(&buffer[..read]);
        }
        let matches = table.finish() == digest;
        if !matches {
            Self::digest_mismatch(path);
        }
        Ok(matches && CachedFile::of(&file.metadata()?) == *fingerprint)
    }

    /// The answer of a read of a complete file: its bytes stream in runs,
    /// each checked before it is yielded (see [`Self::verified_runs`]).
    fn blob_result(
        &self,
        location: &Path,
        options: GetOptions,
        opened: Opened,
    ) -> Result<GetResult> {
        let metadata = &opened.metadata;
        let meta = ObjectMeta {
            location: location.clone(),
            last_modified: metadata.modified().map_err(|_| Self::failure())?.into(),
            size: metadata.len(),
            e_tag: Some(crate::storage::local_file_e_tag(metadata)),
            version: None,
        };
        let range = match options.range {
            Some(range) => range.as_range(meta.size).map_err(|source| Error::Generic {
                store: "fyrr immutable mirror",
                source: Box::new(source),
            })?,
            None => 0..meta.size,
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(self.verified_runs(opened, range.clone())),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    /// Bytes `range` of an opened file, in runs of up to 64 KiB of whole
    /// pages, split where the request starts and ends. Each run takes its
    /// bytes from the small pool, is read and checked off the runtime, and
    /// gives them back before it is yielded, so a stream between runs holds
    /// nothing of the pool. A page that fails its entry drops the file and
    /// its nodes, a chunk that fails its parent the nodes alone; either ends
    /// the body with an error before that run. A copy kept without nodes is
    /// read as it is.
    fn verified_runs(
        &self,
        opened: Opened,
        range: std::ops::Range<u64>,
    ) -> BoxStream<'static, Result<axum::body::Bytes>> {
        const RUN: u64 = 64 * 1024;
        let opened = Arc::new(opened);
        let mirror = self.clone();
        let size = opened.metadata.len();
        let need = reserve::run_need(size);
        futures::stream::unfold(Some(range.start), move |next| {
            let (opened, mirror) = (opened.clone(), mirror.clone());
            let end = range.end;
            async move {
                let start = next.filter(|start| *start < end)?;
                let stop = ((start / RUN + 1) * RUN).min(end);
                // A stream between runs holds nothing of the pool.
                let permit = reserve::small_pool(need).await;
                let file = opened.clone();
                #[cfg(test)]
                let failing = mirror
                    .shared
                    .fail_verified_read
                    .swap(false, Ordering::SeqCst);
                let read = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    let mut cost = nodes::ReadCost::default();
                    let read = match &file.nodes {
                        Some(nodes) => nodes::read_verified(
                            &file.blob,
                            nodes,
                            size,
                            &file.digest,
                            start..stop,
                            &mut cost,
                        ),
                        None => nodes::read_plain(&file.blob, start..stop, &mut cost),
                    };
                    #[cfg(test)]
                    let read = if failing {
                        Err(nodes::Corrupt::Io)
                    } else {
                        read
                    };
                    (read, cost)
                })
                .await
                .map(|(read, _cost)| {
                    #[cfg(test)]
                    mirror
                        .shared
                        .pages_read
                        .fetch_add(_cost.pages, Ordering::SeqCst);
                    read
                });
                match read {
                    Ok(Ok(bytes)) => Some((Ok(bytes), Some(stop))),
                    Ok(Err(nodes::Corrupt::Page)) => {
                        mirror.drop_corrupt(&opened, true).await;
                        Some((Err(Self::failure()), None))
                    }
                    Ok(Err(nodes::Corrupt::Node)) => {
                        mirror.drop_corrupt(&opened, false).await;
                        Some((Err(Self::failure()), None))
                    }
                    _ => Some((Err(Self::failure()), None)),
                }
            }
        })
        .boxed()
    }

    /// Removes a complete file whose page failed (`page`), with its nodes,
    /// or its nodes alone whose chunk failed: only the ones read, not a copy
    /// another reader put in their place meanwhile.
    async fn drop_corrupt(&self, opened: &Opened, page: bool) {
        let Ok(_locked) = self.locked().await else {
            return;
        };
        let same = |path: &std::path::Path, file: &std::fs::File| {
            let now = path.symlink_metadata().map(|meta| meta.ino());
            file.metadata()
                .is_ok_and(|then| now.is_ok_and(|now| now == then.ino()))
        };
        if page && same(&opened.path, &opened.blob) {
            let _ = self.discard_blob(&opened.path);
        } else if !page
            && let Some(nodes) = &opened.nodes
            && same(&opened.path.with_extension("nodes"), nodes)
        {
            let _ = Self::remove_partial(&opened.path.with_extension("nodes"));
        }
    }

    fn file_fingerprint(path: &std::path::Path) -> std::io::Result<Option<CachedFile>> {
        match std::fs::symlink_metadata(path) {
            Ok(meta) if Self::owned_private_file(&meta) => Ok(Some(CachedFile::of(&meta))),
            Ok(_) => Err(std::io::Error::other("storage_unavailable")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    /// Files filled at once by `prewarm`. A download streams its body to disk in
    /// chunks, so one in-flight fill holds a few buffers and a sparse file of its
    /// own size, not the object. Sixteen streams are within what one host's
    /// network sustains (about 27 MB/s each was measured for a single stream) and
    /// within the bounded S3 client pool. The byte budget does not depend on this
    /// number: every fill reserves its length under the global locks first.
    const PREWARM_CONCURRENCY: usize = 16;

    /// Fill and verify every manifest file. At most `PREWARM_CONCURRENCY` files
    /// are filled at once. While a request holds a pin of this mirror, no
    /// download of a missing file starts: the request reads in pages, and
    /// warming stops with `Busy` once its in-flight fills finish, to run again
    /// later. The first failure stops new fills and in-flight fills finish. Fills reserve their bytes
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
        // Its fills read these files as what they state.
        let store = self.expecting(files).wrapped(prefix, store);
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
        *self.shared.requests.borrow()
    }
    /// Whether a complete copy of `file` is here: filling it verifies the
    /// copy and downloads nothing.
    fn holds(&self, prefix: &str, root: &str, file: &fyrr_core::envelope::FileRef) -> bool {
        let path = Path::from(format!("{root}/{}", file.path));
        self.blob_name(prefix, path.as_ref())
            .is_some_and(|name| self.shared.directory.join(name).symlink_metadata().is_ok())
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
        let path = Path::from(format!("{root}/{}", file.path));
        let blob = self.shared.directory.join(
            self.blob_name(prefix, path.as_ref())
                .ok_or(StorageUnavailable)?,
        );
        // A copy found damaged is dropped by its check; the second round
        // reads it again whole.
        for _ in 0..2 {
            let result = store
                .fill(&path, file.size_bytes, evict)
                .await
                .map_err(|_| StorageUnavailable)?;
            if result.meta.size != file.size_bytes {
                return Err(StorageUnavailable);
            }
            // Nothing is held here, so a copy without valid nodes gets them.
            let Some(opened) = self
                .open_or_rebuild(&blob, Some(file.digest.as_str()), Some(file.size_bytes))
                .await
                .map_err(|_| StorageUnavailable)?
            else {
                return Err(MirrorCapacityExhausted);
            };
            if self.checked_whole(opened).await {
                return Ok(());
            }
        }
        Err(StorageUnavailable)
    }
    /// Whether every page of the copy `opened` passes its check, read once
    /// per process for each copy as it is: a copy this process downloaded
    /// or built nodes for was checked then. A page or chunk that fails is
    /// dropped as a read drops it.
    async fn checked_whole(&self, opened: Opened) -> bool {
        // A copy without nodes was checked whole before it was opened.
        if opened.nodes.is_none() {
            return true;
        }
        let Some(now) = opened.fingerprints() else {
            return false;
        };
        if crate::sync::lock(&self.shared.checked_whole).get(&opened.path) == Some(&now) {
            return true;
        }
        let path = opened.path.clone();
        let size = opened.metadata.len();
        let mut runs = self.verified_runs(opened, 0..size);
        while let Some(run) = runs.next().await {
            if run.is_err() {
                return false;
            }
        }
        // A copy changed while it was read is not taken as checked.
        let after = (
            Self::file_fingerprint(&path).ok().flatten(),
            Self::file_fingerprint(&path.with_extension("nodes"))
                .ok()
                .flatten(),
        );
        if after != (Some(now.0.clone()), Some(now.1.clone())) {
            return false;
        }
        crate::sync::lock(&self.shared.checked_whole).insert(path, now);
        true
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
mod nodes;
mod range;
mod reserve;
mod watch;

#[cfg(test)]
#[path = "mirror/tests.rs"]
mod tests;
