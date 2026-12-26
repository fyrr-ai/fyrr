//! Local resource ownership derived from a pinned publication, never visibility state.
use crate::error::*;
use fyrr_core::{config::Config, publication::ContentManifest};
use std::sync::Arc;

/// The configured namespace gets this much for subject caches. When HTTP
/// can open more namespaces, they share a second allowance of the same size.
pub(crate) const AUTHORIZATION_CACHE_MAX_BYTES: usize = 128 * 1024 * 1024;

/// Shared by grouped results and by the searches beyond the reserved copies,
/// outside `reader.memory_max_bytes`.
const RESULT_BYTES: usize = 256 * 1024 * 1024;
/// What a search beyond the reserved copies holds besides its row state and
/// the vectors it rescores: its candidates, a page of hits and the answer.
const EXTRA_COPY_BYTES: u64 = 4 * 1024 * 1024;

/// Memory pools count 4 KiB pages.
pub(crate) const PAGE_BYTES: u64 = fyrr_core::config::READER_MEMORY_PAGE.as_u64();

/// Pages covering `bytes`. Counts beyond `u32::MAX` saturate instead of
/// wrapping to a smaller claim; request paths independently bound their inputs.
pub(crate) fn pages(bytes: usize) -> u32 {
    u32::try_from((bytes as u64).div_ceil(PAGE_BYTES)).unwrap_or(u32::MAX)
}

/// The preparation envelope and the permits that account for its owned bytes.
#[derive(Debug, Clone)]
pub(crate) struct MemoryPool {
    pub(crate) cap: u64,
    pub(crate) permits: Arc<tokio::sync::Semaphore>,
    /// All namespaces share these pages. A scan can never block preparation
    /// by borrowing permits from it.
    pub(crate) dedup: Arc<tokio::sync::Semaphore>,
    /// Grouped values and their transport buffers share a limit across
    /// namespaces. Neither preparation nor document keys fund these pages.
    /// Searches beyond the reserved copies take at most half (`extra_copy`).
    pub(crate) aggregate: Arc<tokio::sync::Semaphore>,
    /// What every namespace served from this envelope has spent.
    pub(crate) spent: crate::provider::Spent,
    /// Optional generation caches backed by reclaimable permits from `permits`.
    reclaimers: Arc<std::sync::Mutex<Vec<std::sync::Weak<crate::routing::CachedCentroids>>>>,
    /// Serializes reclaimable cache installation with `reclaim()` so a permit
    /// is never held outside `reclaimers` and `CachedCentroids::values`.
    reclaim_lock: Arc<std::sync::Mutex<()>>,
}
impl MemoryPool {
    pub(crate) fn new(permits: Arc<tokio::sync::Semaphore>, dedup_bytes: u64) -> Self {
        Self {
            cap: permits.available_permits() as u64 * PAGE_BYTES,
            permits,
            dedup: Arc::new(tokio::sync::Semaphore::new(
                (dedup_bytes / PAGE_BYTES) as usize,
            )),
            aggregate: Arc::new(tokio::sync::Semaphore::new(pages(RESULT_BYTES) as usize)),
            spent: Default::default(),
            reclaimers: Arc::default(),
            reclaim_lock: Arc::default(),
        }
    }

    /// Atomically claim `bytes`, register `cache` as reclaimable, and build
    /// the widened matrix under the cache write lock while holding the permit.
    ///
    /// Acquiring the permit and `cache`'s write lock before dropping
    /// `reclaim_lock` ensures:
    /// 1. `build()` never allocates an unaccounted matrix;
    /// 2. `reclaim_lock` is released before the f16-to-f32 conversion runs;
    /// 3. any concurrent `reclaim()` waits for `cache`'s write lock and then
    ///    drops both the matrix and its permit synchronously.
    pub(crate) fn install_reclaimable(
        &self,
        bytes: u64,
        cache: &Arc<crate::routing::CachedCentroids>,
        build: impl FnOnce() -> Vec<f32>,
    ) -> bool {
        let Some(pages) = u32::try_from(bytes.div_ceil(PAGE_BYTES)).ok() else {
            return false;
        };
        let (permit, mut slot) = {
            let _guard = crate::sync::lock(&self.reclaim_lock);
            let Ok(permit) = self.permits.clone().try_acquire_many_owned(pages) else {
                return false;
            };
            let mut list = crate::sync::lock(&self.reclaimers);
            list.retain(|entry| entry.strong_count() > 0);
            if !list
                .iter()
                .any(|entry| entry.upgrade().is_some_and(|cur| Arc::ptr_eq(&cur, cache)))
            {
                list.push(Arc::downgrade(cache));
            }
            drop(list);
            (permit, cache.lock_values_write())
        };
        let values = build();
        crate::routing::CachedCentroids::store_locked(&mut slot, values, Some(permit));
        true
    }

    pub(crate) fn try_claim_pages(&self, pages: u32) -> Option<tokio::sync::OwnedSemaphorePermit> {
        if let Ok(permit) = self.permits.clone().try_acquire_many_owned(pages) {
            return Some(permit);
        }
        // Hold `reclaim_lock` across eviction and retry so no concurrent
        // `install_reclaimable` can retake the freed pages first.
        let guard = crate::sync::lock(&self.reclaim_lock);
        self.reclaim_locked(&guard);
        self.permits.clone().try_acquire_many_owned(pages).ok()
    }

    pub(crate) fn try_claim(&self, bytes: u64) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let pages = u32::try_from(bytes.div_ceil(PAGE_BYTES)).ok()?;
        self.try_claim_pages(pages)
    }

    /// Synchronously drop optional permit-backed caches so their pages return
    /// to `permits` before this call returns.
    #[cfg(test)]
    pub(crate) fn reclaim(&self) -> bool {
        let guard = crate::sync::lock(&self.reclaim_lock);
        self.reclaim_locked(&guard)
    }

    fn reclaim_locked(&self, _guard: &std::sync::MutexGuard<'_, ()>) -> bool {
        let targets: Vec<_> = {
            let mut list = crate::sync::lock(&self.reclaimers);
            let mut live = Vec::new();
            list.retain(|entry| {
                if let Some(cache) = entry.upgrade() {
                    live.push(cache);
                    true
                } else {
                    false
                }
            });
            live
        };
        let mut freed = false;
        for cache in targets {
            freed |= cache.evict();
        }
        freed
    }

    #[cfg(test)]
    pub(crate) fn reclaimable_pages(&self) -> usize {
        let targets: Vec<_> = crate::sync::lock(&self.reclaimers)
            .iter()
            .filter_map(std::sync::Weak::upgrade)
            .collect();
        targets.iter().map(|cache| cache.permit_pages()).sum()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, Default)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum GenerationState {
    #[default]
    Cold,
    Serving,
    WarmReady,
}

/// Keep the reservation until all generation workers release it.
/// Reservations govern preparation allocations, not publication or authorization.
#[derive(Debug)]
pub(crate) struct PreparationReservation {
    permit: std::sync::Mutex<tokio::sync::OwnedSemaphorePermit>,
    warm: std::sync::atomic::AtomicBool,
    estimate_valid: std::sync::atomic::AtomicBool,
    /// The first settlement decided; later ones keep its outcome.
    settled: std::sync::atomic::AtomicBool,
    /// Whether the settlement kept room for the partition table.
    table_room: std::sync::atomic::AtomicBool,
    extra_bytes: u64,
    cold_bytes: u64,
    scratch_bytes: u64,
    warm_bytes: u64,
    // A same-publication cold-to-warm upgrade shares the existing minimum
    // claim. Old cold requests retain it without charging that minimum twice.
    base: Option<Arc<Self>>,
}
/// One native session and the permits that pay for its cache capacity.
/// Generations/workers own this resource; preparation keeps only weak references.
/// It derives capacity from a manifest and cannot decide publication visibility.
#[derive(Debug)]
pub(crate) struct NativeSession {
    pub(crate) session: Arc<lance::session::Session>,
    capacity: (u64, u64),
    permit: tokio::sync::OwnedSemaphorePermit,
    /// The namespace incarnation whose datasets the session's caches hold.
    /// They key index metadata by dataset URI and Lance version, which a
    /// namespace created again at the same URI reuses for other rows.
    incarnation: String,
}
impl NativeSession {
    pub(crate) fn fits(&self, needed: (u64, u64)) -> bool {
        self.capacity.0 >= needed.0 && self.capacity.1 >= needed.1
    }

    pub(crate) fn index_cache_bytes(&self) -> u64 {
        self.capacity.0
    }

    pub(crate) fn acquire(
        pool: MemoryPool,
        needed: (u64, u64),
        warm_bytes: u64,
        existing: Option<Arc<Self>>,
        incarnation: &str,
    ) -> Result<Arc<Self>> {
        Self::acquire_with(pool, needed, warm_bytes, existing, incarnation, || {})
    }
    fn acquire_with(
        pool: MemoryPool,
        needed: (u64, u64),
        warm_bytes: u64,
        existing: Option<Arc<Self>>,
        incarnation: &str,
        mut before_claim: impl FnMut(),
    ) -> Result<Arc<Self>> {
        const MAX_ATTEMPTS: usize = 8;
        let replaced = existing
            .as_ref()
            .is_some_and(|session| session.incarnation != incarnation);
        if let Some(session) = &existing
            && !replaced
            && session.fits(needed)
        {
            return Ok(session.clone());
        }
        // Claims precede caches. Leave one full next-generation warm claim free;
        // settlement is never credited before its permits actually return.
        let reserve = warm_bytes.div_ceil(PAGE_BYTES).saturating_mul(PAGE_BYTES);
        let full_target = Self::allocation(needed, pool.cap.saturating_sub(reserve));
        let (capacity, permit) = {
            let mut attempt = 0;
            loop {
                let available =
                    (pool.permits.available_permits() as u64 * PAGE_BYTES).saturating_sub(reserve);
                let capacity = Self::allocation(needed, available);
                if capacity == full_target {
                    before_claim();
                    let total = capacity.0.saturating_add(capacity.1);
                    let Ok(pages) = u32::try_from(total.div_ceil(PAGE_BYTES)) else {
                        return Err(PreparationBudgetExhausted);
                    };
                    if let Ok(permit) = pool.permits.clone().try_acquire_many_owned(pages) {
                        break (capacity, permit);
                    }
                } else {
                    before_claim();
                }
                // Reclaim optional caches and claim under `reclaim_lock` so no
                // concurrent cache fill can retake the freed pages first.
                let guard = crate::sync::lock(&pool.reclaim_lock);
                pool.reclaim_locked(&guard);
                let available =
                    (pool.permits.available_permits() as u64 * PAGE_BYTES).saturating_sub(reserve);
                let capacity = Self::allocation(needed, available);
                if let Some(session) = &existing
                    && (capacity.0 < needed.0 || capacity.1 < needed.1)
                {
                    // The old incarnation's session cannot serve this one. The drain
                    // releases it, and the open after it is the open of a restart.
                    if replaced {
                        return Err(PreparationBudgetExhausted);
                    }
                    let alone = Self::allocation(
                        needed,
                        pool.cap.saturating_sub(reserve.saturating_mul(2)),
                    );
                    if alone.0 >= needed.0 && alone.1 >= needed.1 {
                        return Err(PreparationBudgetExhausted);
                    }
                    // Draining cannot cure this shortfall. Keep the indexed session.
                    return Ok(session.clone());
                }
                let total = capacity.0.saturating_add(capacity.1);
                let Ok(pages) = u32::try_from(total.div_ceil(PAGE_BYTES)) else {
                    return Err(PreparationBudgetExhausted);
                };
                if let Ok(permit) = pool.permits.clone().try_acquire_many_owned(pages) {
                    break (capacity, permit);
                }
                drop(guard);
                attempt += 1;
                if attempt >= MAX_ATTEMPTS {
                    return Err(PreparationBudgetExhausted);
                }
            }
        };
        Ok(Arc::new(Self {
            session: Arc::new(lance::session::Session::new(
                usize::try_from(capacity.0).map_err(|_| PreparationBudgetExhausted)?,
                usize::try_from(capacity.1).map_err(|_| PreparationBudgetExhausted)?,
                Arc::default(),
            )),
            capacity,
            permit,
            incarnation: incarnation.to_owned(),
        }))
    }
    fn allocation(needed: (u64, u64), available: u64) -> (u64, u64) {
        let needed = (
            needed.0.div_ceil(PAGE_BYTES) * PAGE_BYTES,
            needed.1.div_ceil(PAGE_BYTES) * PAGE_BYTES,
        );
        let grow = |n: u64| n.saturating_mul(5).div_ceil(4).div_ceil(PAGE_BYTES) * PAGE_BYTES;
        let desired = (grow(needed.0), grow(needed.1));
        let total = desired
            .0
            .saturating_add(desired.1)
            .min(available / PAGE_BYTES * PAGE_BYTES);
        let minimum = needed.0.saturating_add(needed.1);
        let (base, weights) = if total >= minimum {
            (needed, (desired.0 - needed.0, desired.1 - needed.1))
        } else {
            ((0, 0), needed)
        };
        let extra = total - base.0 - base.1;
        let weight = weights.0.saturating_add(weights.1);
        let metadata = if weight == 0 {
            0
        } else {
            let Ok(share) =
                u64::try_from(u128::from(extra) * u128::from(weights.1) / u128::from(weight))
            else {
                unreachable!("a weighted share cannot exceed its u64 budget");
            };
            share / PAGE_BYTES * PAGE_BYTES
        };
        (base.0 + extra - metadata, base.1 + metadata)
    }
    pub(crate) fn bytes(&self) -> u64 {
        self.permit.num_permits() as u64 * PAGE_BYTES
    }
}
impl PreparationReservation {
    pub(crate) fn minimum_bytes(startup: u64, warm: u64, cache: (u64, u64)) -> u64 {
        let claim = |bytes: u64| bytes.div_ceil(PAGE_BYTES).saturating_mul(PAGE_BYTES);
        startup
            .saturating_add(claim(warm).saturating_mul(2))
            .saturating_add(claim(cache.0))
            .saturating_add(claim(cache.1))
    }
    // Measured occupancy relative to manifest index bytes: indexes = 0.857;
    // metadata = 0.490. Include 25% margin, rounded
    // upward to hundredths (1.08 and 0.62). Round capacity to 64 MiB so
    // small incremental publications can share an owned cache envelope.
    pub(crate) fn cache_bytes(manifest: &ContentManifest) -> (u64, u64) {
        let bytes = manifest
            .files
            .iter()
            .filter(|f| f.path.starts_with("_indices/"))
            .fold(0u64, |sum, f| sum.saturating_add(f.size_bytes));
        let quantum = 64 * 1024 * 1024;
        let capacity = |factor: u64| {
            bytes
                .saturating_mul(factor)
                .div_ceil(100)
                .div_ceil(quantum)
                .saturating_mul(quantum)
        };
        (capacity(108), capacity(62).max(48 * 1024 * 1024))
    }
    /// Private row state per prepared reader: the admission it builds or
    /// holds (a new binding drops the old one). Its two masks keep a roaring
    /// bitmap per fragment. Measured resident (#336): up to 2.7 bytes per row
    /// (two rows of every three in fragments of 512 to 6,144 rows) and up to
    /// 724 bytes per fragment (405 for one-row fragments). Every data file
    /// counts as a fragment, one at least.
    fn copy_bytes(manifest: &ContentManifest, rows: u64) -> u64 {
        let fragments = manifest
            .files
            .iter()
            .filter(|f| f.path.starts_with("data/"))
            .count() as u64;
        rows.saturating_mul(3)
            .saturating_add(fragments.saturating_mul(1024))
    }
    /// The row state of the template and of `worker_count` request copies.
    pub(crate) fn cold_bytes(config: &Config, manifest: &ContentManifest, rows: u64) -> u64 {
        Self::copy_bytes(manifest, rows)
            .saturating_mul(Self::worker_count(config) as u64 + 1)
            .saturating_add(32 * 1024 * 1024)
    }
    /// Requests that may execute native work at once per namespace: the
    /// configured number, or one per CPU thread this process may use. Never
    /// fewer than it reserves memory for, as storage waits overlap even on two
    /// cores. Live embedding keeps to that number: its waits already double
    /// the requests in flight.
    pub(crate) fn execution_slots(config: &Config) -> usize {
        const AUTOMATIC_MAX: usize = 32;
        let reserved = config.reader.reserved_slots();
        if config.reader.concurrency.is_some() || config.embedding.reader_live {
            return reserved;
        }
        let cpus = std::thread::available_parallelism().map_or(1, usize::from);
        cpus.clamp(reserved, AUTOMATIC_MAX)
    }
    /// The request copies a generation reserves memory for. Live embedding
    /// may park as many again while their native permits are free.
    pub(crate) fn worker_count(config: &Config) -> usize {
        config.reader.reserved_slots() * (1 + usize::from(config.embedding.reader_live))
    }
    /// What one warm search beyond `worker_count` may hold. Scans that can
    /// hold more take turns (`PreparedReader::scan_turn`).
    fn extra_bytes(manifest: &ContentManifest, rows: u64) -> u64 {
        let settings = &manifest.settings;
        let vector =
            u64::from(settings.vector_dimensions()) * settings.namespace.dense_element.bytes();
        Self::copy_bytes(manifest, rows)
            .saturating_add(vector.saturating_mul(crate::retrieval::RESCORED_ROWS))
            .saturating_add(EXTRA_COPY_BYTES)
    }
    /// The claim of one request copy beyond `worker_count`, for as long as it
    /// lives. It leaves the preparation pool alone, so such a copy never takes
    /// memory from a new version or another namespace, and half of
    /// `RESULT_BYTES` to grouped results.
    pub(crate) fn extra_copy(
        &self,
        pool: &MemoryPool,
    ) -> Option<tokio::sync::OwnedSemaphorePermit> {
        let pages = u32::try_from(self.extra_bytes.div_ceil(PAGE_BYTES)).ok()?;
        let half = self::pages(RESULT_BYTES / 2) as usize;
        // Taking pages only to give them back could refuse a grouped result.
        if pool.aggregate.available_permits() < half + pages as usize {
            return None;
        }
        let claim = pool.aggregate.clone().try_acquire_many_owned(pages).ok()?;
        (pool.aggregate.available_permits() >= half).then_some(claim)
    }
    pub(crate) fn pool(config: &Config) -> Result<MemoryPool> {
        let cache_count =
            1 + u64::from(config.reader.http.is_some() && !config.identity.api_keys.is_empty());
        let dedup = config.reader.dedup_max_bytes;
        let available = config
            .reader
            .memory_max_bytes
            .as_u64()
            .saturating_sub(
                dedup
                    .max(fyrr_core::config::READER_MEMORY_HEADROOM)
                    .as_u64(),
            )
            .saturating_sub(AUTHORIZATION_CACHE_MAX_BYTES as u64 * cache_count)
            .saturating_sub(Self::rss()?);
        let permits = (available / PAGE_BYTES).min(u32::MAX as u64) as usize;
        Ok(MemoryPool::new(
            Arc::new(tokio::sync::Semaphore::new(permits)),
            dedup.as_u64(),
        ))
    }
    #[cfg(target_os = "macos")]
    #[allow(unsafe_code)]
    pub(crate) fn rss() -> Result<u64> {
        let mut info = std::mem::MaybeUninit::<libc::proc_taskinfo>::uninit();
        let size =
            i32::try_from(size_of::<libc::proc_taskinfo>()).map_err(|_| StorageUnavailable)?;
        // SAFETY: PROC_PIDTASKINFO writes this exact record. Read it only
        // after the kernel returned the complete buffer for our own PID.
        unsafe {
            let written = libc::proc_pidinfo(
                libc::getpid(),
                libc::PROC_PIDTASKINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            );
            if written != size {
                return Err(StorageUnavailable);
            }
            Ok(info.assume_init().pti_resident_size)
        }
    }

    #[cfg(not(target_os = "macos"))]
    pub(crate) fn rss() -> Result<u64> {
        let status =
            std::fs::read_to_string("/proc/self/status").map_err(|_| StorageUnavailable)?;
        status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .and_then(|value| value.split_whitespace().next()?.parse::<u64>().ok())
            .and_then(|kib| kib.checked_mul(1024))
            .ok_or(StorageUnavailable)
    }
    /// The files of the vector index segments of a publication.
    pub(crate) fn vector_index_files(
        manifest: &ContentManifest,
    ) -> impl Iterator<Item = &fyrr_core::envelope::FileRef> {
        manifest.files.iter().filter(|f| {
            f.path
                .strip_prefix("_indices/")
                .and_then(|path| path.split_once('/'))
                .is_some_and(|(uuid, _)| {
                    manifest.indexes.iter().any(|index| {
                        index.name == fyrr_core::layout::NamespaceLayout::VECTOR_INDEX
                            && index.uuid == uuid
                    })
                })
        })
    }
    pub(crate) fn warm_estimate(
        config: &Config,
        manifest: &ContentManifest,
        rows: u64,
    ) -> (u64, u64) {
        // Admission bitmaps and worst-case unindexed row sets for the template
        // and workers. The subject cache is charged once in the shared envelope.
        let cold = Self::cold_bytes(config, manifest, rows);
        // Native caches receive a separately owned claim after generation admission.
        // Preparation additionally reads each vector index file once to open
        // its roots and walk their partitions. At 3,000,000 x 128 (#336), 94 MiB
        // of index files gave roots of 3.3 MiB (one segment) to 8.7 MiB (60
        // segments), and opening and walking them raised the resident set by
        // at most 18 MiB: the encoded bytes bound that input.
        let index_bytes = Self::vector_index_files(manifest)
            .fold(0u64, |sum, f| sum.saturating_add(f.size_bytes));
        // Lance's native RaBitQ root owns a scratch pool per compute thread,
        // including dimension-sized lookup buffers even for tiny delta indexes.
        // Bound variable partition scratch by the encoded index input and add
        // fixed scratch per vector UUID before opening any of those roots.
        let cpus = lance_core::utils::tokio::get_num_compute_intensive_cpus() as u64;
        let dim = u64::from(manifest.settings.vector_dimensions());
        let padded_dim = dim.div_ceil(64) * 64;
        let roots = manifest
            .indexes
            .iter()
            .filter(|i| i.name == fyrr_core::layout::NamespaceLayout::VECTOR_INDEX)
            .count() as u64;
        let scratch = padded_dim
            .saturating_mul(128)
            .saturating_mul(cpus)
            .saturating_mul(roots);
        let warm = cold.saturating_add(index_bytes).saturating_add(scratch);
        (warm, scratch)
    }
    /// The partition table of a generation's vector segments
    /// (`row_masks::SegmentTable`), from the physical rows of each fragment
    /// and the number of segments. A fragment costs 4 bytes a row and 128 for
    /// its entry in the segment that answers for it (it has one such segment),
    /// and, in one segment whose files hold its rows without answering for
    /// them, the largest a roaring set of them can take, holes included: 2
    /// bytes a row up to 8 KiB for each 65,536 rows, 8 bytes of header a
    /// container and 256 a fragment. A segment's foreign set costs 128 more.
    /// It is optional: the settlement keeps it only out of what the warm
    /// claim holds beyond the roots (`settle`), and a table that would need
    /// more is not built; every grant then walks the partitions by row.
    pub(crate) fn partition_table_bytes(
        fragments: impl IntoIterator<Item = u64>,
        segments: u64,
    ) -> u64 {
        let fragment = |rows: u64| {
            let containers = rows.div_ceil(65_536).max(1);
            let foreign = rows
                .saturating_mul(2)
                .min(containers.saturating_mul(8 * 1024))
                .saturating_add(containers.saturating_mul(8))
                .saturating_add(256);
            rows.saturating_mul(4)
                .saturating_add(128)
                .saturating_add(foreign)
        };
        fragments
            .into_iter()
            .fold(segments.saturating_mul(128), |sum, rows| {
                sum.saturating_add(fragment(rows))
            })
    }
    pub(crate) fn acquire_from(
        config: &Config,
        manifest: &ContentManifest,
        rows: u64,
        pool: &MemoryPool,
    ) -> Result<Arc<Self>> {
        Self::acquire_with(config, manifest, rows, |permits| {
            pool.try_claim_pages(permits)
        })
    }
    #[cfg(test)]
    pub(crate) fn acquire(
        config: &Config,
        manifest: &ContentManifest,
        rows: u64,
        pool: Arc<tokio::sync::Semaphore>,
    ) -> Result<Arc<Self>> {
        Self::acquire_with(config, manifest, rows, |permits| {
            pool.clone().try_acquire_many_owned(permits).ok()
        })
    }
    fn acquire_with(
        config: &Config,
        manifest: &ContentManifest,
        rows: u64,
        mut claim: impl FnMut(u32) -> Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<Arc<Self>> {
        let cold = Self::cold_bytes(config, manifest, rows);
        let (warm_bytes, scratch) = Self::warm_estimate(config, manifest, rows);
        for (bytes, warm) in [(warm_bytes, true), (cold, false)] {
            let Ok(permits) = u32::try_from(bytes.div_ceil(PAGE_BYTES)) else {
                continue;
            };
            // The pool is fixed at startup. Allocator retention must not
            // change admission of an otherwise identical generation claim.
            if let Some(permit) = claim(permits) {
                if !warm {
                    Self::degraded(bytes, config.reader.memory_max_bytes.as_u64());
                }
                return Ok(Arc::new(Self {
                    permit: std::sync::Mutex::new(permit),
                    warm: std::sync::atomic::AtomicBool::new(warm),
                    estimate_valid: std::sync::atomic::AtomicBool::new(true),
                    settled: std::sync::atomic::AtomicBool::new(false),
                    table_room: std::sync::atomic::AtomicBool::new(false),
                    extra_bytes: Self::extra_bytes(manifest, rows),
                    cold_bytes: cold,
                    scratch_bytes: scratch,
                    warm_bytes,
                    base: None,
                }));
            }
        }
        Self::degraded(cold, config.reader.memory_max_bytes.as_u64());
        Err(PreparationBudgetExhausted)
    }
    pub(crate) fn warm(&self) -> bool {
        self.warm.load(std::sync::atomic::Ordering::Acquire)
    }
    /// Whether the reservation's warm estimate is still trusted for warming.
    pub(crate) fn estimate_valid(&self) -> bool {
        self.estimate_valid
            .load(std::sync::atomic::Ordering::Acquire)
    }
    /// Whether the claim for opening the vector index is still held.
    pub(crate) fn unsettled(&self) -> bool {
        self.warm() && !self.settled.load(std::sync::atomic::Ordering::Acquire)
    }
    /// Whether the settlement kept room for the partition table.
    pub(crate) fn table_room(&self) -> bool {
        self.warm() && self.table_room.load(std::sync::atomic::Ordering::Acquire)
    }
    /// A warm, settled reservation, with or without room for the partition table.
    #[cfg(test)]
    pub(crate) fn settled_for_test(&self, table_room: bool) -> Arc<Self> {
        let permit = Arc::new(tokio::sync::Semaphore::new(0))
            .try_acquire_many_owned(0)
            .unwrap();
        Arc::new(Self {
            permit: std::sync::Mutex::new(permit),
            warm: std::sync::atomic::AtomicBool::new(true),
            estimate_valid: std::sync::atomic::AtomicBool::new(true),
            settled: std::sync::atomic::AtomicBool::new(true),
            table_room: std::sync::atomic::AtomicBool::new(table_room),
            extra_bytes: self.extra_bytes,
            cold_bytes: self.cold_bytes,
            scratch_bytes: self.scratch_bytes,
            warm_bytes: self.warm_bytes,
            base: None,
        })
    }
    pub(crate) fn warm_bytes(&self) -> u64 {
        self.warm_bytes
            .div_ceil(PAGE_BYTES)
            .saturating_mul(PAGE_BYTES)
    }
    pub(crate) fn bytes(&self) -> u64 {
        crate::sync::lock(&self.permit).num_permits() as u64 * PAGE_BYTES
            + self.base.as_ref().map_or(0, |base| base.bytes())
    }
    pub(crate) fn upgrade_from(self: &Arc<Self>, pool: &MemoryPool) -> Result<Arc<Self>> {
        self.upgrade_with(|permits| pool.try_claim_pages(permits))
    }
    #[cfg(test)]
    pub(crate) fn upgrade(
        self: &Arc<Self>,
        pool: Arc<tokio::sync::Semaphore>,
    ) -> Result<Arc<Self>> {
        self.upgrade_with(|permits| pool.try_acquire_many_owned(permits).ok())
    }
    fn upgrade_with(
        self: &Arc<Self>,
        claim: impl FnOnce(u32) -> Option<tokio::sync::OwnedSemaphorePermit>,
    ) -> Result<Arc<Self>> {
        if !self.estimate_valid() {
            return Err(PreparationBudgetExhausted);
        }
        if self.warm() {
            return Ok(self.clone());
        }
        let additional = u32::try_from(
            self.warm_bytes
                .saturating_sub(self.bytes())
                .div_ceil(PAGE_BYTES),
        )
        .map_err(|_| PreparationBudgetExhausted)?;
        let permit = claim(additional).ok_or(PreparationBudgetExhausted)?;
        Ok(Arc::new(Self {
            permit: std::sync::Mutex::new(permit),
            warm: std::sync::atomic::AtomicBool::new(true),
            estimate_valid: std::sync::atomic::AtomicBool::new(true),
            settled: std::sync::atomic::AtomicBool::new(false),
            table_room: std::sync::atomic::AtomicBool::new(false),
            extra_bytes: self.extra_bytes,
            cold_bytes: self.cold_bytes,
            scratch_bytes: self.scratch_bytes,
            warm_bytes: self.warm_bytes,
            base: Some(self.clone()),
        }))
    }
    /// Release decoded-input space only once publication-bound roots exist.
    /// Workers and subjects reuse those roots; their private buffers remain
    /// charged by the cold envelope and the independent subject-cache bound.
    /// Only the first call settles. The roots' own size grows after it, as
    /// their per-thread search scratch takes the capacity of the largest
    /// search; that growth is bounded and does not undo the settlement.
    ///
    /// It keeps `table` bytes for the partition table besides when the claim
    /// holds them after the roots, their scratch and the cold envelope: what
    /// main returned to the pool. The table takes nothing the generation did
    /// not hold, so a reader admits a generation as main does; but the shared
    /// pool keeps up to `partition_table_bytes` (about 4.1 bytes a row, up to
    /// 6 for small data files) less headroom than on main for as long as the
    /// generation serves: less for the other namespaces of an HTTP reader and
    /// for the next generation of a handover.
    /// On Cold degradation (`Ok((false, Some(excess)))`), the excess warm
    /// permit is returned rather than dropped immediately so the caller can
    /// drop the opened roots before returning those permits to the pool.
    // Bounded numeric accounting at the loss site.
    pub(crate) fn settle(
        &self,
        roots: u64,
        table: u64,
    ) -> Result<(bool, Option<tokio::sync::OwnedSemaphorePermit>)> {
        let mut permit = self.permit.lock().map_err(|_| StorageUnavailable)?;
        if self.settled.swap(true, std::sync::atomic::Ordering::AcqRel) {
            return Ok((self.warm(), None));
        }
        let required = self.cold_bytes.saturating_add(roots).div_ceil(PAGE_BYTES);
        let claimed = permit.num_permits();
        let base = self
            .base
            .as_ref()
            .map_or(0, |base| base.bytes() / PAGE_BYTES);
        if required > claimed as u64 + base {
            self.estimate_valid
                .store(false, std::sync::atomic::Ordering::Release);
            if self.warm.swap(false, std::sync::atomic::Ordering::AcqRel) {
                crate::telemetry::emit(format_args!(
                    "telemetry generation_preparation=degraded reason=reservation_estimate \
                        roots_bytes={roots} cold_bytes={} reserved_bytes={}",
                    self.cold_bytes,
                    (claimed as u64 + base) * PAGE_BYTES
                ));
            }
            let retained = self
                .cold_bytes
                .div_ceil(PAGE_BYTES)
                .saturating_sub(base)
                .min(claimed as u64);
            let retained = usize::try_from(retained).map_err(|_| StorageUnavailable)?;
            let excess = permit.split(claimed - retained);
            return Ok((false, excess));
        }
        // Retain additional scratch growth allowance, capped by the original
        // envelope. This never borrows extra permits after allocating roots.
        let retained = self
            .cold_bytes
            .saturating_add(roots)
            .saturating_add(self.scratch_bytes)
            .div_ceil(PAGE_BYTES)
            .saturating_sub(base)
            .min(claimed as u64);
        let with_table = self
            .cold_bytes
            .saturating_add(roots)
            .saturating_add(self.scratch_bytes)
            .saturating_add(table)
            .div_ceil(PAGE_BYTES)
            .saturating_sub(base);
        let retained = if table > 0 && with_table <= claimed as u64 {
            self.table_room
                .store(true, std::sync::atomic::Ordering::Release);
            with_table
        } else {
            retained
        };
        let retained = usize::try_from(retained).map_err(|_| StorageUnavailable)?;
        drop(permit.split(claimed - retained));
        Ok((true, None))
    }
    // Fixed telemetry loss reason and numeric dimensions only.
    fn degraded(reserved_bytes: u64, budget_bytes: u64) {
        let rss_bytes = Self::rss().unwrap_or(0);
        crate::telemetry::emit(format_args!(
            "telemetry generation_preparation=degraded reason=memory_budget \
                reserved_bytes={reserved_bytes} budget_bytes={budget_bytes} \
                rss_bytes={rss_bytes}"
        ));
    }
}

#[cfg(test)]
mod tests;
