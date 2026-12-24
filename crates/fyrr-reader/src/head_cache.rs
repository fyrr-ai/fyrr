//! The serving head and the immutable artifacts a reader shares between
//! requests: the cached head reads and the artifacts read once per pointer.

use fyrr_core::Contract;
use fyrr_core::config::Config;
use fyrr_core::identity::ApiKeysArtifact;
use fyrr_core::limits::digest;
use fyrr_core::publication::{GenerationPointer, ServingHead};
use fyrr_storage::StorageError;
#[cfg(feature = "test-store")]
use fyrr_storage::test_store;
use fyrr_storage::{
    ContractRead, namespace_location, namespace_location_arc, parse_stored,
    read_conditional_contract, unopened_store,
};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, LazyLock};

#[derive(Debug)]
struct CachedSlot<T> {
    incarnation: String,
    pointer: GenerationPointer,
    value: Arc<T>,
    ticket: u64,
}

type CacheAccept<T> = Arc<dyn Fn(&T) -> bool + Send + Sync>;
type ErasedPublish = Box<
    dyn FnOnce(&Arc<dyn std::any::Any + Send + Sync>) -> Option<Box<dyn std::any::Any + Send>>
        + Send,
>;

struct CacheBinding<T> {
    cache: ArtifactCache<T>,
    incarnation: String,
    pointer: GenerationPointer,
    ticket: u64,
    accept: CacheAccept<T>,
}

impl<T: Send + Sync + 'static> CacheBinding<T> {
    fn publish(&self, value: &Arc<T>) -> Option<Arc<T>> {
        if (self.accept)(value) {
            self.cache.store_if_newer(
                &self.incarnation,
                self.pointer.clone(),
                Arc::clone(value),
                self.ticket,
            )
        } else {
            None
        }
    }

    fn erased_publisher(&self) -> ErasedPublish {
        let cache = self.cache.clone();
        let incarnation = self.incarnation.clone();
        let pointer = self.pointer.clone();
        let ticket = self.ticket;
        let accept = Arc::clone(&self.accept);
        Box::new(move |erased| {
            let value = erased.downcast_ref::<T>()?;
            if !accept(value) {
                return None;
            }
            let typed = Arc::clone(erased).downcast::<T>().ok()?;
            let replaced = cache.store_if_newer(&incarnation, pointer, typed, ticket)?;
            Some(Box::new(replaced) as Box<dyn std::any::Any + Send>)
        })
    }
}

/// One digest-verified immutable artifact shared by a serving generation.
///
/// The lock is held only for an in-memory pointer check or slot replacement,
/// never across storage I/O, so readiness probes never stall behind a download.
#[derive(Debug)]
pub(crate) struct ArtifactCache<T> {
    slot: Arc<std::sync::RwLock<Option<CachedSlot<T>>>>,
    next_ticket: Arc<std::sync::atomic::AtomicU64>,
}

impl<T> Clone for ArtifactCache<T> {
    fn clone(&self) -> Self {
        Self {
            slot: Arc::clone(&self.slot),
            next_ticket: Arc::clone(&self.next_ticket),
        }
    }
}

impl<T> Default for ArtifactCache<T> {
    fn default() -> Self {
        Self {
            slot: Arc::new(std::sync::RwLock::new(None)),
            next_ticket: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }
}

impl<T> ArtifactCache<T> {
    /// The artifact `pointer` names if this cache already holds it.
    pub(crate) fn held(&self, pointer: &GenerationPointer) -> Option<Arc<T>> {
        let guard = self.slot.read().expect("artifact cache lock poisoned");
        guard
            .as_ref()
            .filter(|slot| slot.pointer == *pointer)
            .map(|slot| Arc::clone(&slot.value))
    }

    /// Replaces the cached artifact only if `(incarnation, pointer, ticket)` is
    /// not stale relative to what is already held, returning any replaced value
    /// so the caller can drop it outside all locks.
    fn store_if_newer(
        &self,
        incarnation: &str,
        pointer: GenerationPointer,
        value: Arc<T>,
        ticket: u64,
    ) -> Option<Arc<T>> {
        let mut guard = self.slot.write().expect("artifact cache lock poisoned");
        if let Some(current) = guard.as_ref() {
            let stale = if current.incarnation == incarnation {
                pointer.generation < current.pointer.generation
                    || (pointer.generation == current.pointer.generation
                        && pointer != current.pointer
                        && ticket < current.ticket)
            } else {
                ticket < current.ticket
            };
            if stale {
                return None;
            }
        }
        guard
            .replace(CachedSlot {
                incarnation: incarnation.to_owned(),
                pointer,
                value,
                ticket,
            })
            .map(|old| old.value)
    }

    /// Returns the held artifact for `pointer`, or loads it via [`artifact`]
    /// (coalescing concurrent loads) and caches it here without holding a lock
    /// across storage I/O.
    pub(crate) async fn get_or_load(
        &self,
        config: &Config,
        store: &dyn ObjectStore,
        root: &Path,
        incarnation: &str,
        pointer: &GenerationPointer,
    ) -> Result<Arc<T>, StorageError>
    where
        T: Contract + Send + Sync + 'static,
    {
        self.get_or_load_for(
            config,
            store,
            root,
            incarnation,
            pointer,
            &mut false,
            |_| true,
        )
        .await
    }

    /// [`Self::get_or_load`], setting `read` when this caller started a read of
    /// storage and publishing into this slot before retiring the single-flight
    /// entry whenever `accept` holds.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn get_or_load_for<F>(
        &self,
        config: &Config,
        store: &dyn ObjectStore,
        root: &Path,
        incarnation: &str,
        pointer: &GenerationPointer,
        read: &mut bool,
        accept: F,
    ) -> Result<Arc<T>, StorageError>
    where
        T: Contract + Send + Sync + 'static,
        F: Fn(&T) -> bool + Send + Sync + 'static,
    {
        if let Some(value) = self.held(pointer) {
            return Ok(value);
        }
        let ticket = self
            .next_ticket
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        let binding = CacheBinding {
            cache: self.clone(),
            incarnation: incarnation.to_owned(),
            pointer: pointer.clone(),
            ticket,
            accept: Arc::new(accept),
        };
        artifact_for_cached(
            config,
            store,
            root,
            incarnation,
            pointer,
            read,
            Some(&binding),
        )
        .await
    }
}

/// The serving head as one reader last read it, shared by the authorization
/// checks of all its requests.
///
/// Every request compares its grants with the head before it starts and
/// before it answers. Read from storage each time, that is two requests per
/// query whatever the mirror holds. The reader already reads the head every
/// `reader.version_check_interval` to find new publications, and for a
/// refresh, SIGHUP and the opening of a generation; requests check the head
/// those reads returned. A published change of grants therefore reaches a
/// reader with its next version check.
///
/// A check reads the head itself only when the held one is older than two
/// intervals: the version check did not run, or the host was suspended (its
/// age counts on the monotonic clock and on the wall clock). Such checks
/// share one read, run on its own task, and its outcome: no lock is held
/// across the request, and a failure is given to the checks that waited for
/// it and then forgotten. A read that is itself older than two intervals when
/// it ends, because storage answered late, fails the checks that waited for it
/// the same way: its head is as old as the read is. A later start can still
/// see an earlier snapshot, so overlapping reads of the serving head are
/// ordered by [`order::Order`]: a head is held only when no observation that
/// cannot be ordered against it is left (another incarnation, or a deletion,
/// seen by a read that overlapped) and the order of starts alone would hold
/// one, and a call never returns a head older than one the cache already
/// processed. Within one incarnation the held content, identity and policy
/// never move back.
///
/// Deployment keys have the same age limit but no publication sequence.
/// Conflicting concurrent reads invalidate the held grants until a fresh
/// read can establish which key set is current.
#[derive(Debug, Clone)]
pub(crate) struct HeadCache<T = ServingHead> {
    pub(super) max_age: std::time::Duration,
    /// Test-store mode (`# fyrr-test-head-check = every`) that forces a storage
    /// read on every `read()` / `held()` call while still enforcing `max_age`
    /// on pure in-memory checks (`held_in_memory()` / `has_held_in_memory()`).
    force_read: bool,
    /// The object read under the root given to each call.
    file: &'static str,
    state: Arc<std::sync::Mutex<HeadState<T>>>,
    /// Optional wakeup notified when `held()` / `held_in_memory()` finds no
    /// young copy (e.g. after a host freeze/suspend). Never reads storage.
    stale_wake: Option<Arc<tokio::sync::Notify>>,
}
#[derive(Debug)]
struct HeadState<T> {
    held: Option<HeldHead<T>>,
    /// The incarnation of the latest successful serving-head read, preserved
    /// even if a later failed read clears `held` so stale incarnations cannot
    /// overwrite `ArtifactCache` during transient storage errors.
    latest_incarnation: Option<String>,
    /// Latest start time of a completed read that orders cache updates.
    /// A regressing snapshot advances this without refreshing `held`. For a
    /// serving head, `order`'s.
    latest: Option<tokio::time::Instant>,
    /// Counts successful key reads, including those overtaken by a later
    /// start. A failed GET observes no snapshot to compare.
    key_reads: u64,
    /// The serving-head observations no read has ordered yet; `held` and
    /// `latest` are copied from it after each read. Unused for keys.
    order: order::Order<tokio::time::Instant, HeldHead<T>>,
    /// The shared read in flight, when it was started and whether it is
    /// extra ([`order::Ended::extra`]). Its task removes it when it ends or
    /// repeats, so a finished read is never handed to a later check.
    reading: Option<(tokio::time::Instant, bool, SharedHeadRead<T>)>,
    /// Single-flight fresh read in flight for `consistency: "strong"` callers
    /// (preserves `held` on error).
    strong_reading: Option<(tokio::time::Instant, SharedHeadRead<T>)>,
}
impl<T> Default for HeadState<T> {
    fn default() -> Self {
        Self {
            held: None,
            latest_incarnation: None,
            latest: None,
            key_reads: 0,
            order: order::Order::default(),
            reading: None,
            strong_reading: None,
        }
    }
}
#[derive(Debug)]
struct HeldHead<T> {
    started: tokio::time::Instant,
    started_at: chrono::DateTime<chrono::Utc>,
    /// Shared with every check that is handed it: a check copies no part of it.
    head: Arc<T>,
    e_tag: Option<String>,
}
// Not derived: a copy shares the head, so `T` need not be `Clone`.
impl<T> Clone for HeldHead<T> {
    fn clone(&self) -> Self {
        Self {
            started: self.started,
            started_at: self.started_at,
            head: self.head.clone(),
            e_tag: self.e_tag.clone(),
        }
    }
}

impl<T: Contract> HeldHead<T> {
    async fn read(
        store: &dyn ObjectStore,
        path: &Path,
        previous: Option<Self>,
        started: tokio::time::Instant,
        started_at: chrono::DateTime<chrono::Utc>,
    ) -> Result<Option<Self>, StorageError> {
        // A concurrent read may replace or clear the cache during the GET.
        // A 304 validates only the snapshot that supplied its condition.
        let tag = previous.as_ref().and_then(|held| held.e_tag.as_deref());
        let (head, e_tag) = match read_conditional_contract(store, path, tag).await? {
            ContractRead::Found(next) => (Arc::new(next.value), next.e_tag),
            ContractRead::NotModified => {
                let held = previous.ok_or(StorageError::StorageUnavailable)?;
                (held.head, held.e_tag)
            }
            ContractRead::NotFound => return Ok(None),
        };
        Ok(Some(Self {
            started,
            started_at,
            head,
            e_tag,
        }))
    }
}

/// A head read and the instant it started.
type HeadRead<T> = (tokio::time::Instant, Result<Arc<T>, StorageError>);
type SharedHeadRead<T> = crate::shared::Shared<HeadRead<T>>;
impl HeadCache {
    pub(crate) fn new(config: &Config) -> Self {
        Self::for_file(config, "head.json")
    }
    /// The incarnation of the latest successful serving-head read observed by
    /// this cache, preserved even across failed refreshes so stale incarnations
    /// cannot overwrite `ArtifactCache`.
    pub(crate) fn latest_incarnation(&self) -> Option<String> {
        crate::sync::lock(&self.state).latest_incarnation.clone()
    }
    /// Whether the reads of this cache found that there is no head, not that
    /// storage failed. Reads no storage.
    pub(crate) fn absent(&self) -> bool {
        crate::sync::lock(&self.state).order.absent()
    }
    /// The cache of a namespace that is not open, with its head, from one read;
    /// `None` when there is no head or no content.
    pub(crate) async fn first(config: &Config) -> Result<Option<Self>, StorageError> {
        let (started, started_at) = (tokio::time::Instant::now(), fyrr_core::clock::now());
        let (store, root) = unopened_store(config)?;
        let Some(held) = HeldHead::<ServingHead>::read(
            store.as_ref(),
            &root.join("head.json"),
            None,
            started,
            started_at,
        )
        .await?
        .filter(|held| held.head.content.is_some()) else {
            return Ok(None);
        };
        let cache = Self::new(config);
        {
            let mut state = crate::sync::lock(&cache.state);
            if !cache.force_read {
                state.latest_incarnation = Some(held.head.incarnation.clone());
            }
            state.order = order::Order::first(held.started, held.clone());
            state.held = Some(held);
        }
        Ok(Some(cache))
    }
    /// The last observation processed before starting an unopened head read.
    pub(crate) fn revision(&self) -> u64 {
        crate::sync::lock(&self.state).order.revision()
    }

    /// Order a prewarm's first read with the pending open's own reads.
    /// Keep the original timestamps. Only a conflict needs another GET.
    pub(crate) async fn adopt(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
        revision: u64,
        read: &Self,
    ) -> Result<(), StorageError> {
        let held = crate::sync::lock(&read.state)
            .held
            .clone()
            .ok_or(StorageError::StorageUnavailable)?;
        self.fresh_inner(store, root, true, None, Some((revision, held)))
            .await
            .1
            .map(drop)
    }
    /// Whether the held head names a later publication than `sequence`.
    pub(crate) fn past(&self, sequence: u64) -> bool {
        if self.force_read {
            return false;
        }
        let state = crate::sync::lock(&self.state);
        let live = state.held.as_ref().and_then(|h| h.head.content.as_ref());
        live.is_some_and(|live| live.sequence > sequence)
    }
    /// A zero age reads the head for every check; only test suites ask for it.
    #[cfg(test)]
    pub(crate) fn with_interval(max_age: std::time::Duration) -> Self {
        Self::with_file(max_age, "head.json")
    }
}
impl<T: Contract + Clone + PartialEq + Send + Sync + 'static> HeadCache<T> {
    /// The scheduler checks for a new version at least every 30 s.
    const CHECK_INTERVAL_MAX: std::time::Duration = std::time::Duration::from_secs(30);

    /// A cache of `file`, aged as the head is.
    pub(crate) fn for_file(config: &Config, file: &'static str) -> Self {
        let interval = config.reader.version_check_interval.as_duration();
        let max_age = 2 * interval.min(Self::CHECK_INTERVAL_MAX);
        #[cfg(feature = "test-store")]
        let force_read = test_store::head_check_every();
        #[cfg(not(feature = "test-store"))]
        let force_read = false;
        Self {
            max_age,
            force_read,
            file,
            state: Arc::default(),
            stale_wake: None,
        }
    }
    #[cfg(test)]
    pub(crate) fn with_file(max_age: std::time::Duration, file: &'static str) -> Self {
        let force_read = max_age.is_zero();
        let max_age = if force_read {
            2 * Self::CHECK_INTERVAL_MAX
        } else {
            max_age
        };
        Self {
            max_age,
            force_read,
            file,
            state: Arc::default(),
            stale_wake: None,
        }
    }
    /// Attaches a wakeup notified when `held()` or `held_in_memory()` finds no
    /// young copy.
    pub(crate) fn with_stale_wake(mut self, wake: Arc<tokio::sync::Notify>) -> Self {
        self.stale_wake = Some(wake);
        self
    }
    /// Whether this cache reads storage on every check (`# fyrr-test-head-check = every`).
    pub(crate) fn reads_every_check(&self) -> bool {
        self.force_read
    }
    /// Ages the held copy's wall-clock timestamp by `by`, simulating a host
    /// freeze/suspend where the monotonic clock stood still.
    #[cfg(test)]
    pub(crate) fn age_wall_clock(&self, by: chrono::TimeDelta) {
        let mut state = crate::sync::lock(&self.state);
        if let Some(held) = state.held.as_mut() {
            held.started_at -= by;
        }
        for held in state.order.copies_mut() {
            held.started_at -= by;
        }
    }
    /// Whether an in-memory held copy is present and younger than `max_age`,
    /// without notifying `stale_wake` or reading storage.
    pub(crate) fn has_held_in_memory(&self) -> bool {
        let state = crate::sync::lock(&self.state);
        state.held.as_ref().is_some_and(|held| self.young(held))
    }
    /// The last held copy without reading storage: must be younger than
    /// `max_age` on both monotonic and wall clocks. Notifies `stale_wake` when
    /// an aged or missing copy is observed.
    pub(crate) fn held_in_memory(&self) -> Option<Arc<T>> {
        let held = {
            let state = crate::sync::lock(&self.state);
            state
                .held
                .as_ref()
                .filter(|held| self.young(held))
                .map(|held| held.head.clone())
        };
        if held.is_none()
            && let Some(wake) = &self.stale_wake
        {
            wake.notify_one();
        }
        held
    }
    fn young(&self, held: &HeldHead<T>) -> bool {
        let wall = fyrr_core::clock::now().signed_duration_since(held.started_at);
        held.started.elapsed() < self.max_age && wall.to_std().is_ok_and(|age| age < self.max_age)
    }
    /// The head for an authorization check: the held one while it is younger
    /// than two intervals, otherwise one read shared with concurrent checks.
    pub(crate) async fn read(
        &self,
        store: &Arc<dyn ObjectStore>,
        root: &Path,
    ) -> Result<Arc<T>, StorageError> {
        self.read_for(store, root, &mut false).await
    }
    /// `read`, which sets `read` when it started a read of storage.
    pub(crate) async fn read_for(
        &self,
        store: &Arc<dyn ObjectStore>,
        root: &Path,
        read: &mut bool,
    ) -> Result<Arc<T>, StorageError> {
        if self.force_read {
            *read = true;
            return self.read_fresh(store.as_ref(), root).await;
        }
        let reading = {
            let mut state = crate::sync::lock(&self.state);
            if let Some(held) = state.held.as_ref()
                && self.young(held)
            {
                return Ok(held.head.clone());
            }
            // The order of starts alone would answer this check from memory.
            let extra = state.order.by_start().is_some_and(|copy| self.young(copy));
            match &state.reading {
                // A read that order would not have made is joined only while
                // it would still answer from memory: otherwise it would read
                // now, later than that read.
                Some((_, extra_read, reading)) if !extra_read || extra => reading.clone(),
                _ => {
                    *read = true;
                    let started = tokio::time::Instant::now();
                    let (cache, store, root) = (self.clone(), store.clone(), root.clone());
                    // Its own task: no waiting check has to poll it, and a
                    // cancelled check does not cancel the read of the others.
                    let task = tokio::spawn(async move {
                        let outcome = cache
                            .fresh_inner(store.as_ref(), &root, true, Some((started, extra)), None)
                            .await;
                        let mut state = crate::sync::lock(&cache.state);
                        if state
                            .reading
                            .as_ref()
                            .is_some_and(|(at, ..)| *at == started)
                        {
                            state.reading = None;
                        }
                        outcome
                    });
                    let reading = SharedHeadRead::new(Box::pin(async move {
                        task.await
                            .unwrap_or((started, Err(StorageError::StorageUnavailable)))
                    }));
                    state.reading = Some((started, extra, reading.clone()));
                    reading
                }
            }
        };
        let (read_started, outcome) = reading.clone().await;
        let mut state = crate::sync::lock(&self.state);
        // A task that panicked or was shut down did not remove its read.
        if state
            .reading
            .as_ref()
            .is_some_and(|(.., current)| current.ptr_eq(&reading))
        {
            state.reading = None;
        }
        match order::hand_over(
            self.held_now(&state),
            state.latest,
            read_started,
            outcome.is_ok(),
        ) {
            order::Handover::Held(head) => Ok(head),
            order::Handover::Unordered => Err(StorageError::StorageUnavailable),
            order::Handover::Outlasted => Err(StorageError::AuthorizationUnavailable),
            order::Handover::Error => outcome,
        }
    }
    /// The copy for [`order::hand_over`]: when its read started, whether it
    /// is young, and the head. For a serving head the one observation left,
    /// held or not ([`order::Order::candidate`]).
    fn held_now(&self, state: &HeadState<T>) -> Option<(tokio::time::Instant, bool, Arc<T>)> {
        let held = if T::NAME == ApiKeysArtifact::NAME {
            state.held.as_ref()
        } else {
            state.order.candidate()
        };
        held.map(|held| (held.started, self.young(held), held.head.clone()))
    }
    /// The held copy while it is younger than two intervals, and never a read
    /// of storage: the version check's loop is what keeps it, so a request with
    /// no young copy is refused, as a failed read would. Test suites that ask
    /// for a read at every check get one.
    pub(crate) async fn held(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
    ) -> Result<Arc<T>, StorageError> {
        if self.force_read {
            return self.fresh(store, root).await.1;
        }
        self.held_in_memory()
            .ok_or(StorageError::StorageUnavailable)
    }
    /// Coalesced single-flight fresh read for `consistency: "strong"` callers:
    /// returns the held copy if a read that started at or after `arrived`
    /// already succeeded and is still young; otherwise shares an in-flight
    /// strong read or starts one on its own task. Updates `held` on success,
    /// and on storage error preserves a young copy unless concurrent reads
    /// have already invalidated it; a read that finds no head is not an error
    /// here: the deletion drops the held head.
    pub(crate) async fn read_strong(
        &self,
        store: &Arc<dyn ObjectStore>,
        root: &Path,
        arrived: tokio::time::Instant,
    ) -> Result<Arc<T>, StorageError> {
        loop {
            let (wait_only, reading) = {
                let mut state = crate::sync::lock(&self.state);
                if !self.force_read
                    && let Some(held) = state.held.as_ref()
                    && held.started >= arrived
                    && self.young(held)
                {
                    return Ok(held.head.clone());
                }
                match &state.strong_reading {
                    Some((started, reading)) if *started >= arrived => (false, reading.clone()),
                    Some((_, reading)) => (true, reading.clone()),
                    None => {
                        let started = tokio::time::Instant::now();
                        let (cache, store, root) = (self.clone(), store.clone(), root.clone());
                        let task = tokio::spawn(async move {
                            let outcome = cache
                                .fresh_inner(store.as_ref(), &root, false, None, None)
                                .await;
                            let mut state = crate::sync::lock(&cache.state);
                            if state
                                .strong_reading
                                .as_ref()
                                .is_some_and(|(at, _)| *at == started)
                            {
                                state.strong_reading = None;
                            }
                            outcome
                        });
                        let reading = SharedHeadRead::new(Box::pin(async move {
                            task.await
                                .unwrap_or((started, Err(StorageError::StorageUnavailable)))
                        }));
                        state.strong_reading = Some((started, reading.clone()));
                        (false, reading)
                    }
                }
            };
            let (read_started, outcome) = reading.clone().await;
            let mut state = crate::sync::lock(&self.state);
            if state
                .strong_reading
                .as_ref()
                .is_some_and(|(_, current)| current.ptr_eq(&reading))
            {
                state.strong_reading = None;
            }
            if wait_only {
                continue;
            }
            // A concurrent refresh may have invalidated this result while
            // the caller was waiting for the shared task to hand it back.
            outcome?;
            return order::hand_over_strong(self.held_now(&state), read_started)
                .ok_or(StorageError::StorageUnavailable);
        }
    }
    /// Reads the head from storage and holds it for the checks of requests.
    /// A version check, a refresh, SIGHUP and the opening of a generation
    /// read here. A storage error drops a head whose read started earlier.
    /// A snapshot older than one the cache processed returns that newer head
    /// without replacing or refreshing it.
    pub(crate) async fn read_fresh(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
    ) -> Result<Arc<T>, StorageError> {
        self.fresh(store, root).await.1
    }
    /// `read_fresh` with the instant its read started.
    async fn fresh(&self, store: &dyn ObjectStore, root: &Path) -> HeadRead<T> {
        self.fresh_inner(store, root, true, None, None).await
    }
    /// `shared`: for a check's shared read, when it was started (its key in
    /// `reading`) and whether it is extra ([`order::Ended::extra`]).
    async fn fresh_inner(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
        clear_on_err: bool,
        shared: Option<(tokio::time::Instant, bool)>,
        mut adopted: Option<(u64, HeldHead<T>)>,
    ) -> HeadRead<T> {
        if T::NAME == ApiKeysArtifact::NAME {
            return self.fresh_keys(store, root, clear_on_err).await;
        }
        let path = root.clone().join(self.file);
        let mut first = true;
        loop {
            let (revision, started, seen, error) = if let Some((revision, held)) = adopted.take() {
                (
                    revision,
                    held.started,
                    order::Seen::Head(held),
                    StorageError::StorageUnavailable,
                )
            } else {
                let (revision, previous) = {
                    let state = crate::sync::lock(&self.state);
                    (state.order.revision(), state.held.clone())
                };
                let (started, started_at) = (tokio::time::Instant::now(), fyrr_core::clock::now());
                let read = HeldHead::read(store, &path, previous, started, started_at).await;
                let (seen, error) = match read {
                    Ok(Some(held)) => (order::Seen::Head(held), StorageError::StorageUnavailable),
                    Ok(None) => (order::Seen::NotFound, StorageError::StorageUnavailable),
                    Err(error) => (order::Seen::Failed, error),
                };
                (revision, started, seen, error)
            };
            let returned = match &seen {
                order::Seen::Head(read) => Some(read.head.clone()),
                _ => None,
            };
            let mut state = crate::sync::lock(&self.state);
            let decision = state.order.end(order::Ended {
                started,
                revision,
                seen,
                first,
                clear_on_err,
                extra: shared.is_some_and(|(_, extra)| extra),
            });
            // The held head ages from the earlier start of it and of the copy
            // the order of starts would hold.
            state.held = state.order.held().map(|(held, by_start)| HeldHead {
                started: held.started.min(by_start.started),
                started_at: held.started_at.min(by_start.started_at),
                ..held.clone()
            });
            state.latest = state.order.latest();
            // The incarnation of the newest head processed, and of a head the
            // order of starts holds from this read: on main a read that was
            // the latest set it, also where this one repeats or a failure
            // keeps it from being held.
            let advanced = match &decision {
                order::Decision::Hold => returned.clone(),
                order::Decision::Newer(held) => Some(held.head.clone()),
                _ => returned.clone().filter(|read| {
                    state.order.by_start().is_some_and(|copy| {
                        copy.started == started && Arc::ptr_eq(&copy.head, read)
                    })
                }),
            };
            if !self.force_read
                && let Some(serving) = advanced.as_deref().and_then(as_serving_head)
            {
                state.latest_incarnation = Some(serving.incarnation.clone());
            }
            let outcome = match decision {
                order::Decision::Hold | order::Decision::Return => returned.ok_or(error),
                order::Decision::Newer(held) => Ok(held.head),
                order::Decision::Refuse => Err(StorageError::StorageUnavailable),
                order::Decision::Repeat => {
                    // A check that arrives now starts its own read, as it
                    // would where this one had ended.
                    if let Some((key, _)) = shared
                        && state.reading.as_ref().is_some_and(|(at, ..)| *at == key)
                    {
                        state.reading = None;
                    }
                    first = false;
                    continue;
                }
                order::Decision::Fail => Err(error),
            };
            return (started, outcome);
        }
    }
    /// The deployment keys. A key set has no incarnation and no publication
    /// sequence, so no two of them are ever ordered and [`order::Order`] does
    /// not apply (its enumeration models serving heads only): reads that
    /// overlap and disagree drop the held keys and read once more.
    async fn fresh_keys(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
        clear_on_err: bool,
    ) -> HeadRead<T> {
        let path = root.clone().join(self.file);
        let mut retry = true;
        loop {
            let (before, previous) = {
                let state = crate::sync::lock(&self.state);
                (state.key_reads, state.held.clone())
            };
            let (started, started_at) = (tokio::time::Instant::now(), fyrr_core::clock::now());
            let outcome = HeldHead::read(store, &path, previous, started, started_at)
                .await
                .and_then(|held| held.ok_or(StorageError::StorageUnavailable));
            let mut state = crate::sync::lock(&self.state);
            // A later GET may have captured the older key set. When reads
            // overlap, neither their start nor completion order can settle a
            // disagreement. Drop both snapshots and read once after the conflict.
            if let Ok(keys) = &outcome {
                let overlap = before != state.key_reads;
                state.key_reads += 1;
                if overlap
                    && state
                        .held
                        .as_ref()
                        .is_none_or(|held| held.head != keys.head)
                {
                    state.held = None;
                    state.latest = Some(tokio::time::Instant::now());
                    if std::mem::take(&mut retry) {
                        continue;
                    }
                    return (started, Err(StorageError::StorageUnavailable));
                }
            }
            if state.latest.is_none_or(|latest| latest <= started) {
                match &outcome {
                    Ok(head) => {
                        state.latest = Some(started);
                        state.held = Some(head.clone());
                    }
                    Err(_) if clear_on_err => {
                        state.latest = Some(started);
                        state.held = None;
                    }
                    Err(_) => {}
                }
            }
            return (started, outcome.map(|held| held.head));
        }
    }
}

impl<T: 'static> order::Snapshot for HeldHead<T> {
    fn same_incarnation(&self, other: &Self) -> bool {
        match (as_serving_head(&*self.head), as_serving_head(&*other.head)) {
            (Some(head), Some(other)) => head.incarnation == other.incarnation,
            _ => false,
        }
    }
    fn newer(&self, other: &Self) -> bool {
        match (as_serving_head(&*self.head), as_serving_head(&*other.head)) {
            (Some(head), Some(other)) => serving_head_newer(head, other),
            _ => false,
        }
    }
    fn started_later(&self, other: &Self) -> bool {
        self.started_at > other.started_at
    }
}

fn as_serving_head<T: 'static>(head: &T) -> Option<&ServingHead> {
    (head as &dyn std::any::Any).downcast_ref()
}

fn serving_head_newer(incoming: &ServingHead, current: &ServingHead) -> bool {
    let incoming_seq = incoming.content.as_ref().map_or(0, |c| c.sequence);
    let current_seq = current.content.as_ref().map_or(0, |c| c.sequence);
    incoming_seq > current_seq
        || incoming.identity.generation > current.identity.generation
        || incoming.policy.generation > current.policy.generation
}

/// The artifact `pointer` names, read and checked against its digest once: a
/// pointer names one immutable object, so this process keeps the newest
/// `ARTIFACT_GENERATIONS` of each kind of each namespace incarnation it read,
/// and serves those again without a request. Concurrent misses for the same
/// artifact share one storage read and parse; errors are never cached. An
/// artifact of another location, incarnation, object or digest is read anew.
/// `store` and `root` are those of `config`, as [`namespace_store`] opens them,
/// or a wrapper of them.
pub async fn artifact<T: fyrr_core::Contract + Send + Sync + 'static>(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &Path,
    incarnation: &str,
    pointer: &GenerationPointer,
) -> Result<Arc<T>, StorageError> {
    artifact_for_cached(config, store, root, incarnation, pointer, &mut false, None).await
}

/// [`artifact`], setting `read` when this caller started a read of storage.
#[cfg(test)]
pub(crate) async fn artifact_for<T: fyrr_core::Contract + Send + Sync + 'static>(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &Path,
    incarnation: &str,
    pointer: &GenerationPointer,
    read: &mut bool,
) -> Result<Arc<T>, StorageError> {
    artifact_for_cached(config, store, root, incarnation, pointer, read, None).await
}

async fn artifact_for_cached<T: fyrr_core::Contract + Send + Sync + 'static>(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &Path,
    incarnation: &str,
    pointer: &GenerationPointer,
    read: &mut bool,
    binding: Option<&CacheBinding<T>>,
) -> Result<Arc<T>, StorageError> {
    let location = namespace_location_arc(config)?;
    let lookup = ArtifactLookup::of::<T>(&location, root, incarnation, pointer);
    loop {
        let flight = {
            let mut registry = ARTIFACTS
                .lock()
                .map_err(|_| StorageError::StorageUnavailable)?;
            if let Some(held) = registry.held.get(&lookup)
                && let Ok(held) = held.downcast::<T>()
            {
                drop(registry);
                if let Some(binding) = binding {
                    drop(binding.publish(&held));
                }
                return Ok(held);
            }
            let key = lookup.to_key();
            if let Some(existing) = registry.in_flight.get_mut(&key) {
                if let Some(binding) = binding {
                    existing.publishers.push(binding.erased_publisher());
                }
                FlightRole::Wait(existing.tx.subscribe())
            } else {
                // Re-check the caller's slot under ARTIFACTS before claiming
                // leadership: artifacts larger than ARTIFACT_BYTES_KEPT are
                // published into every participant's slot under ARTIFACTS
                // before the in-flight entry is removed.
                if let Some(binding) = binding
                    && let Some(held) = binding.cache.held(&binding.pointer)
                {
                    return Ok(held);
                }
                let id = registry.next_id;
                registry.next_id = registry.next_id.wrapping_add(1);
                let (tx, _rx) = tokio::sync::watch::channel(Flight::Loading);
                let mut publishers = Vec::new();
                if let Some(binding) = binding {
                    publishers.push(binding.erased_publisher());
                }
                registry.in_flight.insert(
                    key.clone(),
                    FlightEntry {
                        id,
                        tx: tx.clone(),
                        publishers,
                    },
                );
                FlightRole::Lead(FlightGuard {
                    key: Some(key),
                    id,
                    tx: Some(tx),
                })
            }
        };
        match flight {
            FlightRole::Lead(guard) => {
                *read = true;
                return read_artifact_guarded(store, root, pointer, guard).await;
            }
            FlightRole::Wait(mut rx) => {
                let outcome = loop {
                    {
                        let state = rx.borrow_and_update();
                        match &*state {
                            Flight::Loading => {}
                            Flight::Done(result) => break Some(result.clone()),
                            Flight::Cancelled => break None,
                        }
                    }
                    if rx.changed().await.is_err() {
                        break None;
                    }
                };
                if let Some(result) = outcome {
                    return result?
                        .downcast::<T>()
                        .map_err(|_| StorageError::AuthorizationUnavailable);
                }
            }
        }
    }
}

/// [`artifact`] read from storage whatever this process holds, as a write that
/// rewrites what it read does: an object damaged since it was held is found.
pub async fn artifact_fresh<T: fyrr_core::Contract + Send + Sync + 'static>(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &Path,
    incarnation: &str,
    pointer: &GenerationPointer,
) -> Result<Arc<T>, StorageError> {
    let key = ArtifactKey::of::<T>(namespace_location(config)?, root, incarnation, pointer);
    read_artifact(store, root, pointer, key).await
}

async fn fetch_artifact_bytes(
    store: &dyn object_store::ObjectStore,
    root: &Path,
    pointer: &GenerationPointer,
) -> Result<axum::body::Bytes, StorageError> {
    store
        .get(&object_store::path::Path::from(format!(
            "{root}/{}",
            pointer.object
        )))
        .await
        .map_err(|_| StorageError::StorageUnavailable)?
        .bytes()
        .await
        .map_err(|_| StorageError::StorageUnavailable)
}

async fn read_artifact<T: fyrr_core::Contract + Send + Sync + 'static>(
    store: &dyn object_store::ObjectStore,
    root: &Path,
    pointer: &GenerationPointer,
    key: ArtifactKey,
) -> Result<Arc<T>, StorageError> {
    let bytes = fetch_artifact_bytes(store, root, pointer).await?;
    let expected = pointer.digest.clone();
    // A directory's identity takes a second or more to hash and parse: off the
    // runtime, whose other requests it would hold up meanwhile. It is held
    // there too, as main holds it once read: a caller that gives up meanwhile
    // leaves it held for the next one.
    tokio::task::spawn_blocking(move || {
        let parsed = parse_verified::<T>(&bytes, &expected)?;
        hold_artifact(key, bytes.len() as u64, parsed.clone())?;
        Ok(parsed)
    })
    .await
    .map_err(|_| StorageError::AuthorizationUnavailable)?
}

async fn read_artifact_guarded<T: fyrr_core::Contract + Send + Sync + 'static>(
    store: &dyn object_store::ObjectStore,
    root: &Path,
    pointer: &GenerationPointer,
    guard: FlightGuard,
) -> Result<Arc<T>, StorageError> {
    let bytes = match fetch_artifact_bytes(store, root, pointer).await {
        Ok(bytes) => bytes,
        Err(error) => {
            let _ = guard.finish(Err(error), None);
            return Err(error);
        }
    };
    let expected = pointer.digest.clone();
    // Moving `guard` into `spawn_blocking` ensures that a caller giving up
    // during parse still publishes into every waiting cache slot, holds the
    // artifact, retires the flight, and wakes waiters.
    tokio::task::spawn_blocking(move || match parse_verified::<T>(&bytes, &expected) {
        Ok(parsed) => {
            let erased: Arc<dyn std::any::Any + Send + Sync> = parsed.clone();
            guard.finish(Ok(erased), Some(bytes.len() as u64))?;
            Ok(parsed)
        }
        Err(error) => {
            let _ = guard.finish(Err(error), None);
            Err(error)
        }
    })
    .await
    .map_err(|_| StorageError::AuthorizationUnavailable)?
}

fn parse_verified<T: fyrr_core::Contract + Send + Sync + 'static>(
    bytes: &[u8],
    expected_digest: &str,
) -> Result<Arc<T>, StorageError> {
    if digest(bytes) != expected_digest {
        return Err(StorageError::AuthorizationUnavailable);
    }
    Ok(Arc::new(parse_stored(
        bytes,
        StorageError::AuthorizationUnavailable,
    )?))
}

#[derive(Clone, PartialEq, Eq, Hash)]
pub(super) struct ArtifactKey {
    pub(super) kind: std::any::TypeId,
    /// [`namespace_location`].
    pub(super) location: String,
    pub(super) root: String,
    pub(super) incarnation: String,
    pub(super) object: String,
    pub(super) digest: String,
}
impl ArtifactKey {
    pub(super) fn of<T: 'static>(
        location: String,
        root: &Path,
        incarnation: &str,
        pointer: &GenerationPointer,
    ) -> Self {
        Self {
            kind: std::any::TypeId::of::<T>(),
            location,
            root: root.to_string(),
            incarnation: incarnation.to_owned(),
            object: pointer.object.clone(),
            digest: pointer.digest.clone(),
        }
    }

    fn matches(&self, lookup: &ArtifactLookup<'_>) -> bool {
        self.kind == lookup.kind
            && self.location == lookup.location
            && self.root == lookup.root
            && self.incarnation == lookup.incarnation
            && self.object == lookup.object
            && self.digest == lookup.digest
    }
}

struct ArtifactLookup<'a> {
    kind: std::any::TypeId,
    location: &'a str,
    root: &'a str,
    incarnation: &'a str,
    object: &'a str,
    digest: &'a str,
}

impl<'a> ArtifactLookup<'a> {
    fn of<T: 'static>(
        location: &'a str,
        root: &'a Path,
        incarnation: &'a str,
        pointer: &'a GenerationPointer,
    ) -> Self {
        Self {
            kind: std::any::TypeId::of::<T>(),
            location,
            root: root.as_ref(),
            incarnation,
            object: pointer.object.as_str(),
            digest: pointer.digest.as_str(),
        }
    }

    fn to_key(&self) -> ArtifactKey {
        ArtifactKey {
            kind: self.kind,
            location: self.location.to_owned(),
            root: self.root.to_owned(),
            incarnation: self.incarnation.to_owned(),
            object: self.object.to_owned(),
            digest: self.digest.to_owned(),
        }
    }
}

/// An artifact read, with the size of its stored bytes.
type HeldArtifact = (ArtifactKey, u64, Arc<dyn std::any::Any + Send + Sync>);

/// Artifacts held by this process, least recently used at the front, with a
/// running byte total for O(1) global eviction.
#[derive(Default)]
pub(super) struct HeldArtifacts {
    entries: VecDeque<HeldArtifact>,
    total_bytes: u64,
}

impl HeldArtifacts {
    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub(super) fn iter(&self) -> std::collections::vec_deque::Iter<'_, HeldArtifact> {
        self.entries.iter()
    }

    #[cfg(test)]
    pub(super) fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    fn get(&mut self, lookup: &ArtifactLookup<'_>) -> Option<Arc<dyn std::any::Any + Send + Sync>> {
        let at = self
            .entries
            .iter()
            .position(|(of, ..)| of.matches(lookup))?;
        let entry = self.entries.remove(at)?;
        let found = Arc::clone(&entry.2);
        self.entries.push_back(entry);
        Some(found)
    }

    fn insert(
        &mut self,
        key: ArtifactKey,
        bytes: u64,
        value: Arc<dyn std::any::Any + Send + Sync>,
    ) {
        if let Some(at) = self.entries.iter().position(|(of, ..)| *of == key)
            && let Some((_, removed_bytes, _)) = self.entries.remove(at)
        {
            self.total_bytes = self.total_bytes.saturating_sub(removed_bytes);
        }
        if bytes > ARTIFACT_BYTES_KEPT {
            return;
        }
        let same = |of: &ArtifactKey| {
            of.kind == key.kind && of.location == key.location && of.root == key.root
        };
        let same_count = self.entries.iter().filter(|(of, ..)| same(of)).count();
        let mut drop_same = same_count.saturating_sub(ARTIFACT_GENERATIONS - 1);
        if drop_same > 0 {
            let mut removed_bytes = 0u64;
            self.entries.retain(|(of, size, _)| {
                if drop_same > 0 && same(of) {
                    drop_same -= 1;
                    removed_bytes += *size;
                    false
                } else {
                    true
                }
            });
            self.total_bytes = self.total_bytes.saturating_sub(removed_bytes);
        }
        while !self.entries.is_empty()
            && (self.entries.len() >= ARTIFACTS_MAX
                || self.total_bytes + bytes > ARTIFACT_BYTES_MAX)
        {
            if let Some((_, removed_bytes, _)) = self.entries.pop_front() {
                self.total_bytes = self.total_bytes.saturating_sub(removed_bytes);
            }
        }
        self.total_bytes += bytes;
        self.entries.push_back((key, bytes, value));
    }
}

#[derive(Clone)]
enum Flight {
    Loading,
    Done(Result<Arc<dyn std::any::Any + Send + Sync>, StorageError>),
    Cancelled,
}

struct FlightEntry {
    id: u64,
    tx: tokio::sync::watch::Sender<Flight>,
    publishers: Vec<ErasedPublish>,
}

enum FlightRole {
    Lead(FlightGuard),
    Wait(tokio::sync::watch::Receiver<Flight>),
}

struct FlightGuard {
    key: Option<ArtifactKey>,
    id: u64,
    tx: Option<tokio::sync::watch::Sender<Flight>>,
}

impl FlightGuard {
    fn finish(
        mut self,
        result: Result<Arc<dyn std::any::Any + Send + Sync>, StorageError>,
        bytes: Option<u64>,
    ) -> Result<(), StorageError> {
        let mut publish_result = result;
        let mut replaced_values = Vec::new();
        let mut unused_publishers = Vec::new();
        if let Some(key) = self.key.take() {
            match ARTIFACTS.lock() {
                Ok(mut registry) => {
                    let publishers = registry.remove_flight(&key, self.id);
                    if let (Ok(value), Some(bytes)) = (&publish_result, bytes) {
                        for publish in publishers {
                            if let Some(replaced) = publish(value) {
                                replaced_values.push(replaced);
                            }
                        }
                        #[cfg(feature = "test-store")]
                        let cache_off = test_store::artifact_cache_off();
                        #[cfg(not(feature = "test-store"))]
                        let cache_off = false;
                        if !cache_off {
                            registry.held.insert(key, bytes, Arc::clone(value));
                        }
                    } else {
                        unused_publishers = publishers;
                    }
                }
                Err(_) => {
                    if publish_result.is_ok() {
                        publish_result = Err(StorageError::StorageUnavailable);
                    }
                }
            }
        }
        drop((replaced_values, unused_publishers));
        let outcome = publish_result.as_ref().map(|_| ()).map_err(|error| *error);
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Flight::Done(publish_result));
        }
        outcome
    }
}

impl Drop for FlightGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.tx.take() {
            let unused_publishers = self.key.take().and_then(|key| {
                ARTIFACTS
                    .lock()
                    .ok()
                    .map(|mut r| r.remove_flight(&key, self.id))
            });
            drop(unused_publishers);
            let _ = tx.send(Flight::Cancelled);
        }
    }
}

#[derive(Default)]
struct ArtifactRegistry {
    held: HeldArtifacts,
    in_flight: HashMap<ArtifactKey, FlightEntry>,
    next_id: u64,
}

impl ArtifactRegistry {
    fn remove_flight(&mut self, key: &ArtifactKey, id: u64) -> Vec<ErasedPublish> {
        if self.in_flight.get(key).is_some_and(|entry| entry.id == id) {
            self.in_flight
                .remove(key)
                .map_or_else(Vec::new, |entry| entry.publishers)
        } else {
            Vec::new()
        }
    }
}

/// Artifacts held and reads currently in flight, guarded by one mutex so
/// publishing to `held` and retiring `in_flight` happen atomically.
static ARTIFACTS: LazyLock<std::sync::Mutex<ArtifactRegistry>> = LazyLock::new(Default::default);

#[cfg(test)]
pub(super) fn has_in_flight(object: &str) -> bool {
    crate::sync::lock(&ARTIFACTS)
        .in_flight
        .keys()
        .any(|key| key.object == object)
}
/// Generations kept of one kind of one namespace: the served one and the one
/// before it.
const ARTIFACT_GENERATIONS: usize = 2;
/// Artifacts kept in all.
pub(super) const ARTIFACTS_MAX: usize = 256;
/// Stored bytes of the artifacts kept in all, which their parsed form roughly
/// follows. An identity artifact of 100,000 principals is about 16 MiB.
pub(super) const ARTIFACT_BYTES_MAX: u64 = 64 * 1024 * 1024;
/// A larger artifact is read each time and never kept.
pub(super) const ARTIFACT_BYTES_KEPT: u64 = ARTIFACT_BYTES_MAX / 2;

fn hold_artifact(
    key: ArtifactKey,
    bytes: u64,
    value: Arc<dyn std::any::Any + Send + Sync>,
) -> Result<(), StorageError> {
    #[cfg(feature = "test-store")]
    if test_store::artifact_cache_off() {
        return Ok(());
    }
    let mut registry = ARTIFACTS
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    hold_in(&mut registry.held, key, bytes, value);
    Ok(())
}

/// Holds `value` in `held` within `ARTIFACT_GENERATIONS` of its kind and
/// namespace, `ARTIFACTS_MAX` and `ARTIFACT_BYTES_MAX`, least recently used out
/// first; one over `ARTIFACT_BYTES_KEPT` is not held.
pub(super) fn hold_in(
    held: &mut HeldArtifacts,
    key: ArtifactKey,
    bytes: u64,
    value: Arc<dyn std::any::Any + Send + Sync>,
) {
    held.insert(key, bytes, value);
}

mod order;
#[cfg(test)]
mod ordering_tests;
#[cfg(test)]
mod sim_tests;
#[cfg(test)]
mod tests;
