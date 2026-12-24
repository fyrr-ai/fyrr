//! Namespace-local row admissions, shared scans and their memory charges.
use super::*;
use crate::lru::Lru;
use crate::shared::{Shared, WeakShared};
use futures::future::BoxFuture;
use std::collections::HashMap;

const AUTHORIZATION_CACHE_SUBJECTS: usize = 1024;
static DEBUG: std::sync::LazyLock<bool> = std::sync::LazyLock::new(|| {
    matches!(std::env::var("RUST_LOG").as_deref(), Ok("debug" | "trace"))
});

/// Authorized data never crosses a subject or publication boundary.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct AuthorizationCacheKey {
    pub(super) namespace: String,
    pub(super) incarnation: String,
    pub(super) subject: String,
    pub(super) identity: String,
    pub(super) identity_generation: u64,
    pub(super) policy: String,
    pub(super) policy_generation: u64,
    pub(super) content: u64,
}
impl AuthorizationCacheKey {
    pub(super) fn memory_bound(&self) -> usize {
        std::mem::size_of::<Self>()
            + self.namespace.capacity()
            + self.incarnation.capacity()
            + self.subject.capacity()
            + self.identity.capacity()
            + self.policy.capacity()
    }
}
#[derive(Debug)]
pub(crate) struct CachedAdmission {
    pub(super) _cache_claim: Arc<tokio::sync::OwnedSemaphorePermit>,
    pub(super) admission: Arc<Admission>,
}
#[cfg(test)]
impl CachedAdmission {
    pub(super) fn estimated_private_bytes(&self) -> usize {
        std::mem::size_of::<Self>() + self.admission.estimated_private_bytes()
    }
}

/// The content-row count of one content version, set by its first count.
pub(crate) type ContentRows = Arc<tokio::sync::OnceCell<Option<u64>>>;

pub(super) struct FlightTable<T: Clone + Send + 'static> {
    kind: FlightKind,
    entries: HashMap<Arc<AuthorizationCacheKey>, WeakShared<T>>,
    #[cfg(test)]
    starts: u64,
    #[cfg(test)]
    joins: u64,
}
impl<T: Clone + Send + 'static> FlightTable<T> {
    fn new(kind: FlightKind) -> Self {
        Self {
            kind,
            entries: HashMap::new(),
            #[cfg(test)]
            starts: 0,
            #[cfg(test)]
            joins: 0,
        }
    }

    pub(super) fn join(&mut self, key: &AuthorizationCacheKey) -> Option<Shared<T>> {
        let Some(shared) = self.entries.get(key)?.upgrade() else {
            // The last waiter may be waiting to drop its guard behind this
            // lock. A retry must insert its own key, distinct from that guard.
            self.entries.remove(key);
            return None;
        };
        #[cfg(test)]
        {
            self.joins += 1;
        }
        Some(shared)
    }

    /// The future owns the guard from creation, even before its first poll.
    /// Completion retires the entry before any waiter can observe a result.
    pub(super) fn join_or_start(
        &mut self,
        key: AuthorizationCacheKey,
        cache: &Arc<std::sync::Mutex<AuthorizationCache>>,
        start: impl FnOnce(FlightGuard) -> BoxFuture<'static, T>,
    ) -> Shared<T> {
        if let Some(shared) = self.join(&key) {
            return shared;
        }
        #[cfg(test)]
        {
            self.starts += 1;
        }
        let key = Arc::new(key);
        let shared = Shared::new(start(FlightGuard {
            cache: cache.clone(),
            key: Some(key.clone()),
            kind: self.kind,
        }));
        self.entries.insert(key, shared.downgrade());
        shared
    }

    fn remove(&mut self, key: &Arc<AuthorizationCacheKey>) {
        if self
            .entries
            .get_key_value(key)
            .is_some_and(|(active, _)| Arc::ptr_eq(active, key))
        {
            self.entries.remove(key);
        }
    }

    fn len(&self) -> usize {
        self.entries.len()
    }
}

pub(super) type AdmissionResult = Result<Arc<Admission>>;

/// Both the row scan and the routing walk can reuse a cached admission.
pub(super) enum AdmissionPlan<T> {
    Cached(Arc<Admission>),
    Wait(Shared<T>),
}

#[derive(Clone, Copy)]
enum FlightKind {
    Admission,
    Route,
}

#[derive(Clone)]
pub(super) struct RouteResult {
    pub(super) outcome: Result<Option<Arc<Admission>>>,
    pub(super) fallback_probes: usize,
}

/// Removes an in-flight entry if its shared future finishes with an error or is
/// cancelled when its last waiter drops.
pub(super) struct FlightGuard {
    cache: Arc<std::sync::Mutex<AuthorizationCache>>,
    key: Option<Arc<AuthorizationCacheKey>>,
    kind: FlightKind,
}
impl FlightGuard {
    /// Publish the admission and retire exactly this flight under one lock.
    /// Drop any evicted entries after releasing the cache.
    pub(super) fn keep(mut self, admission: Arc<Admission>) -> AdmissionResult {
        let key = self.key.as_ref().expect("active flight");
        let incoming = key.memory_bound() + admission.memory_bound();
        let estimated = entry_estimated_bytes(key, &admission);
        let (kept, deferred) = {
            let mut cache = self.cache.lock().map_err(|_| AuthorizationUnavailable)?;
            let result = cache.keep_sized(key.clone(), admission, incoming, estimated);
            cache.remove_flight(self.kind, key);
            result
        };
        self.key = None;
        drop(deferred);
        Ok(kept)
    }
}
impl Drop for FlightGuard {
    fn drop(&mut self) {
        if let Some(key) = self.key.take()
            && let Ok(mut cache) = self.cache.lock()
        {
            cache.remove_flight(self.kind, &key);
        }
    }
}

fn entry_estimated_bytes(key: &AuthorizationCacheKey, admission: &Admission) -> usize {
    key.memory_bound()
        + std::mem::size_of::<CachedAdmission>()
        + admission.estimated_private_bytes()
}

struct Resident {
    entry: Arc<CachedAdmission>,
    estimated_bytes: usize,
}

impl Resident {
    fn reclaimable(&self) -> usize {
        if Arc::strong_count(&self.entry) == 1 && Arc::strong_count(&self.entry._cache_claim) == 1 {
            self.entry._cache_claim.num_permits()
        } else {
            0
        }
    }

    fn remove(self, total: &mut usize) -> Arc<CachedAdmission> {
        *total = total.saturating_sub(self.estimated_bytes);
        self.entry
    }

    fn evict(
        self,
        total: &mut usize,
        deferred: &mut Vec<Arc<Admission>>,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        let entry = Arc::try_unwrap(self.remove(total)).ok()?;
        deferred.push(entry.admission);
        Some(entry._cache_claim)
    }
}

/// Release permits during eviction but drop large allocations after unlocking.
#[derive(Default)]
struct Evicted {
    admissions: Vec<Arc<Admission>>,
    batches: Option<Vec<RecordBatch>>,
}

pub(crate) struct AuthorizationCache {
    pub(super) vectors: super::filtered_vectors::FilteredVectors,
    // Always reclaimable, including during a replay or a fill of the active slot.
    pub(super) spare_vectors: Option<super::filtered_vectors::Vectors>,
    residents: Lru<Arc<AuthorizationCacheKey>, Resident>,
    /// Running sum of `entry_estimated_bytes` over all resident entries.
    total_estimated_bytes: usize,
    pub(super) admission_flights: FlightTable<AdmissionResult>,
    pub(super) route_flights: FlightTable<RouteResult>,
    /// The live rows of one content version of one namespace incarnation that
    /// hold a document, not a state marker; counted once per version
    /// (`content_rows`), unknown if that failed. Every worker shares the cell,
    /// so queries that need the count at once await one count. A namespace
    /// created again restarts its versions, so the incarnation is part of the key.
    pub(super) content_rows: Option<(String, u64, ContentRows)>,
    pub(super) budget: Arc<tokio::sync::Semaphore>,
    pub(super) max_bytes: usize,
}
impl std::fmt::Debug for AuthorizationCache {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AuthorizationCache")
            .field("len", &self.residents.len())
            .field("total_estimated_bytes", &self.total_estimated_bytes)
            .field("max_bytes", &self.max_bytes)
            .field("in_flight_admissions", &self.admission_flights.len())
            .field("in_flight_routes", &self.route_flights.len())
            .finish_non_exhaustive()
    }
}
impl Default for AuthorizationCache {
    fn default() -> Self {
        Self::with_max_bytes(AUTHORIZATION_CACHE_MAX_BYTES)
    }
}
impl AuthorizationCache {
    pub(crate) fn with_max_bytes(max_bytes: usize) -> Self {
        Self {
            vectors: Arc::default(),
            spare_vectors: None,
            residents: Lru::default(),
            total_estimated_bytes: 0,
            admission_flights: FlightTable::new(FlightKind::Admission),
            route_flights: FlightTable::new(FlightKind::Route),
            content_rows: None,
            budget: Arc::new(tokio::sync::Semaphore::new(max_bytes)),
            max_bytes,
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.residents.len()
    }
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.residents.len() == 0
    }
    #[cfg(test)]
    pub(super) fn total_estimated_bytes(&self) -> usize {
        self.total_estimated_bytes
    }
    #[cfg(test)]
    pub(super) fn backing_capacity(&self) -> usize {
        self.residents.backing_capacity()
    }
    #[cfg(test)]
    pub(super) fn clear(&mut self) {
        self.residents = Lru::default();
        self.total_estimated_bytes = 0;
    }
    /// Resident entries from oldest to newest.
    #[cfg(test)]
    pub(super) fn iter(&self) -> Vec<(&AuthorizationCacheKey, &Arc<CachedAdmission>)> {
        self.residents
            .iter()
            .map(|(key, value)| (key.as_ref(), &value.entry))
            .collect()
    }
    #[cfg(test)]
    pub(super) fn subjects(&self) -> Vec<String> {
        self.iter()
            .into_iter()
            .map(|(k, _)| k.subject.clone())
            .collect()
    }
    #[cfg(test)]
    pub(super) fn in_flight_counts(&self) -> (usize, usize) {
        (self.admission_flights.len(), self.route_flights.len())
    }
    #[cfg(test)]
    pub(super) fn flight_metrics(&self) -> ((u64, u64), (u64, u64)) {
        (
            (self.admission_flights.starts, self.admission_flights.joins),
            (self.route_flights.starts, self.route_flights.joins),
        )
    }

    fn retain_residents(
        &mut self,
        keep: impl Fn(&AuthorizationCacheKey) -> bool,
    ) -> Vec<Arc<CachedAdmission>> {
        let removed = self
            .residents
            .extract_if(|key, _| !keep(key))
            .map(|value| value.remove(&mut self.total_estimated_bytes))
            .collect();
        if self.residents.len() == 0 {
            self.residents = Lru::default();
        }
        removed
    }

    /// Apply the same retention rule to admissions and the count. The caller
    /// drops displaced admissions outside the lock.
    pub(crate) fn retain_content(
        &mut self,
        keep: impl Fn(&str, u64) -> bool,
    ) -> Vec<Arc<CachedAdmission>> {
        if self
            .content_rows
            .as_ref()
            .is_some_and(|(of, version, _)| !keep(of, *version))
        {
            self.content_rows = None;
        }
        self.retain_residents(|key| keep(&key.incarnation, key.content))
    }

    pub(super) fn retire_subject_through(
        &mut self,
        subject: &str,
        incarnation: &str,
        generation: u64,
    ) -> Vec<Arc<CachedAdmission>> {
        self.retain_residents(|key| {
            key.subject != subject
                || key.incarnation != incarnation
                || key.identity_generation > generation
        })
    }

    /// The cell of the content rows of `version` of `incarnation`: the one kept
    /// for them, or a new empty one that replaces the cell of another version.
    pub(crate) fn content_rows(&mut self, incarnation: &str, version: u64) -> ContentRows {
        match &self.content_rows {
            Some((of, kept, rows)) if of == incarnation && *kept == version => rows.clone(),
            _ => {
                let rows = ContentRows::default();
                self.content_rows = Some((incarnation.to_owned(), version, rows.clone()));
                rows
            }
        }
    }

    fn remove_flight(&mut self, kind: FlightKind, key: &Arc<AuthorizationCacheKey>) {
        match kind {
            FlightKind::Admission => self.admission_flights.remove(key),
            FlightKind::Route => self.route_flights.remove(key),
        }
    }

    /// Workers share the mask without pinning its cache permit.
    pub(super) fn lookup(&mut self, key: &AuthorizationCacheKey) -> Option<Arc<Admission>> {
        Some(self.get(key)?.admission.clone())
    }

    pub(super) fn get(&mut self, key: &AuthorizationCacheKey) -> Option<Arc<CachedAdmission>> {
        Some(self.residents.get(key)?.entry.clone())
    }

    /// Return the idle batches for disposal outside the admission lock.
    pub(super) fn reclaim_spare(&mut self, incoming: usize) -> Option<Vec<RecordBatch>> {
        if self.budget.available_permits() >= incoming {
            return None;
        }
        self.spare_vectors.take().map(|v| v.batches)
    }

    /// Evict before reserving; held entries keep their permits after eviction.
    /// Verifies enough unpinned permits exist before evicting any entry so an
    /// unsatisfiable reservation never wipes the cache.
    #[cfg(test)]
    pub(super) fn reserve(
        &mut self,
        key: &AuthorizationCacheKey,
        incoming: usize,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        let mut deferred = Evicted::default();
        let claim = self.reserve_deferred(key, incoming, &mut deferred);
        drop(deferred);
        claim
    }

    fn reserve_deferred(
        &mut self,
        key: &AuthorizationCacheKey,
        incoming: usize,
        deferred: &mut Evicted,
    ) -> Option<Arc<tokio::sync::OwnedSemaphorePermit>> {
        if incoming > self.max_bytes {
            return None;
        }
        // Admissions have priority over idle filtered vectors.
        deferred.batches = self.reclaim_spare(incoming);
        if self.budget.available_permits() < incoming
            && let Ok(mut vectors) = self.vectors.try_write()
        {
            *vectors = None;
        }
        let incoming_u32 = u32::try_from(incoming).ok()?;
        let existing = self.residents.peek(key);
        if existing.is_none()
            && self.residents.len() < AUTHORIZATION_CACHE_SUBJECTS
            && let Ok(claim) = self.budget.clone().try_acquire_many_owned(incoming_u32)
        {
            return Some(Arc::new(claim));
        }

        // Prove the reservation can fit before displacing any entry.
        let available = self.budget.available_permits();
        if available.saturating_add(existing.map_or(0, Resident::reclaimable)) < incoming {
            let mut reclaimable = available;
            for (_, value) in self.residents.iter() {
                reclaimable = reclaimable.saturating_add(value.reclaimable());
                if reclaimable >= incoming {
                    break;
                }
            }
            if reclaimable < incoming {
                return None;
            }
        }

        let total = &mut self.total_estimated_bytes;
        if existing.is_some()
            && let Some(value) = self.residents.remove(key)
            && let Some(claim) = value.evict(total, &mut deferred.admissions)
            && claim.num_permits() == incoming
            && Arc::strong_count(&claim) == 1
        {
            return Some(claim);
        }

        let claim = || {
            self.budget
                .clone()
                .try_acquire_many_owned(incoming_u32)
                .ok()
                .map(Arc::new)
        };
        if self.residents.len() < AUTHORIZATION_CACHE_SUBJECTS
            && let Some(permit) = claim()
        {
            return Some(permit);
        }
        // Skip pinned entries while short of bytes. When only the subject
        // count is full, evict the oldest regardless of who still holds it.
        for value in self.residents.extract_if(|_, value| {
            self.budget.available_permits() >= incoming || value.reclaimable() > 0
        }) {
            value.evict(total, &mut deferred.admissions);
            if let Some(permit) = claim() {
                return Some(permit);
            }
        }
        None
    }

    /// Retains a complete admission and returns the one of its key to bind: an
    /// entry with partition maps, which another worker made meanwhile, is not
    /// replaced by one without. The caller holds the cache's lock throughout.
    #[cfg(test)]
    pub(super) fn keep(
        &mut self,
        key: AuthorizationCacheKey,
        admission: Arc<Admission>,
    ) -> Arc<Admission> {
        let incoming = key.memory_bound() + admission.memory_bound();
        let estimated = entry_estimated_bytes(&key, &admission);
        let (kept, deferred) = self.keep_sized(Arc::new(key), admission, incoming, estimated);
        drop(deferred);
        kept
    }

    /// Retains a complete admission using `incoming` and `estimated` sizes
    /// precomputed outside the cache mutex, returning any displaced admissions
    /// so the caller drops them after unlocking.
    fn keep_sized(
        &mut self,
        key: Arc<AuthorizationCacheKey>,
        admission: Arc<Admission>,
        incoming: usize,
        estimated: usize,
    ) -> (Arc<Admission>, Evicted) {
        let mut deferred = Evicted::default();
        if admission.maps.is_none()
            && let Some(routed) = self.lookup(&key)
            && routed.maps.is_some()
        {
            deferred.admissions.push(admission);
            return (routed, deferred);
        }
        // The cache pays for the one shared admission. Workers that bind it
        // hold the same allocation, so no per-worker copy exists to charge.
        if let Some(claim) = self.reserve_deferred(&key, incoming, &mut deferred) {
            self.insert_sized(
                key,
                CachedAdmission {
                    _cache_claim: claim,
                    admission: admission.clone(),
                },
                estimated,
            );
        }
        (admission, deferred)
    }

    #[cfg(test)]
    pub(super) fn insert(&mut self, key: AuthorizationCacheKey, value: CachedAdmission) {
        let estimated = key.memory_bound() + value.estimated_private_bytes();
        self.insert_sized(Arc::new(key), value, estimated);
    }

    fn insert_sized(
        &mut self,
        key: Arc<AuthorizationCacheKey>,
        value: CachedAdmission,
        estimated_bytes: usize,
    ) {
        // A successful reservation already removed the previous entry
        // under this lock, including when its permits were reused.
        self.residents.insert_new(
            key,
            Resident {
                entry: Arc::new(value),
                estimated_bytes,
            },
        );
        self.total_estimated_bytes = self.total_estimated_bytes.saturating_add(estimated_bytes);
        if !*DEBUG {
            return;
        }
        let estimated = self.total_estimated_bytes;
        let accounted = self.max_bytes - self.budget.available_permits();
        // Fixed numeric operator metrics; no identity labels.
        crate::telemetry::emit(format_args!(
            "authorization_cache subjects={} estimated_private_bytes={estimated} \
                accounted_bytes={accounted} capacity_subjects={AUTHORIZATION_CACHE_SUBJECTS} capacity_bytes={}",
            self.residents.len(),
            self.max_bytes
        ));
    }
}
