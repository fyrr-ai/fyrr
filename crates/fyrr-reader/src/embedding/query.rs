//! Process-owned query vectors. Entries and live request copies are charged;
//! cache-only copies use the native generation's existing request scratch.
//!
//! Concurrent requests for the same uncached text share one in-flight provider
//! batch (with isolated retry if another caller's input poisons the shared
//! batch): this does not lower single-request latency, but it keeps provider
//! spend, token quota and rate limits bounded under concurrent duplicate queries
//! (~75% fewer provider inputs in `docs/investigations/reader-query-and-fetch.md`).
use super::{EmbeddingClient, ProviderStats, Role, identity};
use crate::error::*;
use crate::metrics;
use futures::{
    FutureExt, StreamExt,
    future::{BoxFuture, Shared, WeakShared},
    stream::FuturesUnordered,
};
use fyrr_core::config::{DenseElement, EmbeddingConfig};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The most the cached vectors take, with their keys, in one reader process.
const CACHE_BYTES: u64 = 16 * 1024 * 1024;
const CACHE_PAGES: u32 = 4096;
const _: () = assert!(CACHE_PAGES as u64 * crate::generation::PAGE_BYTES == CACHE_BYTES);

type Key = [u8; 32];
type Vector = Arc<[f32]>;
type ProviderBatch = BoxFuture<'static, Result<Arc<Vec<Vector>>>>;

/// Canonical length-prefixed SHA-256 over `(profile, "query", query)` bytes.
fn query_key(profile: &str, query: &str) -> Key {
    let mut hash = Sha256::new();
    for part in [profile.as_bytes(), b"query", query.as_bytes()] {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part);
    }
    hash.finalize().into()
}

struct Entry {
    key: Key,
    vector: Vector,
    prev: Option<usize>,
    next: Option<usize>,
    memory: OwnedSemaphorePermit,
    capacity: OwnedSemaphorePermit,
}

#[derive(Default)]
struct Lru {
    index: HashMap<Key, usize>,
    entries: Vec<Option<Entry>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl Lru {
    #[cfg(test)]
    fn len(&self) -> usize {
        self.index.len()
    }

    #[cfg(test)]
    fn contains_key(&self, key: &Key) -> bool {
        self.index.contains_key(key)
    }

    fn get(&mut self, key: &Key) -> Option<Vector> {
        let slot = *self.index.get(key)?;
        self.touch(slot);
        self.entries[slot]
            .as_ref()
            .map(|entry| Arc::clone(&entry.vector))
    }

    fn touch_key(&mut self, key: &Key) -> bool {
        let Some(&slot) = self.index.get(key) else {
            return false;
        };
        self.touch(slot);
        true
    }

    fn insert(
        &mut self,
        key: Key,
        vector: Vector,
        memory: OwnedSemaphorePermit,
        capacity: OwnedSemaphorePermit,
    ) {
        let slot = self.free.pop().unwrap_or_else(|| {
            self.entries.push(None);
            self.entries.len() - 1
        });
        let old_head = self.head.replace(slot);
        if let Some(head) = old_head {
            if let Some(node) = self.entries[head].as_mut() {
                node.prev = Some(slot);
            }
        } else {
            self.tail = Some(slot);
        }
        self.entries[slot] = Some(Entry {
            key,
            vector,
            prev: None,
            next: old_head,
            memory,
            capacity,
        });
        self.index.insert(key, slot);
    }

    /// Removes and returns the LRU entry's `(memory, capacity)` permits so the
    /// caller can reuse equal-sized permits directly without returning them to
    /// contended semaphores.
    fn pop_lru(&mut self) -> Option<(OwnedSemaphorePermit, OwnedSemaphorePermit)> {
        let slot = self.tail?;
        let entry = self.entries[slot].take()?;
        self.tail = entry.prev;
        if let Some(prev) = entry.prev {
            if let Some(node) = self.entries[prev].as_mut() {
                node.next = None;
            }
        } else {
            self.head = None;
        }
        self.index.remove(&entry.key);
        self.free.push(slot);
        Some((entry.memory, entry.capacity))
    }

    fn touch(&mut self, slot: usize) {
        if self.head == Some(slot) {
            return;
        }
        let Some(entry) = self.entries[slot].as_ref() else {
            return;
        };
        let (prev, next) = (entry.prev, entry.next);
        if let Some(prev) = prev
            && let Some(node) = self.entries[prev].as_mut()
        {
            node.next = next;
        }
        match next {
            Some(next) => {
                if let Some(node) = self.entries[next].as_mut() {
                    node.prev = prev;
                }
            }
            None => self.tail = prev,
        }
        let old_head = self.head.replace(slot);
        if let Some(head) = old_head
            && let Some(node) = self.entries[head].as_mut()
        {
            node.prev = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        if let Some(node) = self.entries[slot].as_mut() {
            node.prev = None;
            node.next = old_head;
        }
    }
}

struct Pending {
    call: WeakShared<ProviderBatch>,
    position: usize,
    width: usize,
}

struct Batch {
    width: usize,
    call: Shared<ProviderBatch>,
    // Provider response position and all corresponding positions in the request.
    members: Vec<(usize, Vec<usize>)>,
}

#[cfg(test)]
thread_local! {
    static TEST_METRICS: std::cell::Cell<(i64, i64, i64, i64)> = const { std::cell::Cell::new((0, 0, 0, 0)) };
}

fn record_cache_metrics(hits: i64, misses: i64) {
    if hits > 0 {
        metrics::add(&metrics::QUERY_EMBEDDING_CACHE, &[("outcome", "hit")], hits);
    }
    if misses > 0 {
        metrics::add(
            &metrics::QUERY_EMBEDDING_CACHE,
            &[("outcome", "miss")],
            misses,
        );
    }
    #[cfg(test)]
    TEST_METRICS.with(|counts| {
        let (h, m, c, r) = counts.get();
        counts.set((h + hits, m + misses, c, r));
    });
}

fn record_provider_metrics(calls: i64, retries: i64) {
    if calls > 0 {
        metrics::add(&metrics::QUERY_EMBEDDING_CALLS, &[], calls);
    }
    if retries > 0 {
        metrics::add(&metrics::QUERY_EMBEDDING_RETRIES, &[], retries);
    }
    #[cfg(test)]
    TEST_METRICS.with(|counts| {
        let (h, m, c, r) = counts.get();
        counts.set((h, m, c + calls, r + retries));
    });
}

/// Flushes per-call provider metrics even when all callers cancel mid-flight.
struct RecordStats(ProviderStats);
impl Drop for RecordStats {
    fn drop(&mut self) {
        if self.0.embedding_calls > 0 {
            let calls = i64::try_from(self.0.embedding_calls).unwrap_or(i64::MAX);
            let retries =
                i64::try_from(self.0.embedding_calls.saturating_sub(1)).unwrap_or(i64::MAX);
            record_provider_metrics(calls, retries);
        }
    }
}

#[derive(Default)]
struct Cache {
    entries: Lru,
    pending: HashMap<Key, Pending>,
}

pub(crate) struct QueryEmbeddings {
    config: EmbeddingConfig,
    profile_fingerprint: String,
    client: Arc<EmbeddingClient>,
    memory: Arc<Semaphore>,
    capacity: Arc<Semaphore>,
    cache: Mutex<Cache>,
}
impl std::fmt::Debug for QueryEmbeddings {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("QueryEmbeddings")
            .finish_non_exhaustive()
    }
}

pub(crate) struct QueryWork {
    pub(crate) vectors: Vec<Result<Vector>>,
    keys: Vec<Key>,
    _copies: Option<Arc<OwnedSemaphorePermit>>,
}
impl QueryWork {
    /// The vector the caller sent: no cache entry, no provider call.
    pub(crate) fn supplied(vector: &[f32]) -> Self {
        Self {
            vectors: vec![Ok(Arc::from(vector))],
            keys: Vec::new(),
            _copies: None,
        }
    }
    pub(crate) fn degrade(&mut self, code: ReaderError) {
        self.vectors
            .iter_mut()
            .for_each(|vector| *vector = Err(code));
    }
}

impl QueryEmbeddings {
    #[cfg(test)]
    pub(crate) fn new(config: &EmbeddingConfig, memory: Arc<Semaphore>) -> Result<Arc<Self>> {
        Self::charging(config, memory, Arc::default())
    }
    /// A cache whose live calls are charged to `spent`, shared with other caches.
    #[cfg(test)]
    pub(crate) fn charging(
        config: &EmbeddingConfig,
        memory: Arc<Semaphore>,
        spent: Arc<std::sync::atomic::AtomicU64>,
    ) -> Result<Arc<Self>> {
        Self::charging_with(config, memory, spent, |timeout| {
            crate::provider::RuntimeHttp::new_embedding(timeout).map(Arc::new)
        })
    }
    /// [`charging`](Self::charging) over the per-runtime HTTP client pool
    /// `http` gives, which other caches may share.
    pub(crate) fn charging_with(
        config: &EmbeddingConfig,
        memory: Arc<Semaphore>,
        spent: Arc<std::sync::atomic::AtomicU64>,
        http: impl FnOnce(std::time::Duration) -> Option<Arc<crate::provider::RuntimeHttp>>,
    ) -> Result<Arc<Self>> {
        if config.reader_live && config.spend.is_none() {
            return Err(EmbeddingSpendLimitRequired);
        }
        Ok(Arc::new(Self {
            config: config.clone(),
            profile_fingerprint: identity(config).fingerprint,
            client: Arc::new(
                EmbeddingClient::with_http(config, Some(memory.clone()), http)?.charging(spent),
            ),
            memory,
            capacity: Arc::new(Semaphore::new(CACHE_PAGES as usize)),
            cache: Mutex::default(),
        }))
    }

    /// Whether this cache embeds with the profile of `config`.
    pub(crate) fn serves(&self, config: &EmbeddingConfig) -> bool {
        self.profile_fingerprint == identity(config).fingerprint
    }

    fn key(&self, query: &str) -> Key {
        query_key(&self.profile_fingerprint, query)
    }

    fn remember(&self, key: Key, vector: Vector) {
        // Includes vector allocation, hash key, map/list nodes and their capacity.
        let units = crate::generation::pages(vector.len() * 4 + 512);
        if units > CACHE_PAGES {
            return;
        }
        let mut cache = crate::sync::lock(&self.cache);
        if cache.entries.touch_key(&key) {
            return;
        }
        let mut capacity = self.capacity.clone().try_acquire_many_owned(units).ok();
        let mut memory = self.memory.clone().try_acquire_many_owned(units).ok();
        if let (Some(capacity), Some(memory)) = (capacity.take(), memory.take()) {
            cache.entries.insert(key, vector, memory, capacity);
            return;
        }
        // Directly reuse an equal-sized LRU victim's permits so transient
        // `self.memory` contention cannot steal freed permits or drain the
        // cache across a batch of insertions.
        let mut freed = 0_u32;
        loop {
            let Some((victim_memory, victim_capacity)) = cache.entries.pop_lru() else {
                return;
            };
            if victim_memory.num_permits() == units as usize
                && victim_capacity.num_permits() == units as usize
            {
                drop((capacity, memory));
                cache
                    .entries
                    .insert(key, vector, victim_memory, victim_capacity);
                return;
            }
            let released = u32::try_from(victim_memory.num_permits()).unwrap_or(u32::MAX);
            drop((victim_memory, victim_capacity));
            freed = freed.saturating_add(released);
            if capacity.is_none() {
                capacity = self.capacity.clone().try_acquire_many_owned(units).ok();
            }
            if memory.is_none() {
                memory = self.memory.clone().try_acquire_many_owned(units).ok();
            }
            if let (Some(capacity), Some(memory)) = (capacity.take(), memory.take()) {
                cache.entries.insert(key, vector, memory, capacity);
                return;
            }
            if freed >= units {
                return;
            }
        }
    }

    pub(crate) fn prepare(&self, queries: &[&str]) -> Result<QueryWork> {
        if !self.config.reader_live {
            // Only a live call fills the cache: without one it holds nothing, and
            // every query is answered without its vector, as `complete` does.
            return Ok(QueryWork {
                vectors: queries.iter().map(|_| Err(EmbeddingUnavailable)).collect(),
                keys: Vec::new(),
                _copies: None,
            });
        }
        // Four f32 copies cover a decoded vector, provider return, alias
        // expansion and the one recall sample. Stored entries have separate
        // owned claims.
        let bytes: usize = queries
            .iter()
            .map(|query| self.config.dimensions as usize * 16 + query.len() * 2 + 512)
            .sum();
        // Cache-only decoding already belongs to the generation's bounded
        // native request scratch. Requiring another claim would disable
        // retrieval when the shared pool has nothing left.
        // Live calls add provider buffers and parked requests, so their copies
        // keep a separate claim even when the process cache supplies a vector.
        let copies = Some(
            self.memory
                .clone()
                .try_acquire_many_owned(crate::generation::pages(bytes))
                .map_err(|_| Busy)?,
        );
        // Process entries include the full profile and preserve exact UTF-8.
        let keys: Vec<Key> = queries.iter().map(|query| self.key(query)).collect();
        let mut vectors = Vec::with_capacity(keys.len());
        let mut hits = 0_i64;
        let mut misses = 0_i64;
        if !keys.is_empty() {
            let mut cache = crate::sync::lock(&self.cache);
            for &key in &keys {
                if let Some(vector) = cache.entries.get(&key) {
                    hits += 1;
                    vectors.push(Ok(vector));
                } else {
                    misses += 1;
                    vectors.push(Err(EmbeddingUnavailable));
                }
            }
        }
        record_cache_metrics(hits, misses);
        Ok(QueryWork {
            vectors,
            keys,
            _copies: copies.map(Arc::new),
        })
    }

    pub(crate) async fn complete(
        &self,
        work: &mut QueryWork,
        queries: &[&str],
        authorized: bool,
        deadline: std::time::Instant,
        element: DenseElement,
    ) {
        if work.vectors.iter().all(Result::is_ok) {
            return;
        }
        if !authorized || !self.config.reader_live {
            work.degrade(EmbeddingUnavailable);
            return;
        }
        let mut missing = BTreeMap::<Key, Vec<usize>>::new();
        for (index, vector) in work.vectors.iter().enumerate() {
            if vector.is_err() {
                missing.entry(work.keys[index]).or_default().push(index);
            }
        }
        let wait = |batch: Batch| wait_batch(batch, deadline);
        let mut waiting = self
            .schedule(work, queries, missing, false, deadline)
            .into_iter()
            .map(wait)
            .collect::<FuturesUnordered<_>>();
        while let Some((members, result, partial)) = waiting.next().await {
            let code = match result {
                Ok(Ok(vectors)) => {
                    for (position, indices) in members {
                        let vector = &vectors[position];
                        let valid = super::validate(vector, self.config.dimensions, element)
                            .map_err(ReaderError::from);
                        if valid.is_ok() {
                            self.remember(work.keys[indices[0]], Arc::clone(vector));
                        }
                        for index in indices {
                            work.vectors[index] = valid.map(|()| Arc::clone(vector));
                        }
                    }
                    continue;
                }
                // A refusal or invalid vector can be specific to another caller's
                // input. Ask once for just our subset, sharing that call as usual.
                Ok(Err(
                    EmbeddingProviderRefused
                    | EmbeddingBatchInvalid
                    | EmbeddingResponseInvalid
                    | EmbeddingInvalid,
                )) if partial => {
                    if std::time::Instant::now() >= deadline {
                        EmbeddingTimeout
                    } else {
                        let missing = members
                            .into_iter()
                            .map(|(_, ix)| (work.keys[ix[0]], ix))
                            .collect();
                        waiting.extend(
                            self.schedule(work, queries, missing, true, deadline)
                                .into_iter()
                                .map(wait),
                        );
                        continue;
                    }
                }
                Ok(Err(code)) => code,
                Err(()) => EmbeddingTimeout,
            };
            for (_, indices) in members {
                for index in indices {
                    work.vectors[index] = Err(code);
                }
            }
        }
    }

    fn schedule(
        &self,
        work: &mut QueryWork,
        queries: &[&str],
        missing: BTreeMap<Key, Vec<usize>>,
        isolated: bool,
        deadline: std::time::Instant,
    ) -> Vec<Batch> {
        // A live caller drives the shared provider future. Its own deadline can
        // expire independently; dropping the last caller cancels the HTTP call.
        let mut waiting = Vec::<Batch>::new();
        let mut cache = crate::sync::lock(&self.cache);
        cache
            .pending
            .retain(|_, entry| entry.call.upgrade().is_some());
        let mut fresh = Vec::new();
        for (key, indices) in missing {
            if let Some(vector) = cache.entries.get(&key) {
                for index in indices {
                    work.vectors[index] = Ok(Arc::clone(&vector));
                }
            } else if let Some(entry) = cache.pending.get(&key)
                && let Some(call) = entry.call.upgrade()
                && !call.peek().is_some_and(|result| result.is_err())
            {
                if let Some(batch) = waiting.iter_mut().find(|batch| batch.call.ptr_eq(&call)) {
                    batch.members.push((entry.position, indices));
                } else {
                    waiting.push(Batch {
                        call,
                        width: entry.width,
                        members: vec![(entry.position, indices)],
                    });
                }
            } else {
                fresh.push((key, indices));
            }
        }
        if isolated {
            // A concurrent caller may already have scheduled a replacement.
            // Join it only when every input it can fail on belongs to us.
            waiting.retain_mut(|batch| {
                if batch.members.len() == batch.width {
                    return true;
                }
                fresh.extend(
                    batch
                        .members
                        .drain(..)
                        .map(|(_, ix)| (work.keys[ix[0]], ix)),
                );
                false
            });
        }
        if !fresh.is_empty() {
            if std::time::Instant::now() >= deadline {
                // Deadline expired before or while acquiring the cache lock:
                // mark unscheduled inputs timed out without publishing a new
                // pending batch that another caller could later drive.
                for (_, indices) in fresh {
                    for index in indices {
                        work.vectors[index] = Err(EmbeddingTimeout);
                    }
                }
                return waiting;
            }
            let inputs: Vec<_> = fresh
                .iter()
                .map(|(_, ix)| queries[ix[0]].to_owned())
                .collect();
            let client = self.client.clone();
            let copies = work._copies.clone();
            let call = async move {
                let _copies = copies;
                let texts: Vec<_> = inputs.iter().map(String::as_str).collect();
                let mut stats = RecordStats(ProviderStats::default());
                let result = client
                    .embed(&texts, Role::Query, &mut stats.0)
                    .await
                    .map(|vectors| {
                        Arc::new(
                            vectors
                                .into_iter()
                                .map(Arc::<[f32]>::from)
                                .collect::<Vec<_>>(),
                        )
                    })
                    .map_err(ReaderError::from);
                drop(stats);
                result
            }
            .boxed()
            .shared();
            let width = fresh.len();
            let mut members = Vec::with_capacity(width);
            for (position, (key, indices)) in fresh.into_iter().enumerate() {
                cache.pending.insert(
                    key,
                    Pending {
                        position,
                        width,
                        call: call.downgrade().expect("unpolled provider call"),
                    },
                );
                members.push((position, indices));
            }
            waiting.push(Batch {
                call,
                width,
                members,
            });
        }
        waiting
    }
}

/// Wait on a scheduled batch with a biased deadline check so an expired
/// deadline always wins without polling `batch.call` even once.
async fn wait_batch(
    batch: Batch,
    deadline: std::time::Instant,
) -> (
    Vec<(usize, Vec<usize>)>,
    std::result::Result<Result<Arc<Vec<Vector>>>, ()>,
    bool,
) {
    let partial = batch.members.len() < batch.width;
    let result = if let Some(res) = batch.call.peek() {
        Ok(res.clone())
    } else if std::time::Instant::now() >= deadline {
        Err(())
    } else {
        tokio::select! {
            biased;
            () = tokio::time::sleep_until(deadline.into()) => Err(()),
            res = batch.call => Ok(res),
        }
    };
    (batch.members, result, partial)
}

#[cfg(test)]
#[path = "query/tests.rs"]
mod tests;
