//! Process-owned query vectors. Entries and live request copies are charged;
//! cache-only copies use the native generation's existing request scratch.
use super::{EmbeddingClient, ProviderStats, Role, identity};
use crate::error::*;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared, WeakShared, try_join_all},
};
use fyrr_core::config::{DenseElement, EmbeddingConfig};
use fyrr_core::limits::{Json, digest_json};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// The most the cached vectors take, with their keys, in one reader process.
const CACHE_BYTES: u64 = 16 * 1024 * 1024;

struct Entry {
    vector: Vec<f32>,
    _memory: OwnedSemaphorePermit,
    _capacity: OwnedSemaphorePermit,
}
type ProviderBatch = BoxFuture<'static, Result<Arc<Vec<Vec<f32>>>>>;

#[derive(Default)]
struct Cache {
    entries: BTreeMap<String, Entry>,
    pending: BTreeMap<String, (usize, WeakShared<ProviderBatch>)>,
    order: VecDeque<String>,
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
    pub(crate) vectors: Vec<Result<Vec<f32>>>,
    keys: Vec<String>,
    _copies: Option<Arc<OwnedSemaphorePermit>>,
}
impl QueryWork {
    /// The vector the caller sent: no cache entry, no provider call.
    pub(crate) fn supplied(vector: Vec<f32>) -> Self {
        Self {
            vectors: vec![Ok(vector)],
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
        Self::charging_with(config, memory, spent, EmbeddingClient::http)
    }
    /// [`charging`](Self::charging) over the HTTP client `http` gives, which
    /// other caches may share.
    pub(crate) fn charging_with(
        config: &EmbeddingConfig,
        memory: Arc<Semaphore>,
        spent: Arc<std::sync::atomic::AtomicU64>,
        http: impl FnOnce(std::time::Duration) -> Option<reqwest::Client>,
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
            capacity: Arc::new(Semaphore::new(
                (CACHE_BYTES / crate::generation::PAGE_BYTES) as usize,
            )),
            cache: Mutex::default(),
        }))
    }

    /// Whether this cache embeds with the profile of `config`.
    pub(crate) fn serves(&self, config: &EmbeddingConfig) -> bool {
        self.profile_fingerprint == identity(config).fingerprint
    }

    fn remember(&self, key: &str, vector: &[f32]) {
        // Includes vector allocation, hash key, map/deque nodes and their capacity.
        let units = crate::generation::pages(vector.len() * 4 + 512);
        let mut cache = crate::sync::lock(&self.cache);
        if cache.entries.contains_key(key) {
            return;
        }
        loop {
            let claim = self
                .capacity
                .clone()
                .try_acquire_many_owned(units)
                .ok()
                .zip(self.memory.clone().try_acquire_many_owned(units).ok());
            if let Some((capacity, memory)) = claim {
                cache.entries.insert(
                    key.to_owned(),
                    Entry {
                        vector: vector.to_vec(),
                        _memory: memory,
                        _capacity: capacity,
                    },
                );
                cache.order.push_back(key.to_owned());
                return;
            }
            let Some(oldest) = cache.order.pop_front() else {
                return;
            };
            cache.entries.remove(&oldest);
            if cache.order.len() < cache.order.capacity() / 4 {
                cache.order.shrink_to_fit();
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
        let mut work = QueryWork {
            vectors: Vec::with_capacity(queries.len()),
            keys: Vec::with_capacity(queries.len()),
            _copies: copies.map(Arc::new),
        };
        for query in queries {
            // Process entries include the full profile and preserve exact UTF-8.
            let key = digest_json(
                &serde_json::json!([self.profile_fingerprint, "query", query]),
                Json::Compact,
            );
            let cached = crate::sync::lock(&self.cache)
                .entries
                .get(&key)
                .map(|entry| entry.vector.clone());
            work.keys.push(key);
            work.vectors.push(cached.ok_or(EmbeddingUnavailable));
        }
        Ok(work)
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
        let mut missing = BTreeMap::<String, Vec<usize>>::new();
        for (index, vector) in work.vectors.iter().enumerate() {
            if vector.is_err() {
                missing
                    .entry(work.keys[index].clone())
                    .or_default()
                    .push(index);
            }
        }
        // A live caller drives the shared provider future. Its own deadline can
        // expire independently; dropping the last caller cancels the HTTP call.
        let mut waiting = Vec::<(Vec<usize>, usize, Shared<ProviderBatch>)>::new();
        {
            let mut cache = crate::sync::lock(&self.cache);
            cache
                .pending
                .retain(|_, (_, call)| call.upgrade().is_some());
            let mut fresh = Vec::new();
            for (key, indices) in missing {
                if let Some(entry) = cache.entries.get(&key) {
                    for index in indices {
                        work.vectors[index] = Ok(entry.vector.clone());
                    }
                } else if let Some((position, call)) = cache.pending.get(&key)
                    && let Some(call) = call.upgrade()
                {
                    waiting.push((indices, *position, call));
                } else {
                    fresh.push((key, indices));
                }
            }
            if !fresh.is_empty() {
                let inputs: Vec<_> = fresh
                    .iter()
                    .map(|(_, ix)| queries[ix[0]].to_owned())
                    .collect();
                let client = self.client.clone();
                let copies = work._copies.clone();
                let call = async move {
                    let _copies = copies;
                    let texts: Vec<_> = inputs.iter().map(String::as_str).collect();
                    client
                        .embed(&texts, Role::Query, &mut ProviderStats::default())
                        .await
                        .map(Arc::new)
                        .map_err(ReaderError::from)
                }
                .boxed()
                .shared();
                for (position, (key, indices)) in fresh.into_iter().enumerate() {
                    cache.pending.insert(
                        key,
                        (position, call.downgrade().expect("unpolled provider call")),
                    );
                    waiting.push((indices, position, call.clone()));
                }
            }
        }
        let answers = try_join_all(waiting.iter().map(|(_, _, call)| call.clone()));
        match tokio::time::timeout_at(deadline.into(), answers).await {
            Ok(Ok(batches)) => {
                for ((indices, position, _call), batch) in waiting.into_iter().zip(batches) {
                    let vector = &batch[position];
                    if super::validate(vector, self.config.dimensions, element).is_ok() {
                        self.remember(&work.keys[indices[0]], vector);
                        for index in indices {
                            work.vectors[index] = Ok(vector.clone());
                        }
                    }
                }
            }
            Ok(Err(code)) => work.degrade(code),
            Err(_) => work.degrade(ReaderError::EmbeddingTimeout),
        }
    }
}

#[cfg(test)]
#[path = "query/tests.rs"]
mod tests;
