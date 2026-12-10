//! Process-owned query vectors. Entries and live request copies are charged;
//! cache-only copies use the native generation's existing request scratch.
use super::{EmbeddingClient, ProviderStats, Role, identity};
use crate::error::*;
use futures::{
    FutureExt, StreamExt,
    future::{BoxFuture, Shared, WeakShared},
    stream::FuturesUnordered,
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

#[derive(Default)]
struct Cache {
    entries: BTreeMap<String, Entry>,
    pending: BTreeMap<String, Pending>,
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
        let wait = |batch: Batch| async move {
            let partial = batch.members.len() < batch.width;
            let result = tokio::time::timeout_at(deadline.into(), batch.call).await;
            (batch.members, result, partial)
        };
        let mut waiting = self
            .schedule(work, queries, missing, false)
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
                            self.remember(&work.keys[indices[0]], vector);
                        }
                        for index in indices {
                            work.vectors[index] = valid.map(|()| vector.clone());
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
                )) if partial && std::time::Instant::now() < deadline => {
                    let missing = members
                        .into_iter()
                        .map(|(_, ix)| (work.keys[ix[0]].clone(), ix))
                        .collect();
                    waiting.extend(
                        self.schedule(work, queries, missing, true)
                            .into_iter()
                            .map(wait),
                    );
                    continue;
                }
                Ok(Err(code)) => code,
                Err(_) => EmbeddingTimeout,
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
        missing: BTreeMap<String, Vec<usize>>,
        isolated: bool,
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
            if let Some(entry) = cache.entries.get(&key) {
                for index in indices {
                    work.vectors[index] = Ok(entry.vector.clone());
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
                        .map(|(_, ix)| (work.keys[ix[0]].clone(), ix)),
                );
                false
            });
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

#[cfg(test)]
#[path = "query/tests.rs"]
mod tests;
