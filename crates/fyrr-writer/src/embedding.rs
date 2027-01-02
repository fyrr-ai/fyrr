//! Host-local, source-lease-owned document cache for live provider vectors.
use crate::{Result, WriterError};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::StreamExt;
use ring::rand::{SecureRandom, SystemRandom};

use fyrr_core::config::{Config, DenseElement, DenseMetric, EmbeddingConfig};
use fyrr_core::limits::{Json, digest_json};
use fyrr_reader::embedding::{EmbeddingClient, ProviderStats, Role, cache_key, validate};

const MAX_BYTES: u64 = 256 * 1024 * 1024;
const CACHE_MAGIC: &[u8; 8] = b"FYRRWC01";
const HEADER_BYTES: usize = 8 + 4 + 71;
/// Maximum opened scope caches kept in one [`SharedEmbedding`].
const MAX_SHARED_SCOPES: usize = 32;
/// Maximum embedding provider clients kept in one [`SharedEmbedding`].
const MAX_SHARED_CLIENTS: usize = 8;
/// Age after which a leftover `.`-prefixed temporary file is considered stale
/// even if its PID is no longer verifiable as dead.
const STALE_TEMP_AGE: std::time::Duration = std::time::Duration::from_secs(3600);
/// Maximum concurrent provider calls across the shared cache scopes.
const BATCHES_AT_ONCE: usize = 4;

fn checksum(key: &str, dimensions: u32, bytes: &[u8]) -> [u8; 71] {
    let mut context = ring::digest::Context::new(&ring::digest::SHA256);
    context.update(key.as_bytes());
    context.update(&dimensions.to_le_bytes());
    context.update(bytes);
    let digest = context.finish();
    let mut out = [0u8; 71];
    out[..7].copy_from_slice(b"sha256:");
    hex::encode_to_slice(digest.as_ref(), &mut out[7..])
        .unwrap_or_else(|_| unreachable!("SHA-256 uses 64 hexadecimal digits"));
    out
}

enum ScopeState {
    /// Deferred for shared write-API requests until a text actually needs embedding.
    Deferred {
        storage_uri: String,
        storage_endpoint: Option<String>,
        namespace: String,
        source: String,
    },
    /// Resolved cache directory and optional process spend cap.
    Resolved { root: PathBuf, cap: Option<u64> },
}

pub(crate) struct WriterEmbedding {
    config: EmbeddingConfig,
    element: DenseElement,
    metric: DenseMetric,
    quarantine: bool,
    /// What the calls of the scope reserve, when other requests share its limit.
    spent: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// The cache directory and spend cap of the scope (deferred for `open_shared`).
    scope: ScopeState,
    /// The cache and the client this one uses.
    shared: SharedEmbedding,
    turn: Option<tokio::sync::OwnedMutexGuard<()>>,
    /// The calls made ahead ([`Self::embed_ahead`]), in order: the texts of each
    /// and the vectors it gave, which the same call of [`Self::embed`] gives
    /// again without a look at the cache or the provider.
    ahead: VecDeque<(Vec<String>, Vec<Vec<f32>>)>,
    pub hits: u64,
    pub misses: u64,
    pub stats: ProviderStats,
}

impl std::fmt::Debug for WriterEmbedding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("WriterEmbedding")
            .field("hits", &self.hits)
            .field("misses", &self.misses)
            .field("stats", &self.stats)
            .finish_non_exhaustive()
    }
}

struct Lru<K, V> {
    entries: VecDeque<(K, V)>,
    cap: usize,
}

impl<K, V> Lru<K, V> {
    fn new(cap: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            cap: cap.max(1),
        }
    }

    fn get_cloned(&mut self, predicate: impl Fn(&K) -> bool) -> Option<V>
    where
        V: Clone,
    {
        let index = self.entries.iter().position(|(key, _)| predicate(key))?;
        let entry = self.entries.remove(index)?;
        let value = entry.1.clone();
        self.entries.push_back(entry);
        Some(value)
    }

    fn insert(&mut self, key: K, value: V)
    where
        K: PartialEq,
    {
        if let Some(index) = self
            .entries
            .iter()
            .position(|(existing, _)| existing == &key)
        {
            self.entries.remove(index);
        } else if self.entries.len() >= self.cap {
            self.entries.pop_front();
        }
        self.entries.push_back((key, value));
    }
}

struct ClientKey {
    config: EmbeddingConfig,
    cap: Option<u64>,
    spent: Option<Arc<std::sync::atomic::AtomicU64>>,
}

impl ClientKey {
    fn matches(
        &self,
        config: &EmbeddingConfig,
        cap: Option<u64>,
        spent: &Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> bool {
        self.config == *config
            && self.cap == cap
            && match (&self.spent, spent) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }
}

impl PartialEq for ClientKey {
    fn eq(&self, other: &Self) -> bool {
        self.matches(&other.config, other.cap, &other.spent)
    }
}

/// The opened scope caches and provider clients kept for a `writer serve`
/// process. Keep active turns separate from the LRU so eviction cannot
/// let a second request enter a scope while its owner is still working.
pub(crate) struct SharedEmbeddings {
    turns: HashMap<PathBuf, std::sync::Weak<tokio::sync::Mutex<()>>>,
    calls: Arc<tokio::sync::Semaphore>,
    scopes: Lru<PathBuf, Arc<std::sync::Mutex<LocalCache>>>,
    clients: Lru<ClientKey, Arc<EmbeddingClient>>,
}

impl Default for SharedEmbeddings {
    fn default() -> Self {
        Self::with_limits(MAX_SHARED_SCOPES, MAX_SHARED_CLIENTS)
    }
}

impl std::fmt::Debug for SharedEmbeddings {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedEmbeddings")
            .field("scopes", &self.scopes.entries.len())
            .field("clients", &self.clients.entries.len())
            .finish_non_exhaustive()
    }
}

impl SharedEmbeddings {
    fn with_limits(max_scopes: usize, max_clients: usize) -> Self {
        Self {
            turns: HashMap::new(),
            calls: Arc::new(tokio::sync::Semaphore::new(BATCHES_AT_ONCE)),
            scopes: Lru::new(max_scopes),
            clients: Lru::new(max_clients),
        }
    }

    fn client(
        &mut self,
        config: &EmbeddingConfig,
        cap: Option<u64>,
        spent: &Option<Arc<std::sync::atomic::AtomicU64>>,
    ) -> Result<(Arc<EmbeddingClient>, Arc<tokio::sync::Semaphore>)> {
        if let Some(client) = self
            .clients
            .get_cloned(|key| key.matches(config, cap, spent))
        {
            return Ok((client, self.calls.clone()));
        }
        let client = Arc::new(new_client(config, cap, spent)?);
        self.clients.insert(
            ClientKey {
                config: config.clone(),
                cap,
                spent: spent.clone(),
            },
            Arc::clone(&client),
        );
        Ok((client, self.calls.clone()))
    }
}

/// Shared only for lookup. A request holds its own scope through preparation.
pub(crate) type SharedEmbedding = Arc<tokio::sync::Mutex<SharedEmbeddings>>;

async fn acquire_scope(
    shared: &SharedEmbedding,
    turn: &mut Option<tokio::sync::OwnedMutexGuard<()>>,
    root: &Path,
) -> Result<Arc<std::sync::Mutex<LocalCache>>> {
    if turn.is_none() {
        let gate = {
            let mut state = shared.lock().await;
            state.turns.retain(|_, gate| gate.strong_count() > 0);
            let entry = state.turns.entry(root.to_owned()).or_default();
            entry.upgrade().unwrap_or_else(|| {
                let gate = Arc::default();
                *entry = Arc::downgrade(&gate);
                gate
            })
        };
        *turn = Some(gate.lock_owned().await);
    }
    if let Some(cache) = shared
        .lock()
        .await
        .scopes
        .get_cloned(|key| key.as_path() == root)
    {
        return Ok(cache);
    }
    // Only the owner of this scope may open it. Do not hold the LRU lock
    // while listing the cache directory.
    let opened = open_local_cache(root.to_owned()).await?;
    let cache = Arc::new(std::sync::Mutex::new(opened));
    shared
        .lock()
        .await
        .scopes
        .insert(root.to_owned(), cache.clone());
    Ok(cache)
}

async fn open_local_cache(root: PathBuf) -> Result<LocalCache> {
    tokio::task::spawn_blocking(move || LocalCache::open(root))
        .await
        .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?
}

impl WriterEmbedding {
    pub(crate) async fn open(config: &Config, source: &str) -> Result<Self> {
        if config.embedding.omitted {
            return Self::open_shared(config, source, Arc::default(), Arc::default());
        }
        let embedding = config.embedding.clone();
        let storage_uri = config.storage.uri.clone();
        let storage_endpoint = config.storage.endpoint.clone();
        let namespace = config.namespace.name.clone();
        let cache_source = source.to_owned();
        let (root, cap, local) = tokio::task::spawn_blocking(move || -> Result<_> {
            let (root, cap) = scope_for(
                &embedding,
                &storage_uri,
                storage_endpoint.as_deref(),
                &namespace,
                &cache_source,
            )?;
            let local = LocalCache::open(root.clone())?;
            Ok((root, cap, local))
        })
        .await
        .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)??;
        let mut kept = SharedEmbeddings::with_limits(1, 1);
        kept.scopes
            .insert(root.clone(), Arc::new(std::sync::Mutex::new(local)));
        Ok(Self::with(
            config,
            source,
            ScopeState::Resolved { root, cap },
            Arc::new(tokio::sync::Mutex::new(kept)),
        ))
    }

    /// As [`Self::open`], for a scope whose cache and client the other requests
    /// of the process use too: `cell` keeps them for the process, and its scope
    /// and turn are resolved only once there is a text to embed. A request
    /// whose rows bring their vectors (or deletes/patches) never touches the
    /// cache directory or waits for one that embeds. Their calls are charged
    /// to `spent` too: the spend limit is theirs together.
    pub(crate) fn open_shared(
        config: &Config,
        source: &str,
        cell: SharedEmbedding,
        spent: Arc<std::sync::atomic::AtomicU64>,
    ) -> Result<Self> {
        let scope = ScopeState::Deferred {
            storage_uri: config.storage.uri.clone(),
            storage_endpoint: config.storage.endpoint.clone(),
            namespace: config.namespace.name.clone(),
            source: source.to_owned(),
        };
        let mut opened = Self::with(config, source, scope, cell);
        opened.spent = Some(spent);
        Ok(opened)
    }

    /// Gives up the turn on this cache scope.
    pub(crate) fn release(&mut self) {
        self.turn = None;
    }

    fn with(config: &Config, source: &str, scope: ScopeState, shared: SharedEmbedding) -> Self {
        Self {
            config: config.embedding.clone(),
            element: config.namespace.settings.dense_element,
            metric: config.namespace.settings.dense_metric,
            quarantine: source != fyrr_core::connector::API_SOURCE_ID,
            spent: None,
            scope,
            shared,
            turn: None,
            ahead: VecDeque::new(),
            hits: 0,
            misses: 0,
            stats: ProviderStats::default(),
        }
    }
}

async fn resolve_scope<'a>(
    state: &'a mut ScopeState,
    config: &EmbeddingConfig,
) -> Result<(&'a Path, Option<u64>)> {
    if let ScopeState::Deferred {
        storage_uri,
        storage_endpoint,
        namespace,
        source,
    } = state
    {
        let embedding = config.clone();
        let storage_uri = storage_uri.clone();
        let storage_endpoint = storage_endpoint.clone();
        let namespace = namespace.clone();
        let source = source.clone();
        let (root, cap) = tokio::task::spawn_blocking(move || {
            scope_for(
                &embedding,
                &storage_uri,
                storage_endpoint.as_deref(),
                &namespace,
                &source,
            )
        })
        .await
        .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)??;
        *state = ScopeState::Resolved { root, cap };
    }
    match state {
        ScopeState::Resolved { root, cap } => Ok((root.as_path(), *cap)),
        ScopeState::Deferred { .. } => unreachable!(),
    }
}

/// The cap of the process, and the cache directory of the scope of `source`,
/// made and checked.
#[cfg(test)]
fn scope(config: &Config, source: &str) -> Result<(PathBuf, Option<u64>)> {
    scope_for(
        &config.embedding,
        &config.storage.uri,
        config.storage.endpoint.as_deref(),
        &config.namespace.name,
        source,
    )
}

fn scope_for(
    embedding: &EmbeddingConfig,
    storage_uri: &str,
    storage_endpoint: Option<&str>,
    namespace: &str,
    source: &str,
) -> Result<(PathBuf, Option<u64>)> {
    #[cfg(test)]
    tests::assert_off_test_worker();
    let cap = std::env::var("FYRR_WRITER_EMBEDDING_CAP")
        .ok()
        .map(|limit| {
            limit
                .parse::<u64>()
                .map_err(|_| WriterError::EmbeddingSpendConfigurationInvalid)
        })
        .transpose()?;
    let base = embedding
        .local_cache
        .as_ref()
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("XDG_CACHE_HOME")
                .map(PathBuf::from)
                .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".cache")))
                .map(|root| root.join("fyrr/writer-embeddings"))
        })
        .ok_or(WriterError::EmbeddingLocalCacheConfigurationInvalid)?;
    let private = |directory: &Path| {
        fyrr_storage::private_directory(directory).map_err(|error| match error.kind() {
            std::io::ErrorKind::InvalidInput => {
                WriterError::EmbeddingLocalCacheConfigurationInvalid
            }
            _ => WriterError::EmbeddingLocalCacheUnavailable,
        })
    };
    // The configured base, before anything is created in it: whoever owns it
    // can replace the scope directory inside it.
    private(&base)?;
    let base = fs::canonicalize(base).map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
    // Separate namespaces and sources never share mutable cache ownership.
    let scope = digest_json(
        &serde_json::json!([storage_uri, storage_endpoint, namespace, source]),
        Json::Compact,
    );
    let local = base.join(&scope[7..]);
    private(&local)?;
    Ok((local, cap))
}

async fn read_cached_vectors(
    local: Arc<std::sync::Mutex<LocalCache>>,
    keys: Vec<String>,
    dimensions: u32,
    element: DenseElement,
) -> Result<Vec<(String, Option<Vec<f32>>)>> {
    tokio::task::spawn_blocking(move || {
        let guard = local
            .lock()
            .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
        keys.into_iter()
            .map(|key| {
                let vector = read_vector(&guard.root.join(&key[7..]), dimensions, element)?;
                Ok((key, vector))
            })
            .collect()
    })
    .await
    .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?
}

async fn write_cached_batch(
    local: Arc<std::sync::Mutex<LocalCache>>,
    batch: &[(String, &str)],
    embedded: Vec<Vec<f32>>,
    dimensions: u32,
    element: DenseElement,
) -> Result<Vec<(String, Vec<f32>)>> {
    let pairs: Vec<(String, Vec<f32>)> = batch
        .iter()
        .zip(embedded)
        .map(|((key, _), vector)| (key.clone(), vector))
        .collect();
    tokio::task::spawn_blocking(move || {
        let mut guard = local
            .lock()
            .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
        for (key, vector) in &pairs {
            // Before it is kept: a vector the namespace cannot store would
            // fail every retry from the cache, after the provider is fixed.
            // Only a refused text has no vector. Keep its checksummed, zero-
            // dimension entry under the same profile and input key.
            if !vector.is_empty() {
                validate(vector, dimensions, element)
                    .map_err(|_| WriterError::EmbeddingBatchInvalid)?;
            }
            guard.write(&key[7..], vector)?;
        }
        Ok(pairs)
    })
    .await
    .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?
}

impl WriterEmbedding {
    /// Recheck a row limit without paying for any new embeddings. With zero
    /// dimensions only checksummed refusal entries can match.
    pub(crate) async fn has_cached_refusal(&mut self, texts: &[&str]) -> Result<bool> {
        if texts.is_empty() {
            return Ok(false);
        }
        let (root, _) = resolve_scope(&mut self.scope, &self.config).await?;
        let local = acquire_scope(&self.shared, &mut self.turn, root).await?;
        let keys = texts
            .iter()
            .map(|text| cache_key(&self.config, text, Role::Document))
            .collect();
        Ok(read_cached_vectors(local, keys, 0, self.element)
            .await?
            .iter()
            .any(|(_, vector)| vector.is_some()))
    }

    pub(crate) async fn embed(&mut self, texts: &[&str]) -> Result<Vec<Vec<f32>>> {
        if let Some((made, _)) = self.ahead.front()
            && made.len() == texts.len()
            && made.iter().zip(texts).all(|(made, text)| made == text)
            && let Some((_, vectors)) = self.ahead.pop_front()
        {
            return Ok(vectors);
        }
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let (root, cap) = resolve_scope(&mut self.scope, &self.config).await?;
        let local = acquire_scope(&self.shared, &mut self.turn, root).await?;
        let keys = texts
            .iter()
            .map(|text| cache_key(&self.config, text, Role::Document))
            .collect::<Vec<_>>();
        let mut seen = HashSet::with_capacity(keys.len());
        let mut unique_indices = Vec::with_capacity(keys.len());
        let mut lookup_keys = Vec::with_capacity(keys.len());
        for (index, key) in keys.iter().enumerate() {
            if seen.insert(key.as_str()) {
                unique_indices.push(index);
                lookup_keys.push(key.clone());
            }
        }
        let cached = read_cached_vectors(
            Arc::clone(&local),
            lookup_keys,
            self.config.dimensions,
            self.element,
        )
        .await?;
        let mut vectors = HashMap::with_capacity(unique_indices.len());
        let mut missing = BTreeMap::new();
        for (index, (key, vector)) in unique_indices.into_iter().zip(cached) {
            if let Some(vector) = vector {
                self.hits += 1;
                vectors.insert(key, vector);
            } else {
                self.misses += 1;
                missing.insert(key, texts[index]);
            }
        }
        let missing = missing.into_iter().collect::<Vec<_>>();
        if missing.is_empty() {
            return answer(&keys, vectors);
        }
        let (client, calls) = self
            .shared
            .lock()
            .await
            .client(&self.config, cap, &self.spent)?;
        let batches = missing
            .chunks(self.config.batch_size as usize)
            .collect::<Vec<_>>();
        // Each call counts into its own slot, which outlives the calls: a
        // failure reports what the calls sent with it reserved.
        let mut stats = vec![ProviderStats::default(); batches.len()];
        let outcome = embed_batches(
            (&client, &calls),
            &batches,
            &mut stats,
            &local,
            self,
            &mut vectors,
        )
        .await;
        for call in &stats {
            self.stats.calls += call.calls;
            self.stats.embedding_calls += call.embedding_calls;
            self.stats.reserved_microusd += call.reserved_microusd;
        }
        outcome?;
        answer(&keys, vectors)
    }

    /// Makes `calls` of [`Self::embed`] now, as they will be made later, with
    /// their looks at the cache, calls of the provider and writes to the cache,
    /// and keeps what each gave: the later calls of the same texts, in the same
    /// order, give it again and do nothing else, whatever the cache holds by then.
    pub(crate) async fn embed_ahead(&mut self, calls: &[Vec<&str>]) -> Result<()> {
        let mut made = Vec::with_capacity(calls.len());
        for texts in calls {
            let vectors = self.embed(texts).await?;
            made.push((
                texts.iter().map(|text| (*text).to_owned()).collect(),
                vectors,
            ));
        }
        self.ahead.extend(made);
        Ok(())
    }

    /// Verify the provider even when all documents are unchanged or cached.
    /// Without one there is nothing to verify.
    pub(crate) async fn start(&mut self) -> Result<()> {
        if self.config.endpoint.is_empty() {
            return Ok(());
        }
        let (root, cap) = resolve_scope(&mut self.scope, &self.config).await?;
        let _ = acquire_scope(&self.shared, &mut self.turn, root).await?;
        let (client, calls) = self
            .shared
            .lock()
            .await
            .client(&self.config, cap, &self.spent)?;
        let _permit = calls
            .acquire()
            .await
            .map_err(|_| WriterError::EmbeddingUnavailable)?;
        client
            .verify_model(&mut self.stats)
            .await
            .map_err(WriterError::from)
    }
}

/// Embeds `batches`, at most `BATCHES_AT_ONCE` calls at a time, validating and
/// persisting each answer to `local` as it arrives; call `n` counts into
/// `stats[n]`. Once the provider has asked for an attempt again (429, 5xx or a
/// transport error) the next batches go out one at a time; once a batch has
/// failed, or persisting refused it, none goes out, and the calls already sent
/// finish and are kept before the first failure is returned. Each call retries
/// on its own, so at most `BATCHES_AT_ONCE` × 4 attempts of a text are reserved
/// at once. A client that has checked no model checks it first, once, counted
/// into `stats[0]`, and its failure sends no batch.
async fn embed_batches(
    (client, calls): (&EmbeddingClient, &tokio::sync::Semaphore),
    batches: &[&[(String, &str)]],
    stats: &mut [ProviderStats],
    local: &Arc<std::sync::Mutex<LocalCache>>,
    writer: &WriterEmbedding,
    vectors: &mut HashMap<String, Vec<f32>>,
) -> Result<()> {
    let retried = client.retried();
    // A client that has checked no model (the write API's, which no `start()`
    // checked) checks it here, once: inside the calls, each would check it
    // with retries of its own.
    if let Some(stats) = stats.first_mut() {
        let _permit = calls
            .acquire()
            .await
            .map_err(|_| WriterError::EmbeddingUnavailable)?;
        client
            .verify_model(stats)
            .await
            .map_err(WriterError::from)?;
    }
    let mut waiting = batches.iter().zip(stats.iter_mut());
    let mut sent = futures::stream::FuturesUnordered::new();
    let mut failed = None;
    let mut refused = VecDeque::new();
    loop {
        let at_once = if client.retried() == retried {
            BATCHES_AT_ONCE
        } else {
            1
        };
        while failed.is_none() && refused.is_empty() && sent.len() < at_once && waiting.len() > 0 {
            // Poll outstanding calls before waiting for capacity. A failed
            // call must stop admission of batches that have not started.
            let permit = if sent.is_empty() {
                calls
                    .acquire()
                    .await
                    .map_err(|_| WriterError::EmbeddingUnavailable)?
            } else if let Ok(permit) = calls.try_acquire() {
                permit
            } else {
                break;
            };
            let Some((batch, stats)) = waiting.next() else {
                break;
            };
            sent.push(async move {
                let _permit = permit;
                let input = batch.iter().map(|(_, text)| *text).collect::<Vec<_>>();
                let result = client.try_embed(&input, Role::Document, stats).await;
                (batch, stats, result)
            });
        }
        // Drain calls already sent before trying a smaller input. No new
        // batch starts until we know the service accepts the model probe.
        let kept = match sent.next().await {
            Some((batch, stats, Ok(None))) => {
                refused.push_back((batch, stats));
                continue;
            }
            Some((batch, _, Ok(Some(vectors)))) => {
                write_cached_batch(
                    Arc::clone(local),
                    batch,
                    vectors,
                    writer.config.dimensions,
                    writer.element,
                )
                .await
            }
            Some((_, _, Err(error))) => {
                failed.get_or_insert(WriterError::from(error));
                continue;
            }
            None if failed.is_none() => {
                let Some((batch, stats)) = refused.pop_front() else {
                    break;
                };
                let _permit = calls
                    .acquire()
                    .await
                    .map_err(|_| WriterError::EmbeddingUnavailable)?;
                recover_batch(client, batch, stats, writer, local).await
            }
            None => break,
        };
        match kept {
            Ok(pairs) => {
                for (key, vector) in pairs {
                    vectors.insert(key, vector);
                }
            }
            Err(error) => {
                failed.get_or_insert(error);
            }
        }
    }
    failed.map_or(Ok(()), Err)
}

/// Keep the batch's spend counter throughout recovery. The model
/// catalog can still look healthy when the embeddings endpoint stops working.
async fn recover_batch(
    client: &EmbeddingClient,
    input: &[(String, &str)],
    stats: &mut ProviderStats,
    writer: &WriterEmbedding,
    local: &Arc<std::sync::Mutex<LocalCache>>,
) -> Result<Vec<(String, Vec<f32>)>> {
    client
        .embed(&[EmbeddingClient::MODEL_PROBE], Role::Document, stats)
        .await?;
    let mut vectors = Vec::with_capacity(input.len());
    for item in input {
        let vector = embed_text(client, item.1, stats, writer.metric, input.len() == 1).await?;
        if vector.is_empty() {
            // The service may have stopped accepting inputs during recovery.
            client
                .embed(&[EmbeddingClient::MODEL_PROBE], Role::Document, stats)
                .await?;
            if !writer.quarantine {
                return Err(WriterError::EmbeddingTextRefused);
            }
        }
        // Keep each paid result even if the next call exhausts the budget.
        vectors.extend(
            write_cached_batch(
                Arc::clone(local),
                std::slice::from_ref(item),
                vec![vector],
                writer.config.dimensions,
                writer.element,
            )
            .await?,
        );
    }
    Ok(vectors)
}

/// Split only refused pieces, at most three levels deep. Average the accepted
/// leaves equally even when only one half needed another split.
async fn embed_text(
    client: &EmbeddingClient,
    text: &str,
    stats: &mut ProviderStats,
    metric: DenseMetric,
    already_refused: bool,
) -> Result<Vec<f32>> {
    let mut pending = vec![(text, 0)];
    let mut sum = Vec::<f32>::new();
    let mut count = 0;
    while let Some((part, depth)) = pending.pop() {
        if !(depth == 0 && already_refused)
            && let Some(mut answer) = client.try_embed(&[part], Role::Document, stats).await?
        {
            let vector = answer.pop().ok_or(WriterError::EmbeddingBatchInvalid)?;
            if depth == 0 {
                return Ok(vector);
            }
            if count == 0 {
                sum = vector;
            } else {
                for (value, add) in sum.iter_mut().zip(vector) {
                    *value += add;
                }
            }
            count += 1;
            continue;
        }
        let middle = part.floor_char_boundary(part.len() / 2);
        let middle = if middle == 0 {
            part.ceil_char_boundary(part.len().div_ceil(2))
        } else {
            middle
        };
        if depth == 3 || middle == 0 || middle == part.len() {
            return Ok(Vec::new());
        }
        let (left, right) = part.split_at(middle);
        // A blank half says nothing, and the service can refuse it for that.
        let blank = |text: &str| text.trim().is_empty();
        let halves = [right, left].into_iter();
        let halves = halves.filter(|half| blank(part) || !blank(half));
        pending.extend(halves.map(|half| (half, depth + 1)));
    }
    let divisor = if metric == DenseMetric::Cosine {
        sum.iter().map(|x| x * x).sum::<f32>().sqrt()
    } else {
        count as f32
    };
    if divisor == 0.0 {
        return Ok(Vec::new());
    }
    for value in &mut sum {
        *value /= divisor;
    }
    Ok(sum)
}

/// The vectors of `keys`, in their order, moving each vector out on its last
/// use so unique texts avoid cloning.
fn answer(keys: &[String], mut vectors: HashMap<String, Vec<f32>>) -> Result<Vec<Vec<f32>>> {
    let mut remaining: HashMap<&str, usize> = HashMap::with_capacity(keys.len());
    for key in keys {
        *remaining.entry(key.as_str()).or_insert(0) += 1;
    }
    let mut out = Vec::with_capacity(keys.len());
    for key in keys {
        let count = remaining
            .get_mut(key.as_str())
            .ok_or(WriterError::EmbeddingBatchInvalid)?;
        *count -= 1;
        let vector = if *count == 0 {
            vectors.remove(key)
        } else {
            vectors.get(key).cloned()
        }
        .ok_or(WriterError::EmbeddingBatchInvalid)?;
        out.push(vector);
    }
    Ok(out)
}

fn new_client(
    config: &EmbeddingConfig,
    cap: Option<u64>,
    spent: &Option<Arc<std::sync::atomic::AtomicU64>>,
) -> Result<EmbeddingClient> {
    if config.endpoint.is_empty() {
        return Err(WriterError::EmbeddingConfigurationInvalid);
    }
    let mut config = config.clone();
    let spend = config
        .spend
        .as_mut()
        .ok_or(WriterError::EmbeddingSpendLimitRequired)?;
    if let Some(cap) = cap {
        spend.limit_microusd = spend.limit_microusd.min(cap);
    }
    if spend.limit_microusd < spend.max_call_microusd {
        return Err(WriterError::EmbeddingSpendLimitExceeded);
    }
    let client = EmbeddingClient::new(&config, None).map_err(WriterError::from)?;
    Ok(match spent {
        Some(spent) => client.charging(spent.clone()),
        None => client,
    })
}

fn read_vector(path: &Path, dimensions: u32, element: DenseElement) -> Result<Option<Vec<f32>>> {
    #[cfg(test)]
    tests::assert_off_test_worker();
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(WriterError::EmbeddingLocalCacheUnavailable),
    };
    let length = file
        .metadata()
        .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?
        .len();
    let dimensions = if length == HEADER_BYTES as u64 {
        0
    } else {
        dimensions
    };
    let expected = HEADER_BYTES as u64 + u64::from(dimensions) * 4;
    if length != expected {
        return Ok(None);
    }
    let mut bytes = vec![0; crate::narrow_usize(expected)];
    if let Err(error) = file.read_exact(&mut bytes) {
        if error.kind() == std::io::ErrorKind::UnexpectedEof {
            return Ok(None);
        }
        return Err(WriterError::EmbeddingLocalCacheUnavailable);
    }
    let key = path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or(WriterError::EmbeddingLocalCacheInvalid)?;
    let payload = &bytes[HEADER_BYTES..];
    if &bytes[..8] != CACHE_MAGIC
        || bytes[8..12] != dimensions.to_le_bytes()
        || bytes[12..HEADER_BYTES] != checksum(key, dimensions, payload)
    {
        return Ok(None);
    }
    if dimensions == 0 {
        return Ok(Some(Vec::new()));
    }
    let (values, _) = payload.as_chunks::<4>();
    let vector = values
        .iter()
        .copied()
        .map(f32::from_le_bytes)
        .collect::<Vec<_>>();
    if validate(&vector, dimensions, element).is_err() {
        return Ok(None);
    }
    Ok(Some(vector))
}

// Charge one filesystem block of overhead as well as the payload: tiny profiles
// cannot create an unbounded number of files or directory inventory entries.
struct LocalCache {
    root: PathBuf,
    /// Oldest first: the order of eviction.
    files: VecDeque<(PathBuf, u64)>,
    /// The paths in `files`, from the first write on: a written entry is
    /// looked for among `files` only when it replaces one.
    present: Option<HashSet<PathBuf>>,
    bytes: u64,
}
fn temp_file_is_stale(name: &str, metadata: &fs::Metadata, current_scope: Option<&str>) -> bool {
    let Some(rest) = name.strip_prefix('.') else {
        return false;
    };
    let parts: Vec<_> = rest.splitn(4, '-').collect();
    if parts.len() >= 3
        && let Some(scope) = current_scope
        && parts[0] == scope
        && let Ok(pid) = parts[1].parse::<u32>()
        && pid > 0
    {
        // Same host boot and PID namespace: reap only when the owning PID is
        // confirmed gone so a live peer's temp file is never deleted.
        return crate::scratch::process_gone(pid);
    }
    // Foreign scope, unscoped, or legacy `.pid-key` name: never trust local
    // `/proc/<pid>` across PID namespaces; reap only after `STALE_TEMP_AGE`.
    let now = std::time::SystemTime::from(fyrr_core::clock::now());
    metadata
        .modified()
        .ok()
        .and_then(|modified| now.duration_since(modified).ok())
        .is_some_and(|age| age >= STALE_TEMP_AGE)
}

impl LocalCache {
    fn open(root: PathBuf) -> Result<Self> {
        #[cfg(test)]
        tests::assert_off_test_worker();
        let mut files = Vec::new();
        let current_scope = crate::scratch::process_scope();
        for entry in fs::read_dir(&root).map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)? {
            let entry = entry.map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
            // Not followed, as `fs::symlink_metadata`, and looked up in the
            // open directory rather than from its path. Another process sharing
            // the cache directory may rename or evict an entry concurrently.
            let metadata = match entry.metadata() {
                Ok(metadata) => metadata,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(WriterError::EmbeddingLocalCacheUnavailable),
            };
            if !metadata.is_file() || metadata.file_type().is_symlink() {
                return Err(WriterError::EmbeddingLocalCacheInvalid);
            }
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if name.starts_with('.') {
                if temp_file_is_stale(&name, &metadata, current_scope.as_deref()) {
                    match fs::remove_file(entry.path()) {
                        Ok(()) => {}
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                        Err(_) => return Err(WriterError::EmbeddingLocalCacheUnavailable),
                    }
                }
                continue;
            }
            if !fyrr_core::limits::ascii_hex(&name, 64) {
                return Err(WriterError::EmbeddingLocalCacheInvalid);
            }
            files.push((
                metadata
                    .modified()
                    .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?,
                entry.path(),
                metadata
                    .len()
                    .div_ceil(4096)
                    .saturating_mul(4096)
                    .saturating_add(4096),
            ));
        }
        // Oldest first, then by name: the paths share their directory, so their
        // bytes order them as `Path` does, without comparing their components.
        files.sort_unstable_by(|(modified, path, _), (other, other_path, _)| {
            modified.cmp(other).then_with(|| {
                path.as_os_str()
                    .as_bytes()
                    .cmp(other_path.as_os_str().as_bytes())
            })
        });
        let bytes = files.iter().map(|(_, _, size)| size).sum();
        let mut cache = Self {
            root,
            bytes,
            files: files
                .into_iter()
                .map(|(_, path, size)| (path, size))
                .collect(),
            present: None,
        };
        cache.trim(0)?;
        Ok(cache)
    }
    fn trim(&mut self, incoming: u64) -> Result<()> {
        while self.bytes.saturating_add(incoming) > MAX_BYTES {
            let (path, size) = self
                .files
                .pop_front()
                .ok_or(WriterError::EmbeddingLocalCacheInvalid)?;
            if let Some(present) = &mut self.present {
                present.remove(&path);
            }
            // Gone already: another process on the host removed it, as the
            // cache stays open between the requests of a `writer serve`.
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => return Err(WriterError::EmbeddingLocalCacheUnavailable),
            }
            self.bytes -= size;
        }
        Ok(())
    }
    fn write(&mut self, key: &str, vector: &[f32]) -> Result<()> {
        #[cfg(test)]
        tests::assert_off_test_worker();
        let mut bytes = Vec::with_capacity(vector.len() * 4);
        for value in vector {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
        let dimensions = crate::narrow_u32(vector.len() as u64);
        let hash = checksum(key, dimensions, &bytes);
        let size = (HEADER_BYTES as u64 + bytes.len() as u64).div_ceil(4096) * 4096 + 4096;
        self.trim(size)?;
        let scope = crate::scratch::process_scope();
        let label = scope.as_deref().unwrap_or("unscoped");
        let mut nonce = [0u8; 8];
        SystemRandom::new()
            .fill(&mut nonce)
            .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
        let temporary = self.root.join(format!(
            ".{label}-{}-{}-{}",
            std::process::id(),
            hex::encode(nonce),
            key
        ));
        let path = self.root.join(key);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temporary)
            .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
        let result: Result<()> = (|| {
            file.write_all(CACHE_MAGIC)
                .and_then(|()| file.write_all(&dimensions.to_le_bytes()))
                .and_then(|()| file.write_all(&hash))
                .and_then(|()| file.write_all(&bytes))
                .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
            #[cfg(test)]
            tests::pause("written");
            // Reconstructible cache: restart validates the complete entry before use.
            fs::rename(&temporary, &path)
                .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
            #[cfg(test)]
            tests::pause("published");
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result?;
        let files = &self.files;
        let present = self
            .present
            .get_or_insert_with(|| files.iter().map(|(path, _)| path.clone()).collect());
        if !present.insert(path.clone()) {
            self.files.retain(|(existing, previous_size)| {
                if existing == &path {
                    self.bytes -= previous_size;
                    false
                } else {
                    true
                }
            });
        }
        self.bytes += size;
        self.files.push_back((path, size));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_reader::embedding::digest;
    use std::cell::Cell;
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt, symlink};
    use std::sync::atomic::{AtomicUsize, Ordering};

    std::thread_local! {
        static ON_TEST_WORKER: Cell<bool> = const { Cell::new(false) };
    }

    pub(super) fn assert_off_test_worker() {
        assert!(
            !ON_TEST_WORKER.with(Cell::get),
            "blocking local cache fs I/O ran on the Tokio worker thread"
        );
    }

    struct TestWorkerGuard;
    impl TestWorkerGuard {
        fn enter() -> Self {
            ON_TEST_WORKER.with(|flag| flag.set(true));
            Self
        }
    }
    impl Drop for TestWorkerGuard {
        fn drop(&mut self) {
            ON_TEST_WORKER.with(|flag| flag.set(false));
        }
    }

    pub(super) fn pause(stage: &str) {
        if std::env::var("FYRR_TEST_VECTOR_STAGE").as_deref() == Ok(stage) {
            fs::write(std::env::var_os("FYRR_TEST_VECTOR_MARKER").unwrap(), b"").unwrap();
            loop {
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    }

    #[test]
    #[ignore = "child of embedding cache crash test"]
    fn local_cache_write_child_process() {
        let root = PathBuf::from(std::env::var_os("FYRR_TEST_VECTOR_ROOT").unwrap());
        LocalCache::open(root)
            .unwrap()
            .write(&"a".repeat(64), &[0.25; 512])
            .unwrap();
    }

    #[test]
    fn local_cache_crash_boundaries_recover_as_misses() {
        for stage in ["written", "published"] {
            let scratch = Scratch::new();
            let marker = scratch.0.with_extension("paused");
            let mut child = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "--ignored",
                    "embedding::tests::local_cache_write_child_process",
                ])
                .env("FYRR_TEST_VECTOR_ROOT", &scratch.0)
                .env("FYRR_TEST_VECTOR_STAGE", stage)
                .env("FYRR_TEST_VECTOR_MARKER", &marker)
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap();
            let start = std::time::Instant::now();
            while !marker.exists() {
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(30),
                    "{stage} boundary"
                );
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            child.kill().unwrap();
            child.wait().unwrap();
            fs::remove_file(&marker).unwrap();
            let key = "a".repeat(64);
            if stage == "published" {
                fs::write(scratch.0.join(&key), b"torn").unwrap();
            }
            let mut cache = LocalCache::open(scratch.0.clone()).unwrap();
            assert_eq!(
                read_vector(&scratch.0.join(&key), 512, DenseElement::F16).unwrap(),
                None
            );
            cache.write(&key, &[0.5; 512]).unwrap();
            drop(cache);
            let cache = LocalCache::open(scratch.0.clone()).unwrap();
            assert_eq!(cache.files.len(), 1);
            assert_eq!(
                read_vector(&scratch.0.join(&key), 512, DenseElement::F16).unwrap(),
                Some(vec![0.5; 512])
            );
            // Same-sized corruption must also be a miss, even with a valid header.
            let path = scratch.0.join(&key);
            let mut bytes = fs::read(&path).unwrap();
            *bytes.last_mut().unwrap() ^= 1;
            fs::write(&path, bytes).unwrap();
            assert_eq!(read_vector(&path, 512, DenseElement::F16).unwrap(), None);
        }
    }

    struct Scratch(PathBuf);
    impl Scratch {
        fn new() -> Self {
            let root = crate::repo().join("target/tmp").join(format!(
                "writer-cache-{}-{:?}",
                std::process::id(),
                std::thread::current().id()
            ));
            fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&root)
                .unwrap();
            Self(root)
        }
    }
    impl Drop for Scratch {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap();
        }
    }

    #[test]
    fn local_cache_restart_dimension_validation_and_private_files() {
        let scratch = Scratch::new();
        let key = "a".repeat(64);
        let mut cache = LocalCache::open(scratch.0.clone()).unwrap();
        cache.write(&key, &[0.125; 512]).unwrap();
        assert_eq!(
            fs::metadata(scratch.0.join(&key))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        drop(cache);
        let cache = LocalCache::open(scratch.0.clone()).unwrap();
        assert_eq!(cache.files.len(), 1);
        assert_eq!(
            read_vector(&scratch.0.join(&key), 512, DenseElement::F16).unwrap(),
            Some(vec![0.125; 512])
        );
        assert_eq!(
            read_vector(&scratch.0.join(&key), 1024, DenseElement::F16),
            Ok(None)
        );
        fs::write(scratch.0.join(&key), [0u8; 2048]).unwrap();
        assert_eq!(
            read_vector(&scratch.0.join(&key), 512, DenseElement::F16),
            Ok(None)
        );
        drop(cache);
        let mut cache = LocalCache::open(scratch.0.clone()).unwrap();
        cache.write(&key, &[0.25; 512]).unwrap();
        assert_eq!(cache.files.len(), 1);
        // Written again in the same opening: still one entry, charged once.
        cache.write(&key, &[0.25; 512]).unwrap();
        assert_eq!((cache.files.len(), cache.bytes), (1, 8192));
        assert_eq!(
            read_vector(&scratch.0.join(&key), 512, DenseElement::F16).unwrap(),
            Some(vec![0.25; 512])
        );
        fs::remove_file(scratch.0.join(&key)).unwrap();
        assert_eq!(
            read_vector(&scratch.0.join(&key), 512, DenseElement::F16).unwrap(),
            None
        );
    }

    #[test]
    fn local_cache_inventory_is_oldest_first_then_by_path() {
        let scratch = Scratch::new();
        let base =
            std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        let mut expected = Vec::new();
        for n in 0..3000u64 {
            // Names in no relation to the mtimes or the order of creation.
            let path = scratch
                .0
                .join(format!("{:064x}", n.wrapping_mul(0x9e37_79b9_7f4a_7c15)));
            let modified = base + std::time::Duration::from_secs(n % 3);
            fs::File::create(&path)
                .unwrap()
                .set_modified(modified)
                .unwrap();
            expected.push((modified, path, 4096));
        }
        expected.sort_unstable();
        let cache = LocalCache::open(scratch.0.clone()).unwrap();
        assert_eq!(
            cache.files,
            expected
                .into_iter()
                .map(|(_, path, size)| (path, size))
                .collect::<VecDeque<_>>()
        );
    }

    #[test]
    fn local_cache_evicts_at_fixed_bound_and_refuses_symlinks() {
        let scratch = Scratch::new();
        let old = scratch.0.join("a".repeat(64));
        fs::File::create(&old)
            .unwrap()
            .set_len(MAX_BYTES - 4096)
            .unwrap();
        let mut cache = LocalCache::open(scratch.0.clone()).unwrap();
        cache.write(&"b".repeat(64), &[1.; 512]).unwrap();
        assert!(!old.exists());
        assert!(cache.bytes <= MAX_BYTES);
        assert_eq!(cache.files.len(), 1);
        let link = scratch.0.join("c".repeat(64));
        symlink(scratch.0.join("b".repeat(64)), &link).unwrap();
        assert_eq!(
            read_vector(&link, 512, DenseElement::F16),
            Err(WriterError::EmbeddingLocalCacheUnavailable)
        );
        assert!(matches!(
            LocalCache::open(scratch.0.clone()),
            Err(WriterError::EmbeddingLocalCacheInvalid)
        ));
    }
    /// Requests that share the cache of a scope: one whose rows bring their
    /// vectors never opens it, and of two that embed, the second waits until
    /// the first releases it, and then finds it open: the directory is not
    /// listed again, so what another process is writing there stays.
    #[tokio::test]
    async fn a_shared_cache_is_used_by_one_request_that_embeds_at_a_time() {
        let scratch = Scratch::new();
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='shared'\n[storage]\nuri='file://{0}/storage'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=512\n\
             local_cache='{0}/cache'\n",
            scratch.0.display()
        ))
        .unwrap()
        .config;
        let lock = SharedEmbedding::default();
        let spent = Arc::default();
        let mut first =
            WriterEmbedding::open_shared(&config, "_api", lock.clone(), Arc::clone(&spent))
                .unwrap();
        let mut beside = WriterEmbedding::open_shared(&config, "_api", lock, spent).unwrap();
        let (root, _) = scope(&config, "_api").unwrap();
        // The text is cached: no provider is asked.
        let key = cache_key(&config.embedding, "cached", Role::Document);
        LocalCache::open(root.clone())
            .unwrap()
            .write(&key[7..], &[0.25; 512])
            .unwrap();
        // What another request of the process is writing.
        let writing = root.join(format!(".{}-{}", std::process::id(), "b".repeat(64)));
        fs::write(&writing, b"").unwrap();
        assert!(beside.embed(&[]).await.unwrap().is_empty());
        assert!(writing.exists(), "a request without texts opened the cache");
        assert_eq!(first.embed(&["cached"]).await.unwrap(), [[0.25; 512]]);
        let waited = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            beside.embed(&["cached"]),
        )
        .await;
        assert!(waited.is_err(), "two requests used the cache at once");
        // A temporary file of a dead same-scope process: a listing removes it.
        let scope_label = crate::scratch::process_scope().unwrap_or_else(|| "unscoped".into());
        let other = root.join(format!(".{scope_label}-{}-{}", u32::MAX, "c".repeat(64)));
        fs::write(&other, b"").unwrap();
        first.release();
        assert_eq!(beside.embed(&["cached"]).await.unwrap(), [[0.25; 512]]);
        assert!(other.exists(), "the second request listed the cache again");
    }

    /// What [`provider`] saw.
    #[derive(Default)]
    struct Seen {
        /// Requests of every kind, catalog included.
        requests: AtomicUsize,
        /// Embedding requests so far.
        arrivals: AtomicUsize,
        /// Embedding requests waiting at once now, and at most.
        waiting: AtomicUsize,
        most: AtomicUsize,
        /// Catalog requests so far.
        catalogs: AtomicUsize,
        /// Whether the provider has answered an embedding request with 429.
        throttled: std::sync::atomic::AtomicBool,
        /// Whether the first embedding request has been answered.
        first_answered: std::sync::atomic::AtomicBool,
        /// The least text number of the first embedding request's batch.
        first_batch: std::sync::Mutex<Option<usize>>,
        /// Attempts so far of each batch, by its least text number.
        attempts: std::sync::Mutex<BTreeMap<usize, usize>>,
        /// For each batch whose first attempt came after a 429: the other
        /// embedding requests waiting then.
        after_throttle: std::sync::Mutex<Vec<usize>>,
    }

    /// How [`provider`] answers an embedding request.
    #[derive(Clone, Copy)]
    enum Answer {
        /// With this status after this delay.
        After(std::time::Duration, u16),
        /// With this status once this many requests wait, itself included.
        Waiting(usize, u16),
        /// With this status once the first embedding request is answered.
        AfterFirst(u16),
        /// With this status once the first embedding request's batch is
        /// asked again.
        AfterRetry(u16),
    }

    /// A provider whose model catalog answers its N-th request with
    /// `catalog(N)`, and which answers its N-th embedding request, the attempt
    /// A of its batch, as `plan(N, A)` says, with the number at the end of
    /// each text as its vector's values when that status is 200.
    async fn provider(
        catalog: impl Fn(usize) -> u16 + Clone + Send + Sync + 'static,
        plan: impl Fn(usize, usize) -> Answer + Clone + Send + Sync + 'static,
    ) -> (String, Arc<Seen>) {
        use axum::response::IntoResponse;
        use axum::routing::{get, post};
        let seen = Arc::new(Seen::default());
        let listed = seen.clone();
        let state = seen.clone();
        let app = axum::Router::new()
            .route(
                "/embeddings/models",
                get(move || {
                    listed.requests.fetch_add(1, Ordering::SeqCst);
                    let catalog = catalog(listed.catalogs.fetch_add(1, Ordering::SeqCst));
                    async move {
                        if catalog != 200 {
                            return axum::http::StatusCode::from_u16(catalog)
                                .unwrap()
                                .into_response();
                        }
                        axum::Json(serde_json::json!({"data": [{"id": "test/embed"}]}))
                            .into_response()
                    }
                }),
            )
            .route(
                "/embeddings",
                post(move |axum::Json(body): axum::Json<serde_json::Value>| {
                    let (seen, plan) = (state.clone(), plan.clone());
                    async move {
                        let numbers = body["input"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|text| {
                                let text = text.as_str().unwrap();
                                if text == EmbeddingClient::MODEL_PROBE {
                                    return 0;
                                }
                                text.rsplit(' ').next().unwrap().parse::<usize>().unwrap()
                            })
                            .collect::<Vec<_>>();
                        let least = *numbers.iter().min().unwrap();
                        seen.requests.fetch_add(1, Ordering::SeqCst);
                        let arrival = seen.arrivals.fetch_add(1, Ordering::SeqCst);
                        let others = seen.waiting.fetch_add(1, Ordering::SeqCst);
                        seen.most.fetch_max(others + 1, Ordering::SeqCst);
                        let attempt = {
                            let mut attempts = seen.attempts.lock().unwrap();
                            let attempt = attempts.entry(least).or_default();
                            *attempt += 1;
                            *attempt - 1
                        };
                        if arrival == 0 {
                            *seen.first_batch.lock().unwrap() = Some(least);
                        }
                        if attempt == 0 && seen.throttled.load(Ordering::SeqCst) {
                            seen.after_throttle.lock().unwrap().push(others);
                        }
                        let status = match plan(arrival, attempt) {
                            Answer::After(delay, status) => {
                                tokio::time::sleep(delay).await;
                                status
                            }
                            Answer::Waiting(count, status) => {
                                let until = std::time::Instant::now()
                                    + std::time::Duration::from_secs(10);
                                while seen.waiting.load(Ordering::SeqCst) < count {
                                    assert!(std::time::Instant::now() < until, "{count} waiting");
                                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                                }
                                status
                            }
                            Answer::AfterFirst(status) => {
                                let until = std::time::Instant::now()
                                    + std::time::Duration::from_secs(10);
                                while !seen.first_answered.load(Ordering::SeqCst) {
                                    assert!(std::time::Instant::now() < until, "first answered");
                                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                                }
                                status
                            }
                            Answer::AfterRetry(status) => {
                                let until = std::time::Instant::now()
                                    + std::time::Duration::from_secs(10);
                                let retried = || {
                                    let first = *seen.first_batch.lock().unwrap();
                                    first.is_some_and(|first| {
                                        seen.attempts.lock().unwrap().get(&first) >= Some(&2)
                                    })
                                };
                                while !retried() {
                                    assert!(std::time::Instant::now() < until, "first retried");
                                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                                }
                                status
                            }
                        };
                        if arrival == 0 {
                            seen.first_answered.store(true, Ordering::SeqCst);
                        }
                        if status == 429 {
                            seen.throttled.store(true, Ordering::SeqCst);
                        }
                        seen.waiting.fetch_sub(1, Ordering::SeqCst);
                        if status != 200 {
                            return axum::http::StatusCode::from_u16(status)
                                .unwrap()
                                .into_response();
                        }
                        let data = numbers
                            .iter()
                            .enumerate()
                            .map(|(index, n)| {
                                serde_json::json!({"index": index, "embedding": vec![*n as f32 + 1.0; 512]})
                            })
                            .collect::<Vec<_>>();
                        axum::Json(serde_json::json!({"model": "test/embed", "data": data}))
                            .into_response()
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (endpoint, seen)
    }

    /// An embedding of `scratch` against `endpoint`, in batches of 32, where
    /// each call reserves 1. Like the write API's, its client has checked no
    /// model yet.
    fn provider_config(scratch: &Scratch, endpoint: &str) -> Config {
        scratch_config(
            scratch,
            &format!(
                "endpoint='{endpoint}'\nmodel='test/embed'\ndimensions=512\nbatch_size=32\n\
                 spend={{limit_microusd=1000,max_call_microusd=1}}"
            ),
        )
    }

    async fn embedding_against(scratch: &Scratch, endpoint: &str) -> WriterEmbedding {
        let config = provider_config(scratch, endpoint);
        WriterEmbedding::open(&config, "source").await.unwrap()
    }

    fn chunks(numbers: std::ops::Range<usize>) -> Vec<String> {
        numbers.map(|n| format!("chunk {n}")).collect()
    }

    /// Two cache scopes share four provider calls at a time, each call
    /// reserving as before. 1,280 texts in batches of 32 against a provider
    /// that answers after 50 ms.
    #[tokio::test]
    async fn text_batches_are_embedded_four_at_a_time() {
        let scratch = Scratch::new();
        let (endpoint, seen) = provider(
            |_| 200,
            |_, _| Answer::After(std::time::Duration::from_millis(50), 200),
        )
        .await;
        let config = provider_config(&scratch, &endpoint);
        let shared = SharedEmbedding::default();
        let spent = Arc::default();
        let mut embedding =
            WriterEmbedding::open_shared(&config, "a", shared.clone(), Arc::clone(&spent)).unwrap();
        let mut other = WriterEmbedding::open_shared(&config, "b", shared, spent).unwrap();
        let texts = chunks(0..1280);
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let started = std::time::Instant::now();
        let (left, right) =
            tokio::try_join!(embedding.embed(&texts[..640]), other.embed(&texts[640..])).unwrap();
        let vectors = left.into_iter().chain(right);
        let elapsed = started.elapsed();
        for (n, vector) in vectors.enumerate() {
            assert_eq!(vector, vec![n as f32 + 1.0; 512], "text {n}");
        }
        assert_eq!(seen.most.load(Ordering::SeqCst), 4, "calls at once");
        let (a, b) = (&embedding.stats, &other.stats);
        assert_eq!(
            (
                a.calls + b.calls,
                a.embedding_calls + b.embedding_calls,
                a.reserved_microusd + b.reserved_microusd
            ),
            (41, 40, 41),
            "{elapsed:?}"
        );
    }

    /// A client that has checked no model checks it once, before any batch,
    /// as main does: a check that fails, after its retries, sends no batch
    /// and reserves what main reserves.
    #[tokio::test]
    async fn a_failed_model_check_is_made_once_before_the_batches() {
        let scratch = Scratch::new();
        let (endpoint, seen) = provider(
            |_| 429,
            |_, _| Answer::After(std::time::Duration::from_millis(50), 200),
        )
        .await;
        let mut embedding = embedding_against(&scratch, &endpoint).await;
        let texts = chunks(0..128);
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        assert!(embedding.embed(&texts).await.is_err());
        assert_eq!(seen.arrivals.load(Ordering::SeqCst), 0, "batches sent");
        let stats = embedding.stats;
        assert_eq!(
            (
                seen.requests.load(Ordering::SeqCst),
                stats.calls,
                stats.reserved_microusd
            ),
            (4, 4, 4),
            "one check with its three retries"
        );
    }

    /// A model check that the provider asked to make again (429) counts as a
    /// throttle of the text: its batches then go out one at a time.
    #[tokio::test]
    async fn a_throttled_model_check_sends_the_batches_one_at_a_time() {
        let scratch = Scratch::new();
        let (endpoint, seen) = provider(
            |n| if n == 0 { 429 } else { 200 },
            |_, _| Answer::After(std::time::Duration::from_millis(20), 200),
        )
        .await;
        let mut embedding = embedding_against(&scratch, &endpoint).await;
        let texts = chunks(0..128);
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let vectors = embedding.embed(&texts).await.unwrap();
        for (n, vector) in vectors.iter().enumerate() {
            assert_eq!(vector, &vec![n as f32 + 1.0; 512], "text {n}");
        }
        assert_eq!(
            seen.catalogs.load(Ordering::SeqCst),
            2,
            "the check and its retry"
        );
        assert_eq!(seen.most.load(Ordering::SeqCst), 1, "calls at once");
    }

    /// When a batch fails, no other goes out and the batches already sent
    /// finish: what they reserved is reported with the failure, and their
    /// vectors, paid for, are cached.
    // On one thread the client takes the refused first answer, which reaches
    // it before the others are answered, before theirs.
    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_batch_reports_and_keeps_the_batches_sent_with_it() {
        let scratch = Scratch::new();
        // The first request, whichever batch it is, is refused once the four
        // sent at once wait; the others are answered after it.
        let (endpoint, seen) = provider(
            |_| 200,
            |arrival, _| match arrival {
                0 => Answer::Waiting(4, 400),
                4 => Answer::AfterFirst(422),
                _ => Answer::AfterFirst(200),
            },
        )
        .await;
        let mut embedding = embedding_against(&scratch, &endpoint).await;
        let texts = chunks(0..256);
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        assert!(embedding.embed(&texts).await.is_err());
        let requests = seen.requests.load(Ordering::SeqCst) as u64;
        assert_eq!(
            requests, 6,
            "the catalog, the four batches sent at once and one refused probe"
        );
        let stats = embedding.stats;
        assert_eq!(
            (stats.calls, stats.reserved_microusd),
            (requests, requests),
            "what was reserved is reported"
        );
        // Again: the failed batch and the four never sent go out (160
        // texts, 5 calls); the three that succeeded were cached.
        let vectors = embedding.embed(&texts).await.unwrap();
        for (n, vector) in vectors.iter().enumerate() {
            assert_eq!(vector, &vec![n as f32 + 1.0; 512], "text {n}");
        }
        assert_eq!(
            seen.requests.load(Ordering::SeqCst) as u64,
            requests + 5,
            "the batches that succeeded were cached"
        );
    }

    #[tokio::test]
    async fn only_connector_sources_quarantine_refused_embeddings() {
        let scratch = Scratch::new();
        // Refuse the single character, but answer both recovery probes.
        let (endpoint, _) = provider(
            |_| 200,
            |arrival, _| {
                Answer::After(
                    std::time::Duration::ZERO,
                    if arrival.is_multiple_of(3) { 413 } else { 200 },
                )
            },
        )
        .await;
        let mut config = provider_config(&scratch, &endpoint);
        let mut api = WriterEmbedding::open_shared(
            &config,
            fyrr_core::connector::API_SOURCE_ID,
            Arc::default(),
            Arc::default(),
        )
        .unwrap();
        assert_eq!(
            api.embed(&["1"]).await,
            Err(WriterError::EmbeddingTextRefused)
        );

        config.namespace.settings.write_api = Some(serde_json::from_str("{}").unwrap());
        let mut connector = WriterEmbedding::open(&config, "docs").await.unwrap();
        assert_eq!(connector.embed(&["1"]).await.unwrap(), [Vec::<f32>::new()]);
        assert!(connector.has_cached_refusal(&["1"]).await.unwrap());
    }

    #[tokio::test]
    async fn recovery_keeps_paid_vectors_when_the_budget_runs_out() {
        let scratch = Scratch::new();
        let (endpoint, _) = provider(
            |_| 200,
            |arrival, _| {
                Answer::After(
                    std::time::Duration::ZERO,
                    if arrival == 0 { 413 } else { 200 },
                )
            },
        )
        .await;
        let mut config = provider_config(&scratch, &endpoint);
        // Catalog, refused batch, probe and one of the two texts.
        config.embedding.spend.as_mut().unwrap().limit_microusd = 4;
        let mut writer = WriterEmbedding::open(&config, "source").await.unwrap();
        let texts = ["chunk 1", "chunk 2"];
        assert_eq!(
            writer.embed(&texts).await,
            Err(WriterError::EmbeddingSpendLimitExceeded)
        );
        drop(writer);
        let mut retry = embedding_against(&scratch, &endpoint).await;
        assert_eq!(retry.embed(&texts).await.unwrap(), [[2.0; 512], [3.0; 512]]);
        assert_eq!(retry.hits, 1);
    }

    /// Once the provider answers 429, the text's next batches go out one at a
    /// time: none starts while another call of the text waits.
    #[tokio::test]
    async fn a_throttled_text_sends_its_next_batches_one_at_a_time() {
        let scratch = Scratch::new();
        // The first request, whichever batch it is, is answered 429 once the
        // four sent at once wait; the other three once its batch is asked
        // again, when the client has taken the 429. Later requests wait 20 ms,
        // so that a batch sent beside another is seen beside it.
        let (endpoint, seen) = provider(
            |_| 200,
            |arrival, _| match arrival {
                0 => Answer::Waiting(4, 429),
                1..=3 => Answer::AfterRetry(200),
                _ => Answer::After(std::time::Duration::from_millis(20), 200),
            },
        )
        .await;
        let mut embedding = embedding_against(&scratch, &endpoint).await;
        let texts = chunks(0..320);
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let vectors = embedding.embed(&texts).await.unwrap();
        for (n, vector) in vectors.iter().enumerate() {
            assert_eq!(vector, &vec![n as f32 + 1.0; 512], "text {n}");
        }
        let after = seen.after_throttle.lock().unwrap().clone();
        assert_eq!(after.len(), 6, "batches sent after the 429: {after:?}");
        assert_eq!(after, vec![0; 6], "calls waiting when each was sent");
    }

    fn scratch_config(scratch: &Scratch, embedding: &str) -> Config {
        fyrr_core::config::parse(&format!(
            "[namespace]\nname='refused'\n[storage]\nuri='file://{0}/storage'\n\
             [embedding]\n{embedding}\nlocal_cache='{0}/cache'\n",
            scratch.0.display()
        ))
        .unwrap()
        .config
    }

    /// A cache directory, or the configured base above it, that others may
    /// read or that is a symlink is refused, and nothing is created in such a
    /// base: the vectors of the documents stay the writer's.
    #[tokio::test]
    async fn a_cache_directory_others_may_read_is_refused() {
        let scratch = Scratch::new();
        let mut config = scratch_config(&scratch, "endpoint=''");
        let refused = async |config: &Config| {
            let mut opened =
                WriterEmbedding::open_shared(config, "source", Arc::default(), Arc::default())
                    .unwrap();
            assert_eq!(
                opened.embed(&["text"]).await.unwrap_err(),
                WriterError::EmbeddingLocalCacheConfigurationInvalid
            );
        };
        let (scope_dir, _) = scope(&config, "source").unwrap();
        let name = scope_dir.file_name().unwrap().to_owned();
        let base = scratch.0.join("cache");
        fs::set_permissions(&scope_dir, fs::Permissions::from_mode(0o750)).unwrap();
        refused(&config).await;
        fs::remove_dir(&scope_dir).unwrap();
        fs::set_permissions(&base, fs::Permissions::from_mode(0o750)).unwrap();
        refused(&config).await;
        assert!(!base.join(&name).exists());
        fs::set_permissions(&base, fs::Permissions::from_mode(0o700)).unwrap();
        let target = scratch.0.join("target");
        fs::rename(&base, &target).unwrap();
        symlink(&target, &base).unwrap();
        for suffix in ["", "/", "/."] {
            config.embedding.local_cache = Some(format!("{}{suffix}", base.display()));
            refused(&config).await;
            assert!(!target.join(&name).exists());
        }
        fs::remove_dir(&target).unwrap();
        refused(&config).await;
    }

    #[tokio::test]
    async fn open_shared_defers_cache_scope_for_zero_embedding_requests() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='deferred'\n[storage]\nuri='file:///tmp/storage'\n\
             [embedding]\nendpoint=''\nlocal_cache='/dev/null/cannot-create-cache'\n",
        )
        .unwrap()
        .config;
        let mut embedding =
            WriterEmbedding::open_shared(&config, "_api", Arc::default(), Arc::default()).unwrap();
        assert!(embedding.embed(&[]).await.unwrap().is_empty());
        embedding.embed_ahead(&[]).await.unwrap();
        assert_eq!(
            embedding.embed(&["needs-embedding"]).await.unwrap_err(),
            WriterError::EmbeddingLocalCacheUnavailable
        );
    }

    #[test]
    fn local_cache_open_preserves_live_temp_files_and_reaps_dead_or_stale_ones() {
        let scratch = Scratch::new();
        let scope = crate::scratch::process_scope().unwrap();
        let mut child = std::process::Command::new("true").spawn().unwrap();
        let dead_pid = child.id();
        child.wait().unwrap();
        let old_time = std::time::SystemTime::from(fyrr_core::clock::now())
            - (STALE_TEMP_AGE + std::time::Duration::from_secs(60));
        // Live same-scope writer: preserved even if older than STALE_TEMP_AGE.
        let live = scratch.0.join(format!(
            ".{scope}-{}-{}",
            std::process::id(),
            "a".repeat(64)
        ));
        // Dead same-scope writer: reaped immediately.
        let dead = scratch
            .0
            .join(format!(".{scope}-{dead_pid}-{}", "b".repeat(64)));
        // Fresh foreign-scope writer whose PID happens not to exist locally: preserved.
        let foreign_fresh = scratch
            .0
            .join(format!(".0000000000000000-{dead_pid}-{}", "c".repeat(64)));
        // Stale foreign-scope writer older than STALE_TEMP_AGE: reaped.
        let foreign_stale = scratch
            .0
            .join(format!(".0000000000000000-{dead_pid}-{}", "d".repeat(64)));
        fs::write(&live, b"in-flight").unwrap();
        fs::File::options()
            .write(true)
            .open(&live)
            .unwrap()
            .set_modified(old_time)
            .unwrap();
        fs::write(&dead, b"crashed").unwrap();
        fs::write(&foreign_fresh, b"peer-container").unwrap();
        fs::File::create(&foreign_stale)
            .unwrap()
            .set_modified(old_time)
            .unwrap();
        let _cache = LocalCache::open(scratch.0.clone()).unwrap();
        assert!(
            live.exists(),
            "in-flight temp file of a live same-scope process was deleted"
        );
        assert!(
            foreign_fresh.exists(),
            "fresh foreign-scope temp file was deleted using local /proc"
        );
        assert!(
            !dead.exists(),
            "temp file of a dead same-scope process was not reaped"
        );
        assert!(
            !foreign_stale.exists(),
            "stale foreign-scope temp file was not reaped"
        );
    }

    /// A text to embed without an endpoint, a key whose variable is not set
    /// and a profile of no dimensions are refused before any request.
    #[tokio::test]
    async fn an_embedding_no_provider_could_answer_is_refused_before_a_request() {
        let scratch = Scratch::new();
        let config = scratch_config(&scratch, "endpoint=''");
        let mut embedding = WriterEmbedding::open(&config, "source").await.unwrap();
        embedding.start().await.unwrap();
        assert_eq!(
            embedding.embed(&["text"]).await.unwrap_err(),
            WriterError::EmbeddingConfigurationInvalid
        );
        // Nothing listens on the port: a request would fail otherwise.
        let mut config = scratch_config(
            &scratch,
            "endpoint='http://127.0.0.1:9/v1'\ndimensions=512\n\
             spend={limit_microusd=10,max_call_microusd=1}\n\
             api_key={env='FYRR_TEST_UNSET_EMBEDDING_KEY'}",
        );
        let mut embedding = WriterEmbedding::open(&config, "source").await.unwrap();
        assert_eq!(
            embedding.start().await.unwrap_err(),
            WriterError::EmbeddingCredentialsUnavailable
        );
        config.embedding.api_key = None;
        config.embedding.dimensions = 0;
        let mut embedding = WriterEmbedding::open(&config, "source").await.unwrap();
        assert_eq!(
            embedding.start().await.unwrap_err(),
            WriterError::EmbeddingProfileInvalid
        );
        assert_eq!(embedding.stats.calls, 0);
    }

    #[test]
    #[ignore = "child of the embedding cap test"]
    fn unparsable_cap_child_process() {
        let scratch = Scratch::new();
        let config = scratch_config(&scratch, "endpoint=''");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut opened =
            WriterEmbedding::open_shared(&config, "source", Arc::default(), Arc::default())
                .unwrap();
        assert_eq!(
            runtime.block_on(opened.embed(&["text"])).unwrap_err(),
            WriterError::EmbeddingSpendConfigurationInvalid
        );
    }

    /// The spend cap a sync gives its worker is a number of microdollars;
    /// anything else is refused before the worker embeds.
    #[test]
    fn an_unparsable_cap_is_refused() {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "--ignored",
                "embedding::tests::unparsable_cap_child_process",
            ])
            .env("FYRR_WRITER_EMBEDDING_CAP", "ten")
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed"),
            "{stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test]
    async fn shared_embedding_reuses_scopes_and_client_across_namespaces_and_evicts_lru() {
        async fn run_shared(
            cfg: &Config,
            lock: &SharedEmbedding,
            spent: &Arc<std::sync::atomic::AtomicU64>,
            texts: &[&str],
        ) -> (Vec<Vec<f32>>, u64, u64) {
            let mut emb =
                WriterEmbedding::open_shared(cfg, "_api", lock.clone(), Arc::clone(spent)).unwrap();
            let vectors = emb.embed(texts).await.unwrap();
            let stats = (emb.hits, emb.misses);
            emb.release();
            (vectors, stats.0, stats.1)
        }

        let scratch = Scratch::new();
        let zero = |_, _| Answer::After(std::time::Duration::ZERO, 200);
        let (ep1, seen1) = provider(|_| 200, zero).await;
        let (ep2, seen2) = provider(|_| 200, zero).await;
        let (ep3, seen3) = provider(|_| 200, zero).await;
        let ns_config = |namespace: &str, endpoint: &str| {
            fyrr_core::config::parse(&format!(
                "[namespace]\nname='{namespace}'\n[storage]\nuri='file://{0}/storage'\n\
                 [embedding]\nendpoint='{endpoint}'\nmodel='test/embed'\ndimensions=512\n\
                 batch_size=32\nspend={{limit_microusd=1000,max_call_microusd=1}}\n\
                 local_cache='{0}/cache'\n",
                scratch.0.display()
            ))
            .unwrap()
            .config
        };
        let (cfg_a, cfg_b, cfg_c) = (
            ns_config("ns-a", &ep1),
            ns_config("ns-b", &ep1),
            ns_config("ns-c", &ep1),
        );
        let lock: SharedEmbedding =
            Arc::new(tokio::sync::Mutex::new(SharedEmbeddings::with_limits(2, 2)));
        let spent = Arc::default();
        let scope_label = crate::scratch::process_scope().unwrap_or_else(|| "unscoped".into());
        let plant_dead_temp = |root: &Path, fill: &str| {
            let path = root.join(format!(".{scope_label}-{}-{}", u32::MAX, fill.repeat(64)));
            fs::write(&path, b"").unwrap();
            path
        };

        // Open ns-a: opens cache and verifies model once.
        assert_eq!(
            run_shared(&cfg_a, &lock, &spent, &["chunk 1"]).await.0,
            [[2.0; 512]]
        );
        assert_eq!(seen1.catalogs.load(Ordering::SeqCst), 1);
        let dead_a = plant_dead_temp(&scope(&cfg_a, "_api").unwrap().0, "a");

        // Switch to ns-b: opens ns-b cache, reuses verified client (no extra catalog call).
        assert_eq!(
            run_shared(&cfg_b, &lock, &spent, &["chunk 2"]).await.0,
            [[3.0; 512]]
        );
        assert_eq!(seen1.catalogs.load(Ordering::SeqCst), 1);
        let dead_b = plant_dead_temp(&scope(&cfg_b, "_api").unwrap().0, "b");

        // Switch back to ns-a: cache stays open (dead_a kept), client reused, ns-a becomes MRU.
        let (vecs, hits, misses) = run_shared(&cfg_a, &lock, &spent, &["chunk 1", "chunk 3"]).await;
        assert_eq!(vecs, vec![vec![2.0; 512], vec![4.0; 512]]);
        assert_eq!(
            (hits, misses, seen1.catalogs.load(Ordering::SeqCst)),
            (1, 1, 1)
        );
        assert!(dead_a.exists(), "ns-a cache was reopened after switch");

        // Exceed scope bound (2) with ns-c: evicts LRU ns-b, preserves MRU ns-a.
        assert_eq!(
            run_shared(&cfg_c, &lock, &spent, &["chunk 4"]).await.0,
            [[5.0; 512]]
        );
        assert_eq!(lock.lock().await.scopes.entries.len(), 2);

        // MRU ns-a stayed open; LRU ns-b was evicted and reopens (reaping dead_b) while reusing client.
        assert_eq!(
            run_shared(&cfg_a, &lock, &spent, &["chunk 1"]).await.0,
            [[2.0; 512]]
        );
        assert!(dead_a.exists(), "MRU ns-a was evicted unexpectedly");
        assert_eq!(
            run_shared(&cfg_b, &lock, &spent, &["chunk 2"]).await.0,
            [[3.0; 512]]
        );
        assert!(!dead_b.exists(), "evicted LRU ns-b was not reopened");
        assert_eq!(seen1.catalogs.load(Ordering::SeqCst), 1);

        // Client LRU bound (2): ep2 enters, ep1 hit makes ep1 MRU, ep3 evicts LRU ep2.
        let (cfg_a_ep2, cfg_a_ep3) = (ns_config("ns-a", &ep2), ns_config("ns-a", &ep3));
        assert_eq!(
            run_shared(&cfg_a_ep2, &lock, &spent, &["chunk 10"]).await.0,
            [[11.0; 512]]
        );
        assert_eq!(
            (
                seen2.catalogs.load(Ordering::SeqCst),
                lock.lock().await.clients.entries.len()
            ),
            (1, 2)
        );
        assert_eq!(
            run_shared(&cfg_a, &lock, &spent, &["chunk 11"]).await.0,
            [[12.0; 512]]
        );
        assert_eq!(
            run_shared(&cfg_a_ep3, &lock, &spent, &["chunk 12"]).await.0,
            [[13.0; 512]]
        );
        assert_eq!(
            (
                seen3.catalogs.load(Ordering::SeqCst),
                lock.lock().await.clients.entries.len()
            ),
            (1, 2)
        );

        // ep1 stayed cached (1 catalog); ep2 was evicted and re-verifies (2 catalogs).
        assert_eq!(
            run_shared(&cfg_a, &lock, &spent, &["chunk 13"]).await.0,
            [[14.0; 512]]
        );
        assert_eq!(seen1.catalogs.load(Ordering::SeqCst), 1);
        assert_eq!(
            run_shared(&cfg_a_ep2, &lock, &spent, &["chunk 14"]).await.0,
            [[15.0; 512]]
        );
        assert_eq!(seen2.catalogs.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn checksum_matches_concat_digest_and_answer_moves_unique_vectors() {
        let cases: [(&str, u32, Vec<u8>); 4] = [
            (&"a".repeat(64), 512, vec![0x5a; 2048]),
            ("", 0, Vec::new()),
            ("klíč-é-中文-😀", u32::MAX, b"\0\xffpayload".to_vec()),
            (&"0".repeat(64), 1, vec![1, 2, 3, 4]),
        ];
        for (key, dims, payload) in cases {
            let expected = digest(&[key.as_bytes(), &dims.to_le_bytes(), &payload].concat());
            let actual = checksum(key, dims, &payload);
            assert_eq!(std::str::from_utf8(&actual).unwrap(), expected);
        }

        // All-unique keys move vectors out without cloning.
        let v1 = vec![1.0_f32, 2.0];
        let v2 = vec![3.0_f32, 4.0];
        let v3 = vec![5.0_f32, 6.0];
        let ptrs = [v1.as_ptr(), v2.as_ptr(), v3.as_ptr()];
        let mut map = HashMap::new();
        map.insert("k1".to_owned(), v1);
        map.insert("k2".to_owned(), v2);
        map.insert("k3".to_owned(), v3);
        let keys = vec!["k1".to_owned(), "k2".to_owned(), "k3".to_owned()];
        let out = answer(&keys, map).unwrap();
        assert_eq!(out, vec![vec![1.0, 2.0], vec![3.0, 4.0], vec![5.0, 6.0]]);
        for (index, vector) in out.iter().enumerate() {
            assert_eq!(
                vector.as_ptr(),
                ptrs[index],
                "unique key {index} was cloned"
            );
        }

        // Duplicate keys clone earlier uses and move the last use (and unique keys).
        let dup = vec![7.0_f32, 8.0];
        let uniq = vec![9.0_f32, 10.0];
        let dup_ptr = dup.as_ptr();
        let uniq_ptr = uniq.as_ptr();
        let mut map = HashMap::new();
        map.insert("k1".to_owned(), dup);
        map.insert("k2".to_owned(), uniq);
        let keys = vec![
            "k1".to_owned(),
            "k2".to_owned(),
            "k1".to_owned(),
            "k1".to_owned(),
        ];
        let out = answer(&keys, map).unwrap();
        assert_eq!(
            out,
            vec![
                vec![7.0, 8.0],
                vec![9.0, 10.0],
                vec![7.0, 8.0],
                vec![7.0, 8.0],
            ]
        );
        assert_eq!(out[1].as_ptr(), uniq_ptr);
        assert_eq!(out[3].as_ptr(), dup_ptr);
        assert_ne!(out[0].as_ptr(), dup_ptr);
        assert_ne!(out[2].as_ptr(), dup_ptr);

        assert_eq!(
            answer(&["missing".to_owned()], HashMap::new()),
            Err(WriterError::EmbeddingBatchInvalid)
        );
        assert_eq!(
            answer(
                &["missing".to_owned(), "missing".to_owned()],
                HashMap::new()
            ),
            Err(WriterError::EmbeddingBatchInvalid)
        );
        assert_eq!(answer(&[], HashMap::new()), Ok(Vec::new()));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn local_cache_async_fs_io_runs_off_tokio_worker() {
        let scratch = Scratch::new();
        let (endpoint, _) = provider(
            |_| 200,
            |_, _| Answer::After(std::time::Duration::ZERO, 200),
        )
        .await;
        let config = scratch_config(
            &scratch,
            &format!(
                "endpoint='{endpoint}'\nmodel='test/embed'\ndimensions=512\nbatch_size=32\n\
                 spend={{limit_microusd=1000,max_call_microusd=1}}"
            ),
        );
        let _worker = TestWorkerGuard::enter();
        let mut own = WriterEmbedding::open(&config, "source").await.unwrap();
        own.start().await.unwrap();
        assert_eq!(
            own.embed(&["chunk 1", "chunk 2"]).await.unwrap(),
            vec![vec![2.0; 512], vec![3.0; 512]]
        );
        assert_eq!(
            own.embed(&["chunk 1", "chunk 2"]).await.unwrap(),
            vec![vec![2.0; 512], vec![3.0; 512]]
        );

        let lock = SharedEmbedding::default();
        let mut shared =
            WriterEmbedding::open_shared(&config, "_api", lock, Arc::default()).unwrap();
        assert_eq!(shared.embed(&["chunk 3"]).await.unwrap(), [[4.0; 512]]);
        assert_eq!(shared.embed(&["chunk 3"]).await.unwrap(), [[4.0; 512]]);
        shared.release();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shared_embedding_survives_mid_io_and_mid_provider_cancellation() {
        let scratch = Scratch::new();
        let (endpoint, seen) = provider(
            |_| 200,
            |arrival, _| {
                if arrival == 1 {
                    Answer::After(std::time::Duration::from_secs(5), 200)
                } else {
                    Answer::After(std::time::Duration::ZERO, 200)
                }
            },
        )
        .await;
        let config = scratch_config(
            &scratch,
            &format!(
                "endpoint='{endpoint}'\nmodel='test/embed'\ndimensions=512\nbatch_size=32\n\
                 spend={{limit_microusd=1000,max_call_microusd=1}}"
            ),
        );
        let lock = SharedEmbedding::default();
        let spent = Arc::default();

        // Warm scope and cache "chunk 1".
        let mut first =
            WriterEmbedding::open_shared(&config, "_api", lock.clone(), Arc::clone(&spent))
                .unwrap();
        assert_eq!(first.embed(&["chunk 1"]).await.unwrap(), [[2.0; 512]]);
        first.release();

        // Cancel a request while its `spawn_blocking` read is blocked on the scope's LocalCache mutex.
        let (root, _) = scope(&config, "_api").unwrap();
        let scope_label = crate::scratch::process_scope().unwrap_or_else(|| "unscoped".into());
        let dead = root.join(format!(".{scope_label}-{}-{}", u32::MAX, "d".repeat(64)));
        fs::write(&dead, b"").unwrap();
        let local = lock
            .lock()
            .await
            .scopes
            .get_cloned(|key| key.as_path() == root)
            .unwrap();
        let (held_tx, held_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let blocker = std::thread::spawn(move || {
            let _guard = local.lock().unwrap();
            held_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        });
        held_rx.recv().unwrap();

        let mut cancelled_io =
            WriterEmbedding::open_shared(&config, "_api", lock.clone(), Arc::clone(&spent))
                .unwrap();
        let io_task = tokio::spawn(async move { cancelled_io.embed(&["chunk 1"]).await });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while !lock
            .lock()
            .await
            .turns
            .get(&root)
            .is_some_and(|gate| gate.strong_count() > 0)
        {
            assert!(
                std::time::Instant::now() < deadline,
                "cancelled_io never acquired its cache scope"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        io_task.abort();
        let _ = io_task.await;
        release_tx.send(()).unwrap();
        blocker.join().unwrap();
        assert_eq!(
            lock.lock().await.scopes.entries.len(),
            1,
            "mid-I/O cancellation lost the scope entry"
        );

        // Cancel a second request mid-provider HTTP call (arrival 1 sleeps 5s).
        let mut cancelled_http =
            WriterEmbedding::open_shared(&config, "_api", lock.clone(), Arc::clone(&spent))
                .unwrap();
        let http_task = tokio::spawn(async move { cancelled_http.embed(&["chunk 2"]).await });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while seen.arrivals.load(Ordering::SeqCst) < 2 {
            assert!(
                std::time::Instant::now() < deadline,
                "cancelled_http never reached provider"
            );
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        http_task.abort();
        let _ = http_task.await;

        // Subsequent request finds SharedEmbedding unlocked and LocalCache intact (not reopened).
        let mut after =
            WriterEmbedding::open_shared(&config, "_api", lock.clone(), Arc::clone(&spent))
                .unwrap();
        assert_eq!(after.embed(&["chunk 1"]).await.unwrap(), [[2.0; 512]]);
        assert_eq!((after.hits, after.misses), (1, 0));
        assert!(dead.exists(), "LocalCache was reopened after cancellation");
        assert_eq!(after.embed(&["chunk 3"]).await.unwrap(), [[4.0; 512]]);
        after.release();
        assert_eq!(lock.lock().await.scopes.entries.len(), 1);
    }

    #[tokio::test]
    #[ignore = "diagnostic: local embedding cache on one runtime thread"]
    async fn local_cache_runtime_io_measurement() {
        let scratch = Scratch::new();
        let mut cache = LocalCache::open(scratch.0.clone()).unwrap();
        for n in 0..1024 {
            cache.write(&format!("{n:064x}"), &[0.25; 512]).unwrap();
        }
        drop(cache);
        let cache = crate::io_probe::measure("embedding-cache-open-1024", async {
            LocalCache::open(scratch.0.clone()).unwrap()
        })
        .await;
        assert_eq!(cache.files.len(), 1024);
        crate::io_probe::measure("embedding-cache-hit-1024x512", async {
            for n in 0..1024 {
                assert!(
                    read_vector(&scratch.0.join(format!("{n:064x}")), 512, DenseElement::F16)
                        .unwrap()
                        .is_some()
                );
            }
        })
        .await;
    }
}
