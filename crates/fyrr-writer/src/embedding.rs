//! Host-local, source-lease-owned document cache for live provider vectors.
use crate::{Result, WriterError};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::StreamExt;
use ring::rand::{SecureRandom, SystemRandom};

use fyrr_core::config::{Config, DenseElement, EmbeddingConfig};
use fyrr_core::limits::{Json, digest_json};
use fyrr_reader::embedding::{EmbeddingClient, ProviderStats, Role, cache_key, digest, validate};

const MAX_BYTES: u64 = 256 * 1024 * 1024;
const CACHE_MAGIC: &[u8; 8] = b"FYRRWC01";
const HEADER_BYTES: usize = 8 + 4 + 71;
/// Age after which a leftover `.`-prefixed temporary file is considered stale
/// even if its PID is no longer verifiable as dead.
const STALE_TEMP_AGE: std::time::Duration = std::time::Duration::from_secs(3600);
/// The embedding calls of one text that wait at once (see `embed_batches`).
const BATCHES_AT_ONCE: usize = 4;

fn checksum(key: &str, dimensions: u32, bytes: &[u8]) -> String {
    digest(&[key.as_bytes(), &dimensions.to_le_bytes(), bytes].concat())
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
    /// What the calls of the scope reserve, when other requests share its limit.
    spent: Option<Arc<std::sync::atomic::AtomicU64>>,
    /// The cache directory and spend cap of the scope (deferred for `open_shared`).
    scope: ScopeState,
    /// The cache and the client this one uses.
    slot: Slot,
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

/// The opened cache of a scope and the client of the provider, which the
/// requests of a `writer serve` process take turns at ([`WriterEmbedding::open_shared`]).
pub(crate) struct KeptEmbedding {
    root: PathBuf,
    local: LocalCache,
    /// The client, with the configuration it was made for: one that differs
    /// makes a new one.
    client: Option<(EmbeddingConfig, EmbeddingClient)>,
}

impl std::fmt::Debug for KeptEmbedding {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("KeptEmbedding")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl KeptEmbedding {
    fn open(root: &Path) -> Result<Self> {
        Ok(Self {
            root: root.to_owned(),
            local: LocalCache::open(root.to_owned())?,
            client: None,
        })
    }
}

/// The turn on the process's cache and client: one request at a time has it.
pub(crate) type SharedEmbedding = Arc<tokio::sync::Mutex<Option<KeptEmbedding>>>;

enum Slot {
    /// Opened for this pass alone.
    Own(Box<KeptEmbedding>),
    /// The process's, taken at the first text to embed and held until
    /// [`WriterEmbedding::release`].
    Shared {
        cell: SharedEmbedding,
        turn: Option<tokio::sync::OwnedMutexGuard<Option<KeptEmbedding>>>,
    },
}

impl Slot {
    /// The cache and client of `root`: for a shared slot, after its turn,
    /// opened once for the process and again only for another scope.
    async fn kept(&mut self, root: &Path) -> Result<&mut KeptEmbedding> {
        let (cell, turn) = match self {
            Self::Own(kept) => return Ok(kept),
            Self::Shared { cell, turn } => (cell, turn),
        };
        if turn.is_none() {
            *turn = Some(cell.clone().lock_owned().await);
        }
        let kept = turn
            .as_deref_mut()
            .ok_or(WriterError::EmbeddingLocalCacheUnavailable)?;
        if kept.as_ref().is_none_or(|kept| kept.root != root) {
            *kept = Some(KeptEmbedding::open(root)?);
        }
        kept.as_mut()
            .ok_or(WriterError::EmbeddingLocalCacheUnavailable)
    }
}

impl WriterEmbedding {
    pub(crate) async fn open(config: &Config, source: &str) -> Result<Self> {
        let (root, cap) = scope(config, source)?;
        let kept = KeptEmbedding::open(&root)?;
        Ok(Self::with(
            config,
            ScopeState::Resolved { root, cap },
            Slot::Own(Box::new(kept)),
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
        let mut opened = Self::with(config, scope, Slot::Shared { cell, turn: None });
        opened.spent = Some(spent);
        Ok(opened)
    }

    /// Gives up the turn on the process's cache and client, which stay open.
    pub(crate) fn release(&mut self) {
        if let Slot::Shared { turn, .. } = &mut self.slot {
            *turn = None;
        }
    }

    fn with(config: &Config, scope: ScopeState, slot: Slot) -> Self {
        Self {
            config: config.embedding.clone(),
            element: config.namespace.settings.dense_element,
            spent: None,
            scope,
            slot,
            ahead: VecDeque::new(),
            hits: 0,
            misses: 0,
            stats: ProviderStats::default(),
        }
    }
}

fn resolve_scope<'a>(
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
        let (root, cap) = scope_for(
            config,
            storage_uri,
            storage_endpoint.as_deref(),
            namespace,
            source,
        )?;
        *state = ScopeState::Resolved { root, cap };
    }
    match state {
        ScopeState::Resolved { root, cap } => Ok((root.as_path(), *cap)),
        ScopeState::Deferred { .. } => unreachable!(),
    }
}

/// The cap of the process, and the cache directory of the scope of `source`,
/// made and checked.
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
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&base)
        .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
    let base = fs::canonicalize(base).map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
    // Separate namespaces and sources never share mutable cache ownership.
    let scope = digest_json(
        &serde_json::json!([storage_uri, storage_endpoint, namespace, source]),
        Json::Compact,
    );
    let local = base.join(&scope[7..]);
    match fs::DirBuilder::new().mode(0o700).create(&local) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
        Err(_) => return Err(WriterError::EmbeddingLocalCacheUnavailable),
    }
    let metadata =
        fs::symlink_metadata(&local).map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?;
    if !metadata.is_dir()
        || metadata.file_type().is_symlink()
        || metadata.permissions().mode() & 0o077 != 0
    {
        return Err(WriterError::EmbeddingLocalCacheConfigurationInvalid);
    }
    Ok((local, cap))
}

impl WriterEmbedding {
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
        let (root, cap) = resolve_scope(&mut self.scope, &self.config)?;
        let kept = self.slot.kept(root).await?;
        let local = &mut kept.local;
        let mut vectors = BTreeMap::new();
        let mut missing = BTreeMap::new();
        let keys = texts
            .iter()
            .map(|text| cache_key(&self.config, text, Role::Document))
            .collect::<Vec<_>>();
        for (text, key) in texts.iter().zip(&keys) {
            if vectors.contains_key(key) || missing.contains_key(key) {
                continue;
            }
            let vector = read_vector(
                &local.root.join(&key[7..]),
                self.config.dimensions,
                self.element,
            )?;
            if let Some(vector) = vector {
                self.hits += 1;
                vectors.insert(key.clone(), vector);
            } else {
                self.misses += 1;
                missing.insert(key.clone(), *text);
            }
        }
        let missing = missing.into_iter().collect::<Vec<_>>();
        if missing.is_empty() {
            return answer(&keys, &vectors);
        }
        let client = initialize_client(&self.config, cap, &self.spent, &mut kept.client)?;
        let batches = missing
            .chunks(self.config.batch_size as usize)
            .collect::<Vec<_>>();
        // Each call counts into its own slot, which outlives the calls: a
        // failure reports what the calls sent with it reserved.
        let mut stats = vec![ProviderStats::default(); batches.len()];
        let outcome = embed_batches(client, &batches, &mut stats, |batch, embedded| {
            for ((key, _), vector) in batch.iter().zip(embedded) {
                // Before it is kept: a vector the namespace cannot store would
                // fail every retry from the cache, after the provider is fixed.
                validate(&vector, self.config.dimensions, self.element)
                    .map_err(|_| WriterError::EmbeddingBatchInvalid)?;
                local.write(&key[7..], &vector)?;
                vectors.insert(key.clone(), vector);
            }
            Ok(())
        })
        .await;
        for call in &stats {
            self.stats.calls += call.calls;
            self.stats.embedding_calls += call.embedding_calls;
            self.stats.reserved_microusd += call.reserved_microusd;
        }
        outcome?;
        answer(&keys, &vectors)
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
    /// Without one, every document brings its vector and there is nothing to verify.
    pub(crate) async fn start(&mut self) -> Result<()> {
        if self.config.endpoint.is_empty() {
            return Ok(());
        }
        let (root, cap) = resolve_scope(&mut self.scope, &self.config)?;
        let kept = self.slot.kept(root).await?;
        initialize_client(&self.config, cap, &self.spent, &mut kept.client)?
            .verify_model(&mut self.stats)
            .await
            .map_err(WriterError::from)
    }
}

/// Embeds `batches`, at most `BATCHES_AT_ONCE` calls at a time, and gives
/// each answer to `keep` as it arrives; call `n` counts into `stats[n]`. Once
/// the provider has asked for an attempt again (429, 5xx or a transport
/// error) the next batches go out one at a time; once a batch has failed, or
/// `keep` refused it, none goes out, and the calls already sent finish and are
/// kept before the first failure is returned. Each call retries on its own, so
/// at most `BATCHES_AT_ONCE` × 4 attempts of a text are reserved at once. A
/// client that has checked no model checks it first, once, counted into
/// `stats[0]`, and its failure sends no batch.
async fn embed_batches<'a, 'b>(
    client: &EmbeddingClient,
    batches: &[&'a [(String, &'b str)]],
    stats: &mut [ProviderStats],
    mut keep: impl FnMut(&'a [(String, &'b str)], Vec<Vec<f32>>) -> Result<()>,
) -> Result<()> {
    let retried = client.retried();
    // A client that has checked no model (the write API's, which no `start()`
    // checked) checks it here, once: inside the calls, each would check it
    // with retries of its own.
    if let Some(stats) = stats.first_mut() {
        client
            .verify_model(stats)
            .await
            .map_err(WriterError::from)?;
    }
    let mut waiting = batches.iter().zip(stats.iter_mut());
    let mut sent = futures::stream::FuturesUnordered::new();
    let mut failed = None;
    loop {
        let at_once = if client.retried() == retried {
            BATCHES_AT_ONCE
        } else {
            1
        };
        while failed.is_none()
            && sent.len() < at_once
            && let Some((batch, stats)) = waiting.next()
        {
            sent.push(embed_batch(client, batch, stats));
        }
        let Some((batch, embedded)) = sent.next().await else {
            break;
        };
        if let Err(error) = embedded
            .map_err(WriterError::from)
            .and_then(|embedded| keep(batch, embedded))
        {
            failed.get_or_insert(error);
        }
    }
    failed.map_or(Ok(()), Err)
}

/// One call for the texts of `batch`, counted into `stats`.
async fn embed_batch<'a, 'b>(
    client: &EmbeddingClient,
    batch: &'a [(String, &'b str)],
    stats: &mut ProviderStats,
) -> (
    &'a [(String, &'b str)],
    std::result::Result<Vec<Vec<f32>>, fyrr_reader::embedding::EmbeddingError>,
) {
    let input = batch.iter().map(|(_, text)| *text).collect::<Vec<_>>();
    (batch, client.embed(&input, Role::Document, stats).await)
}

/// The vectors of `keys`, in their order.
fn answer(keys: &[String], vectors: &BTreeMap<String, Vec<f32>>) -> Result<Vec<Vec<f32>>> {
    keys.iter()
        .map(|key| {
            vectors
                .get(key)
                .cloned()
                .ok_or(WriterError::EmbeddingBatchInvalid)
        })
        .collect()
}

/// The client of `slot`, made again when it was made for another configuration.
fn initialize_client<'a>(
    config: &EmbeddingConfig,
    cap: Option<u64>,
    spent: &Option<Arc<std::sync::atomic::AtomicU64>>,
    slot: &'a mut Option<(EmbeddingConfig, EmbeddingClient)>,
) -> Result<&'a EmbeddingClient> {
    if !slot.as_ref().is_some_and(|(made, _)| made == config) {
        *slot = Some((config.clone(), new_client(config, cap, spent)?));
    }
    slot.as_ref()
        .map(|(_, client)| client)
        .ok_or(WriterError::EmbeddingConfigurationInvalid)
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
    let mut file = match OpenOptions::new()
        .read(true)
        .custom_flags(rustix::fs::OFlags::NOFOLLOW.bits() as i32)
        .open(path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(WriterError::EmbeddingLocalCacheUnavailable),
    };
    let expected = HEADER_BYTES as u64 + u64::from(dimensions) * 4;
    if file
        .metadata()
        .map_err(|_| WriterError::EmbeddingLocalCacheUnavailable)?
        .len()
        != expected
    {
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
        || bytes[12..HEADER_BYTES] != *checksum(key, dimensions, payload).as_bytes()
    {
        return Ok(None);
    }
    let vector = payload
        .chunks_exact(4)
        .map(|bytes| f32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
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
        return matches!(
            fs::symlink_metadata(format!("/proc/{pid}")),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound
        );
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
        let bytes = vector
            .iter()
            .flat_map(|value| value.to_le_bytes())
            .collect::<Vec<_>>();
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
                .and_then(|()| file.write_all(hash.as_bytes()))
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
    use std::os::unix::fs::{PermissionsExt, symlink};
    use std::sync::atomic::{AtomicUsize, Ordering};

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
    async fn embedding_against(scratch: &Scratch, endpoint: &str) -> WriterEmbedding {
        let config = scratch_config(
            scratch,
            &format!(
                "endpoint='{endpoint}'\nmodel='test/embed'\ndimensions=512\nbatch_size=32\n\
                 spend={{limit_microusd=1000,max_call_microusd=1}}"
            ),
        );
        WriterEmbedding::open(&config, "source").await.unwrap()
    }

    fn chunks(numbers: std::ops::Range<usize>) -> Vec<String> {
        numbers.map(|n| format!("chunk {n}")).collect()
    }

    /// The batches of a text's chunks are embedded four at a time, each call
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
        let mut embedding = embedding_against(&scratch, &endpoint).await;
        let texts = chunks(0..1280);
        let texts: Vec<&str> = texts.iter().map(String::as_str).collect();
        let started = std::time::Instant::now();
        let vectors = embedding.embed(&texts).await.unwrap();
        let elapsed = started.elapsed();
        for (n, vector) in vectors.iter().enumerate() {
            assert_eq!(vector, &vec![n as f32 + 1.0; 512], "text {n}");
        }
        assert_eq!(seen.most.load(Ordering::SeqCst), 4, "calls at once");
        let stats = &embedding.stats;
        assert_eq!(
            (stats.calls, stats.embedding_calls, stats.reserved_microusd),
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
            requests, 5,
            "the model check and the four batches sent at once"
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

    /// A cache directory that others may read is refused: the vectors of the
    /// documents stay the writer's.
    #[tokio::test]
    async fn a_cache_directory_others_may_read_is_refused() {
        let scratch = Scratch::new();
        let config = scratch_config(&scratch, "endpoint=''");
        let (scope_dir, _) = scope(&config, "source").unwrap();
        fs::set_permissions(&scope_dir, fs::Permissions::from_mode(0o755)).unwrap();
        let mut opened =
            WriterEmbedding::open_shared(&config, "source", Arc::default(), Arc::default())
                .unwrap();
        assert_eq!(
            opened.embed(&["text"]).await.unwrap_err(),
            WriterError::EmbeddingLocalCacheConfigurationInvalid
        );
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
