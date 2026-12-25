//! Opening the object store of a namespace: the local root, the S3 stores
//! this process holds, and the key a namespace is reached by.

#[cfg(feature = "writer-support")]
use super::conditional;
#[cfg(feature = "test-store")]
use super::test_store;
use super::{StorageError, diagnostics, local};
use fyrr_core::config::{Config, Issue, ProcessEnvironment, StorageBackend};
use object_store::{
    ObjectStore,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
    path::Path,
};
use std::collections::BTreeMap;
use std::sync::Arc;

// object_store 0.14 falls back to IMDS after these sources. Respect the AWS
// opt-out only for that fallback; let the builder validate partial credentials.
pub(super) fn uses_instance_credentials(builder: &AmazonS3Builder) -> bool {
    use AmazonS3ConfigKey as Key;
    let has = |key| builder.get_config_value(&key).is_some();
    builder.get_config_value(&Key::SkipSignature).as_deref() != Some("true")
        && !has(Key::AccessKeyId)
        && !has(Key::SecretAccessKey)
        && !(has(Key::WebIdentityTokenFile) && has(Key::RoleArn))
        && !has(Key::ContainerCredentialsRelativeUri)
        && !(has(Key::ContainerCredentialsFullUri) && has(Key::ContainerAuthorizationTokenFile))
}

/// Opens the local root; one that releases before 0.2.0 wrote is `StorageRootOld`.
pub(super) fn open_local(root: &std::path::Path) -> Result<local::LocalStore, StorageError> {
    local::LocalStore::open(root).map_err(|error| {
        if error
            .get_ref()
            .is_some_and(|source| source.is::<local::OldRoot>())
        {
            StorageError::StorageRootOld
        } else {
            StorageError::StorageUnavailable
        }
    })
}

/// A warning when [`open_local`] refuses the local root of `config` as not
/// private or, in a reader-only build, which never creates it, as missing: the
/// code alone, `storage_unavailable`, does not say so.
pub fn local_root_refused(config: &Config) -> Option<Issue> {
    let StorageBackend::Local { root } = config.storage.backend()? else {
        return None;
    };
    let meta = match std::fs::symlink_metadata(root.components().as_path()) {
        Ok(meta) => meta,
        Err(error)
            if cfg!(not(feature = "writer-support"))
                && error.kind() == std::io::ErrorKind::NotFound =>
        {
            return Some(Issue::warning(
                "storage.uri",
                format!(
                    "{root:?} does not exist: check the path and the mount, or create the \
                     namespace first with `fyrr writer namespace create`"
                ),
            ));
        }
        Err(_) => return None,
    };
    (!local::is_private_directory(&meta)).then(|| {
        Issue::warning(
            "storage.uri",
            format!(
                "fyrr refuses {root:?}: it must be a directory, not a symlink, that belongs \
                 to the user who runs fyrr and is closed to others (chmod 700)"
            ),
        )
    })
}

/// Namespace-scoped storage access. Only the writer calls mutating store methods.
pub fn namespace_store(config: &Config) -> Result<(Arc<dyn ObjectStore>, Path), StorageError> {
    let opened = namespace_store_with_listing(config)?;
    Ok((opened.store, opened.root))
}

/// Keep a listing handle to the same local root or S3 client. A dyn ObjectStore
/// can list a directory but cannot pass a partial name to ListObjectsV2.
#[derive(Debug)]
pub struct NamespaceStore {
    pub store: Arc<dyn ObjectStore>,
    pub root: Path,
    pub listing: NamespaceListing,
}

#[derive(Clone, Debug)]
pub struct NamespaceListing(pub(super) ListingBackend);

#[derive(Clone, Debug)]
pub(super) enum ListingBackend {
    Local(local::LocalStore),
    S3(BuiltStore),
}

impl NamespaceListing {
    pub fn is_s3(&self) -> bool {
        matches!(self.0, ListingBackend::S3(_))
    }
    pub(super) fn s3(&self) -> Option<&dyn object_store::list::PaginatedListStore> {
        match &self.0 {
            ListingBackend::S3(built) => Some(&built.0),
            ListingBackend::Local(_) => None,
        }
    }
}

pub fn namespace_store_with_listing(config: &Config) -> Result<NamespaceStore, StorageError> {
    open_namespace(config, false, open_local)
}

/// [`namespace_store_with_listing`] for the reader, which never writes: its S3
/// client has the options of `StorageConfig::reader_options`.
pub fn reader_namespace_store(config: &Config) -> Result<NamespaceStore, StorageError> {
    open_namespace(config, true, open_local)
}

/// Use the writer's credentials and S3 options without creating a local root.
#[cfg(feature = "writer-support")]
pub fn existing_namespace_store(config: &Config) -> Result<NamespaceStore, StorageError> {
    open_namespace(config, false, |root| {
        local::LocalStore::open_with(root, false).map_err(|_| StorageError::StorageUnavailable)
    })
}

fn open_namespace(
    config: &Config,
    reader: bool,
    open_local: impl FnOnce(&std::path::Path) -> Result<local::LocalStore, StorageError>,
) -> Result<NamespaceStore, StorageError> {
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store = open_local(&root)?;
            let root = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            let listing = NamespaceListing(ListingBackend::Local(store.clone()));
            let store: Arc<dyn ObjectStore> = Arc::new(store);
            #[cfg(feature = "test-store")]
            let store = test_store::boundary::wrap(store);
            Ok(NamespaceStore {
                store: diagnostics::wrap(store, true, &root),
                root,
                listing,
            })
        }
        Some(StorageBackend::S3 { .. }) => {
            let (built, root) = s3_store(config, reader)?;
            #[cfg(feature = "writer-support")]
            let store: Arc<dyn ObjectStore> = Arc::new(built.0.clone());
            #[cfg(not(feature = "writer-support"))]
            let store: Arc<dyn ObjectStore> = built.clone();
            Ok(NamespaceStore {
                store: diagnostics::wrap(store, false, &root),
                root,
                listing: NamespaceListing(ListingBackend::S3(built)),
            })
        }
        None => Err(StorageError::StorageConfigurationInvalid),
    }
}

#[cfg(feature = "writer-support")]
pub(super) fn s3_namespace_store(
    config: &Config,
) -> Result<
    (
        object_store::aws::AmazonS3,
        Path,
        object_store::client::HttpClient,
    ),
    StorageError,
> {
    let (built, root) = s3_store(config, false)?;
    let (store, client) = (*built).clone();
    Ok((store, root, client))
}

/// An S3 store with the client of its conditional deletes.
#[cfg(feature = "writer-support")]
type BuiltStore = Arc<(
    object_store::aws::AmazonS3,
    object_store::client::HttpClient,
)>;
#[cfg(not(feature = "writer-support"))]
#[derive(Debug)]
pub(super) struct ReadOnlyStore<T = object_store::aws::AmazonS3>(T);

#[cfg(not(feature = "writer-support"))]
impl<T: std::fmt::Display> std::fmt::Display for ReadOnlyStore<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "read-only {}", self.0)
    }
}

#[cfg(not(feature = "writer-support"))]
fn read_only_unsupported() -> object_store::Error {
    object_store::Error::NotSupported {
        source: "read-only reader build".into(),
    }
}

#[cfg(not(feature = "writer-support"))]
#[async_trait::async_trait]
impl<T: ObjectStore> ObjectStore for ReadOnlyStore<T> {
    async fn put_opts(
        &self,
        _: &Path,
        _: object_store::PutPayload,
        _: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        Err(read_only_unsupported())
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
        Err(read_only_unsupported())
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        self.0.get_opts(location, options).await
    }

    async fn get_ranges(
        &self,
        location: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> object_store::Result<Vec<axum::body::Bytes>> {
        self.0.get_ranges(location, ranges).await
    }

    fn delete_stream(
        &self,
        _: futures::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        use futures::StreamExt;
        futures::stream::once(async { Err(read_only_unsupported()) }).boxed()
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.0.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        _: &Path,
        _: &Path,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        Err(read_only_unsupported())
    }

    async fn rename_opts(
        &self,
        _: &Path,
        _: &Path,
        _: object_store::RenameOptions,
    ) -> object_store::Result<()> {
        Err(read_only_unsupported())
    }
}

#[cfg(not(feature = "writer-support"))]
#[derive(Debug)]
struct ReadOnlyWrapper;

#[cfg(not(feature = "writer-support"))]
impl lance_io::object_store::WrappingObjectStore for ReadOnlyWrapper {
    fn wrap(&self, _: &str, original: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(ReadOnlyStore(original))
    }

    fn wrap_paginated(
        &self,
        _: &str,
        original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        // PaginatedListStore only exposes read-only `list_paginated`.
        Some(original)
    }
}

/// Shared read-only wrapper for native Lance stores so `ObjectStoreParams`
/// preserves pointer-based store-cache identity across calls.
#[cfg(not(feature = "writer-support"))]
pub(super) fn read_only_wrapper() -> Arc<dyn lance_io::object_store::WrappingObjectStore> {
    static WRAPPER: std::sync::OnceLock<Arc<dyn lance_io::object_store::WrappingObjectStore>> =
        std::sync::OnceLock::new();
    WRAPPER.get_or_init(|| Arc::new(ReadOnlyWrapper)).clone()
}

#[cfg(not(feature = "writer-support"))]
type BuiltStore = Arc<ReadOnlyStore>;

/// The proxy variables the HTTP client of an S3 store reads when it is built,
/// unless `AWS_PROXY_URL` is set.
const PROXY_VARIABLES: [&str; 8] = [
    "HTTPS_PROXY",
    "https_proxy",
    "HTTP_PROXY",
    "http_proxy",
    "ALL_PROXY",
    "all_proxy",
    "NO_PROXY",
    "no_proxy",
];

/// The variables of `vars` that an S3 store client reads, sorted: the `AWS_`
/// ones its builder reads and the proxy ones its HTTP client reads.
pub(super) fn client_variables(
    vars: impl Iterator<Item = (std::ffi::OsString, std::ffi::OsString)>,
) -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    let mut env: Vec<_> = vars
        .filter(|(key, _)| {
            key.to_str()
                .is_some_and(|key| key.starts_with("AWS_") || PROXY_VARIABLES.contains(&key))
        })
        .collect();
    env.sort();
    env
}

/// [`client_variables`] of the process.
fn client_environment() -> Vec<(std::ffi::OsString, std::ffi::OsString)> {
    client_variables(std::env::vars_os())
}

/// What the S3 store of `config` is built from, its secrets resolved from `env`
/// and `aws` the variables of [`client_variables`].
pub(super) fn s3_inputs(
    config: &Config,
    env: &dyn fyrr_core::config::Environment,
    aws: Vec<(std::ffi::OsString, std::ffi::OsString)>,
    reader: bool,
) -> Result<StoreInputs, StorageError> {
    let Some(StorageBackend::S3 { bucket, .. }) = config.storage.backend() else {
        return Err(StorageError::StorageConfigurationInvalid);
    };
    let options = if reader {
        config.storage.reader_options(env)
    } else {
        config.storage.object_store_options(env)
    };
    let options = options
        .map_err(|_| StorageError::StorageConfigurationInvalid)?
        .into_map();
    Ok(StoreInputs {
        bucket: bucket.to_owned(),
        options,
        env: aws,
    })
}

/// The builder of the S3 store of `inputs`: what `AmazonS3Builder::from_env`
/// reads, then the bucket and the configured options. The store and the key of
/// what this process keeps of it both come from it.
pub(super) fn s3_builder(inputs: &StoreInputs) -> Result<AmazonS3Builder, StorageError> {
    let mut builder = AmazonS3Builder::new();
    for (key, value) in &inputs.env {
        if let (Some(key), Some(value)) = (key.to_str(), value.to_str())
            && key.starts_with("AWS_")
            && let Ok(key) = key.to_ascii_lowercase().parse()
        {
            builder = builder.with_config(key, value);
        }
    }
    builder = builder.with_bucket_name(&inputs.bucket);
    for (key, value) in &inputs.options {
        builder = builder.with_config(
            key.parse()
                .map_err(|_| StorageError::StorageConfigurationInvalid)?,
            value,
        );
    }
    Ok(builder)
}

pub(super) fn s3_store(config: &Config, reader: bool) -> Result<(BuiltStore, Path), StorageError> {
    #[cfg(feature = "writer-support")]
    let holder = {
        let holds = HOLDING.get().is_some_and(|holding| {
            tokio::runtime::Handle::try_current().is_ok_and(|runtime| runtime.id() == *holding)
        });
        holds.then_some(Holder::Process)
    };
    #[cfg(not(feature = "writer-support"))]
    let holder = None;
    s3_store_of(config, holder, reader)
}

/// The S3 store of `config`, the one `holder` holds when it holds one. The
/// options of a `reader` are inputs of its own, so it shares no held store with
/// a writer.
fn s3_store_of(
    config: &Config,
    holder: Option<Holder>,
    reader: bool,
) -> Result<(BuiltStore, Path), StorageError> {
    let Some(StorageBackend::S3 { prefix, .. }) = config.storage.backend() else {
        return Err(StorageError::StorageConfigurationInvalid);
    };
    let root = Path::from(prefix)
        .join("namespaces")
        .join(config.namespace.name.as_str());
    let inputs = s3_inputs(config, &ProcessEnvironment, client_environment(), reader)?;
    if let Some(holder) = holder
        && let Some(held) = held_store(holder, &inputs)?
    {
        return Ok((held, root));
    }
    let started = store_clock();
    let builder = s3_builder(&inputs)?;
    let instance_disabled = std::env::var("AWS_EC2_METADATA_DISABLED")
        .is_ok_and(|value| value.eq_ignore_ascii_case("true"))
        && uses_instance_credentials(&builder);
    #[cfg(feature = "writer-support")]
    let built = {
        let transport = conditional::Transport::default();
        let store = builder
            .with_http_connector(transport.clone())
            .build()
            .map_err(|_| StorageError::StorageConfigurationInvalid)?;
        if instance_disabled {
            return Err(StorageError::StorageUnavailable);
        }
        let client = transport
            .client()
            .map_err(|_| StorageError::StorageConfigurationInvalid)?;
        Arc::new((store, client))
    };
    #[cfg(not(feature = "writer-support"))]
    let built = {
        let builder = if diagnostics::active() {
            builder.with_http_connector(diagnostics::Connector)
        } else {
            builder
        };
        let store = builder
            .build()
            .map_err(|_| StorageError::StorageConfigurationInvalid)?;
        if instance_disabled {
            return Err(StorageError::StorageUnavailable);
        }
        Arc::new(ReadOnlyStore(store))
    };
    if let Some(holder) = holder {
        return Ok((hold_store(holder, inputs, built, started)?, root));
    }
    Ok((built, root))
}

/// Everything an S3 store is built from: the bucket, the resolved options with
/// their secrets, and the variables of [`client_variables`]. A changed secret
/// is another store.
#[derive(Clone, PartialEq)]
pub(super) struct StoreInputs {
    pub(super) bucket: String,
    pub(super) options: std::collections::BTreeMap<String, String>,
    pub(super) env: Vec<(std::ffi::OsString, std::ffi::OsString)>,
}

impl StoreInputs {
    /// A digest of every input, each with its length, in a fixed order: any
    /// difference is another digest, and no input is kept.
    pub(super) fn digest(&self) -> String {
        use sha2::{Digest, Sha256};
        let Self {
            bucket,
            options,
            env,
        } = self;
        let mut hash = Sha256::new();
        hash_field(&mut hash, bucket.as_bytes());
        hash_field(&mut hash, &(options.len() as u64).to_le_bytes());
        for (key, value) in options {
            hash_field(&mut hash, key.as_bytes());
            hash_field(&mut hash, value.as_bytes());
        }
        hash_field(&mut hash, &(env.len() as u64).to_le_bytes());
        for (key, value) in env {
            hash_field(&mut hash, key.as_encoded_bytes());
            hash_field(&mut hash, value.as_encoded_bytes());
        }
        format!("sha256:{}", hex::encode(hash.finalize()))
    }
}

/// Feeds `bytes` to `hash` after their length, so that no two sequences of
/// fields give the same input.
fn hash_field(hash: &mut sha2::Sha256, bytes: &[u8]) {
    use sha2::Digest;
    hash.update((bytes.len() as u64).to_le_bytes());
    hash.update(bytes);
}

/// Who a held S3 store serves: every call on the runtime of `hold_stores`, or
/// only the reads of [`unopened_store`] on one runtime. Each drives its
/// connections on that one runtime.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Holder {
    #[cfg(feature = "writer-support")]
    Process,
    Unopened(tokio::runtime::Id),
}

/// The S3 stores this process holds, least recently used first, with when each
/// build started and whom it serves; a call that no holder serves builds its
/// own store.
type HeldStore = (StoreInputs, BuiltStore, std::time::Instant, Holder);
pub(super) static STORES: std::sync::Mutex<Vec<HeldStore>> = std::sync::Mutex::new(Vec::new());
const STORES_MAX: usize = 8;
/// How long a held store serves. A client reads the trusted CA certificates
/// when it is built, so a rotated bundle (a remounted secret, an updated
/// `/etc/ssl/certs`) reaches the process within this time, without a restart.
pub(super) const STORE_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(10 * 60);
#[cfg(feature = "writer-support")]
static HOLDING: std::sync::OnceLock<tokio::runtime::Id> = std::sync::OnceLock::new();

/// Keeps each S3 store this process builds on `runtime`, with its connections
/// and the credentials it fetched. A pooled connection is driven by the runtime
/// of the request that opened it, and fails when that runtime ends, so a call
/// on any other runtime builds its own store. Only a process that drives its
/// requests from one runtime gains from it: the writer has one per process. The
/// reader opens a namespace on its main runtime and serves it on the
/// namespace's own (`serve/scheduler.rs`), so it never calls this.
#[cfg(feature = "writer-support")]
pub fn hold_stores(runtime: tokio::runtime::Id) {
    let _ = HOLDING.set(runtime);
}

/// The time held stores are aged by; tests move it on.
pub(super) fn store_clock() -> std::time::Instant {
    let now = std::time::Instant::now();
    #[cfg(test)]
    let now = now
        + std::time::Duration::from_secs(
            STORE_CLOCK_SKEW.load(std::sync::atomic::Ordering::Relaxed),
        );
    now
}
#[cfg(test)]
pub(super) static STORE_CLOCK_SKEW: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Whether a store whose build started at `started` still serves.
fn young(started: std::time::Instant) -> bool {
    store_clock().saturating_duration_since(started) < STORE_MAX_AGE
}

/// The store `holder` holds for `inputs`, unless it is older than
/// [`STORE_MAX_AGE`]: then it is let go and built again.
fn held_store(holder: Holder, inputs: &StoreInputs) -> Result<Option<BuiltStore>, StorageError> {
    let mut held = STORES
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    let Some(at) = held
        .iter()
        .position(|(of, .., by)| of == inputs && *by == holder)
    else {
        return Ok(None);
    };
    let entry = held.remove(at);
    if !young(entry.2) {
        return Ok(None);
    }
    let found = entry.1.clone();
    held.push(entry);
    Ok(Some(found))
}

/// Holds `built` for `holder`, whose build started at `started`, unless another
/// call held a store for `inputs` meanwhile that still serves: that one is
/// returned, and `built` let go. A slower build, maybe of an older trust, never
/// replaces it.
pub(super) fn hold_store(
    holder: Holder,
    inputs: StoreInputs,
    built: BuiltStore,
    started: std::time::Instant,
) -> Result<BuiltStore, StorageError> {
    let mut held = STORES
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    if let Some(at) = held
        .iter()
        .position(|(of, .., by)| *of == inputs && *by == holder)
    {
        if young(held[at].2) {
            return Ok(held[at].1.clone());
        }
        held.remove(at);
    }
    if held.len() >= STORES_MAX {
        held.remove(0);
    }
    held.push((inputs, built.clone(), started, holder));
    Ok(built)
}

/// [`namespace_store`] for the requests of an HTTP reader to a namespace it
/// has not opened: on S3 the store kept for them on the calling runtime, so a
/// request neither builds a client nor connects anew. Only these requests use
/// it, all on the runtime that serves HTTP; an open builds its own store, as
/// it serves the namespace on the namespace's own runtime.
pub fn unopened_store(config: &Config) -> Result<(Arc<dyn ObjectStore>, Path), StorageError> {
    let Some(StorageBackend::S3 { .. }) = config.storage.backend() else {
        return namespace_store(config);
    };
    let holder = tokio::runtime::Handle::try_current()
        .ok()
        .map(|runtime| Holder::Unopened(runtime.id()));
    let (built, root) = s3_store_of(config, holder, true)?;
    #[cfg(feature = "writer-support")]
    let store: Arc<dyn ObjectStore> = Arc::new(built.0.clone());
    #[cfg(not(feature = "writer-support"))]
    let store: Arc<dyn ObjectStore> = built;
    Ok((diagnostics::wrap(store, false, &root), root))
}

/// What the objects of `config`'s namespace are reached by: a digest of every
/// input its store client is built from, and the namespace. What a process
/// keeps of a namespace is keyed by it, never by how a store names itself.
///
/// Computed once per configuration in a process: the namespace and its storage
/// settings name it, and a later call with equal ones returns what the first
/// computed, without reading the environment again (#1072).
pub fn namespace_location(config: &Config) -> Result<String, StorageError> {
    namespace_location_arc(config).map(|location| location.to_string())
}

pub fn namespace_location_arc(config: &Config) -> Result<Arc<str>, StorageError> {
    type Located = BTreeMap<String, (fyrr_core::config::StorageConfig, Arc<str>)>;
    static LOCATED: std::sync::Mutex<Located> = std::sync::Mutex::new(BTreeMap::new());
    let name = &config.namespace.name;
    if let Some((storage, location)) = crate::sync::lock(&LOCATED).get(name)
        && *storage == config.storage
    {
        return Ok(Arc::clone(location));
    }
    #[cfg(test)]
    LOCATIONS_COMPUTED.with(|computed| computed.set(computed.get() + 1));
    let location: Arc<str> = location_in(config, &ProcessEnvironment, client_environment())?.into();
    let mut located = crate::sync::lock(&LOCATED);
    // A process serves a bounded set of namespaces; a test makes many.
    if located.len() >= LOCATED_MAX {
        located.clear();
    }
    located.insert(
        name.clone(),
        (config.storage.clone(), Arc::clone(&location)),
    );
    Ok(location)
}

/// Namespaces whose location a process keeps.
const LOCATED_MAX: usize = 1024;

#[cfg(test)]
thread_local! {
    /// Locations [`namespace_location`] computed on this thread, for tests.
    pub(super) static LOCATIONS_COMPUTED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// [`namespace_location`] with secrets from `env` and `aws` the variables of
/// [`client_variables`]: a digest of every input the store client of `config`
/// is built from, and of the namespace. For S3 that is the URI and
/// [`StoreInputs::digest`] (the bucket, every option fyrr sets from the
/// configuration, client options among them, and every variable the client
/// reads, name and value); for local storage the URI and the bytes of the root
/// directory. Each input is fed in a fixed order with its length, so
/// any difference in any of them is another key, and none is kept.
pub(super) fn location_in(
    config: &Config,
    env: &dyn fyrr_core::config::Environment,
    aws: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> Result<String, StorageError> {
    use sha2::{Digest, Sha256};
    let mut hash = Sha256::new();
    hash_field(&mut hash, config.namespace.name.as_bytes());
    hash_field(&mut hash, config.storage.uri.as_bytes());
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            hash_field(&mut hash, b"local");
            hash_field(&mut hash, root.as_os_str().as_encoded_bytes());
        }
        Some(StorageBackend::S3 { .. }) => {
            hash_field(&mut hash, b"s3");
            hash_field(
                &mut hash,
                s3_inputs(config, env, aws, false)?.digest().as_bytes(),
            );
        }
        None => return Err(StorageError::StorageConfigurationInvalid),
    }
    Ok(format!("sha256:{}", hex::encode(hash.finalize())))
}

#[cfg(all(test, not(feature = "writer-support")))]
mod read_only_tests {
    use super::*;
    use futures::{StreamExt, stream};
    use object_store::{
        CopyOptions, Error, ObjectStoreExt, PutMultipartOptions, PutOptions, PutPayload,
    };

    #[tokio::test]
    async fn s3_stores_refuse_mutations_in_reader_only_build() {
        let toml = r#"
[namespace]
name = "ro-s3"
[storage]
uri = "s3://ro-bucket/prefix"
endpoint = "http://127.0.0.1:9"
allow_http = true
region = "us-east-1"
access_key_id = { env = "PATH" }
secret_access_key = { env = "PATH" }
[embedding]
endpoint = "http://127.0.0.1:9/v1"
[identity]
hashing_key = { env = "PATH" }
"#;
        let loaded = fyrr_core::config::parse(toml).unwrap();
        for (store, root) in [
            namespace_store(&loaded.config).unwrap(),
            unopened_store(&loaded.config).unwrap(),
        ] {
            let target = root.clone().join("head.json");
            let other = root.join("other.json");
            assert!(matches!(
                store
                    .put_opts(
                        &target,
                        PutPayload::from_static(b"{}"),
                        PutOptions::default(),
                    )
                    .await,
                Err(Error::NotSupported { .. })
            ));
            assert!(matches!(
                store
                    .put_multipart_opts(&target, PutMultipartOptions::default())
                    .await,
                Err(Error::NotSupported { .. })
            ));
            let target_for_delete = target.clone();
            let deleted: Vec<object_store::Result<Path>> = store
                .delete_stream(stream::once(async move { Ok(target_for_delete) }).boxed())
                .collect()
                .await;
            assert_eq!(deleted.len(), 1);
            assert!(matches!(deleted[0], Err(Error::NotSupported { .. })));
            assert!(matches!(
                store.delete(&target).await,
                Err(Error::NotSupported { .. })
            ));
            assert!(matches!(
                store
                    .copy_opts(&target, &other, CopyOptions::default())
                    .await,
                Err(Error::NotSupported { .. })
            ));
            assert!(matches!(
                store.rename(&target, &other).await,
                Err(Error::NotSupported { .. })
            ));
        }
    }
}
