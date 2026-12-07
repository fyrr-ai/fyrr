//! Opening published Lance datasets on S3 or a local directory with options
//! from the configuration.

use crate::embedding::digest;
use fyrr_core::config::StorageOptions;
use fyrr_core::config::{Config, ProcessEnvironment, StorageBackend};
use fyrr_core::publication::GenerationPointer;
use fyrr_core::{Contract, parse_contract};
use lance::dataset::builder::DatasetBuilder;
use object_store::{
    ObjectStore, ObjectStoreExt,
    aws::{AmazonS3Builder, AmazonS3ConfigKey},
    path::Path,
};
use std::sync::Arc;

pub use lance::Dataset;
#[path = "storage/conditional.rs"]
mod conditional;
#[path = "storage/diagnostics.rs"]
mod diagnostics;

/// One digest-verified immutable artifact shared by a serving generation.
pub(crate) type ArtifactCache<T> = Arc<tokio::sync::Mutex<Option<(GenerationPointer, Arc<T>)>>>;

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
/// the same way: its head is as old as the read is. The held head is always
/// the one whose read started last, so a slower, older read never replaces a
/// newer one, and a generation opened from a fresh read never meets an older
/// head here.
///
/// The deployment's published API keys are held the same way, with the same
/// ages and reads: a removed key is refused within two intervals, a held copy
/// older than that is read again, and only a failed read refuses callers.
#[derive(Debug, Clone)]
pub(crate) struct HeadCache<T = fyrr_core::publication::ServingHead> {
    max_age: std::time::Duration,
    /// The object read under the root given to each call.
    file: &'static str,
    state: Arc<std::sync::Mutex<HeadState<T>>>,
}
#[derive(Debug)]
struct HeadState<T> {
    held: Option<HeldHead<T>>,
    /// When the latest finished read started, whether it succeeded or not:
    /// a read that started earlier is never held or handed out after it.
    latest: Option<tokio::time::Instant>,
    /// The shared read in flight and when it was started. Its task removes
    /// it when it ends, so a finished read is never handed to a later check.
    reading: Option<(tokio::time::Instant, SharedHeadRead<T>)>,
}
impl<T> Default for HeadState<T> {
    fn default() -> Self {
        Self {
            held: None,
            latest: None,
            reading: None,
        }
    }
}
#[derive(Debug, Clone)]
struct HeldHead<T> {
    started: tokio::time::Instant,
    started_at: chrono::DateTime<chrono::Utc>,
    head: T,
}
/// A head read and the instant it started.
type HeadRead<T> = (tokio::time::Instant, Result<T, StorageError>);
type SharedHeadRead<T> = futures::future::Shared<futures::future::BoxFuture<'static, HeadRead<T>>>;
impl HeadCache {
    pub(crate) fn new(config: &Config) -> Self {
        Self::for_file(config, "head.json")
    }
    /// The cache of a namespace that is not open, with its head, from one read;
    /// `None` when there is no head or no content.
    pub(crate) async fn first(config: &Config) -> Result<Option<Self>, StorageError> {
        let (started, started_at) = (tokio::time::Instant::now(), fyrr_core::clock::now());
        let Some(head) = unopened_head(config)
            .await?
            .filter(|head| head.content.is_some())
        else {
            return Ok(None);
        };
        let cache = Self::new(config);
        crate::sync::lock(&cache.state).held = Some(HeldHead {
            started,
            started_at,
            head,
        });
        Ok(Some(cache))
    }
    /// Whether the held head names a later publication than `sequence`.
    pub(crate) fn past(&self, sequence: u64) -> bool {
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
impl<T: Contract + Clone + Send + Sync + 'static> HeadCache<T> {
    /// The scheduler checks for a new version at least every 30 s.
    const CHECK_INTERVAL_MAX: std::time::Duration = std::time::Duration::from_secs(30);

    /// A cache of `file`, aged as the head is.
    pub(crate) fn for_file(config: &Config, file: &'static str) -> Self {
        #[cfg(feature = "test-store")]
        if test_store::head_check_every() {
            return Self::with_file(std::time::Duration::ZERO, file);
        }
        let interval = config.reader.version_check_interval.as_duration();
        Self::with_file(2 * interval.min(Self::CHECK_INTERVAL_MAX), file)
    }
    pub(crate) fn with_file(max_age: std::time::Duration, file: &'static str) -> Self {
        Self {
            max_age,
            file,
            state: Arc::default(),
        }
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
    ) -> Result<T, StorageError> {
        self.read_for(store, root, &mut false).await
    }
    /// `read`, which sets `read` when it started a read of storage.
    pub(crate) async fn read_for(
        &self,
        store: &Arc<dyn ObjectStore>,
        root: &Path,
        read: &mut bool,
    ) -> Result<T, StorageError> {
        if self.max_age.is_zero() {
            *read = true;
            return read_contract(store.as_ref(), &root.clone().join(self.file)).await;
        }
        let reading = {
            let mut state = crate::sync::lock(&self.state);
            if let Some(held) = state.held.as_ref()
                && self.young(held)
            {
                return Ok(held.head.clone());
            }
            match &state.reading {
                Some((_, reading)) => reading.clone(),
                None => {
                    *read = true;
                    let started = tokio::time::Instant::now();
                    let (cache, store, root) = (self.clone(), store.clone(), root.clone());
                    // Its own task: no waiting check has to poll it, and a
                    // cancelled check does not cancel the read of the others.
                    let task = tokio::spawn(async move {
                        let outcome = cache.fresh(store.as_ref(), &root).await;
                        let mut state = crate::sync::lock(&cache.state);
                        if state.reading.as_ref().is_some_and(|(at, _)| *at == started) {
                            state.reading = None;
                        }
                        outcome
                    });
                    let reading =
                        futures::FutureExt::shared(futures::FutureExt::boxed(async move {
                            task.await
                                .unwrap_or((started, Err(StorageError::StorageUnavailable)))
                        }));
                    state.reading = Some((started, reading.clone()));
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
            .is_some_and(|(_, current)| current.ptr_eq(&reading))
        {
            state.reading = None;
        }
        // A read that started after this one has finished: its head is the
        // newer one, and if it failed this outcome is not to be trusted.
        match state.held.as_ref() {
            Some(held) if held.started >= read_started && self.young(held) => Ok(held.head.clone()),
            _ if state.latest.is_some_and(|latest| latest > read_started) => {
                Err(StorageError::StorageUnavailable)
            }
            // A read that outlasted the age limit answers with a head older
            // than a check may use, whatever its own age on arrival: its age
            // counts from when it started. The next check reads again.
            Some(held) if held.started == read_started => {
                Err(StorageError::AuthorizationUnavailable)
            }
            _ => outcome,
        }
    }
    /// The held copy while it is younger than two intervals, and never a read
    /// of storage: the version check's loop is what keeps it, so a request with
    /// no young copy is refused, as a failed read would. Test suites that ask
    /// for a read at every check get one.
    pub(crate) async fn held(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
    ) -> Result<T, StorageError> {
        if self.max_age.is_zero() {
            return read_contract(store, &root.clone().join(self.file)).await;
        }
        let state = crate::sync::lock(&self.state);
        state
            .held
            .as_ref()
            .filter(|held| self.young(held))
            .map(|held| held.head.clone())
            .ok_or(StorageError::StorageUnavailable)
    }
    /// Reads the head from storage and holds it for the checks of requests.
    /// A version check, a refresh, SIGHUP and the opening of a generation
    /// read here, so requests never see an older head than they did. A
    /// failed read drops a head whose read started earlier.
    pub(crate) async fn read_fresh(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
    ) -> Result<T, StorageError> {
        self.fresh(store, root).await.1
    }
    /// `read_fresh` with the instant its read started.
    async fn fresh(&self, store: &dyn ObjectStore, root: &Path) -> HeadRead<T> {
        let (started, started_at) = (tokio::time::Instant::now(), fyrr_core::clock::now());
        let outcome: Result<T, _> = read_contract(store, &root.clone().join(self.file)).await;
        if self.max_age.is_zero() {
            return (started, outcome);
        }
        let mut state = crate::sync::lock(&self.state);
        if state.latest.is_none_or(|latest| latest <= started) {
            state.latest = Some(started);
            state.held = outcome.as_ref().ok().map(|head| HeldHead {
                started,
                started_at,
                head: head.clone(),
            });
        }
        (started, outcome)
    }
}

#[cfg(all(feature = "test-store", not(debug_assertions)))]
compile_error!("test-store must not be enabled in shipping builds");
#[cfg(feature = "test-store")]
#[path = "storage/test_store.rs"]
pub mod test_store;

/// The listed bytes of envelope bodies a writer keeps for a commit: `held`, or a test's
/// own bound.
pub fn envelope_bytes_held(held: u64) -> u64 {
    #[cfg(feature = "test-store")]
    if let Some(bytes) = test_store::envelope_bytes() {
        return bytes;
    }
    held
}

/// Rows of one publication group: [`fyrr_core::limits::MAX_GROUP_ROWS`]. A test build
/// takes fewer from its configuration.
pub fn group_max_rows() -> u64 {
    #[cfg(feature = "test-store")]
    if let Some(rows) = test_store::group_rows() {
        return rows;
    }
    fyrr_core::limits::MAX_GROUP_ROWS
}

/// The bytes of the data files of a fragment. A file whose size Lance did not record
/// counts as all the bytes there are.
pub fn data_bytes(fragment: &lance::table::format::Fragment) -> u64 {
    fragment
        .files
        .iter()
        .map(|file| {
            file.file_size_bytes
                .get()
                .map_or(u64::MAX, std::num::NonZero::get)
        })
        .fold(0, u64::saturating_add)
}

/// How long a lease lives: [`fyrr_core::limits::LEASE_TTL`]. A test build takes less
/// from its configuration.
pub fn lease_ttl() -> std::time::Duration {
    #[cfg(feature = "test-store")]
    if let Some(ttl) = test_store::lease_ttl() {
        return ttl;
    }
    fyrr_core::limits::LEASE_TTL
}

pub fn native_store_params(
    mirror: Option<Arc<dyn lance_io::object_store::WrappingObjectStore>>,
) -> lance_io::object_store::ObjectStoreParams {
    let mirror = diagnostics::native_wrapper(mirror);
    #[cfg(feature = "test-store")]
    let mirror = test_store::native_wrapper(mirror);
    lance_io::object_store::ObjectStoreParams {
        object_store_wrapper: mirror,
        ..Default::default()
    }
}

/// Fixed diagnostics shared by reader and writer storage operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StorageError {
    StorageConfigurationInvalid,
    StorageUnavailable,
    PublicationInvalid,
    AuthorizationUnavailable,
    StaleCursor,
    PublicationUnavailable,
    TooManyNamespaces,
    /// The local root was written by v0.1.x or an earlier build: it holds
    /// `.fyrr-storage.lock` or `.fyrr-storage.stage`. [`code_hint`] says what to do.
    StorageRootOld,
    /// A stored contract was written by v0.1.x or an earlier build: an older
    /// major, or a connector namespace without the typed connector columns.
    /// [`code_hint`] says what to do.
    NamespaceLayoutOld,
}
impl StorageError {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::StorageConfigurationInvalid => "storage_configuration_invalid",
            Self::StorageUnavailable => "storage_unavailable",
            Self::PublicationInvalid => "publication_invalid",
            Self::AuthorizationUnavailable => "authorization_unavailable",
            Self::StaleCursor => "stale_cursor",
            Self::PublicationUnavailable => "publication_unavailable",
            Self::TooManyNamespaces => "too_many_namespaces",
            Self::StorageRootOld => "storage_root_old",
            Self::NamespaceLayoutOld => "namespace_layout_old",
        }
    }
}
impl std::fmt::Display for StorageError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}
impl std::error::Error for StorageError {}

// object_store 0.14 falls back to IMDS after these sources. Respect the AWS
// opt-out only for that fallback; let the builder validate partial credentials.
fn uses_instance_credentials(builder: &AmazonS3Builder) -> bool {
    use AmazonS3ConfigKey as Key;
    let has = |key| builder.get_config_value(&key).is_some();
    builder.get_config_value(&Key::SkipSignature).as_deref() != Some("true")
        && !has(Key::AccessKeyId)
        && !has(Key::SecretAccessKey)
        && !(has(Key::WebIdentityTokenFile) && has(Key::RoleArn))
        && !has(Key::ContainerCredentialsRelativeUri)
        && !(has(Key::ContainerCredentialsFullUri) && has(Key::ContainerAuthorizationTokenFile))
}

/// Persist immutable native files before publishing a contract that names them.
/// S3 already completes each upload before returning; local Lance rename does
/// not flush file contents or parent directory entries.
///
/// Lance's `local_fsync` storage option does not replace this:
/// - It flushes only the directories Lance creates. A directory made by a
///   writer killed before its flush is never flushed again; this flushes
///   every directory from each file up to the storage root, every time.
/// - It does not check a file's size against the envelope that names it.
/// - `durability_syncs` observes fyrr's flushes through `FYRR_TEST_SYNC_LOG`,
///   not Lance's.
/// - It flushes every object Lance writes. With it instead of this, the
///   `prepare-once` scenario's three publications took 239, 423 and 144
///   fsyncs instead of 84, 272 and 89; a connector page about as many (#779).
pub async fn persist_native_files(
    config: &Config,
    files: Vec<fyrr_core::envelope::FileRef>,
) -> Result<(), StorageError> {
    let Some(StorageBackend::Local { root }) = config.storage.backend() else {
        return Ok(());
    };
    if files.is_empty() {
        return Ok(());
    }
    let namespace = config.namespace.name.clone();
    tokio::task::spawn_blocking(move || {
        let store = open_local(&root)?;
        let dataset = store
            .root()
            .clone()
            .join("namespaces")
            .join(namespace.as_str())
            .join("dataset.lance");
        store
            .persist_native(&dataset, &files)
            .map_err(|_| StorageError::StorageUnavailable)
    })
    .await
    .map_err(|_| StorageError::StorageUnavailable)?
}

const OLD_LAYOUT_HINT: &str = "the namespace was written by v0.1.x or an earlier build, in a stored format v0.2.0 does not read. Recreate the namespace under a new name with v0.2.0 (writer namespace create), sync its sources again and write again what was written through the API; or, after stopping every writer of this namespace and keeping a recoverable copy, delete its namespaces/<name>/ prefix and recreate it under the same name.";
const OLD_ROOT_HINT: &str = "the local storage root was written by v0.1.x or an earlier build (it holds .fyrr-storage.lock or .fyrr-storage.stage). Recreate its namespaces in a new root with v0.2.0; remove those files only once no older writer runs.";

/// What an operator does about an error code that needs more than its name,
/// for the command line to print under `error: <code>`.
pub fn code_hint(code: &str) -> Option<&'static str> {
    if code == StorageError::StorageRootOld.as_str() {
        Some(OLD_ROOT_HINT)
    } else if code == StorageError::NamespaceLayoutOld.as_str() {
        Some(OLD_LAYOUT_HINT)
    } else {
        None
    }
}

/// Opens the local root; one that releases before 0.2.0 wrote is `StorageRootOld`.
fn open_local(root: &std::path::Path) -> Result<local::LocalStore, StorageError> {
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

/// Makes durable what a writer observed before it publishes a reference to
/// it. Call `persist` after the observation and before the dependent write:
/// a head naming a manifest whose envelopes a worker wrote, a cursor advanced
/// because an envelope exists, an envelope recording the head it was based on.
///
/// A local writer acknowledges an object after flushing its directory, but
/// the name is visible earlier, so a reader can observe an object that a
/// power loss would still remove. S3 shows only durable objects.
#[derive(Debug, Clone)]
pub struct ObservedDurability(Option<(local::LocalStore, Path)>);

impl ObservedDurability {
    pub async fn persist(&self) -> Result<(), StorageError> {
        if let Some((store, namespace)) = &self.0 {
            store
                .persist_control(namespace.clone())
                .await
                .map_err(|_| StorageError::StorageUnavailable)?;
        }
        Ok(())
    }
}

pub fn observed_durability(config: &Config) -> Result<ObservedDurability, StorageError> {
    let Some(StorageBackend::Local { root }) = config.storage.backend() else {
        return Ok(ObservedDurability(None));
    };
    let store = open_local(&root)?;
    let namespace = store
        .root()
        .clone()
        .join("namespaces")
        .join(config.namespace.name.as_str());
    Ok(ObservedDurability(Some((store, namespace))))
}

/// Explicit durability scope for maintenance and purge deletions.
/// Call `finish` before reporting cleanup success. Dropping an unfinished scope
/// may leave retired files after a crash; subsequent cleanup can remove them.
#[derive(Debug)]
pub struct CleanupDurability(Option<local::LocalStore>);

impl CleanupDurability {
    pub async fn finish(&self) -> Result<(), StorageError> {
        if let Some(store) = &self.0 {
            store
                .finish_cleanup()
                .await
                .map_err(|_| StorageError::StorageUnavailable)?;
        }
        Ok(())
    }
}

pub fn cleanup_namespace_store(
    config: &Config,
) -> Result<(Arc<dyn ObjectStore>, Path, CleanupDurability), StorageError> {
    if let Some(StorageBackend::Local { root }) = config.storage.backend() {
        let local = open_local(&root)?.cleanup_batch();
        let root = local
            .root()
            .clone()
            .join("namespaces")
            .join(config.namespace.name.as_str());
        let store: Arc<dyn ObjectStore> = Arc::new(local.clone());
        #[cfg(feature = "test-store")]
        let store = test_store::boundary::wrap(store);
        return Ok((
            diagnostics::wrap(store, true, &root),
            root,
            CleanupDurability(Some(local)),
        ));
    }
    let (store, root) = namespace_store(config)?;
    Ok((store, root, CleanupDurability(None)))
}

/// Namespace-scoped storage access. Only the writer calls mutating store methods.
pub fn namespace_store(config: &Config) -> Result<(Arc<dyn ObjectStore>, Path), StorageError> {
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store = open_local(&root)?;
            let root = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            let store: Arc<dyn ObjectStore> = Arc::new(store);
            #[cfg(feature = "test-store")]
            let store = test_store::boundary::wrap(store);
            Ok((diagnostics::wrap(store, true, &root), root))
        }
        Some(StorageBackend::S3 { .. }) => {
            let (store, root, _) = s3_namespace_store(config)?;
            Ok((diagnostics::wrap(Arc::new(store), false, &root), root))
        }
        None => Err(StorageError::StorageConfigurationInvalid),
    }
}

fn s3_namespace_store(
    config: &Config,
) -> Result<
    (
        object_store::aws::AmazonS3,
        Path,
        object_store::client::HttpClient,
    ),
    StorageError,
> {
    let (built, root) = s3_store(config)?;
    let (store, client) = (*built).clone();
    Ok((store, root, client))
}

/// An S3 store with the client of its conditional deletes.
type BuiltStore = Arc<(
    object_store::aws::AmazonS3,
    object_store::client::HttpClient,
)>;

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
fn client_variables(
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
fn s3_inputs(
    config: &Config,
    env: &dyn fyrr_core::config::Environment,
    aws: Vec<(std::ffi::OsString, std::ffi::OsString)>,
) -> Result<StoreInputs, StorageError> {
    let Some(StorageBackend::S3 { bucket, .. }) = config.storage.backend() else {
        return Err(StorageError::StorageConfigurationInvalid);
    };
    let options = config
        .storage
        .object_store_options(env)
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
fn s3_builder(inputs: &StoreInputs) -> Result<AmazonS3Builder, StorageError> {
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

fn s3_store(config: &Config) -> Result<(BuiltStore, Path), StorageError> {
    let holds = HOLDING.get().is_some_and(|holding| {
        tokio::runtime::Handle::try_current().is_ok_and(|runtime| runtime.id() == *holding)
    });
    s3_store_of(config, holds.then_some(Holder::Process))
}

/// The S3 store of `config`, the one `holder` holds when it holds one.
fn s3_store_of(
    config: &Config,
    holder: Option<Holder>,
) -> Result<(BuiltStore, Path), StorageError> {
    let Some(StorageBackend::S3 { prefix, .. }) = config.storage.backend() else {
        return Err(StorageError::StorageConfigurationInvalid);
    };
    let root = Path::from(prefix)
        .join("namespaces")
        .join(config.namespace.name.as_str());
    let inputs = s3_inputs(config, &ProcessEnvironment, client_environment())?;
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
    let built = Arc::new((store, client));
    if let Some(holder) = holder {
        return Ok((hold_store(holder, inputs, built, started)?, root));
    }
    Ok((built, root))
}

/// Everything an S3 store is built from: the bucket, the resolved options with
/// their secrets, and the variables of [`client_variables`]. A changed secret
/// is another store.
#[derive(Clone, PartialEq)]
struct StoreInputs {
    bucket: String,
    options: std::collections::BTreeMap<String, String>,
    env: Vec<(std::ffi::OsString, std::ffi::OsString)>,
}

impl StoreInputs {
    /// A digest of every input, each with its length, in a fixed order: any
    /// difference is another digest, and no input is kept.
    fn digest(&self) -> String {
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

/// Who a held S3 store serves: every call on the runtime of [`hold_stores`], or
/// only the reads of [`unopened_store`] on one runtime. Each drives its
/// connections on that one runtime.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Holder {
    Process,
    Unopened(tokio::runtime::Id),
}

/// The S3 stores this process holds, least recently used first, with when each
/// build started and whom it serves; a call that no holder serves builds its
/// own store.
type HeldStore = (StoreInputs, BuiltStore, std::time::Instant, Holder);
static STORES: std::sync::Mutex<Vec<HeldStore>> = std::sync::Mutex::new(Vec::new());
const STORES_MAX: usize = 8;
/// How long a held store serves. A client reads the trusted CA certificates
/// when it is built, so a rotated bundle (a remounted secret, an updated
/// `/etc/ssl/certs`) reaches the process within this time, without a restart.
const STORE_MAX_AGE: std::time::Duration = std::time::Duration::from_secs(10 * 60);
static HOLDING: std::sync::OnceLock<tokio::runtime::Id> = std::sync::OnceLock::new();

/// Keeps each S3 store this process builds on `runtime`, with its connections
/// and the credentials it fetched. A pooled connection is driven by the runtime
/// of the request that opened it, and fails when that runtime ends, so a call
/// on any other runtime builds its own store. Only a process that drives its
/// requests from one runtime gains from it: the writer has one per process. The
/// reader opens a namespace on its main runtime and serves it on the
/// namespace's own (`serve/scheduler.rs`), so it never calls this.
pub fn hold_stores(runtime: tokio::runtime::Id) {
    let _ = HOLDING.set(runtime);
}

/// The time held stores are aged by; tests move it on.
fn store_clock() -> std::time::Instant {
    let now = std::time::Instant::now();
    #[cfg(test)]
    let now = now
        + std::time::Duration::from_secs(
            STORE_CLOCK_SKEW.load(std::sync::atomic::Ordering::Relaxed),
        );
    now
}
#[cfg(test)]
static STORE_CLOCK_SKEW: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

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
fn hold_store(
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

/// Whether the namespace's store honors conditional deletion, checked without
/// deleting anything. A local store always does.
pub async fn conditional_delete_supported(config: &Config) -> object_store::Result<()> {
    match config.storage.backend() {
        Some(StorageBackend::Local { .. }) => Ok(()),
        Some(StorageBackend::S3 { .. }) => {
            let (store, root, client) =
                s3_namespace_store(config).map_err(|_| object_store::Error::Generic {
                    store: "fyrr namespace head",
                    source: "conditional head deletion failed".into(),
                })?;
            conditional::probe(&store, &client, &root).await
        }
        None => Err(object_store::Error::Generic {
            store: "fyrr namespace head",
            source: "conditional head deletion failed".into(),
        }),
    }
}

/// Makes the removal of the namespace's object `file` durable where a deletion
/// that stopped part way may have left it in the page cache: on local storage,
/// the object's directory is synced when the object is not in it. An S3 delete
/// is durable once answered.
pub async fn sync_removed(config: &Config, file: &str) -> object_store::Result<()> {
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store =
                local::LocalStore::open(&root).map_err(|_| object_store::Error::Generic {
                    store: "fyrr namespace",
                    source: "the local storage root did not open".into(),
                })?;
            let path = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            store
                .sync_absent(file.split('/').fold(path, Path::join))
                .await
        }
        _ => Ok(()),
    }
}

/// Makes durable the removals under the namespace's root that a deletion which
/// stopped part way may have left in the page cache: on local storage every
/// directory below the root is synced, deepest first, and the empty ones are
/// removed. An S3 delete is durable once answered, and S3 has no directories.
pub async fn settle_directories(config: &Config) -> object_store::Result<()> {
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store =
                local::LocalStore::open(&root).map_err(|_| object_store::Error::Generic {
                    store: "fyrr namespace",
                    source: "the local storage root did not open".into(),
                })?;
            let path = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            store.settle_directories(path).await
        }
        _ => Ok(()),
    }
}

/// Delete only the current object `file` of the namespace (a path below its
/// root: `head.json`, the deletion fence or a cursor) matching the holder's CAS token. S3 deletes the current key
/// without versionId so an older object cannot revive.
pub async fn delete_if_match(
    config: &Config,
    file: &str,
    expected: &object_store::UpdateVersion,
) -> object_store::Result<()> {
    let failure = || object_store::Error::Generic {
        store: "fyrr namespace head",
        source: "conditional head deletion failed".into(),
    };
    let tag = expected.e_tag.as_deref().ok_or_else(failure)?;
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store = local::LocalStore::open(&root).map_err(|_| failure())?;
            let path = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            let path = file.split('/').fold(path, Path::join);
            let deletion = diagnostics::observe(
                "DELETE_CONDITIONAL",
                &path,
                true,
                store.delete_if_match(path.clone(), tag.to_owned()),
            );
            #[cfg(feature = "test-store")]
            {
                test_store::boundary::conditional_delete(&path, tag, deletion).await
            }
            #[cfg(not(feature = "test-store"))]
            {
                deletion.await
            }
        }
        Some(StorageBackend::S3 { .. }) => {
            let (store, root, client) = s3_namespace_store(config).map_err(|_| failure())?;
            conditional::delete_file(&store, &client, &root, file, tag).await
        }
        None => Err(failure()),
    }
}

/// The Lance URI of the namespace's dataset. A local dataset uses Lance's
/// `file-object-store` scheme: unlike `file`, it sends every read and write
/// through `object_store`, so the reader's mirror sees each request as on S3.
pub fn dataset_uri(config: &Config) -> String {
    let uri = fyrr_core::layout::NamespaceLayout::new(&config.storage.uri, &config.namespace.name)
        .dataset_uri();
    match uri.strip_prefix("file://") {
        Some(path) => format!("file-object-store://{path}"),
        None => uri,
    }
}

pub async fn read_contract<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
) -> Result<T, StorageError> {
    let bytes = store
        .get(path)
        .await
        .map_err(|_| StorageError::StorageUnavailable)?
        .bytes()
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    parse_stored(&bytes, StorageError::PublicationInvalid)
}

/// A stored object as one GET returned it: its body, and the e-tag of the
/// response that carried it. That e-tag, not a listing's, says whether storage
/// still holds the bytes the body was read from.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Held<T> {
    pub value: T,
    pub e_tag: Option<String>,
}

impl<T: Contract> Held<T> {
    /// The object at `path`, in one GET, as [`read_contract`] reads it.
    pub async fn read(store: &dyn ObjectStore, path: &Path) -> Result<Self, StorageError> {
        let result = store
            .get(path)
            .await
            .map_err(|_| StorageError::StorageUnavailable)?;
        Self::of(result).await
    }

    async fn of(result: object_store::GetResult) -> Result<Self, StorageError> {
        let e_tag = result.meta.e_tag.clone();
        let bytes = result
            .bytes()
            .await
            .map_err(|_| StorageError::StorageUnavailable)?;
        Ok(Self {
            value: parse_stored(&bytes, StorageError::PublicationInvalid)?,
            e_tag,
        })
    }

    /// The object at `path` now, in one GET, at the moment a plain read would
    /// make it. With an e-tag, the GET asks for the object only if its e-tag is
    /// no longer this one (`If-None-Match`): `304` keeps this body, and an
    /// answer with the object replaces the body and the e-tag. Any other answer
    /// fails as a plain GET does. Without an e-tag, it is a plain GET. A store
    /// that ignores the condition answers with the object, read as a plain GET
    /// reads it. Never a HEAD, nor a time or version.
    pub async fn again(
        &mut self,
        store: &dyn ObjectStore,
        path: &Path,
    ) -> Result<(), StorageError> {
        let Some(e_tag) = &self.e_tag else {
            *self = Self::read(store, path).await?;
            return Ok(());
        };
        let options = object_store::GetOptions {
            if_none_match: Some(e_tag.clone()),
            ..Default::default()
        };
        match store.get_opts(path, options).await {
            Ok(result) => *self = Self::of(result).await?,
            Err(object_store::Error::NotModified { .. }) => {}
            Err(_) => return Err(StorageError::StorageUnavailable),
        }
        Ok(())
    }
}

impl<T> Held<T> {
    /// Whether a listing shows the object this body was read from: the listing
    /// gives the e-tag of the read. One without an e-tag is not known to be.
    pub fn listed_as(&self, object: &object_store::ObjectMeta) -> bool {
        listed_as(self.e_tag.as_deref(), object)
    }
}

/// [`Held::listed_as`] for a read whose body is not kept, by its e-tag.
pub fn listed_as(e_tag: Option<&str>, object: &object_store::ObjectMeta) -> bool {
    e_tag.is_some() && e_tag == object.e_tag.as_deref()
}

/// The object that holds a deployment's API keys, under [`deployment_root`].
pub const API_KEYS_FILE: &str = "api-keys.json";

/// The namespaces of the deployment stored under `root`, in name order, whose
/// names start with every one of `prefixes`: one delimited listing of
/// `namespaces/`, which an object store pages at 1,000 names per request. A name
/// is listed while any object exists under it, so a namespace whose deletion
/// has not finished is listed. More names than
/// [`MAX_NAMESPACES`](fyrr_core::limits::listing::MAX_NAMESPACES) fail.
// shortcut: `ObjectStore` has no start-after or page size for a delimited
// listing and matches a prefix by whole path segment, so the names are all
// read and filtered here. object_store 0.14's `PaginatedListStore` has both,
// but only S3, Azure and GCS implement it, not `LocalFileSystem`, and a store
// held as `dyn ObjectStore` does not reach it. Upgrade when both hold.
pub async fn list_namespaces(
    store: &dyn ObjectStore,
    root: &Path,
    prefixes: &[&str],
) -> Result<Vec<String>, StorageError> {
    let listing = store
        .list_with_delimiter(Some(&root.clone().join("namespaces")))
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    let names: Vec<String> = listing
        .common_prefixes
        .iter()
        .filter_map(Path::filename)
        .filter(|name| prefixes.iter().all(|prefix| name.starts_with(prefix)))
        .map(str::to_owned)
        .collect();
    if names.len() > fyrr_core::limits::listing::MAX_NAMESPACES {
        return Err(StorageError::TooManyNamespaces);
    }
    Ok(names)
}

/// The storage root above `namespaces/`: what the namespaces of a deployment
/// share, so every reader and writer of it finds the same keys.
pub fn deployment_root(namespace_root: &Path) -> Path {
    let parts: Vec<_> = namespace_root.parts().collect();
    Path::from_iter(parts[..parts.len().saturating_sub(2)].iter().cloned())
}

pub async fn optional_head(
    config: &Config,
) -> Result<Option<fyrr_core::publication::ServingHead>, StorageError> {
    let (store, root) = namespace_store(config)?;
    head_in(store.as_ref(), &root).await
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
    let (built, root) = s3_store_of(config, holder)?;
    Ok((
        diagnostics::wrap(Arc::new(built.0.clone()), false, &root),
        root,
    ))
}

/// [`optional_head`] read through [`unopened_store`].
pub async fn unopened_head(
    config: &Config,
) -> Result<Option<fyrr_core::publication::ServingHead>, StorageError> {
    let (store, root) = unopened_store(config)?;
    head_in(store.as_ref(), &root).await
}

/// The head under `root`; `None` when there is none.
async fn head_in(
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<fyrr_core::publication::ServingHead>, StorageError> {
    let bytes = match store.get(&root.clone().join("head.json")).await {
        Ok(result) => result
            .bytes()
            .await
            .map_err(|_| StorageError::StorageUnavailable)?,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(StorageError::StorageUnavailable),
    };
    parse_stored(&bytes, StorageError::PublicationInvalid).map(Some)
}

/// The keyed hashes of one config: the HMAC key schedule is built from the
/// hashing key at the first hash and reused by every later one, each framing
/// its parts on a clone of it. A loop builds one and hashes all its values
/// with it, and it lives no longer: the key is read at the loop's first hash,
/// and a changed key reaches the next loop.
pub struct Hasher<'a> {
    config: &'a Config,
    keyed: std::sync::OnceLock<hmac::Hmac<sha2::Sha256>>,
}

impl std::fmt::Debug for Hasher<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Hasher").finish_non_exhaustive()
    }
}

impl<'a> Hasher<'a> {
    pub fn new(config: &'a Config) -> Self {
        Self {
            config,
            keyed: std::sync::OnceLock::new(),
        }
    }

    /// The HMAC keyed with the hashing key, built at the first call. A key
    /// that cannot be read fails this call, and the next one reads it again.
    fn keyed(&self) -> Result<&hmac::Hmac<sha2::Sha256>, StorageError> {
        use hmac::KeyInit;
        if let Some(keyed) = self.keyed.get() {
            return Ok(keyed);
        }
        let key = self
            .config
            .identity
            .hashing_key
            .as_ref()
            .ok_or(StorageError::AuthorizationUnavailable)?
            .resolve(&ProcessEnvironment)
            .map_err(|_| StorageError::AuthorizationUnavailable)?;
        let keyed = hmac::Hmac::<sha2::Sha256>::new_from_slice(key.expose().as_bytes())
            .map_err(|_| StorageError::AuthorizationUnavailable)?;
        Ok(self.keyed.get_or_init(|| keyed))
    }

    /// The MAC of `value` in `kind` under the hashing key, scoped to `scope`: a
    /// namespace name, or empty for what every namespace of a deployment shares.
    fn mac(
        &self,
        scope: &str,
        kind: &str,
        value: &str,
    ) -> Result<hmac::Hmac<sha2::Sha256>, StorageError> {
        use hmac::Mac;
        let mut mac = self.keyed()?.clone();
        for part in ["fyrr-hmac-2", scope, kind, value] {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        Ok(mac)
    }

    /// [`hash_principal`] with this hasher's key.
    pub fn principal(&self, prefix: &str, value: &str) -> Result<String, StorageError> {
        self.in_domain(&self.config.namespace.name, prefix, prefix, value)
    }

    /// `<prefix>:<hex>` of the HMAC of `value` in its own MAC domain and
    /// `scope`. [`Self::mac`] frames every part with its length, so two
    /// different domains or scopes never yield the same MAC input, whatever the
    /// values: a hash in one cannot equal one in another except by an
    /// HMAC-SHA256 collision.
    fn in_domain(
        &self,
        scope: &str,
        prefix: &str,
        domain: &str,
        value: &str,
    ) -> Result<String, StorageError> {
        use hmac::Mac;
        Ok(format!(
            "{prefix}:{}",
            hex::encode(self.mac(scope, domain, value)?.finalize().into_bytes())
        ))
    }
}

fn namespace_mac(
    config: &Config,
    kind: &str,
    value: &str,
) -> Result<hmac::Hmac<sha2::Sha256>, StorageError> {
    Hasher::new(config).mac(config.namespace.name.as_str(), kind, value)
}

pub fn hash_principal(config: &Config, prefix: &str, value: &str) -> Result<String, StorageError> {
    Hasher::new(config).principal(prefix, value)
}

fn hash_in_domain(
    config: &Config,
    scope: &str,
    prefix: &str,
    domain: &str,
    value: &str,
) -> Result<String, StorageError> {
    Hasher::new(config).in_domain(scope, prefix, domain, value)
}

/// The subject key of an API-key secret, as a `key:` hash. Its MAC domain is
/// not the one of `hash_principal(config, "key", …)` (directory users, the
/// stdio subject, OIDC subjects), so no value of those can produce it.
pub fn api_key_subject(config: &Config, secret: &str) -> Result<String, StorageError> {
    api_key_subject_in(config, &config.namespace.name, secret)
}

/// [`api_key_subject`] in the namespace `namespace`, which need not be the
/// one `config` names.
pub(crate) fn api_key_subject_in(
    config: &Config,
    namespace: &str,
    secret: &str,
) -> Result<String, StorageError> {
    hash_in_domain(config, namespace, "key", "api-key-secret", secret)
}

/// The hash of an API-key secret that names no namespace: the same in every
/// namespace that shares a hashing key, so the one published set of keys
/// (`API_KEYS_FILE`) can name a key for all of them. Only that set holds it;
/// each namespace's identity binds [`api_key_subject`].
pub fn api_key_deployment_hash(config: &Config, secret: &str) -> Result<String, StorageError> {
    hash_in_domain(config, "", "key", "api-key-secret", secret)
}

/// The principal key an API key acts as: the hash of its name in a domain of
/// its own, apart from every user and from the secret domain.
pub fn api_key_principal(config: &Config, name: &str) -> Result<String, StorageError> {
    hash_in_domain(config, &config.namespace.name, "key", "api-key-name", name)
}

pub(crate) fn verify_hash(
    config: &Config,
    kind: &str,
    value: &str,
    signature: &[u8],
) -> Result<(), StorageError> {
    use hmac::Mac;
    namespace_mac(config, kind, value)?
        .verify_slice(signature)
        .map_err(|_| StorageError::StaleCursor)
}

/// SQL string literal escaping shared by writer keys and reader predicates.
pub fn sql(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Opens the dataset at `uri` pinned to exactly `version`.
pub async fn open_version(
    uri: &str,
    options: StorageOptions,
    version: u64,
    shared: Option<(
        Arc<lance::session::Session>,
        Option<Arc<crate::mirror::MirrorStore>>,
    )>,
) -> lance::Result<Dataset> {
    let (session, mirror) = shared.unzip();
    let wrapper = mirror
        .flatten()
        .map(|mirror| mirror as Arc<dyn lance_io::object_store::WrappingObjectStore>);
    let mut builder = DatasetBuilder::from_uri(uri)
        .with_store_params(native_store_params(wrapper))
        .with_storage_options(options.into_map().into_iter().collect())
        .with_version(version);
    if let Some(session) = session {
        builder = builder.with_session(session);
    }
    builder.load().await
}

/// `dataset` read through `mirror`: the same opened version, metadata and
/// session, with the reads of this handle counted in `mirror` alone. Its
/// `refs` still read through the generation's store; the reader reads no
/// tags or branches.
pub(crate) async fn read_through(
    dataset: &Dataset,
    options: StorageOptions,
    mirror: Arc<crate::mirror::MirrorStore>,
) -> lance::Result<Dataset> {
    let params = lance_io::object_store::ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(
            lance_io::object_store::StorageOptionsAccessor::with_static_options(
                options.into_map().into_iter().collect(),
            ),
        )),
        ..native_store_params(Some(
            mirror as Arc<dyn lance_io::object_store::WrappingObjectStore>,
        ))
    };
    let (store, _) = lance_io::object_store::ObjectStore::from_uri_and_params(
        dataset.session().store_registry(),
        dataset.uri(),
        &params,
    )
    .await?;
    Ok(dataset.with_object_store(store, Some(params)))
}

/// What the objects of `config`'s namespace are reached by: a digest of every
/// input its store client is built from, and the namespace. What a process
/// keeps of a namespace is keyed by it, never by how a store names itself.
pub fn namespace_location(config: &Config) -> Result<String, StorageError> {
    location_in(config, &ProcessEnvironment, client_environment())
}

/// [`namespace_location`] with secrets from `env` and `aws` the variables of
/// [`client_variables`]: a digest of every input the store client of `config`
/// is built from, and of the namespace. For S3 that is the URI and
/// [`StoreInputs::digest`] (the bucket, every option fyrr sets from the
/// configuration, client options among them, and every variable the client
/// reads, name and value); for local storage the URI and the bytes of the root
/// directory. Each input is fed in a fixed order with its length, so
/// any difference in any of them is another key, and none is kept.
fn location_in(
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
            hash_field(&mut hash, s3_inputs(config, env, aws)?.digest().as_bytes());
        }
        None => return Err(StorageError::StorageConfigurationInvalid),
    }
    Ok(format!("sha256:{}", hex::encode(hash.finalize())))
}

/// The artifact `pointer` names, read and checked against its digest once: a
/// pointer names one immutable object, so this process keeps the newest
/// `ARTIFACT_GENERATIONS` of each kind of each namespace incarnation it read,
/// and serves those again without a request. An artifact of another
/// location, incarnation, object or digest is read anew. `store` and `root`
/// are those of `config`, as [`namespace_store`] opens them, or a wrapper of
/// them.
pub async fn artifact<T: fyrr_core::Contract + Send + Sync + 'static>(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: &Path,
    incarnation: &str,
    pointer: &GenerationPointer,
) -> Result<Arc<T>, StorageError> {
    let key = ArtifactKey::of::<T>(namespace_location(config)?, root, incarnation, pointer);
    if let Some(held) = held_artifact(&key)?
        && let Ok(held) = held.downcast::<T>()
    {
        return Ok(held);
    }
    read_artifact(store, root, pointer, key).await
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

async fn read_artifact<T: fyrr_core::Contract + Send + Sync + 'static>(
    store: &dyn object_store::ObjectStore,
    root: &Path,
    pointer: &GenerationPointer,
    key: ArtifactKey,
) -> Result<Arc<T>, StorageError> {
    let bytes = store
        .get(&object_store::path::Path::from(format!(
            "{root}/{}",
            pointer.object
        )))
        .await
        .map_err(|_| StorageError::StorageUnavailable)?
        .bytes()
        .await
        .map_err(|_| StorageError::StorageUnavailable)?;
    let expected = pointer.digest.clone();
    // A directory's identity takes a second or more to hash and parse: off the
    // runtime, whose other requests it would hold up meanwhile. It is held
    // there too, as main holds it once read: a caller that gives up meanwhile
    // leaves it held for the next one.
    tokio::task::spawn_blocking(move || {
        if digest(&bytes) != expected {
            return Err(StorageError::AuthorizationUnavailable);
        }
        let parsed: Arc<T> = Arc::new(parse_stored(
            &bytes,
            StorageError::AuthorizationUnavailable,
        )?);
        hold_artifact(key, bytes.len() as u64, parsed.clone())?;
        Ok(parsed)
    })
    .await
    .map_err(|_| StorageError::AuthorizationUnavailable)?
}

#[derive(PartialEq)]
struct ArtifactKey {
    kind: std::any::TypeId,
    /// [`namespace_location`].
    location: String,
    root: String,
    incarnation: String,
    object: String,
    digest: String,
}
impl ArtifactKey {
    fn of<T: 'static>(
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
}
/// An artifact read, with the size of its stored bytes.
type HeldArtifact = (ArtifactKey, u64, Arc<dyn std::any::Any + Send + Sync>);
/// Artifacts read, least recently used first.
static ARTIFACTS: std::sync::Mutex<Vec<HeldArtifact>> = std::sync::Mutex::new(Vec::new());
/// Generations kept of one kind of one namespace: the served one and the one
/// before it.
const ARTIFACT_GENERATIONS: usize = 2;
/// Artifacts kept in all.
const ARTIFACTS_MAX: usize = 256;
/// Stored bytes of the artifacts kept in all, which their parsed form roughly
/// follows. An identity artifact of 100,000 principals is about 16 MiB.
const ARTIFACT_BYTES_MAX: u64 = 64 * 1024 * 1024;
/// A larger artifact is read each time and never kept.
const ARTIFACT_BYTES_KEPT: u64 = ARTIFACT_BYTES_MAX / 2;

fn held_artifact(
    key: &ArtifactKey,
) -> Result<Option<Arc<dyn std::any::Any + Send + Sync>>, StorageError> {
    let mut held = ARTIFACTS
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    let Some(at) = held.iter().position(|(of, ..)| of == key) else {
        return Ok(None);
    };
    let entry = held.remove(at);
    let found = entry.2.clone();
    held.push(entry);
    Ok(Some(found))
}

fn hold_artifact(
    key: ArtifactKey,
    bytes: u64,
    value: Arc<dyn std::any::Any + Send + Sync>,
) -> Result<(), StorageError> {
    #[cfg(feature = "test-store")]
    if test_store::artifact_cache_off() {
        return Ok(());
    }
    let mut held = ARTIFACTS
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    hold_in(&mut held, key, bytes, value);
    Ok(())
}

/// Holds `value` in `held` within `ARTIFACT_GENERATIONS` of its kind and
/// namespace, `ARTIFACTS_MAX` and `ARTIFACT_BYTES_MAX`, least recently used out
/// first; one over `ARTIFACT_BYTES_KEPT` is not held.
fn hold_in(
    held: &mut Vec<HeldArtifact>,
    key: ArtifactKey,
    bytes: u64,
    value: Arc<dyn std::any::Any + Send + Sync>,
) {
    held.retain(|(of, ..)| *of != key);
    if bytes > ARTIFACT_BYTES_KEPT {
        return;
    }
    let same = |of: &ArtifactKey| {
        of.kind == key.kind && of.location == key.location && of.root == key.root
    };
    while held.iter().filter(|(of, ..)| same(of)).count() >= ARTIFACT_GENERATIONS {
        let oldest = held
            .iter()
            .position(|(of, ..)| same(of))
            .unwrap_or_else(|| unreachable!("counted above"));
        held.remove(oldest);
    }
    while !held.is_empty()
        && (held.len() >= ARTIFACTS_MAX
            || held.iter().map(|(_, size, _)| size).sum::<u64>() + bytes > ARTIFACT_BYTES_MAX)
    {
        held.remove(0);
    }
    held.push((key, bytes, value));
}

/// Parses a stored contract. One written by an earlier fyrr is refused with
/// `NamespaceLayoutOld`: a major below the one this build writes (v0.1.x wrote
/// serving heads 3.0 and policies 2.2). Anything else invalid is `other`.
pub fn parse_stored<T: Contract>(bytes: &[u8], other: StorageError) -> Result<T, StorageError> {
    use fyrr_core::ContractError::UnsupportedMajor;
    parse_contract(bytes).map_err(|error| match error {
        UnsupportedMajor { found, .. } if found.major < T::VERSION.major => {
            StorageError::NamespaceLayoutOld
        }
        _ => other,
    })
}

/// `config` with the settings its namespace was created with in place of the
/// defaults the file supplies, or the file itself while the namespace does not
/// exist. `None` when the namespace has a reranker the file cannot reach.
pub async fn with_namespace_settings(config: &Config) -> Result<Option<Config>, StorageError> {
    let Some(head) = optional_head(config).await? else {
        return Ok(Some(config.clone()));
    };
    let (store, root) = namespace_store(config)?;
    let policy: Arc<fyrr_core::publication::PolicyArtifact> = artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    Ok(config.with_settings(&policy.settings))
}

/// A reader configured with a directory provider serves only an identity that
/// holds a published directory read; none is served before the first one.
pub(crate) fn directory_published(
    config: &Config,
    identity: &fyrr_core::identity::IdentityArtifact,
) -> bool {
    config.identity.directory.provider == fyrr_core::config::DirectoryProvider::None
        || identity.directory
}

/// The Lance session of each namespace this process writes, by dataset URI,
/// least recently used first, with the incarnation it belongs to. Lance keys
/// index metadata by dataset URI and version, which a namespace created again
/// at the same URI reuses for other rows, so a session never serves another
/// incarnation.
type HeldSession = (String, String, Arc<lance::session::Session>);
static SESSIONS: std::sync::Mutex<Vec<HeldSession>> = std::sync::Mutex::new(Vec::new());
const SESSIONS_MAX: usize = 4;
const SESSION_INDEX_BYTES: usize = 32 * 1024 * 1024;
const SESSION_METADATA_BYTES: usize = 16 * 1024 * 1024;

/// The session that every open and commit of `incarnation` at `uri` shares.
/// The indexes it caches hold I/O tasks of the runtime that opened them, so a
/// process that drops its runtime opens with [`pinned_with`] instead.
pub fn session(uri: &str, incarnation: &str) -> Result<Arc<lance::session::Session>, StorageError> {
    let mut held = SESSIONS
        .lock()
        .map_err(|_| StorageError::StorageUnavailable)?;
    let at = held.iter().position(|(held, ..)| held == uri);
    let session = match at.map(|at| held.remove(at)) {
        Some((_, of, session)) if of == incarnation => session,
        _ => Arc::new(lance::session::Session::new(
            SESSION_INDEX_BYTES,
            SESSION_METADATA_BYTES,
            Arc::default(),
        )),
    };
    if held.len() >= SESSIONS_MAX {
        held.remove(0);
    }
    held.push((uri.to_owned(), incarnation.to_owned(), session.clone()));
    Ok(session)
}

pub async fn pinned(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
) -> Result<Dataset, StorageError> {
    let session = session(&dataset_uri(config), &head.incarnation)?;
    pinned_with(config, head, Some(session)).await
}

/// [`pinned`] with `session`, or with one of its own.
pub async fn pinned_with(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
    session: Option<Arc<lance::session::Session>>,
) -> Result<Dataset, StorageError> {
    open_version(
        &dataset_uri(config),
        config
            .storage
            .object_store_options(&ProcessEnvironment)
            .map_err(|_| StorageError::StorageConfigurationInvalid)?,
        head.content
            .as_ref()
            .ok_or(StorageError::PublicationUnavailable)?
            .lance_version,
        session.map(|session| (session, None)),
    )
    .await
    .map_err(|_| StorageError::StorageUnavailable)
}

pub fn roots_filter(source: &str, roots: &[String]) -> String {
    format!(
        "source_id={} AND root_id IN ({})",
        sql(source),
        roots.iter().map(|r| sql(r)).collect::<Vec<_>>().join(",")
    )
}
pub async fn read_manifest(
    store: &dyn ObjectStore,
    root: &Path,
    relative: &str,
) -> Result<fyrr_core::publication::ContentManifest, StorageError> {
    read_contract(store, &Path::from(format!("{root}/{relative}"))).await
}
/// An older publication of a walk that read `cut`. A manifest that is gone is
/// `PublicationInvalid`, unless the cut has moved since: a concurrent
/// maintenance deleted it, and the walk ends here (`None`).
pub async fn read_older_manifest(
    store: &dyn ObjectStore,
    root: &Path,
    relative: &str,
    cut: Option<&String>,
) -> Result<Option<fyrr_core::publication::ContentManifest>, StorageError> {
    let bytes = match store.get(&Path::from(format!("{root}/{relative}"))).await {
        Ok(object) => object
            .bytes()
            .await
            .map_err(|_| StorageError::StorageUnavailable)?,
        Err(object_store::Error::NotFound { .. }) => {
            return if history_cut(store, root).await?.as_ref() == cut {
                Err(StorageError::PublicationInvalid)
            } else {
                Ok(None)
            };
        }
        Err(_) => return Err(StorageError::StorageUnavailable),
    };
    parse_stored(&bytes, StorageError::PublicationInvalid).map(Some)
}

/// The oldest publication the namespace keeps, once maintenance cut the
/// history there; a walk of the chain ends at it.
pub async fn history_cut(
    store: &dyn ObjectStore,
    root: &Path,
) -> Result<Option<String>, StorageError> {
    let path = root
        .clone()
        .join(fyrr_core::publication::HISTORY_CUT_OBJECT);
    match store.get(&path).await {
        Ok(object) => {
            let bytes = object
                .bytes()
                .await
                .map_err(|_| StorageError::StorageUnavailable)?;
            parse_stored::<fyrr_core::publication::HistoryCut>(
                &bytes,
                StorageError::PublicationInvalid,
            )
            .map(|cut| Some(cut.publication_id))
        }
        Err(object_store::Error::NotFound { .. }) => Ok(None),
        Err(_) => Err(StorageError::StorageUnavailable),
    }
}
pub fn manifest_chain(
    store: Arc<dyn ObjectStore>,
    root: Path,
    first: Option<String>,
) -> futures::stream::BoxStream<
    'static,
    Result<fyrr_core::publication::ContentManifest, StorageError>,
> {
    use futures::StreamExt;
    // The state: the next path, the sequence of the manifest before it, and
    // the cut, read when the walk starts.
    futures::stream::try_unfold((first, None, None), move |(path, newer_sequence, cut)| {
        let store = store.clone();
        let root = root.clone();
        async move {
            let Some(path) = path else {
                return Ok(None);
            };
            let cut = match cut {
                Some(cut) => cut,
                None => history_cut(store.as_ref(), &root).await?,
            };
            let manifest = if newer_sequence.is_some() {
                let Some(manifest) =
                    read_older_manifest(store.as_ref(), &root, &path, cut.as_ref()).await?
                else {
                    return Ok(None);
                };
                manifest
            } else {
                read_manifest(store.as_ref(), &root, &path).await?
            };
            // Every publication advances sequence. A backward walk must decrease,
            // so corrupt cycles terminate without retaining paths or capping history.
            if newer_sequence.is_some_and(|sequence| manifest.sequence >= sequence) {
                return Err(StorageError::PublicationInvalid);
            }
            let sequence = manifest.sequence;
            let previous = if cut.as_ref() == Some(&manifest.publication_id) {
                None
            } else {
                manifest
                    .previous_publication_id
                    .as_ref()
                    .map(|id| format!("publications/{id}.json"))
            };
            Ok(Some((manifest, (previous, Some(sequence), Some(cut)))))
        }
    })
    .boxed()
}

pub fn data_paths(dataset: &Dataset) -> std::collections::BTreeSet<String> {
    fragment_paths(&dataset.manifest().fragments)
}

/// The data and deletion files of `fragments`, relative to the dataset root.
/// A deletion vector Lance keeps inline in the manifest has no file.
fn fragment_paths(
    fragments: &[lance_table::format::Fragment],
) -> std::collections::BTreeSet<String> {
    let mut paths = std::collections::BTreeSet::new();
    for fragment in fragments {
        for file in &fragment.files {
            paths.insert(format!("data/{}", file.path));
        }
        if let Some(deletion) = fragment.deletion_file.as_ref().filter(|d| !d.is_inline()) {
            paths.insert(lance_table::io::deletion::relative_deletion_file_path(
                fragment.id,
                deletion,
            ));
        }
    }
    paths
}
/// The size of each file of a manifest's inventory, by its path.
pub fn file_sizes(files: &[fyrr_core::envelope::FileRef]) -> std::collections::HashMap<&str, u64> {
    files
        .iter()
        .map(|file| (file.path.as_str(), file.size_bytes))
        .collect()
}

/// The live rows of a fragment and the bytes of its data files, whose sizes
/// `sizes` holds; deletion files and indexes count no bytes.
// shortcut: a fragment whose row count its Lance manifest does not state counts
// no rows; Lance states it for every fragment it writes. Upgrade when a
// dataset written by another tool is served.
pub fn fragment_extent(
    fragment: &lance_table::format::Fragment,
    sizes: &std::collections::HashMap<&str, u64>,
) -> (u64, u64) {
    let rows = fragment.num_rows().unwrap_or(0) as u64;
    let bytes = fragment
        .files
        .iter()
        .map(|file| {
            sizes
                .get(format!("data/{}", file.path).as_str())
                .copied()
                .unwrap_or(0)
        })
        .sum();
    (rows, bytes)
}

pub fn relative_path(path: &Path, root: &Path) -> String {
    path.prefix_match(root).map_or_else(
        || path.to_string(),
        |parts| {
            parts
                .map(|part| part.as_ref().to_owned())
                .collect::<Vec<_>>()
                .join("/")
        },
    )
}

pub fn coverage(
    indexes: &[lance_table::format::IndexMetadata],
    name: &str,
) -> std::collections::BTreeSet<u32> {
    indexes
        .iter()
        .filter(|i| i.name == name)
        .flat_map(|i| i.fragment_bitmap.iter().flat_map(|bitmap| bitmap.iter()))
        .collect()
}

#[path = "storage/local.rs"]
mod local;
pub(crate) use local::e_tag as local_file_e_tag;
pub(crate) use local::new_tag as random_tag;

#[cfg(test)]
#[path = "storage/tests.rs"]
mod tests;
