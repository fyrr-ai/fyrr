//! The serving head and the immutable artifacts a reader shares between
//! requests: the cached head reads and the artifacts read once per pointer.

use super::StorageError;
use super::control::{parse_stored, read_contract, unopened_head};
use super::stores::namespace_location;
#[cfg(feature = "test-store")]
use super::test_store;
use fyrr_core::Contract;
use fyrr_core::config::Config;
use fyrr_core::identity::IndexedIdentity;
use fyrr_core::limits::digest;
use fyrr_core::publication::{GenerationPointer, ServingHead};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use std::sync::Arc;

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
pub(crate) struct HeadCache<T = ServingHead> {
    pub(super) max_age: std::time::Duration,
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
    /// Shared with every check that is handed it: a check copies no part of it.
    head: Arc<T>,
}
/// A head read and the instant it started.
type HeadRead<T> = (tokio::time::Instant, Result<Arc<T>, StorageError>);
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
            head: Arc::new(head),
        });
        Ok(Some(cache))
    }
    /// Whether the held head names a later publication than `sequence`.
    pub(crate) fn past(&self, sequence: u64) -> bool {
        let state = crate::sync::lock(&self.state);
        let live = state.held.as_ref().and_then(|h| h.head.content.as_ref());
        live.is_some_and(|live| live.sequence > sequence)
    }
    /// [`Self::read_fresh`], which holds the head for the checks of requests
    /// only once `identities` holds the identity it names. A directory's
    /// identity takes a second or more to read and parse: it is read before
    /// the head is held and with no lock on `identities` held, so requests go
    /// on meanwhile with the head and identity they hold instead of waiting
    /// for it. A failed read holds the head all the same; whatever needs that
    /// identity next reads it again and reports the failure.
    pub(crate) async fn read_serving(
        &self,
        config: &Config,
        store: &dyn ObjectStore,
        root: &Path,
        identities: &ArtifactCache<IndexedIdentity>,
    ) -> Result<Arc<ServingHead>, StorageError> {
        self.read_fresh_after(store, root, async |head: &ServingHead| {
            let held = identities.lock().await;
            if held.as_ref().is_some_and(|(at, _)| *at == head.identity) {
                return;
            }
            drop(held);
            if let Ok(identity) =
                artifact(config, store, root, &head.incarnation, &head.identity).await
            {
                *identities.lock().await = Some((head.identity.clone(), identity));
            }
        })
        .await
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
        if self.max_age.is_zero() {
            *read = true;
            return read_contract(store.as_ref(), &root.clone().join(self.file))
                .await
                .map(Arc::new);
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
                        let outcome = cache.fresh(store.as_ref(), &root, async |_| ()).await;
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
    ) -> Result<Arc<T>, StorageError> {
        if self.max_age.is_zero() {
            return read_contract(store, &root.clone().join(self.file))
                .await
                .map(Arc::new);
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
    ) -> Result<Arc<T>, StorageError> {
        self.fresh(store, root, async |_| ()).await.1
    }
    /// `read_fresh`, which holds the head it read only once `ready` has run
    /// on it: until then checks keep the head held before, within its age.
    /// The held head is still the one whose read started last, and its age
    /// counts from that start.
    pub(crate) async fn read_fresh_after(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
        ready: impl AsyncFnOnce(&T),
    ) -> Result<Arc<T>, StorageError> {
        self.fresh(store, root, ready).await.1
    }
    /// `read_fresh_after` with the instant its read started.
    async fn fresh(
        &self,
        store: &dyn ObjectStore,
        root: &Path,
        ready: impl AsyncFnOnce(&T),
    ) -> HeadRead<T> {
        let (started, started_at) = (tokio::time::Instant::now(), fyrr_core::clock::now());
        let outcome = read_contract(store, &root.clone().join(self.file))
            .await
            .map(Arc::new);
        if self.max_age.is_zero() {
            return (started, outcome);
        }
        if let Ok(head) = &outcome {
            ready(head).await;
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
}
/// An artifact read, with the size of its stored bytes.
type HeldArtifact = (ArtifactKey, u64, Arc<dyn std::any::Any + Send + Sync>);
/// Artifacts read, least recently used first.
static ARTIFACTS: std::sync::Mutex<Vec<HeldArtifact>> = std::sync::Mutex::new(Vec::new());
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
pub(super) fn hold_in(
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
