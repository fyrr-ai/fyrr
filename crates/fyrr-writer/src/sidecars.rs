//! The sidecars of published files (#105, [`fyrr_core::pages`]): every file
//! above [`SIDECAR_MIN_BYTES`] gets one, written in the background after the
//! file. No publication waits for a sidecar: it is checked against the root its
//! manifest records, so it may appear at any time after the head, or never.
//!
//! - **Kept** (`TABLE_SLOTS`): files whose sidecar the recorder kept, within
//!   the budget W ([`written::budget`]). The job writes it without reading the
//!   file.
//! - **Read** (`READ_SLOTS`): every other file. The job takes a slot, then its
//!   room in W (after the jobs that asked before it), reads the file, checks its
//!   length and root against the publication's, and writes the sidecar. Two
//!   lanes: `Fresh` (just published) and `Repair` (found by a scan). One slot
//!   serves fresh jobs first, the other repairs first, so neither waits behind
//!   the other.
//! - Right before a sidecar is written, the job reads the deletion fence and
//!   the head, and is dropped when the head is gone, is another incarnation, or
//!   a delete holds its lease ([`super::commit::deleting`]).
//! - A failing job retries with backoff for `SIDECAR_RETRY`. A kept one then
//!   reads the file instead; a read one ends.
//! - A scan, one listing of `pages/` at most every `REPAIR_SCAN` per process
//!   and namespace, after a content-publishing caller takes the lease, queues
//!   the files of the served publication that have no sidecar.
//! - A one-shot command waits up to `DRAIN` for the jobs before it exits.
//!
//! A sidecar is one PUT, so a stopped job leaves no part of one behind. W
//! bounds it: a file whose sidecar needs more than W (above 16 GiB with the
//! default budget) ends with `sidecar_too_large`.

use crate::telemetry::{SIDECAR_QUEUE_AGE, SIDECARS};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::pages::{SIDECAR_MIN_BYTES, Table, sidecar_key, sidecar_len, sidecar_of};
use fyrr_core::publication::{ContentManifest, ServingHead};
use fyrr_reader::storage::written::{self, Sidecar};
use object_store::{ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, oneshot};
use tokio::time::Instant;

/// object_store's byte buffer, named without a dependency of its own.
type Bytes = <PutPayload as IntoIterator>::Item;

const TABLE_SLOTS: usize = 4;
const READ_SLOTS: usize = 2;
const SIDECAR_RETRY: Duration = Duration::from_secs(600);
pub(crate) const REPAIR_SCAN: Duration = Duration::from_secs(300);
/// How long a one-shot command waits for its sidecars before it exits.
pub(crate) const DRAIN: Duration = Duration::from_secs(30);
/// Written sidecars this process remembers, so that a publication does not
/// queue one again; past it, it forgets them all and queues again at worst.
const WRITTEN_MAX: usize = 1 << 16;

/// `SIDECAR_RETRY`; debug builds take `FYRR_TEST_SIDECAR_RETRY_MS` instead.
fn retry() -> Duration {
    #[cfg(test)]
    if let Some(retry) = *tests::RETRY.lock().unwrap() {
        return retry;
    }
    cfg!(debug_assertions)
        .then(|| std::env::var("FYRR_TEST_SIDECAR_RETRY_MS").ok())
        .flatten()
        .and_then(|ms| ms.parse().ok())
        .map_or(SIDECAR_RETRY, Duration::from_millis)
}

/// The namespace a job writes into, and the incarnation it was made under.
#[derive(Clone, Debug)]
pub(crate) struct Target {
    store: Arc<dyn ObjectStore>,
    root: Path,
    namespace: String,
    incarnation: String,
    /// The storage and namespace, as [`fyrr_reader::storage::namespace_location`]
    /// names them: what this process keeps per namespace is keyed by it.
    space: String,
}

impl Target {
    pub(crate) fn of(config: &Config, incarnation: &str) -> Result<Self> {
        let (store, root) = fyrr_reader::storage::namespace_store(config)?;
        Ok(Self {
            store,
            root,
            namespace: config.namespace.name.clone(),
            incarnation: incarnation.to_owned(),
            space: fyrr_reader::storage::namespace_location(config)?,
        })
    }

    fn file(&self, path: &str) -> Path {
        Path::from(format!("{}/dataset.lance/{path}", self.root))
    }
}

/// How a job gets its sidecar.
pub(crate) enum How {
    /// The recorder kept it.
    Kept(Sidecar),
    /// Read from the file, which a publication just published.
    Fresh,
    /// Read from the file, which a scan found without one.
    Repair,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Written,
    /// The namespace was deleted, is being deleted, or is another one now.
    Dropped,
    /// The file is gone: version cleanup removed it.
    FileGone,
    Mismatch,
    TooLarge,
    RetryExhausted,
    /// The process stopped the job, as a runtime does at its end.
    Stopped,
}

impl Outcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Written => "written",
            Self::Dropped => "namespace_gone",
            Self::FileGone => "file_gone",
            Self::Mismatch => "file_digest_mismatch",
            Self::TooLarge => "sidecar_too_large",
            Self::RetryExhausted => "retry_exhausted",
            Self::Stopped => "stopped",
        }
    }
}

/// What jobs of one namespace did since [`finished`] last took it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Tally {
    pub(crate) running: usize,
    pub(crate) written: usize,
    pub(crate) dropped: usize,
    pub(crate) mismatched: usize,
    pub(crate) too_large: usize,
    pub(crate) failed: usize,
}

impl Tally {
    /// What `writer repair-sidecars` fails with when its jobs ended so: a
    /// file no retry gives a sidecar.
    fn failure(&self) -> Option<WriterError> {
        if self.mismatched > 0 {
            Some(WriterError::FileDigestMismatch)
        } else if self.too_large > 0 {
            Some(WriterError::SidecarTooLarge)
        } else {
            None
        }
    }
}

/// The space, incarnation, file path and digest of a sidecar.
type Key = (String, String, String, String);

#[derive(Default)]
struct State {
    /// Jobs queued or running: neither a publication nor a scan queues them again.
    queued: HashSet<Key>,
    /// Sidecars written: a publication does not queue them again, a scan that
    /// finds one missing does.
    written: HashSet<Key>,
    /// Namespace incarnations a delete unpublished in this process.
    cancelled: HashSet<(String, String)>,
    /// Read jobs waiting for a slot, by lane: fresh, then repair.
    lanes: [VecDeque<oneshot::Sender<ReadSlot>>; 2],
    busy: [bool; READ_SLOTS],
    tallies: HashMap<String, Tally>,
    /// When each namespace was last scanned.
    scanned: HashMap<String, Instant>,
}

static STATE: LazyLock<Mutex<State>> = LazyLock::new(Mutex::default);
static CHANGED: Notify = Notify::const_new();
static TABLE: Semaphore = Semaphore::const_new(TABLE_SLOTS);

fn state() -> std::sync::MutexGuard<'static, State> {
    STATE
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// A slot of the read queue, given back when dropped.
struct ReadSlot(usize);

impl Drop for ReadSlot {
    fn drop(&mut self) {
        let mut state = state();
        state.busy[self.0] = false;
        pump(&mut state);
    }
}

/// Gives each free slot the first job of its lane, or of the other lane.
fn pump(state: &mut State) {
    for slot in 0..READ_SLOTS {
        let order = if slot == 0 { [0, 1] } else { [1, 0] };
        while !state.busy[slot] {
            let Some(waiter) = order.iter().find_map(|lane| state.lanes[*lane].pop_front()) else {
                break;
            };
            state.busy[slot] = true;
            // A waiter that is gone hands the slot back here, not in `drop`,
            // which would take the lock held now.
            if let Err(unused) = waiter.send(ReadSlot(slot)) {
                std::mem::forget(unused);
                state.busy[slot] = false;
            }
        }
    }
}

async fn read_slot(lane: usize) -> Option<ReadSlot> {
    let (send, receive) = oneshot::channel();
    {
        let mut state = state();
        state.lanes[lane].push_back(send);
        pump(&mut state);
    }
    receive.await.ok()
}

struct Job {
    target: Target,
    path: String,
    size: u64,
    digest: String,
    sidecar: Path,
    queued: Instant,
}

impl Job {
    fn key(&self) -> Key {
        (
            self.target.space.clone(),
            self.target.incarnation.clone(),
            self.path.clone(),
            self.digest.clone(),
        )
    }

    fn cancelled(&self) -> bool {
        state()
            .cancelled
            .contains(&(self.target.space.clone(), self.target.incarnation.clone()))
    }
}

/// Queues the sidecar of the published file at `path` (relative to the
/// dataset), unless it has none or is queued already, or `how` is not a repair
/// and this process wrote it.
pub(crate) fn enqueue(target: &Target, path: &str, size: u64, digest: &str, how: How) {
    if size <= SIDECAR_MIN_BYTES {
        return;
    }
    let Some(key) = sidecar_key(path, digest) else {
        return;
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let job = Job {
        target: target.clone(),
        path: path.to_owned(),
        size,
        digest: digest.to_owned(),
        sidecar: Path::from(format!("{}/{key}", target.root)),
        queued: Instant::now(),
    };
    {
        let mut state = state();
        let key = job.key();
        let repair = matches!(how, How::Repair);
        if state.queued.contains(&key) || (!repair && state.written.contains(&key)) {
            return;
        }
        state.written.remove(&key);
        state.queued.insert(key);
        state
            .tallies
            .entry(target.space.clone())
            .or_default()
            .running += 1;
    }
    runtime.spawn(async move {
        let mut running = Running(Some(job));
        let outcome = match running.0.as_ref() {
            Some(job) => run(job, how).await,
            None => return,
        };
        running.end(outcome);
    });
}

/// A job counted as running until it ends, also when the runtime drops it.
struct Running(Option<Job>);

impl Running {
    fn end(&mut self, outcome: Outcome) {
        if let Some(job) = self.0.take() {
            ended(&job, outcome);
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.end(Outcome::Stopped);
    }
}

#[allow(clippy::print_stderr)]
fn ended(job: &Job, outcome: Outcome) {
    {
        let mut state = state();
        let key = job.key();
        state.queued.remove(&key);
        if outcome == Outcome::Written {
            if state.written.len() >= WRITTEN_MAX {
                state.written.clear();
            }
            state.written.insert(key);
        }
        let tally = state.tallies.entry(job.target.space.clone()).or_default();
        tally.running = tally.running.saturating_sub(1);
        match outcome {
            Outcome::Written => tally.written += 1,
            Outcome::Dropped => tally.dropped += 1,
            Outcome::Mismatch => tally.mismatched += 1,
            Outcome::TooLarge => tally.too_large += 1,
            Outcome::FileGone | Outcome::RetryExhausted | Outcome::Stopped => tally.failed += 1,
        }
    }
    fyrr_reader::metrics::add(&SIDECARS, &[("outcome", outcome.as_str())], 1);
    match outcome {
        Outcome::Written => {
            fyrr_reader::metrics::observe(&SIDECAR_QUEUE_AGE, &[], job.queued.elapsed());
        }
        Outcome::Mismatch | Outcome::TooLarge | Outcome::RetryExhausted => {
            // The path is a name Lance generated; no stored bytes are logged.
            eprintln!("sidecar_failed code={} path={}", outcome.as_str(), job.path);
        }
        _ => {}
    }
    CHANGED.notify_waiters();
}

async fn run(job: &Job, how: How) -> Outcome {
    match how {
        How::Kept(sidecar) => match kept(job, sidecar).await {
            Outcome::RetryExhausted => read(job, 0).await,
            outcome => outcome,
        },
        How::Fresh => read(job, 0).await,
        How::Repair => read(job, 1).await,
    }
}

async fn kept(job: &Job, sidecar: Sidecar) -> Outcome {
    let Ok(_slot) = TABLE.acquire().await else {
        return Outcome::Stopped;
    };
    let Sidecar { parts, budget } = sidecar;
    let payload: PutPayload = parts.into_iter().map(Bytes::from).collect();
    let outcome = put(job, payload, Instant::now() + retry()).await;
    drop(budget);
    outcome
}

async fn read(job: &Job, lane: usize) -> Outcome {
    let Some(_slot) = read_slot(lane).await else {
        return Outcome::Stopped;
    };
    let need = sidecar_len(job.size);
    let Some(need) = u32::try_from(need)
        .ok()
        .filter(|need| *need as usize <= written::budget_bytes())
    else {
        return Outcome::TooLarge;
    };
    if job.cancelled() {
        return Outcome::Dropped;
    }
    let Ok(_budget) = written::budget().acquire_many_owned(need).await else {
        return Outcome::Stopped;
    };
    let until = Instant::now() + retry();
    let mut wait = Duration::from_millis(100);
    loop {
        match build(job).await {
            Ok(Ok(parts)) => {
                let payload: PutPayload = parts.into_iter().map(Bytes::from).collect();
                return put(job, payload, until).await;
            }
            Ok(Err(outcome)) => return outcome,
            Err(()) if Instant::now() + wait < until => {
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
            Err(()) => return Outcome::RetryExhausted,
        }
    }
}

/// The sidecar of the file, read whole, when it has the publication's length
/// and root; an error when storage fails.
async fn build(job: &Job) -> std::result::Result<std::result::Result<Vec<Vec<u8>>, Outcome>, ()> {
    if job.cancelled() {
        return Ok(Err(Outcome::Dropped));
    }
    let mut stream = match job.target.store.get(&job.target.file(&job.path)).await {
        Ok(result) => result.into_stream(),
        Err(object_store::Error::NotFound { .. }) => return Ok(Err(Outcome::FileGone)),
        Err(_) => return Err(()),
    };
    let mut table = Table::keeping();
    while let Some(bytes) = stream.try_next().await.map_err(|_| ())? {
        table.update(&bytes);
    }
    let size = table.len();
    match table.finish_sidecar() {
        (digest, Some(parts)) if size == job.size && digest == job.digest => Ok(Ok(parts)),
        _ => Ok(Err(Outcome::Mismatch)),
    }
}

/// Writes the sidecar, unless the namespace is gone or being deleted, retrying
/// until `until`.
async fn put(job: &Job, payload: PutPayload, until: Instant) -> Outcome {
    let mut wait = Duration::from_millis(100);
    loop {
        match put_once(job, payload.clone()).await {
            Ok(outcome) => return outcome,
            Err(()) if Instant::now() + wait < until => {
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
            Err(()) => return Outcome::RetryExhausted,
        }
    }
}

async fn put_once(job: &Job, payload: PutPayload) -> std::result::Result<Outcome, ()> {
    #[cfg(test)]
    tests::before_put(&job.path).await;
    if job.cancelled() {
        return Ok(Outcome::Dropped);
    }
    let target = &job.target;
    match gone(target).await {
        Ok(true) => return Ok(Outcome::Dropped),
        Ok(false) => {}
        Err(_) => return Err(()),
    }
    #[cfg(test)]
    tests::after_check(&job.path).await;
    target
        .store
        .put(&job.sidecar, payload)
        .await
        .map(|_| Outcome::Written)
        .map_err(|_| ())
}

/// Whether the namespace of `target` is gone for its jobs: no head, a head of
/// another incarnation, or a delete that holds the head's lease. A fence that a
/// failed delete left does not count once another lease was taken.
async fn gone(target: &Target) -> Result<bool> {
    let (store, root) = (target.store.as_ref(), &target.root);
    let fence = crate::commit::fence_of(&target.namespace, store, root).await?;
    let Some(head) = fyrr_reader::storage::head_in(store, root).await? else {
        return Ok(true);
    };
    Ok(head.incarnation != target.incarnation
        || fence.is_some_and(|fence| crate::commit::deleting(&fence, &head)))
}

/// A delete unpublished the namespace of `target`: its jobs in this process
/// end without writing.
pub(crate) fn cancel(target: &Target) {
    state()
        .cancelled
        .insert((target.space.clone(), target.incarnation.clone()));
}

/// After a content-publishing caller took the lease of `config`'s namespace,
/// whose head is `head`: scans its served publication in the background, at
/// most every `REPAIR_SCAN` per process and namespace.
pub(crate) fn after_acquire(config: &Config, head: &ServingHead) {
    if head.content.is_none() {
        return;
    }
    let Ok(target) = Target::of(config, &head.incarnation) else {
        return;
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    {
        let mut state = state();
        let now = Instant::now();
        if (state.scanned.get(&target.space)).is_some_and(|at| now < *at + REPAIR_SCAN) {
            return;
        }
        state.scanned.insert(target.space.clone(), now);
    }
    let scan = Scanning::start(&target);
    let (config, head) = (config.clone(), head.clone());
    runtime.spawn(async move {
        let _scan = scan;
        if let Ok(Some(manifest)) = crate::commit::served_files(&config, &head).await {
            let _ = scan_of(&target, &manifest).await;
        }
    });
}

/// A scan counted as running, so that a drain waits for what it queues.
struct Scanning(String);

impl Scanning {
    fn start(target: &Target) -> Self {
        let space = target.space.clone();
        state().tallies.entry(space.clone()).or_default().running += 1;
        Self(space)
    }
}

impl Drop for Scanning {
    fn drop(&mut self) {
        if let Some(tally) = state().tallies.get_mut(&self.0) {
            tally.running = tally.running.saturating_sub(1);
        }
        CHANGED.notify_waiters();
    }
}

/// Lists `pages/` once and queues, in the repair lane, every file of
/// `manifest` above the threshold without a sidecar of its size. Returns how
/// many it found without one.
pub(crate) async fn scan_of(target: &Target, manifest: &ContentManifest) -> Result<usize> {
    let _scan = Scanning::start(target);
    #[cfg(test)]
    tests::before_list(&target.space).await;
    let pages = target.root.clone().join("pages");
    let listed: HashMap<String, u64> = target
        .store
        .list(Some(&pages))
        .map_ok(|object| {
            let key = fyrr_reader::storage::relative_path(&object.location, &target.root);
            (key, object.size)
        })
        .try_collect()
        .await
        .map_err(|_| WriterError::StorageUnavailable)?;
    let mut missing = 0;
    for file in &manifest.files {
        if file.size_bytes <= SIDECAR_MIN_BYTES {
            continue;
        }
        let Some(key) = sidecar_key(&file.path, &file.digest) else {
            continue;
        };
        if listed.get(&key) != Some(&sidecar_len(file.size_bytes)) {
            missing += 1;
            enqueue(
                target,
                &file.path,
                file.size_bytes,
                &file.digest,
                How::Repair,
            );
        }
    }
    Ok(missing)
}

/// After a publication whose files came from an older one, as a restore
/// publishes them: scans `manifest` in the background, whenever the last scan
/// of the namespace was, since no job was queued for those files.
pub(crate) fn scan_published(config: &Config, incarnation: &str, manifest: ContentManifest) {
    let Ok(target) = Target::of(config, incarnation) else {
        return;
    };
    let Ok(runtime) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let scan = Scanning::start(&target);
    runtime.spawn(async move {
        let _scan = scan;
        let _ = scan_of(&target, &manifest).await;
    });
}

/// Writes into the namespace at `to` the sidecar of each file of `manifest`
/// above the threshold, before its head exists: the source's (at `from`),
/// checked whole on the way, or one built from the copied file when the
/// source has none that holds. A copied file without the manifest's length
/// and root is `CopyIncomplete`. A file too large for any sidecar has none.
pub(crate) async fn copy_into(
    from: (&dyn ObjectStore, &Path),
    to: (&dyn ObjectStore, &Path),
    manifest: &ContentManifest,
) -> Result<()> {
    let files = manifest
        .files
        .iter()
        .filter(|file| file.size_bytes > SIDECAR_MIN_BYTES);
    crate::io::bounded(files, |file| async move {
        let Some(key) = sidecar_key(&file.path, &file.digest) else {
            return Err(WriterError::CopyIncomplete);
        };
        let need = sidecar_len(file.size_bytes);
        let Some(need) = u32::try_from(need)
            .ok()
            .filter(|need| *need as usize <= written::budget_bytes())
        else {
            return Ok(());
        };
        let _budget = written::budget()
            .acquire_many_owned(need)
            .await
            .map_err(|_| WriterError::RuntimeUnavailable)?;
        let source = match from.0.get(&Path::from(format!("{}/{key}", from.1))).await {
            Ok(object) => Some(object.bytes().await?),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(_) => return Err(WriterError::StorageUnavailable),
        };
        let payload: PutPayload = match source {
            Some(bytes)
                if fyrr_core::pages::sidecar_holds(&bytes, file.size_bytes, &file.digest) =>
            {
                bytes.into()
            }
            _ => {
                let location = Path::from(format!("{}/dataset.lance/{}", to.1, file.path));
                let mut stream = to.0.get(&location).await?.into_stream();
                let mut table = Table::keeping();
                while let Some(bytes) = stream.try_next().await? {
                    table.update(&bytes);
                }
                let size = table.len();
                match table.finish_sidecar() {
                    (digest, Some(parts)) if size == file.size_bytes && digest == file.digest => {
                        parts.into_iter().map(Bytes::from).collect()
                    }
                    _ => return Err(WriterError::CopyIncomplete),
                }
            }
        };
        to.0.put(&Path::from(format!("{}/{key}", to.1)), payload)
            .await?;
        Ok(())
    })
    .await
    .map(drop)
}

/// `writer repair-sidecars`: queues the sidecar of every file of the served
/// publication that has none, and waits until each is written. It takes the
/// lease to find them and gives it back before it waits. A job dropped
/// meanwhile makes it take the lease and look again: the namespace deleted,
/// or created again, is `namespace_deleting`. It answers once a scan finds
/// none missing, or fails with `file_digest_mismatch` or `sidecar_too_large`.
pub(crate) async fn repair(config: &Config) -> Result<serde_json::Value> {
    let until = Instant::now() + retry();
    let mut incarnation = None;
    let mut written = 0;
    loop {
        let held = loop {
            match crate::lease::Held::acquire_unscanned(config).await {
                Err(WriterError::CommitterBusy) if Instant::now() < until => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(_) if fyrr_reader::storage::optional_head(config).await?.is_none() => {
                    return Err(WriterError::NamespaceDeleting);
                }
                held => break held?,
            }
        };
        let scanned = async {
            let head = held.lease().head().await?;
            if incarnation.get_or_insert_with(|| head.incarnation.clone()) != &head.incarnation {
                return Err(WriterError::NamespaceDeleting);
            }
            let target = Target::of(config, &head.incarnation)?;
            let Some(pointer) = &head.content else {
                return Ok((target, 0));
            };
            let manifest = fyrr_reader::storage::read_manifest(
                target.store.as_ref(),
                &target.root,
                &pointer.manifest,
            )
            .await?;
            let missing = scan_of(&target, &manifest).await?;
            Ok((target, missing))
        }
        .await;
        held.release().await?;
        let (target, missing) = scanned?;
        let tally = finished(&target).await;
        written += tally.written;
        if let Some(error) = tally.failure() {
            return Err(error);
        }
        if missing == 0 {
            return Ok(serde_json::json!({"written": written}));
        }
        if Instant::now() >= until {
            return Err(WriterError::StorageUnavailable);
        }
    }
}

/// Whether `key`, relative to a namespace's root, is a sidecar's: the
/// grammar of [`fyrr_core::pages::sidecar_of`], nothing else.
pub(crate) fn is_sidecar(key: &str) -> bool {
    sidecar_of(key).is_some()
}

/// Until no job or scan of any namespace runs, or `within` passed.
pub(crate) async fn drain(within: Duration) {
    let _ = tokio::time::timeout(
        within,
        until(|state| state.tallies.values().all(|tally| tally.running == 0)),
    )
    .await;
}

/// Until no job or scan of `target`'s namespace runs; what its jobs did since
/// the last call.
pub(crate) async fn finished(target: &Target) -> Tally {
    let space = target.space.clone();
    until(|state| {
        state
            .tallies
            .get(&space)
            .is_none_or(|tally| tally.running == 0)
    })
    .await;
    state().tallies.remove(&space).unwrap_or_default()
}

async fn until(done: impl Fn(&State) -> bool) {
    loop {
        let changed = CHANGED.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if done(&state()) {
            return;
        }
        changed.await;
    }
}

#[cfg(test)]
pub(crate) mod tests;
