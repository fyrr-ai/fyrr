//! The sidecars of published files (#105, [`fyrr_core::pages`]): every file
//! above [`SIDECAR_MIN_BYTES`] gets one, written in the background once the
//! head that publishes the file is written ([`Pending`]). No publication waits
//! for a sidecar: it is checked against the root its manifest records, so it
//! may appear at any time after the head, or never.
//!
//! - **Kept** (`TABLE_SLOTS`): files whose sidecar the recorder kept, within
//!   the budget W ([`written::budget`]). The job writes it without reading the
//!   file.
//! - **Read** (`READ_SLOTS`): every other file. The job takes a slot, then its
//!   room in W (after the jobs that asked before it), streams the file through
//!   its tree into the sidecar ([`Sink`]), and completes the sidecar only once
//!   the file's length and root are the publication's. Two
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
//! A sidecar that fits one part (`PART_BYTES`, files up to about 1.25 GiB) is
//! one PUT. A larger one is a multipart upload of level 0 as it is built, its
//! upper levels and trailer last: it takes one part, the levels above 0 and
//! the trailer of W ([`need`]), about 5.3 MiB for a 20 GiB file, and only a
//! file above about 3.7 TiB ends with `sidecar_too_large`. Checking a sidecar,
//! a copy's source or one `repair-sidecars` reads, takes the same room. A stopped job
//! leaves such an upload incomplete, which storage removes by its lifecycle
//! rule (docs/deployment.md). Local storage has no multipart upload: there a
//! sidecar is one PUT, and one above W is not written.

use crate::telemetry::{SIDECAR_QUEUE_AGE, SIDECARS};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::envelope::FileRef;
use fyrr_core::knobs::Knob;
use fyrr_core::pages::{
    ENTRY_BYTES, PAGE_BYTES, SIDECAR_MIN_BYTES, Table, levels, sidecar_key, sidecar_len,
    sidecar_of, trailer,
};
use fyrr_core::publication::{ContentManifest, ServingHead};
use fyrr_reader::storage::written::{self, Sidecar};
use object_store::{MultipartUpload, ObjectStore, ObjectStoreExt, PutPayload, path::Path};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::Duration;
use tokio::sync::{Notify, Semaphore, oneshot};
use tokio::time::Instant;

/// object_store's byte buffer, named without a dependency of its own.
type Bytes = <PutPayload as IntoIterator>::Item;

const TABLE_SLOTS: usize = 4;
/// Bytes of each part of a sidecar written in parts, the last aside: the
/// least S3 takes.
const PART_BYTES: usize = 5 << 20;
/// File bytes a read-back hashes before it takes level 0 again: level 0 grows
/// by at most 16 entries in between.
const FEED_BYTES: usize = 64 << 10;
const READ_SLOTS: usize = 2;
const SIDECAR_RETRY: Duration = Duration::from_secs(600);
pub(crate) const REPAIR_SCAN: Duration = Duration::from_secs(300);
/// How long a one-shot command waits for its sidecars before it exits.
pub(crate) const DRAIN: Duration = Duration::from_secs(30);
/// Written sidecars this process remembers, so that a publication does not
/// queue one again; past it, it forgets them all and queues again at worst.
const WRITTEN_MAX: usize = 1 << 16;
/// Bound on per-namespace maps (`cancelled`, `scanned`, `tallies`) so dynamic
/// namespaces cannot grow process memory unboundedly.
const STATE_MAP_MAX: usize = 4096;

/// `STATE_MAP_MAX`, or what a test sets.
fn state_map_max() -> usize {
    #[cfg(test)]
    if let Some(max) = *tests::STATE_MAX.lock().unwrap() {
        return max;
    }
    STATE_MAP_MAX
}

/// `SIDECAR_RETRY`; debug builds take [`Knob::SidecarRetryMs`] instead.
fn retry() -> Duration {
    #[cfg(test)]
    if let Some(retry) = *tests::RETRY.lock().unwrap() {
        return retry;
    }
    Knob::SidecarRetryMs
        .value()
        .map_or(SIDECAR_RETRY, Duration::from_millis)
}

/// `PART_BYTES`, or what a test sets.
fn part_bytes() -> usize {
    #[cfg(test)]
    if let Some(part) = *tests::PART.lock().unwrap() {
        return part;
    }
    PART_BYTES
}

/// The bytes of W that writing or checking the sidecar of a file of `size`
/// bytes holds at most, an upper bound of every buffer alive at once:
/// - the [`Sink`]'s buffer: the whole sidecar when it is one PUT (`whole`, or
///   it fits one part), otherwise one part;
/// - every level above 0 at its full length ([`Table::keeping_sized`]) and the
///   trailer;
/// - level 0 between feeds, reusing its allocated buffer via [`Table::clear_level0`]
///   (bounded by one feed).
///
/// Checking a sidecar compares what it reads against those computed levels
/// and holds nothing more ([`from_sidecar`]), so checking a sidecar and
/// writing it take the same room: one W cannot check, it cannot write either.
/// The bytes storage hands over as it streams are outside W, as in every read.
fn need(size: u64, whole: bool) -> u64 {
    let total = sidecar_len(size);
    let level0 = levels(size)
        .first()
        .map_or(0, |entries| entries * ENTRY_BYTES as u64);
    let upper = total - level0;
    let buffered = match whole || total <= part_bytes() as u64 {
        true => total,
        false => part_bytes() as u64,
    };
    let feed = (FEED_BYTES / PAGE_BYTES * ENTRY_BYTES) as u64;
    buffered + upper + 2 * feed
}

/// `need` in permits of W, when W can ever give them.
fn permits(need: u64) -> Option<u32> {
    u32::try_from(need)
        .ok()
        .filter(|need| *need as usize <= written::budget_bytes())
}

/// How long the recorder holds the sidecar of an object no publication took:
/// past it, a job waiting for W takes that room ([`room`]).
const KEPT_FOR: Duration = SIDECAR_RETRY;

/// `need` permits of W, after those who asked before. While it waits, it
/// gives back each minute what the recorder kept for objects that no
/// publication took within `KEPT_FOR` ([`written::release`]), so that a commit
/// that failed before its publication holds no room for good. None once the
/// process closes W.
async fn room(need: u32) -> Option<tokio::sync::OwnedSemaphorePermit> {
    let (kept_for, every) = kept_for();
    let acquire = written::budget().acquire_many_owned(need);
    tokio::pin!(acquire);
    loop {
        tokio::select! {
            permit = &mut acquire => return permit.ok(),
            () = tokio::time::sleep(every) => written::release(kept_for),
        }
    }
}

/// `KEPT_FOR`, and how often a job waiting for W gives back what the recorder
/// kept that long; what a test sets instead.
fn kept_for() -> (Duration, Duration) {
    #[cfg(test)]
    if let Some(kept) = *tests::KEPT.lock().unwrap() {
        return kept;
    }
    (KEPT_FOR, Duration::from_secs(60))
}

/// A sidecar written as it is produced: one PUT when it fits one part or
/// `whole`, otherwise a multipart upload of parts of `part_bytes()`. Nothing
/// of it is visible before [`Sink::finish`]. Its upload and buffer are opened
/// lazily on the first non-empty [`Sink::write`], so a source check that fails
/// before writing opens nothing. Its buffer is allocated once per part (or
/// once for the whole sidecar) and never grows past it.
struct Sink<'a> {
    store: &'a dyn ObjectStore,
    location: &'a Path,
    len: u64,
    whole: bool,
    buffer: Vec<u8>,
    upload: Option<Box<dyn MultipartUpload>>,
}

impl<'a> Sink<'a> {
    /// A lazy sink for a sidecar of `len` bytes at `location`.
    fn new(store: &'a dyn ObjectStore, location: &'a Path, len: u64, whole: bool) -> Self {
        Self {
            store,
            location,
            len,
            whole,
            buffer: Vec::new(),
            upload: None,
        }
    }

    fn multipart(&self) -> bool {
        !self.whole && self.len > part_bytes() as u64
    }

    /// Adds `bytes`, putting each full part as it fills. Returns `Ok(false)`
    /// when writing needs parts and `store` has no multipart upload, as local
    /// storage has none. A part is put before the buffer of the next is
    /// allocated: one part at a time.
    async fn write(&mut self, mut bytes: &[u8]) -> object_store::Result<bool> {
        if bytes.is_empty() {
            return Ok(true);
        }
        if !self.multipart() {
            if self.buffer.capacity() == 0 {
                let capacity = usize::try_from(self.len).unwrap_or(usize::MAX);
                self.buffer.reserve_exact(capacity);
            }
            self.buffer.extend_from_slice(bytes);
            return Ok(true);
        }
        if self.upload.is_none() {
            match self.store.put_multipart(self.location).await {
                Ok(upload) => self.upload = Some(upload),
                Err(
                    object_store::Error::NotSupported { .. }
                    | object_store::Error::NotImplemented { .. },
                ) => return Ok(false),
                Err(error) => return Err(error),
            }
        }
        let Some(upload) = &mut self.upload else {
            unreachable!("multipart upload opened above");
        };
        let part = part_bytes();
        while !bytes.is_empty() {
            if self.buffer.capacity() == 0 {
                self.buffer.reserve_exact(part);
            }
            let take = (part - self.buffer.len()).min(bytes.len());
            self.buffer.extend_from_slice(&bytes[..take]);
            bytes = &bytes[take..];
            if self.buffer.len() == part {
                upload
                    .put_part(std::mem::take(&mut self.buffer).into())
                    .await?;
            }
        }
        Ok(true)
    }

    /// Makes the sidecar visible: its PUT, or the last part and the upload's
    /// completion; an upload that fails is aborted.
    async fn finish(mut self) -> object_store::Result<()> {
        let buffer = std::mem::take(&mut self.buffer);
        let Some(mut upload) = self.upload.take() else {
            return self.store.put(self.location, buffer.into()).await.map(drop);
        };
        let mut done = Ok(());
        if !buffer.is_empty() {
            done = upload.put_part(buffer.into()).await;
        }
        if done.is_ok() {
            done = upload.complete().await.map(drop);
        }
        if done.is_err() {
            let _ = upload.abort().await;
        }
        done
    }

    /// Discards what it holds and the parts it put.
    async fn abort(mut self) {
        if let Some(mut upload) = self.upload.take() {
            let _ = upload.abort().await;
        }
    }
}

/// What streaming a sidecar into a [`Sink`] found.
#[derive(Debug, PartialEq, Eq)]
enum Streamed {
    /// It holds for the file's length and root: the sink has all of it.
    Holds,
    /// There is nothing to read.
    Gone,
    /// What was read is not of the file's length and root.
    Mismatch,
    /// Writing the sidecar needs a multipart upload and the destination store has none.
    NoMultipart,
}

/// Streams the file at `file` through its tree into `sink`, level 0 as it is
/// built and the levels above it at the end. Its length is checked against
/// object metadata before any bytes are streamed.
async fn from_file(
    store: &dyn ObjectStore,
    file: &Path,
    size: u64,
    digest: &str,
    sink: &mut Sink<'_>,
) -> object_store::Result<Streamed> {
    let result = match store.get(file).await {
        Ok(result) => result,
        Err(object_store::Error::NotFound { .. }) => return Ok(Streamed::Gone),
        Err(error) => return Err(error),
    };
    if result.meta.size != size {
        return Ok(Streamed::Mismatch);
    }
    let mut stream = result.into_stream();
    // Level 0 streams out as it is built using one reusable chunk buffer; the
    // levels above it are allocated once, of their length.
    let mut sized = levels(size);
    if let Some(level0) = sized.first_mut() {
        *level0 = (FEED_BYTES / PAGE_BYTES) as u64;
    }
    let mut table = Table::keeping_sized(&sized);
    while let Some(bytes) = stream.try_next().await? {
        for feed in bytes.chunks(FEED_BYTES) {
            table.update(feed);
            if table.len() > size {
                return Ok(Streamed::Mismatch);
            }
            if !sink.write(table.level0()).await? {
                return Ok(Streamed::NoMultipart);
            }
            table.clear_level0();
        }
    }
    let len = table.len();
    match table.finish_sidecar() {
        (root, Some(rest)) if len == size && root == digest => {
            for piece in rest {
                if !sink.write(&piece).await? {
                    return Ok(Streamed::NoMultipart);
                }
            }
            Ok(Streamed::Holds)
        }
        _ => Ok(Streamed::Mismatch),
    }
}

/// Streams the sidecar at `from` into `sink` (none to check it alone),
/// checked whole on the way against the file's `size` and `digest`. Its length
/// is checked before any of it is read. It holds, besides what `sink` buffers,
/// only the levels above 0 that level 0 gives: the rest of the sidecar is
/// compared with them as it streams, never kept ([`need`]).
async fn from_sidecar(
    store: &dyn ObjectStore,
    from: &Path,
    size: u64,
    digest: &str,
    mut sink: Option<&mut Sink<'_>>,
) -> object_store::Result<Streamed> {
    let result = match store.get(from).await {
        Ok(result) => result,
        Err(object_store::Error::NotFound { .. }) => return Ok(Streamed::Gone),
        Err(error) => return Err(error),
    };
    let total = sidecar_len(size);
    let Some(trailer) = trailer(size, digest) else {
        return Ok(Streamed::Mismatch);
    };
    if result.meta.size != total {
        return Ok(Streamed::Mismatch);
    }
    let level0 = levels(size)
        .first()
        .map_or(0, |entries| entries * ENTRY_BYTES as u64);
    // Level 0 read as a file has level 1 as its level 0, and the same top;
    // those levels are allocated once, of their length.
    let upper = levels(size).split_off(1);
    let (mut table, mut rest, mut read) = (Some(Table::keeping_sized(&upper)), None, 0u64);
    let mut stream = result.into_stream();
    while let Some(bytes) = stream.try_next().await? {
        if read + bytes.len() as u64 > total {
            return Ok(Streamed::Mismatch);
        }
        let split = usize::try_from(level0.saturating_sub(read))
            .map_or(bytes.len(), |left| left.min(bytes.len()));
        let (level, tail) = bytes.split_at(split);
        read += bytes.len() as u64;
        if let Some(mut built) = table.take() {
            built.update(level);
            if read < level0 {
                table = Some(built);
            } else {
                let (root, upper) = built.finish_levels();
                if root != digest {
                    return Ok(Streamed::Mismatch);
                }
                rest = Some(Expected::new(upper, trailer.to_vec()));
            }
        }
        if !tail.is_empty() && !rest.as_mut().is_some_and(|rest| rest.matches(tail)) {
            return Ok(Streamed::Mismatch);
        }
        if let Some(sink) = sink.as_deref_mut()
            && !sink.write(&bytes).await?
        {
            return Ok(Streamed::NoMultipart);
        }
    }
    match read == total && rest.is_some_and(|rest| rest.done()) {
        true => Ok(Streamed::Holds),
        false => Ok(Streamed::Mismatch),
    }
}

/// What a sidecar holds after level 0, in pieces, and how far a read of it got.
struct Expected {
    pieces: Vec<Vec<u8>>,
    at: (usize, usize),
}

impl Expected {
    fn new(mut upper: Vec<Vec<u8>>, trailer: Vec<u8>) -> Self {
        upper.push(trailer);
        Self {
            pieces: upper,
            at: (0, 0),
        }
    }

    /// Whether `bytes` are what comes next.
    fn matches(&mut self, mut bytes: &[u8]) -> bool {
        while !bytes.is_empty() {
            let (piece, offset) = &mut self.at;
            let Some(next) = self.pieces.get(*piece).map(|next| &next[*offset..]) else {
                return false;
            };
            let take = next.len().min(bytes.len());
            if next[..take] != bytes[..take] {
                return false;
            }
            bytes = &bytes[take..];
            *offset += take;
            if *offset == self.pieces[*piece].len() {
                (*piece, *offset) = (*piece + 1, 0);
            }
        }
        true
    }

    /// Whether every piece was read.
    fn done(&self) -> bool {
        self.at.0 == self.pieces.len()
    }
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
    /// Namespace incarnations a delete unpublished in this process, with
    /// insertion sequence for bounded eviction.
    cancelled: HashMap<(String, String), u64>,
    /// Read jobs waiting for a slot, by lane: fresh, then repair.
    lanes: [VecDeque<oneshot::Sender<ReadSlot>>; 2],
    busy: [bool; READ_SLOTS],
    /// Per-namespace tallies with last-touch sequence for bounded eviction of
    /// idle (`running == 0`) entries.
    tallies: HashMap<String, (Tally, u64)>,
    /// When each namespace was last scanned.
    scanned: HashMap<String, Instant>,
    /// Monotonic counter for LRU/FIFO eviction across bounded maps.
    seq: u64,
}

impl State {
    fn next_seq(&mut self) -> u64 {
        self.seq = self.seq.wrapping_add(1);
        self.seq
    }

    fn touch_tally(&mut self, space: &str) -> &mut Tally {
        let seq = self.next_seq();
        if !self.tallies.contains_key(space) {
            let max = state_map_max();
            while self.tallies.len() >= max {
                let Some(oldest) = self
                    .tallies
                    .iter()
                    .filter(|(_, (tally, _))| tally.running == 0)
                    .min_by_key(|(_, (_, touched))| *touched)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };
                self.tallies.remove(&oldest);
            }
        }
        let (tally, touched) = self
            .tallies
            .entry(space.to_owned())
            .or_insert((Tally::default(), seq));
        *touched = seq;
        tally
    }

    fn prune_idle_tallies(&mut self, keep: &str) {
        let max = state_map_max();
        while self.tallies.len() > max {
            let Some(oldest) = self
                .tallies
                .iter()
                .filter(|(key, (tally, _))| tally.running == 0 && key.as_str() != keep)
                .min_by_key(|(_, (_, touched))| *touched)
                .map(|(key, _)| key.clone())
            else {
                break;
            };
            self.tallies.remove(&oldest);
        }
    }

    fn prune_cancelled(&mut self) {
        let max = state_map_max();
        if self.cancelled.len() <= max {
            return;
        }
        let active: HashSet<(&str, &str)> = self
            .queued
            .iter()
            .map(|(s, inc, _, _)| (s.as_str(), inc.as_str()))
            .collect();
        let mut evictable: Vec<((String, String), u64)> = self
            .cancelled
            .iter()
            .filter(|((s, inc), _)| !active.contains(&(s.as_str(), inc.as_str())))
            .map(|(k, &touched)| (k.clone(), touched))
            .collect();
        evictable.sort_by_key(|(_, touched)| *touched);
        let drop_count = self.cancelled.len().saturating_sub(max);
        for (key, _) in evictable.into_iter().take(drop_count) {
            self.cancelled.remove(&key);
        }
    }

    fn record_cancelled(&mut self, space: String, incarnation: String) {
        let seq = self.next_seq();
        let key = (space, incarnation);
        if let Some(touched) = self.cancelled.get_mut(&key) {
            *touched = seq;
            return;
        }
        self.cancelled.insert(key, seq);
        self.prune_cancelled();
    }

    fn record_scanned(&mut self, space: String, now: Instant) {
        let max = state_map_max();
        if !self.scanned.contains_key(&space) && self.scanned.len() >= max {
            self.scanned.retain(|_, at| now < *at + REPAIR_SCAN);
            while self.scanned.len() >= max {
                let Some(oldest) = self
                    .scanned
                    .iter()
                    .min_by_key(|(_, at)| *at)
                    .map(|(key, _)| key.clone())
                else {
                    break;
                };
                self.scanned.remove(&oldest);
            }
        }
        self.scanned.insert(space, now);
    }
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
            .contains_key(&(self.target.space.clone(), self.target.incarnation.clone()))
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
        state.touch_tally(&target.space).running += 1;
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
        let tally = state.touch_tally(&job.target.space);
        tally.running = tally.running.saturating_sub(1);
        match outcome {
            Outcome::Written => tally.written += 1,
            Outcome::Dropped => tally.dropped += 1,
            Outcome::Mismatch => tally.mismatched += 1,
            Outcome::TooLarge => tally.too_large += 1,
            Outcome::FileGone | Outcome::RetryExhausted | Outcome::Stopped => tally.failed += 1,
        }
        state.prune_idle_tallies(&job.target.space);
        state.prune_cancelled();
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
    let mut whole = false;
    loop {
        let Some(need) = permits(need(job.size, whole)) else {
            return Outcome::TooLarge;
        };
        if job.cancelled() {
            return Outcome::Dropped;
        }
        let Some(_budget) = room(need).await else {
            return Outcome::Stopped;
        };
        match streamed(job, whole).await {
            Some(outcome) => return outcome,
            // No multipart upload: one PUT, with all of it in W.
            None => whole = true,
        }
    }
}

/// Streams the file into its sidecar and writes it, again from the start
/// with backoff until `retry()` when storage fails; none when it needs parts
/// and the store has no multipart upload.
async fn streamed(job: &Job, whole: bool) -> Option<Outcome> {
    let until = Instant::now() + retry();
    let mut wait = Duration::from_millis(100);
    loop {
        match stream_once(job, whole).await {
            Ok(outcome) => return outcome,
            Err(()) if Instant::now() + wait < until => {
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(Duration::from_secs(30));
            }
            Err(()) => return Some(Outcome::RetryExhausted),
        }
    }
}

async fn stream_once(job: &Job, whole: bool) -> std::result::Result<Option<Outcome>, ()> {
    if job.cancelled() {
        return Ok(Some(Outcome::Dropped));
    }
    let store = job.target.store.as_ref();
    let len = sidecar_len(job.size);
    let mut sink = Sink::new(store, &job.sidecar, len, whole);
    let file = job.target.file(&job.path);
    let outcome = match from_file(store, &file, job.size, &job.digest, &mut sink).await {
        Ok(Streamed::Holds) => {
            return match may_write(job).await {
                Ok(true) => sink
                    .finish()
                    .await
                    .map(|()| Some(Outcome::Written))
                    .map_err(drop),
                Ok(false) => {
                    sink.abort().await;
                    Ok(Some(Outcome::Dropped))
                }
                Err(()) => {
                    sink.abort().await;
                    Err(())
                }
            };
        }
        Ok(Streamed::NoMultipart) => Ok(None),
        Ok(Streamed::Gone) => Ok(Some(Outcome::FileGone)),
        Ok(Streamed::Mismatch) => Ok(Some(Outcome::Mismatch)),
        Err(_) => Err(()),
    };
    sink.abort().await;
    outcome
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
    if !may_write(job).await? {
        return Ok(Outcome::Dropped);
    }
    job.target
        .store
        .put(&job.sidecar, payload)
        .await
        .map(|_| Outcome::Written)
        .map_err(|_| ())
}

/// Whether the job may make its sidecar visible now: false when its namespace
/// is gone or being deleted ([`gone`]); an error when storage fails.
async fn may_write(job: &Job) -> std::result::Result<bool, ()> {
    #[cfg(test)]
    tests::before_put(&job.path).await;
    if job.cancelled() || gone(&job.target).await.map_err(drop)? {
        return Ok(false);
    }
    #[cfg(test)]
    tests::after_check(&job.path).await;
    Ok(true)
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
    state().record_cancelled(target.space.clone(), target.incarnation.clone());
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
    if !due(&target) {
        return;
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

/// Whether the namespace of `target` was not scanned in this process within
/// `REPAIR_SCAN`; if so, it counts as scanned now.
fn due(target: &Target) -> bool {
    let mut state = state();
    let now = Instant::now();
    if (state.scanned.get(&target.space)).is_some_and(|at| now < *at + REPAIR_SCAN) {
        return false;
    }
    state.record_scanned(target.space.clone(), now);
    true
}

/// A scan counted as running, so that a drain waits for what it queues.
struct Scanning(String);

impl Scanning {
    fn start(target: &Target) -> Self {
        let space = target.space.clone();
        state().touch_tally(&space).running += 1;
        Self(space)
    }
}

impl Drop for Scanning {
    fn drop(&mut self) {
        {
            let mut state = state();
            if let Some((tally, _)) = state.tallies.get_mut(&self.0) {
                tally.running = tally.running.saturating_sub(1);
                if *tally == Tally::default() {
                    state.tallies.remove(&self.0);
                } else if tally.running == 0 {
                    state.prune_idle_tallies("");
                }
            }
        }
        CHANGED.notify_waiters();
    }
}

/// Lists `pages/` once and queues, in the repair lane, every file of
/// `manifest` above the threshold without a sidecar of its size. Returns how
/// many it queued.
pub(crate) async fn scan_of(target: &Target, manifest: &ContentManifest) -> Result<usize> {
    let _scan = Scanning::start(target);
    let (missing, _) = listed(target, manifest).await?;
    queue(target, &missing);
    Ok(missing.len())
}

/// The files of `manifest` above the threshold without a sidecar of its size
/// in one listing of `pages/`, and those with one and its key. It lists
/// nothing when there is no such file.
async fn listed<'a>(
    target: &Target,
    manifest: &'a ContentManifest,
) -> Result<(Vec<&'a FileRef>, Vec<(&'a FileRef, String)>)> {
    let large: Vec<_> = (manifest.files.iter())
        .filter(|file| file.size_bytes > SIDECAR_MIN_BYTES)
        .filter_map(|file| Some((file, sidecar_key(&file.path, &file.digest)?)))
        .collect();
    if large.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }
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
    let (mut missing, mut present) = (Vec::new(), Vec::new());
    for (file, key) in large {
        match listed.get(&key) == Some(&sidecar_len(file.size_bytes)) {
            true => present.push((file, key)),
            false => missing.push(file),
        }
    }
    Ok((missing, present))
}

/// Of `present`, the files whose sidecar does not hold, each read whole, and
/// those whose sidecar W cannot check.
async fn broken<'a>(
    target: &Target,
    present: Vec<(&'a FileRef, String)>,
) -> Result<Vec<&'a FileRef>> {
    let broken = crate::io::bounded(present, |(file, key)| async move {
        // One that W cannot check, it cannot write either: its job ends
        // with `sidecar_too_large`, never as checked.
        let Some(need) = permits(need(file.size_bytes, false)) else {
            return Ok(Some(file));
        };
        let _budget = room(need).await.ok_or(WriterError::RuntimeUnavailable)?;
        let location = Path::from(format!("{}/{key}", target.root));
        let store = target.store.as_ref();
        match from_sidecar(store, &location, file.size_bytes, &file.digest, None).await {
            Ok(Streamed::Holds) => Ok(None),
            Ok(Streamed::Gone | Streamed::Mismatch | Streamed::NoMultipart) => Ok(Some(file)),
            Err(_) => Err(WriterError::StorageUnavailable),
        }
    })
    .await?;
    Ok(broken.into_iter().flatten().collect())
}

/// Queues the sidecar of each of `files` in the repair lane.
fn queue(target: &Target, files: &[&FileRef]) {
    for file in files {
        enqueue(
            target,
            &file.path,
            file.size_bytes,
            &file.digest,
            How::Repair,
        );
    }
}

/// Under the lease of a publication whose files came from an older one, as a
/// restore publishes them: scans `manifest`, for whose files no job was
/// queued, before the lease is given back. It is the lease's one scan: none
/// when the namespace was scanned within `REPAIR_SCAN`, and the restore takes
/// its lease without one ([`crate::lease::LeaseGuard::with_unscanned`]).
pub(crate) async fn scan_published(config: &Config, incarnation: &str, manifest: &ContentManifest) {
    let Ok(target) = Target::of(config, incarnation) else {
        return;
    };
    if due(&target) {
        let _ = scan_of(&target, manifest).await;
    }
}

/// The sidecar jobs of a publication, queued only once its head is written
/// ([`Pending::start`]): no job reads or writes for a file that no head
/// publishes. Dropped, it queues none, and gives back the room in W of the
/// sidecars the recorder kept.
#[must_use]
pub(crate) struct Pending {
    target: Target,
    jobs: Vec<(String, u64, String, How)>,
}

impl Pending {
    pub(crate) fn new(target: Target) -> Self {
        Self {
            target,
            jobs: Vec::new(),
        }
    }

    /// The sidecar of the file at `path`, to queue with [`enqueue`].
    pub(crate) fn push(&mut self, path: &str, size: u64, digest: &str, how: How) {
        if size > SIDECAR_MIN_BYTES {
            self.jobs
                .push((path.to_owned(), size, digest.to_owned(), how));
        }
    }

    /// Queues every job: the head that publishes their files is written.
    pub(crate) fn start(self) {
        for (path, size, digest, how) in self.jobs {
            enqueue(&self.target, &path, size, &digest, how);
        }
    }
}

/// Writes into the namespace at `to` the sidecar of each file of `manifest`
/// above the threshold, before its head exists: the source's (at `from`),
/// checked whole against `manifest`'s length and root as it streams, or one
/// built from the copied file when the source has none that holds. The
/// manifest's digests are of the copied bytes ([`super::commit`]'s inventory
/// reads back a file this process did not write), so neither stands for other
/// bytes. A copied file without the manifest's length and root is
/// `CopyIncomplete`. A file whose sidecar needs more than W has none.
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
        let (size, digest) = (file.size_bytes, file.digest.as_str());
        let source = Path::from(format!("{}/{key}", from.1));
        let location = Path::from(format!("{}/{key}", to.1));
        let copied = Path::from(format!("{}/dataset.lance/{}", to.1, file.path));
        let len = sidecar_len(size);
        let mut whole = false;
        let mut try_source = true;
        loop {
            // Checking the source's sidecar takes the room building one
            // does: when neither fits, the file has no sidecar, as after a
            // commit.
            let Some(need) = permits(need(size, whole)) else {
                return Ok(());
            };
            let _budget = room(need).await.ok_or(WriterError::RuntimeUnavailable)?;
            if try_source {
                let mut sink = Sink::new(to.0, &location, len, whole);
                match from_sidecar(from.0, &source, size, digest, Some(&mut sink)).await {
                    Ok(Streamed::Holds) => return Ok(sink.finish().await?),
                    Ok(Streamed::NoMultipart) => {
                        sink.abort().await;
                        whole = true;
                        continue;
                    }
                    Ok(Streamed::Gone | Streamed::Mismatch) => {
                        sink.abort().await;
                        try_source = false;
                    }
                    Err(error) => {
                        sink.abort().await;
                        return Err(error.into());
                    }
                }
            }
            let mut sink = Sink::new(to.0, &location, len, whole);
            match from_file(to.0, &copied, size, digest, &mut sink).await {
                Ok(Streamed::Holds) => return Ok(sink.finish().await?),
                Ok(Streamed::NoMultipart) => {
                    sink.abort().await;
                    whole = true;
                    continue;
                }
                Ok(Streamed::Gone | Streamed::Mismatch) => {
                    sink.abort().await;
                    return Err(WriterError::CopyIncomplete);
                }
                Err(error) => {
                    sink.abort().await;
                    return Err(error.into());
                }
            }
        }
    })
    .await
    .map(drop)
}

/// `writer repair-sidecars`: queues the sidecar of every file of the served
/// publication that has none, and waits until each is written. It takes the
/// lease only to list them, and gives it back before it reads or writes a
/// sidecar. A job dropped
/// meanwhile makes it take the lease and look again: the namespace deleted,
/// or created again, is `namespace_deleting`. Its first scan of each
/// publication reads every sidecar whole, so that one of the right length
/// that does not hold is written again, also of a file a publication made
/// while it waited lists. It answers once a scan finds none missing, or fails with
/// `file_digest_mismatch` or `sidecar_too_large`.
pub(crate) async fn repair(config: &Config) -> Result<serde_json::Value> {
    let until = Instant::now() + retry();
    let mut incarnation = None;
    // The publication whose sidecars were each read whole: a scan of another
    // reads them again, as a publication made meanwhile may list new files.
    let (mut written, mut checked) = (0, None::<String>);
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
        let current_incarnation = &mut incarnation;
        let (target, mut missing, present, manifest) = held
            .with(|lease| async move {
                let head = lease.head().await?;
                if current_incarnation.get_or_insert_with(|| head.incarnation.clone())
                    != &head.incarnation
                {
                    return Err(WriterError::NamespaceDeleting);
                }
                let target = Target::of(config, &head.incarnation)?;
                let Some(pointer) = &head.content else {
                    return Ok((target, Vec::new(), Vec::new(), None));
                };
                let manifest = fyrr_reader::storage::read_manifest(
                    target.store.as_ref(),
                    &target.root,
                    &pointer.manifest,
                )
                .await?;
                let (missing, present) = listed(&target, &manifest).await?;
                let owned = |file: &FileRef| file.clone();
                let present = (present.into_iter())
                    .map(|(file, key)| (owned(file), key))
                    .collect::<Vec<_>>();
                let missing = missing.into_iter().map(owned).collect();
                Ok((target, missing, present, Some(pointer.manifest.clone())))
            })
            .await?;
        // Each publication's first look reads every sidecar whole; one that
        // a job wrote since was checked as it was written.
        if manifest.is_some() && manifest != checked {
            checked = manifest;
            let present = present.iter().map(|(file, key)| (file, key.clone()));
            missing.extend(
                broken(&target, present.collect())
                    .await?
                    .into_iter()
                    .cloned(),
            );
        }
        queue(&target, &missing.iter().collect::<Vec<_>>());
        let missing = missing.len();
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
        until(|state| state.tallies.values().all(|(tally, _)| tally.running == 0)),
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
            .is_none_or(|(tally, _)| tally.running == 0)
    })
    .await;
    state()
        .tallies
        .remove(&space)
        .map(|(tally, _)| tally)
        .unwrap_or_default()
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

#[cfg(test)]
mod repair_tests {
    use super::*;
    use fyrr_core::publication::{ContentPointer, Lease};
    use fyrr_reader::storage::namespace_store;

    /// When the scan body inside `repair` fails AND lease release also fails
    /// (e.g. another holder stole the lease), `Held::with` preserves the body
    /// error instead of masking it with `LeaseLost`.
    #[tokio::test]
    async fn repair_preserves_body_error_when_release_fails() {
        let _serial = tests::SERIAL.lock().await;
        let (config, root) = crate::lease::tests::created("sidecar-repair-body-err").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let mut head: ServingHead =
            fyrr_reader::storage::read_contract(store.as_ref(), &ns.clone().join("head.json"))
                .await
                .unwrap();
        let mut manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        manifest.namespace.clone_from(&config.namespace.name);
        manifest.incarnation.clone_from(&head.incarnation);
        manifest.files = vec![FileRef {
            path: "data/a.lance".into(),
            size_bytes: SIDECAR_MIN_BYTES + 1,
            digest: fyrr_core::pages::digest(&[1u8; 8]),
        }];
        let manifest_path = format!("publications/{}.json", manifest.publication_id);
        store
            .put(
                &Path::from(format!("{ns}/{manifest_path}")),
                fyrr_core::write_contract(&manifest).into(),
            )
            .await
            .unwrap();
        head.content = Some(ContentPointer {
            publication_id: manifest.publication_id.clone(),
            sequence: manifest.sequence,
            lance_version: manifest.lance_version,
            manifest: manifest_path,
            committed_at: manifest.committed_at,
        });
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&head).into(),
            )
            .await
            .unwrap();
        let target = Target::of(&config, &head.incarnation).unwrap();
        let hold = tests::Hold::at(&target.space, tests::Stage::List);
        let repairing = tokio::spawn({
            let config = config.clone();
            async move { repair(&config).await }
        });
        hold.reached().await;
        // Steal the lease so `held.release()` fails with `LeaseLost`, and put a
        // self-referential symlink loop at `pages` so `store.list` fails with a
        // storage error (`ELOOP`) regardless of process privileges (even root).
        let mut stolen = head.clone();
        stolen.lease = Some(Lease {
            holder: "other-holder".into(),
            epoch: 99,
            expires_at: fyrr_core::clock::now() + chrono::Duration::seconds(300),
        });
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&stolen).into(),
            )
            .await
            .unwrap();
        let pages_dir = root.join("namespaces/sidecar-repair-body-err/pages");
        std::os::unix::fs::symlink(&pages_dir, &pages_dir).unwrap();
        hold.open();
        let err = repairing.await.unwrap().unwrap_err();
        let _ = std::fs::remove_file(&pages_dir);
        assert!(
            err.is_storage_unavailable(),
            "expected scan storage error preserved over LeaseLost, got {err:?}"
        );
        let _ = std::fs::remove_dir_all(&root);
    }
}
