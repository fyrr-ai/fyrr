//! Digests of the objects a writer process writes, taken from the bytes on
//! their way to storage. A publication records the digest of each new file
//! (`FileRef::digest`) without reading back what Lance just wrote.
//!
//! The writer turns recording on for its process ([`enable`]); every native
//! store it opens then passes its writes through [`Recorder`], keyed by the
//! object path Lance writes to. Lance writes local files through the object
//! store as well (`file-object-store`), so local and S3 storage take the same
//! path. A rename or copy moves or copies the digest with the object.
//!
//! Of an object above [`fyrr_core::pages::SIDECAR_MIN_BYTES`] it also keeps the
//! sidecar, while the sidecar budget ([`budget`]) has room for it, so that the
//! writer writes the sidecar without reading the object back.
use futures::stream::BoxStream;
use fyrr_core::pages::{SIDECAR_MIN_BYTES, Table, levels, sidecar_len};
use object_store::{path::Path, *};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// object_store's byte buffer, named without a dependency of its own.
type Bytes = <PutPayload as IntoIterator>::Item;

/// One recorded object: its size and digest ([`fyrr_core::pages`]), and its
/// sidecar when the recorder kept it.
#[derive(Debug)]
pub struct Written {
    pub size: u64,
    pub digest: String,
    pub sidecar: Option<Sidecar>,
}

/// The sidecar of an object in pieces, the trailer last, holding its bytes of
/// the sidecar budget until it is dropped.
#[derive(Debug)]
pub struct Sidecar {
    pub parts: Vec<Vec<u8>>,
    pub budget: OwnedSemaphorePermit,
}

/// W: bytes of sidecars this process holds at once, kept by the recorder or
/// built by the writer. It is shared by every namespace the process writes.
pub const SIDECAR_BUDGET_BYTES: usize = 64 << 20;

/// [`SIDECAR_BUDGET_BYTES`]; debug builds take
/// [`Knob::SidecarBudgetBytes`](fyrr_core::knobs::Knob::SidecarBudgetBytes) instead, so that a
/// test can make it small.
pub fn budget_bytes() -> usize {
    fyrr_core::knobs::Knob::SidecarBudgetBytes
        .value()
        .unwrap_or(SIDECAR_BUDGET_BYTES)
}

/// The sidecar budget of this process, in bytes. A permit is taken without
/// waiting when an object is recorded, so it never holds up a write, and a
/// writer waiting for room is served first (tokio's semaphore is fair).
pub fn budget() -> Arc<Semaphore> {
    static BUDGET: OnceLock<Arc<Semaphore>> = OnceLock::new();
    BUDGET
        .get_or_init(|| Arc::new(Semaphore::new(budget_bytes())))
        .clone()
}

/// Takes `bytes` more of `budget` into `held` without waiting: false when the
/// budget has no room, or a writer waits for it.
fn reserve(budget: &Arc<Semaphore>, held: &mut Option<OwnedSemaphorePermit>, bytes: u64) -> bool {
    let have = held.as_ref().map_or(0, OwnedSemaphorePermit::num_permits) as u64;
    let Some(more) = bytes.checked_sub(have) else {
        return true;
    };
    let Ok(more) = u32::try_from(more) else {
        return false;
    };
    match (budget.clone().try_acquire_many_owned(more), held) {
        (Ok(permit), Some(held)) => held.merge(permit),
        (Ok(permit), held) => *held = Some(permit),
        (Err(_), _) => return false,
    }
    true
}

/// Objects written through it, by path, until a publication takes them. A
/// clone shares what is recorded.
#[derive(Debug, Clone)]
pub struct Recorder {
    map: Arc<Mutex<HashMap<String, Entry>>>,
    budget: Arc<Semaphore>,
}

/// What was written at a path, and when.
#[derive(Debug)]
struct Entry {
    written: Written,
    at: std::time::Instant,
}

impl Default for Recorder {
    fn default() -> Self {
        Self::with_budget(budget())
    }
}

// shortcut: an object that is written but never published (an aborted commit,
// a file Lance cleans up) stays recorded until the recorder holds LIMIT entries,
// and is then forgotten with every other: a publication reads back the files it
// misses, and counts them in `fyrr_writer_file_read_backs_total`. Forget an
// object on delete when that counter shows such reads. A fragment this process
// stages for the API is taken when it is bound (`take_under`).
const LIMIT: usize = 1 << 16;

static RECORDER: OnceLock<Recorder> = OnceLock::new();

/// Records the digests of every object this process writes from now on.
pub fn enable() {
    RECORDER.get_or_init(Recorder::default);
}

/// What was written at `path` through this process's recorder, forgotten once taken.
pub fn take(path: &str) -> Option<Written> {
    RECORDER.get()?.take(path)
}

/// What was written at `path` of the dataset at `uri` (as `dataset_uri` names
/// it) through this process's recorder, forgotten once taken.
pub fn take_under(uri: &str, path: &str) -> Option<Written> {
    take(&format!("{}{path}", dataset_prefix(uri)?))
}

/// Gives back the budget of the sidecars kept for objects recorded at least
/// `age` ago, as [`Recorder::release`].
pub fn release(age: std::time::Duration) {
    if let Some(recorder) = RECORDER.get() {
        recorder.release(age);
    }
}

/// Forgets what was written under the dataset at `uri`, as [`Recorder::forget`].
pub fn forget(uri: &str) {
    if let Some(recorder) = RECORDER.get() {
        recorder.forget(uri);
    }
}

/// The recorder as a Lance store wrapper, when recording is on. The same
/// allocation every time, so that Lance's store registry, which keys its
/// stores by the wrapper's address, keeps reusing them.
pub(super) fn wrapper() -> Option<Arc<dyn lance_io::object_store::WrappingObjectStore>> {
    static WRAPPER: OnceLock<Arc<dyn lance_io::object_store::WrappingObjectStore>> =
        OnceLock::new();
    let recorder = RECORDER.get()?;
    Some(WRAPPER.get_or_init(|| Arc::new(recorder.clone())).clone())
}

impl Recorder {
    /// A recorder whose sidecars take room in `budget`.
    pub fn with_budget(budget: Arc<Semaphore>) -> Self {
        Self {
            map: Arc::default(),
            budget,
        }
    }
    pub fn take(&self, path: &str) -> Option<Written> {
        crate::sync::lock(&self.map)
            .remove(path)
            .map(|entry| entry.written)
    }
    /// Drops the sidecars of the objects recorded at least `age` ago, and the
    /// budget they hold: an object no publication took by then, such as one
    /// of a commit that failed before its publication, holds none of the
    /// budget any longer. Its digest stays; a publication that takes it later
    /// reads its sidecar back.
    pub fn release(&self, age: std::time::Duration) {
        for entry in crate::sync::lock(&self.map).values_mut() {
            if entry.at.elapsed() >= age {
                entry.written.sidecar = None;
            }
        }
    }
    /// Forgets every object under the dataset at `uri` (as `dataset_uri` names
    /// it): one this process wrote but did not publish, after the publication
    /// failed, or before another process may have written the same path, when the
    /// lease is taken again.
    pub fn forget(&self, uri: &str) {
        let mut map = crate::sync::lock(&self.map);
        match dataset_prefix(uri) {
            Some(prefix) => map.retain(|path, _| !path.starts_with(&prefix)),
            None => map.clear(),
        }
    }
    /// Records what `table` digested at `path`, with its sidecar while
    /// `budget` holds room for it.
    fn record(&self, path: &str, table: Table, budget: Option<OwnedSemaphorePermit>) {
        let size = table.len();
        let (digest, parts) = table.finish_sidecar();
        let sidecar = parts
            .zip(budget)
            .map(|(parts, budget)| Sidecar { parts, budget });
        self.insert(
            path,
            Written {
                size,
                digest,
                sidecar,
            },
        );
    }
    /// A table for an object of `len` bytes, keeping its sidecar when there is
    /// room for it, and the room it holds.
    fn table(&self, len: u64) -> (Table, Option<OwnedSemaphorePermit>) {
        let mut held = None;
        if len > SIDECAR_MIN_BYTES && reserve(&self.budget, &mut held, sidecar_len(len)) {
            (Table::keeping_sized(&levels(len)), held)
        } else {
            (Table::new(), None)
        }
    }
    fn insert(&self, path: &str, written: Written) {
        let mut map = crate::sync::lock(&self.map);
        if map.len() >= LIMIT {
            map.clear();
        }
        let at = std::time::Instant::now();
        map.insert(path.to_owned(), Entry { written, at });
    }
    /// What `from` holds is at `to` now (moved, or copied when `keep`): its
    /// digest, or none when this process did not write it, so that a stale
    /// entry of `to` is never taken for the new bytes. A copy keeps no
    /// sidecar: its room is held once.
    fn relocate(&self, from: &str, to: &str, keep: bool) {
        let mut map = crate::sync::lock(&self.map);
        let written = if keep {
            map.get(from).map(|entry| Entry {
                written: Written {
                    size: entry.written.size,
                    digest: entry.written.digest.clone(),
                    sidecar: None,
                },
                at: entry.at,
            })
        } else {
            map.remove(from)
        };
        match written {
            Some(written) => map.insert(to.to_owned(), written),
            None => map.remove(to),
        };
    }
}

/// The prefix of the objects of the dataset at `uri` as Lance's store names
/// them: the URL's path, without scheme or bucket.
fn dataset_prefix(uri: &str) -> Option<String> {
    let url = url::Url::parse(uri).ok()?;
    Some(format!("{}/", Path::from_url_path(url.path()).ok()?))
}

impl lance_io::object_store::WrappingObjectStore for Recorder {
    fn wrap(&self, _: &str, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Hashing {
            inner,
            recorder: self.clone(),
        })
    }
    fn wrap_paginated(
        &self,
        _: &str,
        original: Arc<dyn object_store::list::PaginatedListStore>,
    ) -> Option<Arc<dyn object_store::list::PaginatedListStore>> {
        // Listing writes nothing: Lance keeps its paginated listing.
        Some(original)
    }
}

#[derive(Debug)]
struct Hashing {
    inner: Arc<dyn ObjectStore>,
    recorder: Recorder,
}
impl std::fmt::Display for Hashing {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("digest recording object store")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Hashing {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let (mut table, budget) = self.recorder.table(payload.content_length() as u64);
        for chunk in payload.iter() {
            table.update(chunk);
        }
        let result = self.inner.put_opts(path, payload, options).await?;
        self.recorder.record(path.as_ref(), table, budget);
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(Upload {
            inner: self.inner.put_multipart_opts(path, options).await?,
            table: Table::keeping(),
            budget: None,
            path: path.clone(),
            recorder: self.recorder.clone(),
        }))
    }
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        self.inner.get_opts(path, options).await
    }
    async fn get_ranges(&self, path: &Path, ranges: &[std::ops::Range<u64>]) -> Result<Vec<Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }
    fn delete_stream(
        &self,
        paths: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(paths)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await?;
        self.recorder.relocate(from.as_ref(), to.as_ref(), true);
        Ok(())
    }
    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await?;
        self.recorder.relocate(from.as_ref(), to.as_ref(), false);
        Ok(())
    }
}

/// A multipart upload, digested in the order its parts are put, which is the
/// order of the object's bytes (`MultipartUpload` requires it). The digest is
/// recorded only once the upload completes. The room its sidecar needs is
/// taken part by part; once there is none, it keeps the digest alone.
#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    table: Table,
    budget: Option<OwnedSemaphorePermit>,
    path: Path,
    recorder: Recorder,
}
#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let len = self.table.len() + data.content_length() as u64;
        // Its levels grow part by part to the length the room held counts.
        // Growing may move them: until the copy ends, the old allocation
        // exists too, so it holds room for both and then gives the old back.
        let (target, moving) = (sidecar_len(len), self.table.kept_capacity() as u64);
        if self.table.is_keeping()
            && !reserve(&self.recorder.budget, &mut self.budget, target + moving)
        {
            self.table.stop_keeping();
            self.budget = None;
        }
        self.table.reserve_kept(&levels(len));
        if let Some(held) = &mut self.budget {
            let over = (held.num_permits() as u64).saturating_sub(target);
            drop(held.split(usize::try_from(over).unwrap_or(0)));
        }
        for chunk in data.iter() {
            self.table.update(chunk);
        }
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await?;
        let table = std::mem::take(&mut self.table);
        self.recorder
            .record(self.path.as_ref(), table, self.budget.take());
        Ok(result)
    }
    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
#[path = "written/tests.rs"]
mod tests;
