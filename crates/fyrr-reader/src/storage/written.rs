//! Digests of the objects a writer process writes, taken from the bytes on
//! their way to storage. A publication records the digest of each new file
//! (`FileRef::digest`) without reading back what Lance just wrote.
//!
//! The writer turns recording on for its process ([`enable`]); every native
//! store it opens then passes its writes through [`Recorder`], keyed by the
//! object path Lance writes to. Lance writes local files through the object
//! store as well (`file-object-store`), so local and S3 storage take the same
//! path. A rename or copy moves or copies the digest with the object.
use futures::stream::BoxStream;
use fyrr_core::pages::Table;
use object_store::{path::Path, *};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// object_store's byte buffer, named without a dependency of its own.
type Bytes = <PutPayload as IntoIterator>::Item;

/// The size and digest ([`fyrr_core::pages`]) of one object.
pub type Written = (u64, String);

/// Objects written through it, by path, until a publication takes them. A
/// clone shares what is recorded.
#[derive(Debug, Default, Clone)]
pub struct Recorder(Arc<Mutex<HashMap<String, Written>>>);

// shortcut: an object that is written but never published (an aborted commit,
// a file Lance cleans up, a fragment a worker prepares in this process) stays
// recorded until the recorder holds LIMIT entries, and is then forgotten with
// every other: a publication reads back the files it misses, and counts them in
// `fyrr_writer_file_read_backs_total`. Forget an object on delete when that
// counter shows such reads.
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
    pub fn take(&self, path: &str) -> Option<Written> {
        crate::sync::lock(&self.0).remove(path)
    }
    /// Forgets every object under the dataset at `uri` (as `dataset_uri` names
    /// it): one this process wrote but did not publish, after the publication
    /// failed, or before another process may have written the same path, when the
    /// lease is taken again.
    pub fn forget(&self, uri: &str) {
        let mut map = crate::sync::lock(&self.0);
        match dataset_prefix(uri) {
            Some(prefix) => map.retain(|path, _| !path.starts_with(&prefix)),
            None => map.clear(),
        }
    }
    fn insert(&self, path: &str, written: Written) {
        let mut map = crate::sync::lock(&self.0);
        if map.len() >= LIMIT {
            map.clear();
        }
        map.insert(path.to_owned(), written);
    }
    /// What `from` holds is at `to` now (moved, or copied when `keep`): its
    /// digest, or none when this process did not write it, so that a stale
    /// entry of `to` is never taken for the new bytes.
    fn relocate(&self, from: &str, to: &str, keep: bool) {
        let mut map = crate::sync::lock(&self.0);
        let written = if keep {
            map.get(from).cloned()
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
        let mut table = Table::new();
        for chunk in payload.iter() {
            table.update(chunk);
        }
        let result = self.inner.put_opts(path, payload, options).await?;
        self.recorder
            .insert(path.as_ref(), (table.len(), table.finish()));
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(Upload {
            inner: self.inner.put_multipart_opts(path, options).await?,
            table: Table::new(),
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
/// recorded only once the upload completes.
#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    table: Table,
    path: Path,
    recorder: Recorder,
}
#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        for chunk in data.iter() {
            self.table.update(chunk);
        }
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await?;
        let table = std::mem::take(&mut self.table);
        self.recorder
            .insert(self.path.as_ref(), (table.len(), table.finish()));
        Ok(result)
    }
    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
#[path = "written/tests.rs"]
mod tests;
