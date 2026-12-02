//! Digests of the objects a writer process writes, taken from the bytes on
//! their way to storage. A publication records the digest of each new file
//! (`FileRef::digest`) without reading back what Lance just wrote.
//!
//! The writer turns recording on for its process ([`enable`]); every native
//! store it opens then passes its writes through [`Recorder`], keyed by the
//! object path Lance writes to. With a wrapper, Lance writes local files
//! through the object store as well, so local and S3 storage take the same
//! path. A rename or copy moves or copies the digest with the object.
use futures::stream::BoxStream;
use object_store::{path::Path, *};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

/// object_store's byte buffer, named without a dependency of its own.
type Bytes = <PutPayload as IntoIterator>::Item;

/// The size and `sha256:<hex>` digest of one object.
pub type Written = (u64, String);

/// Objects written through it, by path, until a publication takes them. A
/// clone shares what is recorded.
#[derive(Debug, Default, Clone)]
pub struct Recorder(Arc<Mutex<HashMap<String, Written>>>);

// shortcut: an object that is written but never published (an aborted commit,
// a file Lance cleans up) stays recorded until the recorder holds LIMIT entries,
// and is then forgotten with every other: a publication reads back the files it
// misses. Forget an object on delete when that read shows up in a profile.
const LIMIT: usize = 1 << 16;

static RECORDER: OnceLock<Arc<Recorder>> = OnceLock::new();

/// Records the digests of every object this process writes from now on.
pub fn enable() {
    RECORDER.get_or_init(Arc::default);
}

/// What was written at `path` through this process's recorder, forgotten once taken.
pub fn take(path: &str) -> Option<Written> {
    RECORDER.get()?.take(path)
}

/// The recorder as a Lance store wrapper, when recording is on. The same
/// allocation every time, so Lance's store registry keeps reusing its stores.
pub(super) fn wrapper() -> Option<Arc<dyn lance_io::object_store::WrappingObjectStore>> {
    RECORDER
        .get()
        .map(|recorder| recorder.clone() as Arc<dyn lance_io::object_store::WrappingObjectStore>)
}

/// Reads `path` back and digests it: for a file this process did not write.
pub async fn read(store: &dyn ObjectStore, path: &Path) -> Result<Written> {
    let mut stream = store.get(path).await?.into_stream();
    let (mut hash, mut size) = (Sha256::new(), 0u64);
    while let Some(chunk) = futures::TryStreamExt::try_next(&mut stream).await? {
        size += chunk.len() as u64;
        hash.update(&chunk);
    }
    Ok((size, format!("sha256:{}", hex::encode(hash.finalize()))))
}

impl Recorder {
    pub fn take(&self, path: &str) -> Option<Written> {
        crate::sync::lock(&self.0).remove(path)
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
        let mut hash = Sha256::new();
        for chunk in payload.iter() {
            hash.update(chunk);
        }
        let size = payload.content_length() as u64;
        let result = self.inner.put_opts(path, payload, options).await?;
        self.recorder.insert(
            path.as_ref(),
            (size, format!("sha256:{}", hex::encode(hash.finalize()))),
        );
        Ok(result)
    }
    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(Upload {
            inner: self.inner.put_multipart_opts(path, options).await?,
            hash: Sha256::new(),
            size: 0,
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
/// order of the object's bytes.
#[derive(Debug)]
struct Upload {
    inner: Box<dyn MultipartUpload>,
    hash: Sha256,
    size: u64,
    path: Path,
    recorder: Recorder,
}
#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        for chunk in data.iter() {
            self.hash.update(chunk);
        }
        self.size += data.content_length() as u64;
        self.inner.put_part(data)
    }
    async fn complete(&mut self) -> Result<PutResult> {
        let result = self.inner.complete().await?;
        let digest = std::mem::take(&mut self.hash).finalize();
        self.recorder.insert(
            self.path.as_ref(),
            (self.size, format!("sha256:{}", hex::encode(digest))),
        );
        Ok(result)
    }
    async fn abort(&mut self) -> Result<()> {
        self.inner.abort().await
    }
}

#[cfg(test)]
#[path = "written/tests.rs"]
mod tests;
