//! Lance 15 opens index.idx twice in vector_segment_contract, once for the
//! format and once for the metric and type. Give both opens the same bytes
//! of the immutable segment. Only the current index commit sees the wrapper.
use super::{Dataset, IndexSegmentResult, OptimizeOptions};
use futures::stream::BoxStream;
use lance::io::WrappingObjectStore;
use object_store::{path::Path, *};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

pub(super) async fn commit(
    dataset: &mut Dataset,
    results: Vec<IndexSegmentResult>,
    options: &OptimizeOptions,
) -> lance::Result<()> {
    // Restore the original store so the next commit checks storage again.
    let store = dataset.object_store(None).await?;
    let wrapper: Arc<dyn WrappingObjectStore> = Arc::new(SegmentReads);
    let mut committing = dataset.with_object_store_wrappers([wrapper]);
    lance::index::optimize::commit_optimize_indices(&mut committing, results, options).await?;
    *dataset = committing.with_object_store(store, dataset.store_params().cloned());
    Ok(())
}

#[derive(Debug)]
struct SegmentReads;

impl WrappingObjectStore for SegmentReads {
    fn wrap(&self, _: &str, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Store {
            inner,
            pending: Mutex::default(),
        })
    }

    fn wrap_paginated(
        &self,
        _: &str,
        original: Arc<dyn list::PaginatedListStore>,
    ) -> Option<Arc<dyn list::PaginatedListStore>> {
        Some(original)
    }

    fn wrap_external_blob(
        &self,
        _: &str,
        original: Arc<dyn ObjectStore>,
        _: Arc<dyn ObjectStore>,
    ) -> Arc<dyn ObjectStore> {
        original
    }
}

#[derive(Debug)]
struct Store {
    inner: Arc<dyn ObjectStore>,
    pending: Mutex<HashMap<Path, GetResult>>,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SegmentReads({})", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        if path.filename() != Some("index.idx")
            || !path.as_ref().contains("/_indices/")
            || options.head
            || options.version.is_some()
            || options.range.is_some()
            || options.if_match.is_some()
            || options.if_none_match.is_some()
            || options.if_modified_since.is_some()
            || options.if_unmodified_since.is_some()
            || !options.extensions.is_empty()
        {
            return self.inner.get_opts(path, options).await;
        }
        let pending = || self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(result) = pending().remove(path) {
            return Ok(result);
        }
        let result = self.inner.get_opts(path, options).await?;
        // At most 4 MiB of small complete files awaiting a second open.
        if result.meta.size > 64 * 1024
            || result.range != (0..result.meta.size)
            || pending().len() >= 64
        {
            return Ok(result);
        }
        let meta = result.meta.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let bytes = result.bytes().await?;
        let replay = || GetResult {
            payload: GetResultPayload::Stream(Box::pin(futures::stream::iter([Ok(bytes.clone())]))),
            meta: meta.clone(),
            range: 0..meta.size,
            attributes: attributes.clone(),
            extensions: extensions.clone(),
        };
        if bytes.len() as u64 == meta.size {
            let mut held = pending();
            if held.len() < 64 {
                held.insert(path.clone(), replay());
            }
        }
        Ok(replay())
    }

    async fn get_ranges(
        &self,
        path: &Path,
        ranges: &[std::ops::Range<u64>],
    ) -> Result<Vec<axum::body::Bytes>> {
        self.inner.get_ranges(path, ranges).await
    }

    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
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
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}
