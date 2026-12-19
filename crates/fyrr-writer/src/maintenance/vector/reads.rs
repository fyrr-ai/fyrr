//! Lance 15 opens index.idx twice in vector_segment_contract, once for the
//! format and once for the metric and type. Give both opens the same bytes
//! of the immutable segment. Opening the segment for its partition count
//! also reads the same file several times. Give that open its own fresh bytes.
use super::{Dataset, IndexSegmentResult, OptimizeOptions};
use futures::stream::BoxStream;
use lance::io::WrappingObjectStore;
use object_store::{path::Path, *};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Weak};

type Files = Mutex<HashMap<Path, GetResult>>;

pub(crate) async fn partition_count(
    dataset: &Dataset,
    column: &str,
    index: &lance::table::format::IndexMetadata,
) -> lance::Result<usize> {
    use lance::index::DatasetIndexInternalExt;
    use lance_index::metrics::NoOpMetricsCollector;

    // Lance may cache the opened index and its store. Drop the bytes
    // when this open finishes, even if the cached index outlives it.
    let files = Arc::default();
    let wrapper: Arc<dyn WrappingObjectStore> =
        Arc::new(SegmentReads(Some(Arc::downgrade(&files))));
    let segment = dataset
        .with_object_store_wrappers([wrapper])
        .open_vector_index(column, &index.uuid, &NoOpMetricsCollector)
        .await?;
    Ok(segment.total_partitions())
}

pub(super) async fn commit(
    dataset: &mut Dataset,
    results: Vec<IndexSegmentResult>,
    options: &OptimizeOptions,
) -> lance::Result<()> {
    // Restore the original store so the next commit checks storage again.
    let store = dataset.object_store(None).await?;
    let wrapper: Arc<dyn WrappingObjectStore> = Arc::new(SegmentReads(None));
    let mut committing = dataset.with_object_store_wrappers([wrapper]);
    lance::index::optimize::commit_optimize_indices(&mut committing, results, options).await?;
    *dataset = committing.with_object_store(store, dataset.store_params().cloned());
    Ok(())
}

#[derive(Debug)]
struct SegmentReads(Option<Weak<Files>>);

impl WrappingObjectStore for SegmentReads {
    fn wrap(&self, _: &str, inner: Arc<dyn ObjectStore>) -> Arc<dyn ObjectStore> {
        Arc::new(Store {
            inner,
            pending: Arc::default(),
            opening: self.0.clone(),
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
    pending: Arc<Files>,
    opening: Option<Weak<Files>>,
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
        let files = match &self.opening {
            None => self.pending.clone(),
            Some(opening) => match opening.upgrade() {
                Some(files) => files,
                None => return self.inner.get_opts(path, options).await,
            },
        };
        let pending = || files.lock().unwrap_or_else(|e| e.into_inner());
        let cached = pending().remove(path);
        let result = match cached {
            // Validation opens twice. Release its slot after the second
            // open. When counting partitions, keep replaying until done.
            Some(result) if self.opening.is_none() => return Ok(result),
            Some(result) => result,
            None => self.inner.get_opts(path, options).await?,
        };
        // At most 4 MiB of small complete files per operation.
        if result.meta.size > 64 * 1024
            || result.range != (0..result.meta.size)
            || pending().len() >= 64
        {
            return Ok(result);
        }
        let meta = result.meta.clone();
        let attributes = result.attributes.clone();
        let extensions = result.extensions.clone();
        let replay = |body| GetResult {
            payload: GetResultPayload::Stream(Box::pin(futures::stream::iter([body]))),
            meta: meta.clone(),
            range: 0..meta.size,
            attributes: attributes.clone(),
            extensions: extensions.clone(),
        };
        let bytes = match result.bytes().await {
            Ok(bytes) => bytes,
            // Preserve Lance's separate retry for a failed response body.
            Err(error) if self.opening.is_some() => return Ok(replay(Err(error))),
            Err(error) => return Err(error),
        };
        if bytes.len() as u64 == meta.size {
            let mut held = pending();
            if held.len() < 64 {
                held.insert(path.clone(), replay(Ok(bytes.clone())));
            }
        }
        Ok(replay(Ok(bytes)))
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
