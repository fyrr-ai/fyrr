//! The object store of a test that intercepts one call: every method passes
//! through to the store it wraps, except a `get_opts` or a `put_opts` the test
//! hooks. A hook gets the wrapped store and the call's arguments. `get_ranges`
//! is deliberately not forwarded: the trait's default reads each range through
//! `get_opts`, so the `on_get` hook sees ranged reads too.
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use object_store::path::Path;
use object_store::*;
use std::future::Future;
use std::sync::Arc;

type Get = dyn Fn(Arc<dyn ObjectStore>, Path, GetOptions) -> BoxFuture<'static, Result<GetResult>>
    + Send
    + Sync;
type Put = dyn Fn(Arc<dyn ObjectStore>, Path, PutPayload, PutOptions) -> BoxFuture<'static, Result<PutResult>>
    + Send
    + Sync;

pub struct Hooked {
    inner: Arc<dyn ObjectStore>,
    get: Option<Box<Get>>,
    put: Option<Box<Put>>,
}

impl Hooked {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            get: None,
            put: None,
        }
    }
    #[must_use]
    pub fn on_get<F>(
        mut self,
        hook: impl Fn(Arc<dyn ObjectStore>, Path, GetOptions) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Result<GetResult>> + Send + 'static,
    {
        self.get = Some(Box::new(move |inner, location, options| {
            Box::pin(hook(inner, location, options))
        }));
        self
    }
    #[must_use]
    pub fn on_put<F>(
        mut self,
        hook: impl Fn(Arc<dyn ObjectStore>, Path, PutPayload, PutOptions) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Result<PutResult>> + Send + 'static,
    {
        self.put = Some(Box::new(move |inner, location, payload, options| {
            Box::pin(hook(inner, location, payload, options))
        }));
        self
    }
}

impl std::fmt::Debug for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Hooked({})", self.inner)
    }
}
impl std::fmt::Display for Hooked {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "hooked {}", self.inner)
    }
}

#[async_trait::async_trait]
impl ObjectStore for Hooked {
    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        match &self.get {
            Some(hook) => hook(self.inner.clone(), location.clone(), options).await,
            None => self.inner.get_opts(location, options).await,
        }
    }
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        match &self.put {
            Some(hook) => hook(self.inner.clone(), location.clone(), payload, options).await,
            None => self.inner.put_opts(location, payload, options).await,
        }
    }
    async fn put_multipart_opts(
        &self,
        location: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, options).await
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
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
