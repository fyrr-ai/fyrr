//! The object store of a test that intercepts one call: every method passes
//! through to the store it wraps, except a `get_opts`, a `put_opts`, a delete
//! or a `list` the test hooks. A hook gets the wrapped store and the call's arguments. `get_ranges`
//! is deliberately not forwarded: the trait's default reads each range through
//! `get_opts`, so the `on_get` hook sees ranged reads too.
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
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
type PutMultipart = dyn Fn(
        Arc<dyn ObjectStore>,
        Path,
        PutMultipartOptions,
    ) -> BoxFuture<'static, Result<Box<dyn MultipartUpload>>>
    + Send
    + Sync;
type Delete = dyn Fn(Arc<dyn ObjectStore>, Path) -> BoxFuture<'static, Result<Path>> + Send + Sync;
type DeleteStream = dyn Fn(Arc<dyn ObjectStore>, BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>>
    + Send
    + Sync;
type List = dyn Fn(Arc<dyn ObjectStore>, Option<Path>) -> BoxFuture<'static, Result<Vec<ObjectMeta>>>
    + Send
    + Sync;
type ListWithOffset = dyn Fn(Arc<dyn ObjectStore>, Option<Path>, Path) -> BoxStream<'static, Result<ObjectMeta>>
    + Send
    + Sync;
type ListWithDelimiter = dyn Fn(Arc<dyn ObjectStore>, Option<Path>) -> BoxFuture<'static, Result<ListResult>>
    + Send
    + Sync;

pub struct Hooked {
    inner: Arc<dyn ObjectStore>,
    get: Option<Box<Get>>,
    put: Option<Box<Put>>,
    put_multipart: Option<Box<PutMultipart>>,
    delete: Option<Arc<Delete>>,
    delete_stream: Option<Box<DeleteStream>>,
    list: Option<Box<List>>,
    list_with_offset: Option<Box<ListWithOffset>>,
    list_with_delimiter: Option<Box<ListWithDelimiter>>,
}

impl Hooked {
    pub fn new(inner: Arc<dyn ObjectStore>) -> Self {
        Self {
            inner,
            get: None,
            put: None,
            put_multipart: None,
            delete: None,
            delete_stream: None,
            list: None,
            list_with_offset: None,
            list_with_delimiter: None,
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
    #[must_use]
    pub fn on_put_multipart<F>(
        mut self,
        hook: impl Fn(Arc<dyn ObjectStore>, Path, PutMultipartOptions) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Result<Box<dyn MultipartUpload>>> + Send + 'static,
    {
        self.put_multipart = Some(Box::new(move |inner, location, options| {
            Box::pin(hook(inner, location, options))
        }));
        self
    }
    /// Each path of a `delete_stream` goes through `hook`, one at a time and
    /// in order, in place of the wrapped store's own `delete_stream`.
    #[must_use]
    pub fn on_delete<F>(
        mut self,
        hook: impl Fn(Arc<dyn ObjectStore>, Path) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Result<Path>> + Send + 'static,
    {
        self.delete = Some(Arc::new(move |inner, location| {
            Box::pin(hook(inner, location))
        }));
        self
    }
    /// A `delete_stream` goes to `hook` whole, as its requests are: one that
    /// answers a batch with one error.
    #[must_use]
    pub fn on_delete_stream(
        mut self,
        hook: impl Fn(
            Arc<dyn ObjectStore>,
            BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.delete_stream = Some(Box::new(hook));
        self
    }
    /// A `list` answers what `hook` lists, whole.
    #[must_use]
    pub fn on_list<F>(
        mut self,
        hook: impl Fn(Arc<dyn ObjectStore>, Option<Path>) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Result<Vec<ObjectMeta>>> + Send + 'static,
    {
        self.list = Some(Box::new(move |inner, prefix| Box::pin(hook(inner, prefix))));
        self
    }
    /// A `list_with_offset` goes through `hook`.
    #[must_use]
    pub fn on_list_with_offset(
        mut self,
        hook: impl Fn(
            Arc<dyn ObjectStore>,
            Option<Path>,
            Path,
        ) -> BoxStream<'static, Result<ObjectMeta>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        self.list_with_offset = Some(Box::new(hook));
        self
    }
    /// A `list_with_delimiter` goes through `hook`.
    #[must_use]
    pub fn on_list_with_delimiter<F>(
        mut self,
        hook: impl Fn(Arc<dyn ObjectStore>, Option<Path>) -> F + Send + Sync + 'static,
    ) -> Self
    where
        F: Future<Output = Result<ListResult>> + Send + 'static,
    {
        self.list_with_delimiter =
            Some(Box::new(move |inner, prefix| Box::pin(hook(inner, prefix))));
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
        match &self.put_multipart {
            Some(hook) => hook(self.inner.clone(), location.clone(), options).await,
            None => self.inner.put_multipart_opts(location, options).await,
        }
    }
    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        if let Some(hook) = &self.delete_stream {
            return hook(self.inner.clone(), locations);
        }
        let Some(hook) = self.delete.clone() else {
            return self.inner.delete_stream(locations);
        };
        let inner = self.inner.clone();
        locations
            .then(move |location| {
                let (hook, inner) = (hook.clone(), inner.clone());
                async move { hook(inner, location?).await }
            })
            .boxed()
    }
    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        match &self.list {
            Some(hook) => futures::stream::once(hook(self.inner.clone(), prefix.cloned()))
                .map_ok(|listed| futures::stream::iter(listed.into_iter().map(Ok)))
                .try_flatten()
                .boxed(),
            None => self.inner.list(prefix),
        }
    }
    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        match &self.list_with_offset {
            Some(hook) => hook(self.inner.clone(), prefix.cloned(), offset.clone()),
            None => self.inner.list_with_offset(prefix, offset),
        }
    }
    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        match &self.list_with_delimiter {
            Some(hook) => hook(self.inner.clone(), prefix.cloned()).await,
            None => self.inner.list_with_delimiter(prefix).await,
        }
    }
    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}
