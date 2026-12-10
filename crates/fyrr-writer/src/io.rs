//! Bound independent store operations and drain admitted work before releasing authority.
use crate::{Result, WriterError};
use futures::{StreamExt, stream::FuturesUnordered};
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub(crate) const CONCURRENCY: usize = 8;
/// The objects a caller deletes between two checks of its lease, fence or head:
/// one request on S3 (`DeleteObjects`), and the 64 deletes of a revocation
/// boundary.
pub(crate) const DELETE_CHUNK: usize = 64;

/// Deletes `paths` through `delete_stream`, and returns how many are gone; one
/// that is not there is gone too. A `NotFound` of many keys (on S3 a
/// `DeleteObjects` answered 404, whose path joins the keys) is an error. One of a
/// single key is the same answer for a request of that key alone, so it counts
/// only once a `head` of the key answers `NotFound` too. After the first error
/// it starts no more deletes, joins the ones in flight, and returns that error.
pub(crate) async fn delete_all(
    store: &dyn ObjectStore,
    paths: impl IntoIterator<Item = Path>,
) -> Result<usize> {
    let failed = Arc::new(AtomicBool::new(false));
    let paths: Vec<_> = paths.into_iter().collect();
    let keys: std::collections::HashMap<String, Path> = paths
        .iter()
        .map(|path| (path.to_string(), path.clone()))
        .collect();
    let open = failed.clone();
    let paths = futures::stream::iter(paths)
        .take_while(move |_| std::future::ready(!open.load(Ordering::Relaxed)))
        .map(Ok)
        .boxed();
    let mut results = store.delete_stream(paths);
    let mut gone = 0;
    while let Some(result) = results.next().await {
        match result {
            Ok(_) => gone += 1,
            Err(object_store::Error::NotFound { path, .. }) if keys.contains_key(&path) => {
                match store.head(&keys[&path]).await {
                    Err(object_store::Error::NotFound { .. }) => gone += 1,
                    _ => failed.store(true, Ordering::Relaxed),
                }
            }
            Err(_) => failed.store(true, Ordering::Relaxed),
        }
    }
    if failed.load(Ordering::Relaxed) {
        return Err(WriterError::StorageUnavailable);
    }
    Ok(gone)
}

/// [`delete_all`] of `paths`, [`DELETE_CHUNK`] at a time, each chunk after a check
/// of `lease`. Returns how many are gone.
pub(crate) async fn delete_held(
    lease: &crate::lease::LeaseGuard,
    store: &dyn ObjectStore,
    paths: Vec<Path>,
) -> Result<usize> {
    let mut paths = paths.into_iter();
    let mut gone = 0;
    loop {
        let chunk: Vec<_> = paths.by_ref().take(DELETE_CHUNK).collect();
        if chunk.is_empty() {
            return Ok(gone);
        }
        lease.check().await?;
        gone += delete_all(store, chunk).await?;
    }
}

pub(crate) async fn bounded<I, F, Fut, T>(items: I, mut operation: F) -> Result<Vec<T>>
where
    I: IntoIterator,
    F: FnMut(I::Item) -> Fut,
    Fut: Future<Output = Result<T>>,
{
    let mut items = items.into_iter();
    let mut pending = FuturesUnordered::new();
    for item in items.by_ref().take(CONCURRENCY) {
        pending.push(operation(item));
    }
    let mut values = Vec::new();
    let mut failure = None;
    while let Some(result) = pending.next().await {
        match result {
            Ok(value) => values.push(value),
            Err(error) => {
                failure.get_or_insert(error);
            }
        }
        // After the first error admit nothing else, but join every admitted
        // mutation. Returning early would release the enclosing lease too soon.
        if failure.is_none()
            && let Some(item) = items.next()
        {
            pending.push(operation(item));
        }
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(values),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::TryStreamExt;

    /// A failed delete starts no more: the paths after it stay, and the error
    /// is returned; one that is not there counts as gone.
    #[tokio::test]
    async fn a_failed_delete_starts_no_more() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let paths: Vec<_> = (0..6).map(|i| Path::from(format!("o/{i}"))).collect();
        for path in &paths[1..] {
            inner.put(path, "x".into()).await.unwrap();
        }
        let store = fyrr_reader::storage::hooked::Hooked::new(inner.clone()).on_delete(
            |inner, location| async move {
                if location.as_ref() == "o/2" {
                    return Err(object_store::Error::Generic {
                        store: "test",
                        source: "refused".into(),
                    });
                }
                inner.delete(&location).await.map(|()| location)
            },
        );
        assert_eq!(delete_all(&store, paths[..2].to_vec()).await, Ok(2));
        assert_eq!(
            delete_all(&store, paths[2..].to_vec()).await,
            Err(WriterError::StorageUnavailable)
        );
        for path in &paths[2..] {
            assert!(inner.head(path).await.is_ok(), "{path}");
        }
    }

    /// A request of many keys that fails with `NotFound` deletes nothing that
    /// counts: it is an error. A `NotFound` of one key is that key gone only
    /// if the key is not there; one that is still there is an error.
    #[tokio::test]
    async fn a_batch_answered_not_found_is_an_error() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        inner.put(&Path::from("o/3"), "x".into()).await.unwrap();
        // As S3 answers a `DeleteObjects` with 404: one error, its path the keys joined.
        let store =
            fyrr_reader::storage::hooked::Hooked::new(inner).on_delete_stream(|_, locations| {
                futures::stream::once(async move {
                    let keys: Vec<String> = locations
                        .map_ok(|key| key.to_string())
                        .try_collect()
                        .await?;
                    Err::<Path, _>(object_store::Error::NotFound {
                        path: keys.join(","),
                        source: "404".into(),
                    })
                })
                .boxed()
            });
        let batch = |keys: &[&str]| keys.iter().map(|key| Path::from(*key)).collect::<Vec<_>>();
        assert_eq!(
            delete_all(&store, batch(&["o/1", "o/2"])).await,
            Err(WriterError::StorageUnavailable)
        );
        assert_eq!(delete_all(&store, batch(&["o/1"])).await, Ok(1));
        assert_eq!(
            delete_all(&store, batch(&["o/3"])).await,
            Err(WriterError::StorageUnavailable)
        );
    }
}
