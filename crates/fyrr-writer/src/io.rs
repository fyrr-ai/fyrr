//! Bound independent store operations and drain admitted work before releasing authority.
use crate::{Result, WriterError};
use futures::{StreamExt, stream::FuturesUnordered};
use object_store::{ObjectStore, path::Path};
use std::future::Future;

pub(crate) const CONCURRENCY: usize = 8;
/// The objects a caller deletes between two checks of its lease, fence or head:
/// one request on S3 (`DeleteObjects`), and the 64 deletes of a revocation
/// boundary.
pub(crate) const DELETE_CHUNK: usize = 64;

/// Deletes `paths` through `delete_stream`, and returns how many are gone; one
/// that is not there is gone too. Like [`bounded`], it joins every delete it
/// started before it returns the first error.
pub(crate) async fn delete_all(
    store: &dyn ObjectStore,
    paths: impl IntoIterator<Item = Path>,
) -> Result<usize> {
    let paths: Vec<_> = paths.into_iter().map(Ok).collect();
    let mut results = store.delete_stream(futures::stream::iter(paths).boxed());
    let (mut gone, mut failure) = (0, None);
    while let Some(result) = results.next().await {
        match result {
            Ok(_) | Err(object_store::Error::NotFound { .. }) => gone += 1,
            Err(_) => {
                failure.get_or_insert(WriterError::StorageUnavailable);
            }
        }
    }
    match failure {
        Some(error) => Err(error),
        None => Ok(gone),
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
