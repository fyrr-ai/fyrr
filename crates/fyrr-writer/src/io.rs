//! Reads of published generations and bounded storage operations.
use crate::{Result, WriterError};
use futures::{StreamExt, stream::FuturesUnordered};
use fyrr_core::{
    config::Config,
    connector::ConnectorBatch,
    directory::DirectorySnapshot,
    envelope::PreparedEnvelope,
    identity::{IdentityArtifact, IdentityInput},
    limits::{Json, digest_json},
    publication::{GenerationPointer, PolicyArtifact, ServingHead},
};
use fyrr_reader::artifact;
use fyrr_storage::namespace_store;
use object_store::{ObjectStore, ObjectStoreExt, path::Path};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

/// The envelope `id` of the log, read by its ID: none when it is not there,
/// [`WriterError::PublicationInvalid`] when it does not parse or holds another.
pub(crate) async fn stored_link(
    store: &dyn ObjectStore,
    root: &Path,
    id: &str,
) -> Result<Option<PreparedEnvelope>> {
    Ok(stored_link_bytes(store, root, id).await?.map(|(e, _)| e))
}

pub(crate) async fn stored_link_bytes(
    store: &dyn ObjectStore,
    root: &Path,
    id: &str,
) -> Result<Option<(PreparedEnvelope, impl AsRef<[u8]>)>> {
    let path = root.clone().join("envelopes").join(format!("{id}.json"));
    let object = match store.get(&path).await {
        Ok(object) => object,
        Err(object_store::Error::NotFound { .. }) => return Ok(None),
        Err(_) => return Err(WriterError::StorageUnavailable),
    };
    let bytes = object
        .bytes()
        .await
        .map_err(|_| WriterError::StorageUnavailable)?;
    match fyrr_core::parse_contract::<PreparedEnvelope>(&bytes) {
        Ok(envelope) if envelope.envelope_id == id => Ok(Some((envelope, bytes))),
        _ => Err(WriterError::PublicationInvalid),
    }
}

fn checked_digest<T: fyrr_core::Contract>(
    value: T,
    digest: &str,
    invalid: WriterError,
) -> Result<T> {
    if digest_json(&value, Json::Contract) != digest {
        return Err(invalid);
    }
    Ok(value)
}

/// Connector batches use the SDK version. Accept what parses without applying
/// the writer's rewrite rule to fields the connector may have added.
pub(crate) async fn member_batch(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    object: &str,
    digest: &str,
) -> Result<ConnectorBatch> {
    let path = fyrr_storage::object_path(root, object);
    let batch = crate::secrets::read(config, store, &path, crate::secrets::SEAL_MAX).await?;
    checked_digest(batch, digest, WriterError::MembershipSnapshotInvalid)
}

/// Check the writer version before the digest, which may cover unknown fields.
pub(crate) async fn permission_input(
    store: &dyn ObjectStore,
    root: &Path,
    input: &IdentityInput,
) -> Result<PreparedEnvelope> {
    let path = fyrr_storage::object_path(root, &input.object);
    let envelope: PreparedEnvelope = fyrr_storage::read_contract(store, &path).await?;
    crate::lease::rewritten::<PreparedEnvelope>(envelope.schema_version)?;
    checked_digest(
        envelope,
        &input.digest,
        WriterError::PermissionSnapshotInvalid,
    )
}

pub(crate) async fn directory_snapshot(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    input: &IdentityInput,
) -> Result<DirectorySnapshot> {
    let path = fyrr_storage::object_path(root, &input.object);
    let snapshot: DirectorySnapshot =
        crate::secrets::read(config, store, &path, crate::secrets::DIRECTORY_READ_MAX).await?;
    crate::lease::rewritten::<DirectorySnapshot>(snapshot.schema_version)?;
    checked_digest(
        snapshot,
        &input.digest,
        WriterError::DirectorySnapshotInvalid,
    )
}

/// The bytes of the identity or policy object a head names, as stored. One that
/// is gone or does not match its digest is `authorization_unavailable`, as for
/// a reader; another storage failure keeps its own code.
pub(crate) async fn named_bytes(
    store: &dyn ObjectStore,
    root: &Path,
    pointer: &GenerationPointer,
) -> Result<impl AsRef<[u8]> + use<>> {
    let path = fyrr_storage::object_path(root, &pointer.object);
    let object = match store.get(&path).await {
        Err(object_store::Error::NotFound { .. }) => {
            return Err(WriterError::AuthorizationUnavailable);
        }
        got => got?,
    };
    let bytes = object.bytes().await?;
    if fyrr_core::limits::digest(&bytes) != pointer.digest {
        return Err(WriterError::AuthorizationUnavailable);
    }
    Ok(bytes)
}

/// Keep the incarnation and the generation pointer together. Callers preparing
/// to rewrite a policy still use the uncached read in `rewritable_policy`.
pub(crate) async fn policy_in(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
) -> Result<Arc<PolicyArtifact>> {
    Ok(artifact(config, store, root, &head.incarnation, &head.policy).await?)
}

pub(crate) async fn identity_in(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
) -> Result<Arc<IdentityArtifact>> {
    Ok(artifact(config, store, root, &head.incarnation, &head.identity).await?)
}

/// Keep the worker's view in the same publication as the identity it describes.
pub(crate) fn bind_identity(head: &mut ServingHead, identity: &IdentityArtifact) {
    head.schema_version = <ServingHead as fyrr_core::Contract>::VERSION;
    head.writes.get_or_insert_default();
    head.hashing_key_mac.clone_from(&identity.hashing_key_mac);
    head.recovering = identity.closed().is_some();
}

pub(crate) fn check_hashing_key(config: &Config, mac: Option<&str>) -> Result<()> {
    if let Some(published) = mac
        && !fyrr_storage::hashing_key_matches(config, published)?
    {
        return Err(WriterError::HashingKeyMismatch);
    }
    Ok(())
}

pub(crate) async fn policy(config: &Config, head: &ServingHead) -> Result<Arc<PolicyArtifact>> {
    let (store, root) = namespace_store(config)?;
    policy_in(config, store.as_ref(), &root, head).await
}

pub(crate) async fn identity(config: &Config, head: &ServingHead) -> Result<Arc<IdentityArtifact>> {
    let (store, root) = namespace_store(config)?;
    let identity = identity_in(config, store.as_ref(), &root, head).await?;
    check_hashing_key(config, identity.hashing_key_mac.as_deref())?;
    Ok(identity)
}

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

pub(crate) async fn remove(store: &dyn ObjectStore, path: &Path) -> Result<()> {
    match store.delete(path).await {
        Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

/// Deletes `paths` one request each, [`CONCURRENCY`] at a time as [`bounded`]
/// runs them, each after a check of `lease`: once the lease is lost no delete
/// starts, and after a failure the admitted ones still finish. One that is not
/// there is gone. Returns how many are gone.
pub(crate) async fn delete_held(
    lease: &crate::lease::LeaseGuard,
    store: &dyn ObjectStore,
    paths: Vec<Path>,
) -> Result<usize> {
    let gone = bounded(paths, |path| async move {
        lease.check().await?;
        remove(store, &path).await
    })
    .await?;
    Ok(gone.len())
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
    use fyrr_storage::hooked::Hooked;
    use std::sync::atomic::AtomicUsize;

    /// A namespace lease on local storage, and its temporary root directory.
    async fn held() -> (
        Arc<crate::lease::LeaseGuard>,
        fyrr_test_support::temp::TempDir,
    ) {
        let (config, root) = crate::lease::tests::local_config("held-delete");
        crate::lease::tests::put_head(&config).await;
        (
            crate::lease::LeaseGuard::acquire(&config).await.unwrap(),
            root,
        )
    }

    /// `count` objects in memory, and their paths.
    async fn objects(count: usize) -> (Arc<dyn ObjectStore>, Vec<Path>) {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let paths: Vec<_> = (0..count)
            .map(|i| Path::from(format!("o/{i:03}")))
            .collect();
        for path in &paths {
            inner.put(path, "x".into()).await.unwrap();
        }
        (inner, paths)
    }

    /// How many of `paths` are still there.
    async fn left(inner: &dyn ObjectStore, paths: &[Path]) -> usize {
        let mut left = 0;
        for path in paths {
            left += usize::from(inner.head(path).await.is_ok());
        }
        left
    }

    /// A held delete of 130 objects deletes every one, each with a request of
    /// its own (a delete is a `delete_stream` of one key): the lease is checked
    /// before each.
    #[tokio::test]
    async fn a_held_delete_deletes_each_object_with_one_request() {
        let (lease, root) = held().await;
        let (inner, paths) = objects(130).await;
        let requests = Arc::new(AtomicUsize::new(0));
        let counted = requests.clone();
        let store = Hooked::new(inner.clone()).on_delete_stream(move |inner, locations| {
            counted.fetch_add(1, Ordering::SeqCst);
            inner.delete_stream(locations)
        });
        assert_eq!(delete_held(&lease, &store, paths.clone()).await, Ok(130));
        assert_eq!(left(inner.as_ref(), &paths).await, 0);
        assert_eq!(requests.load(Ordering::SeqCst), 130);
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).ok();
    }

    /// Once the lease is lost no held delete starts: of 70 objects, a lease lost
    /// after the first delete sees only the deletes admitted before it done, at
    /// most [`CONCURRENCY`], and the delete fails.
    #[tokio::test]
    async fn a_held_delete_starts_none_once_the_lease_is_lost() {
        let (lease, root) = held().await;
        let (inner, paths) = objects(70).await;
        let (first, holder) = (Arc::new(AtomicBool::new(true)), lease.clone());
        let store = Hooked::new(inner.clone()).on_delete(move |inner, location| {
            let (first, holder) = (first.clone(), holder.clone());
            async move {
                inner.delete(&location).await?;
                if first.swap(false, Ordering::SeqCst) {
                    holder.release().await.unwrap();
                }
                Ok(location)
            }
        });
        assert_eq!(
            delete_held(&lease, &store, paths.clone()).await,
            Err(WriterError::LeaseLost)
        );
        let deleted = paths.len() - left(inner.as_ref(), &paths).await;
        assert!((1..=CONCURRENCY).contains(&deleted), "{deleted} deleted");
        std::fs::remove_dir_all(root).ok();
    }

    /// A failed held delete lets the admitted ones finish: of 70 objects whose
    /// first fails once the others are done, only that one is left, and the
    /// error is returned.
    #[tokio::test]
    async fn a_failed_held_delete_lets_the_admitted_ones_finish() {
        let (lease, root) = held().await;
        let (inner, paths) = objects(70).await;
        let (done, others) = (
            Arc::new(AtomicUsize::new(0)),
            Arc::new(tokio::sync::Notify::new()),
        );
        let store = Hooked::new(inner.clone()).on_delete(move |inner, location| {
            let (done, others) = (done.clone(), others.clone());
            async move {
                if location.as_ref() == "o/000" {
                    // Fails after the others, or after a second when none follow.
                    let _ =
                        tokio::time::timeout(std::time::Duration::from_secs(1), others.notified())
                            .await;
                    return Err(object_store::Error::Generic {
                        store: "test",
                        source: "locked".into(),
                    });
                }
                inner.delete(&location).await?;
                if done.fetch_add(1, Ordering::SeqCst) + 1 == 69 {
                    others.notify_one();
                }
                Ok(location)
            }
        });
        assert_eq!(
            delete_held(&lease, &store, paths.clone()).await,
            Err(WriterError::StorageUnavailable)
        );
        assert_eq!(left(inner.as_ref(), &paths).await, 1);
        lease.release().await.unwrap();
        std::fs::remove_dir_all(root).ok();
    }

    /// A failed delete starts no more: the paths after it stay, and the error
    /// is returned; one that is not there counts as gone.
    #[tokio::test]
    async fn a_failed_delete_starts_no_more() {
        let inner: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let paths: Vec<_> = (0..6).map(|i| Path::from(format!("o/{i}"))).collect();
        for path in &paths[1..] {
            inner.put(path, "x".into()).await.unwrap();
        }
        let store = fyrr_storage::hooked::Hooked::new(inner.clone()).on_delete(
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
        let store = fyrr_storage::hooked::Hooked::new(inner).on_delete_stream(|_, locations| {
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
