//! Making what a writer observed, flushed or deleted durable before it is
//! referenced, and the conditional deletes of control objects.

use super::stores::{namespace_store, open_local, s3_namespace_store};
#[cfg(feature = "test-store")]
use super::test_store;
use super::{StorageError, conditional, diagnostics, local};
use fyrr_core::config::{Config, StorageBackend};
use object_store::{ObjectStore, path::Path};
use std::sync::Arc;

/// Persist immutable native files before publishing a contract that names them.
/// S3 already completes each upload before returning; local Lance rename does
/// not flush file contents or parent directory entries.
///
/// Lance's `local_fsync` storage option does not replace this:
/// - It flushes only the directories Lance creates. A directory made by a
///   writer killed before its flush is never flushed again; this flushes
///   every directory from each file up to the storage root, every time.
/// - It does not check a file's size against the envelope that names it.
/// - `durability_syncs` observes fyrr's flushes through `FYRR_TEST_SYNC_LOG`,
///   not Lance's.
/// - It flushes every object Lance writes. With it instead of this, the
///   `prepare-once` scenario's three publications took 239, 423 and 144
///   fsyncs instead of 84, 272 and 89; a connector page about as many (#779).
pub async fn persist_native_files(
    config: &Config,
    files: Vec<fyrr_core::envelope::FileRef>,
) -> Result<(), StorageError> {
    let Some(StorageBackend::Local { root }) = config.storage.backend() else {
        return Ok(());
    };
    if files.is_empty() {
        return Ok(());
    }
    let namespace = config.namespace.name.clone();
    tokio::task::spawn_blocking(move || {
        let store = open_local(&root)?;
        let dataset = store
            .root()
            .clone()
            .join("namespaces")
            .join(namespace.as_str())
            .join("dataset.lance");
        store
            .persist_native(&dataset, &files)
            .map_err(|_| StorageError::StorageUnavailable)
    })
    .await
    .map_err(|_| StorageError::StorageUnavailable)?
}

/// Makes durable what a writer observed before it publishes a reference to
/// it. Call `persist` after the observation and before the dependent write:
/// a head naming a manifest whose envelopes a worker wrote, a cursor advanced
/// because an envelope exists, an envelope recording the head it was based on.
///
/// A local writer acknowledges an object after flushing its directory, but
/// the name is visible earlier, so a reader can observe an object that a
/// power loss would still remove. S3 shows only durable objects.
#[derive(Debug, Clone)]
pub struct ObservedDurability(Option<(local::LocalStore, Path)>);

impl ObservedDurability {
    pub async fn persist(&self) -> Result<(), StorageError> {
        if let Some((store, namespace)) = &self.0 {
            store
                .persist_control(namespace.clone())
                .await
                .map_err(|_| StorageError::StorageUnavailable)?;
        }
        Ok(())
    }
}

pub fn observed_durability(config: &Config) -> Result<ObservedDurability, StorageError> {
    let Some(StorageBackend::Local { root }) = config.storage.backend() else {
        return Ok(ObservedDurability(None));
    };
    let store = open_local(&root)?;
    let namespace = store
        .root()
        .clone()
        .join("namespaces")
        .join(config.namespace.name.as_str());
    Ok(ObservedDurability(Some((store, namespace))))
}

/// Explicit durability scope for maintenance and purge deletions.
/// Call `finish` before reporting cleanup success. Dropping an unfinished scope
/// may leave retired files after a crash; subsequent cleanup can remove them.
#[derive(Debug)]
pub struct CleanupDurability(Option<local::LocalStore>);

impl CleanupDurability {
    pub async fn finish(&self) -> Result<(), StorageError> {
        if let Some(store) = &self.0 {
            store
                .finish_cleanup()
                .await
                .map_err(|_| StorageError::StorageUnavailable)?;
        }
        Ok(())
    }
}

pub fn cleanup_namespace_store(
    config: &Config,
) -> Result<(Arc<dyn ObjectStore>, Path, CleanupDurability), StorageError> {
    if let Some(StorageBackend::Local { root }) = config.storage.backend() {
        let local = open_local(&root)?.cleanup_batch();
        let root = local
            .root()
            .clone()
            .join("namespaces")
            .join(config.namespace.name.as_str());
        let store: Arc<dyn ObjectStore> = Arc::new(local.clone());
        #[cfg(feature = "test-store")]
        let store = test_store::boundary::wrap(store);
        return Ok((
            diagnostics::wrap(store, true, &root),
            root,
            CleanupDurability(Some(local)),
        ));
    }
    let (store, root) = namespace_store(config)?;
    Ok((store, root, CleanupDurability(None)))
}

/// Whether the namespace's store honors conditional deletion, checked without
/// deleting anything. A local store always does.
pub async fn conditional_delete_supported(config: &Config) -> object_store::Result<()> {
    match config.storage.backend() {
        Some(StorageBackend::Local { .. }) => Ok(()),
        Some(StorageBackend::S3 { .. }) => {
            let (store, root, client) =
                s3_namespace_store(config).map_err(|_| object_store::Error::Generic {
                    store: "fyrr namespace head",
                    source: "conditional head deletion failed".into(),
                })?;
            conditional::probe(&store, &client, &root).await
        }
        None => Err(object_store::Error::Generic {
            store: "fyrr namespace head",
            source: "conditional head deletion failed".into(),
        }),
    }
}

/// Makes the removal of the namespace's object `file` durable where a deletion
/// that stopped part way may have left it in the page cache: on local storage,
/// the object's directory is synced when the object is not in it. An S3 delete
/// is durable once answered.
pub async fn sync_removed(config: &Config, file: &str) -> object_store::Result<()> {
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store =
                local::LocalStore::open(&root).map_err(|_| object_store::Error::Generic {
                    store: "fyrr namespace",
                    source: "the local storage root did not open".into(),
                })?;
            let path = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            store
                .sync_absent(file.split('/').fold(path, Path::join))
                .await
        }
        _ => Ok(()),
    }
}

/// Makes durable the removals under the namespace's root that a deletion which
/// stopped part way may have left in the page cache: on local storage every
/// directory below the root is synced, deepest first, and the empty ones are
/// removed. An S3 delete is durable once answered, and S3 has no directories.
pub async fn settle_directories(config: &Config) -> object_store::Result<()> {
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store =
                local::LocalStore::open(&root).map_err(|_| object_store::Error::Generic {
                    store: "fyrr namespace",
                    source: "the local storage root did not open".into(),
                })?;
            let path = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            store.settle_directories(path).await
        }
        _ => Ok(()),
    }
}

/// Delete only the current object `file` of the namespace (a path below its
/// root: `head.json`, the deletion fence or a cursor) matching the holder's CAS token. S3 deletes the current key
/// without versionId so an older object cannot revive.
pub async fn delete_if_match(
    config: &Config,
    file: &str,
    expected: &object_store::UpdateVersion,
) -> object_store::Result<()> {
    let failure = || object_store::Error::Generic {
        store: "fyrr namespace head",
        source: "conditional head deletion failed".into(),
    };
    let tag = expected.e_tag.as_deref().ok_or_else(failure)?;
    match config.storage.backend() {
        Some(StorageBackend::Local { root }) => {
            let store = local::LocalStore::open(&root).map_err(|_| failure())?;
            let path = store
                .root()
                .clone()
                .join("namespaces")
                .join(config.namespace.name.as_str());
            let path = file.split('/').fold(path, Path::join);
            let deletion = diagnostics::observe(
                "DELETE_CONDITIONAL",
                &path,
                true,
                store.delete_if_match(path.clone(), tag.to_owned()),
            );
            #[cfg(feature = "test-store")]
            {
                test_store::boundary::conditional_delete(&path, tag, deletion).await
            }
            #[cfg(not(feature = "test-store"))]
            {
                deletion.await
            }
        }
        Some(StorageBackend::S3 { .. }) => {
            let (store, root, client) = s3_namespace_store(config).map_err(|_| failure())?;
            conditional::delete_file(&store, &client, &root, file, tag).await
        }
        None => Err(failure()),
    }
}
