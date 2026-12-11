//! LocalFileSystem hides multipart staging names (`name#digits`) from listings.
//! Reap abandoned uploads directly, under the namespace lease, without following
//! symlinks. A live cursor lease protects uploads even with a custom worker timeout.
use crate::{Result, WriterError, lease::LeaseGuard};
use futures::TryStreamExt;
use fyrr_core::config::{Config, StorageBackend};
use fyrr_core::connector::CursorState;
use fyrr_reader::storage::{namespace_store, read_contract};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};

// The default worker timeout. Recent files remain protected after a crash;
// live cursor leases additionally protect workers with longer timeouts.
const MIN_AGE: Duration = Duration::from_secs(600);

async fn uploading(config: &Config) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    let mut cursors = store.list(Some(&root.join("cursors")));
    while let Some(meta) = cursors.try_next().await? {
        let cursor: CursorState = match read_contract(store.as_ref(), &meta.location).await {
            Ok(cursor) => cursor,
            // One that does not parse may hold a live lease: nothing is reaped.
            Err(fyrr_reader::storage::StorageError::PublicationInvalid) => return Ok(true),
            Err(error) => return Err(error.into()),
        };
        if cursor
            .lease
            .is_some_and(|lease| lease.expires_at > fyrr_core::clock::now())
        {
            return Ok(true);
        }
    }
    Ok(false)
}

pub(crate) async fn plan(config: &Config) -> Result<Vec<PathBuf>> {
    Ok(plan_checked(config).await?.0)
}

pub(super) async fn plan_checked(config: &Config) -> Result<(Vec<PathBuf>, bool)> {
    plan_with_limit(
        config,
        crate::narrow_usize(fyrr_reader::storage::group_max_rows()),
    )
    .await
}

async fn plan_with_limit(config: &Config, max_files: usize) -> Result<(Vec<PathBuf>, bool)> {
    let Some(StorageBackend::Local { root }) = config.storage.backend() else {
        return Ok((Vec::new(), false));
    };
    if uploading(config).await? {
        return Ok((Vec::new(), false));
    }
    let dataset = root
        .join("namespaces")
        .join(&config.namespace.name)
        .join("dataset.lance");
    let limit = config.writer.maintenance.step_max_duration.as_duration();
    tokio::task::spawn_blocking(move || {
        let start = Instant::now();
        let now = std::time::SystemTime::from(fyrr_core::clock::now());
        let mut directories = vec![dataset];
        let mut files = Vec::new();
        while let Some(directory) = directories.pop() {
            let entries = match std::fs::read_dir(&directory) {
                Ok(entries) => entries,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(_) => return Err(WriterError::StorageUnavailable),
            };
            for entry in entries {
                if start.elapsed() >= limit {
                    return Err(WriterError::MaintenanceStepDeadline);
                }
                let entry = entry.map_err(|_| WriterError::StorageUnavailable)?;
                let kind = entry
                    .file_type()
                    .map_err(|_| WriterError::StorageUnavailable)?;
                if kind.is_dir() {
                    directories.push(entry.path());
                } else if kind.is_file()
                    && entry.file_name().to_str().is_some_and(|name| {
                        name.rsplit_once('#').is_some_and(|(base, suffix)| {
                            !base.is_empty()
                                && !suffix.is_empty()
                                && suffix.bytes().all(|byte| byte.is_ascii_digit())
                        })
                    })
                    && old(&entry.path(), now)?
                {
                    if files.len() >= max_files {
                        return Ok((files, true));
                    }
                    files.push(entry.path());
                }
            }
        }
        Ok((files, false))
    })
    .await
    .map_err(|_| WriterError::StorageUnavailable)?
}

fn old(path: &std::path::Path, now: SystemTime) -> Result<bool> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(_) => return Err(WriterError::StorageUnavailable),
    };
    let modified = metadata
        .modified()
        .map_err(|_| WriterError::StorageUnavailable)?;
    Ok(metadata.is_file() && now.duration_since(modified).is_ok_and(|age| age >= MIN_AGE))
}

/// Removes `path` if it is still old enough, off the runtime: whether it was
/// removed.
async fn remove_old(path: PathBuf) -> Result<bool> {
    tokio::task::spawn_blocking(move || {
        if !old(&path, std::time::SystemTime::from(fyrr_core::clock::now()))? {
            return Ok(false);
        }
        match std::fs::remove_file(path) {
            Ok(()) => Ok(true),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(_) => Err(WriterError::StorageUnavailable),
        }
    })
    .await
    .map_err(|_| WriterError::StorageUnavailable)?
}

pub(crate) async fn remove(
    config: &Config,
    lease: &LeaseGuard,
    files: Vec<PathBuf>,
) -> Result<usize> {
    Ok(remove_checked(config, lease, files).await?.0)
}

pub(super) async fn remove_checked(
    config: &Config,
    lease: &LeaseGuard,
    files: Vec<PathBuf>,
) -> Result<(usize, bool)> {
    if files.is_empty() {
        return Ok((0, true));
    }
    let deadline = super::StepDeadline::start(config);
    let mut removed = 0;
    let mut complete = true;
    let mut timed_out = false;
    'chunks: for chunk in files.chunks(crate::io::DELETE_CHUNK) {
        if deadline.exceeded() {
            complete = false;
            timed_out = true;
            break;
        }
        lease.held_in_storage().await?;
        for path in chunk {
            if deadline.exceeded() {
                complete = false;
                timed_out = true;
                break 'chunks;
            }
            lease.check().await?;
            if uploading(config).await? {
                complete = false;
                break 'chunks;
            }
            if deadline.exceeded() {
                complete = false;
                timed_out = true;
                break 'chunks;
            }
            if remove_old(path.clone()).await? {
                removed += 1;
            }
        }
    }
    if timed_out && removed == 0 {
        return Err(WriterError::MaintenanceStepDeadline);
    }
    Ok((removed, complete))
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::ObjectStoreExt;

    #[tokio::test]
    #[ignore = "diagnostic: repeated cursor discovery during local upload removal"]
    async fn staging_cursor_scan_runtime_io_measurement() {
        let (config, storage) = crate::lease::tests::local_config("staging-io-probe");
        let (store, namespace) = namespace_store(&config).unwrap();
        let mut head: fyrr_core::publication::ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        head.namespace.clone_from(&config.namespace.name);
        head.content = None;
        head.lease = None;
        store
            .put(
                &namespace.clone().join("head.json"),
                fyrr_core::write_contract(&head).into(),
            )
            .await
            .unwrap();
        let mut seed = Vec::new();
        for n in 0..8 {
            let mut cursor: CursorState = serde_json::from_str(include_str!(
                "../../../../fixtures/contracts/connector-cursor/cursor.json"
            ))
            .unwrap();
            cursor.namespace.clone_from(&config.namespace.name);
            cursor.source_id = format!("cursor-{n}");
            seed.push((
                namespace
                    .clone()
                    .join("cursors")
                    .join(format!("cursor-{n}.json")),
                fyrr_core::write_contract(&cursor),
            ));
        }
        fyrr_reader::storage::test_store::seed_local_fixture(&config, seed).unwrap();
        let dataset = storage.join(namespace.as_ref()).join("dataset.lance");
        std::fs::create_dir_all(&dataset).unwrap();
        let old = SystemTime::from(fyrr_core::clock::now()) - Duration::from_secs(1200);
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        for files in [8, 32] {
            let mut paths = Vec::new();
            for n in 0..files {
                let path = dataset.join(format!("retired-{n}#1"));
                std::fs::write(&path, b"retired upload").unwrap();
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&path)
                    .unwrap()
                    .set_times(std::fs::FileTimes::new().set_modified(old))
                    .unwrap();
                paths.push(path);
            }
            let removed = crate::io_probe::measure(
                &format!("staging-remove-{files}-files-8-cursors"),
                remove(&config, &lease, paths),
            )
            .await
            .unwrap();
            assert_eq!(removed, files);
        }
        lease.release().await.unwrap();
        drop(store);
        std::fs::remove_dir_all(storage).unwrap();
    }

    /// `remove` must verify `lease.held_in_storage()` before deleting staging files,
    /// so a storage lease takeover stops deletion even while the local lease is live.
    #[tokio::test]
    async fn remove_checks_held_in_storage_before_deleting_staging_files() {
        let (config, storage) = crate::lease::tests::created("staging-held-storage").await;
        let (store, ns) = namespace_store(&config).unwrap();
        let dataset = storage
            .join("namespaces")
            .join(&config.namespace.name)
            .join("dataset.lance");
        std::fs::create_dir_all(&dataset).unwrap();
        let old = SystemTime::from(fyrr_core::clock::now()) - Duration::from_secs(1200);
        let path = dataset.join("retired-0#1");
        std::fs::write(&path, b"retired upload").unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(old))
            .unwrap();

        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let mut stolen = lease.head().await.unwrap();
        stolen.lease = Some(fyrr_core::publication::Lease {
            holder: format!("holder-{}", "c".repeat(32)),
            epoch: lease.holder().epoch + 1,
            expires_at: fyrr_core::clock::now() + chrono::Duration::minutes(15),
        });
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&stolen).into(),
            )
            .await
            .unwrap();

        assert_eq!(
            remove(&config, &lease, vec![path.clone()]).await,
            Err(WriterError::LeaseLost)
        );
        assert!(
            path.exists(),
            "staging file must not be removed after storage lease takeover"
        );
        let _ = lease.release().await;

        // `plan_with_limit` reports `truncated = true` only when more than `max_files`
        // eligible staging files exist, and `remove_checked` reports `complete = false`
        // when a live upload cursor appears mid-removal (without treating it as a deadline).
        for n in 1..=2 {
            let extra = dataset.join(format!("retired-{n}#1"));
            std::fs::write(&extra, b"retired upload").unwrap();
            std::fs::OpenOptions::new()
                .write(true)
                .open(&extra)
                .unwrap()
                .set_times(std::fs::FileTimes::new().set_modified(old))
                .unwrap();
        }
        let (planned, truncated) = plan_with_limit(&config, 2).await.unwrap();
        assert_eq!(planned.len(), 2);
        assert!(
            truncated,
            "limit + 1 eligible staging files must report truncation"
        );
        let (all_planned, not_truncated) = plan_with_limit(&config, 3).await.unwrap();
        assert_eq!(all_planned.len(), 3);
        assert!(
            !not_truncated,
            "exact limit eligible files must not report truncation"
        );

        let mut head = fyrr_reader::storage::optional_head(&config)
            .await
            .unwrap()
            .unwrap();
        head.lease = None;
        store
            .put(
                &ns.clone().join("head.json"),
                fyrr_core::write_contract(&head).into(),
            )
            .await
            .unwrap();
        let lease = LeaseGuard::acquire(&config).await.unwrap();
        let mut cursor: CursorState = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/connector-cursor/cursor.json"
        ))
        .unwrap();
        cursor.namespace.clone_from(&config.namespace.name);
        cursor.source_id = "active-worker".into();
        cursor.lease = Some(fyrr_core::publication::Lease {
            holder: format!("worker-{}", "1".repeat(32)),
            epoch: 1,
            expires_at: fyrr_core::clock::now() + chrono::Duration::minutes(15),
        });
        store
            .put(
                &ns.join("cursors").join("active-worker.json"),
                fyrr_core::write_contract(&cursor).into(),
            )
            .await
            .unwrap();
        assert_eq!(
            remove_checked(&config, &lease, all_planned).await.unwrap(),
            (0, false),
            "live upload cursor must stop staging removal with complete = false"
        );
        let _ = lease.release().await;
        std::fs::remove_dir_all(storage).unwrap();
    }
}
