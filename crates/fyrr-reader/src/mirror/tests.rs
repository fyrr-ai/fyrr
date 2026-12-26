use super::*;

#[tokio::test]
async fn mutable_control_reads_through_native_named_storage_prefix() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-control-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    ));
    let mirror = MirrorStore::new(directory.clone(), 1024).unwrap();
    mirror
        .bind_dataset("s3://bucket/export/dataset.lance/data/ns/dataset.lance")
        .unwrap();
    let original = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("export/dataset.lance/data/ns/head.json");
    original.put(&path, "old".into()).await.unwrap();
    let store = mirror.wrap("control", original.clone());
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "old"
    );
    original.put(&path, "new".into()).await.unwrap();
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "new"
    );
    assert_eq!(
        mirror.totals(),
        IoSnapshot {
            requests: 2,
            bytes: 6,
            hits: 0
        }
    );
    assert_eq!(
        std::fs::read_dir(&directory).unwrap().count(),
        1,
        "only the host coordination lock exists"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn interrupted_partial_recovers_without_following_symlinks() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-partial-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    ));
    let source = directory.join("source");
    std::fs::create_dir_all(source.join("namespace/dataset.lance/data")).unwrap();
    let original = source.join("namespace/dataset.lance/data/file.lance");
    std::fs::write(&original, b"immutable file").unwrap();
    let cache = directory.join("mirror");
    let mirror = MirrorStore::new(cache.clone(), 1024).unwrap();
    let target = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(source).unwrap());
    let store = mirror.wrap("namespace", target.clone());
    let path = Path::from("namespace/dataset.lance/data/file.lance");
    let blob = cache.join(format!(
        "{}.blob",
        &digest(format!("namespace:{path}").as_bytes())[7..]
    ));
    let partial = blob.with_extension("partial");
    std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&partial)
        .unwrap()
        .write_all(b"incomplete")
        .unwrap();
    // Retry in the same process: the miss lock removes this incomplete write.
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file"
    );
    assert_eq!(
        mirror.totals().requests,
        1,
        "cold population needs only GET"
    );
    assert!(!partial.exists());
    std::fs::rename(&blob, &partial).unwrap();
    std::fs::write(&partial, b"interrupted rename").unwrap();
    let restarted = MirrorStore::new(cache.clone(), 1024).unwrap();
    assert!(!partial.exists(), "startup clears incomplete writes");
    let store = restarted.wrap("namespace", target);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file"
    );
    assert_eq!(
        std::fs::metadata(&blob).unwrap().permissions().mode() & 0o777,
        0o600
    );
    std::os::unix::fs::symlink(&original, &partial).unwrap();
    assert!(MirrorStore::new(cache.clone(), 1024).is_err());
    std::fs::remove_file(&partial).unwrap();
    std::os::unix::fs::symlink(&original, cache.join("unexpected")).unwrap();
    assert!(MirrorStore::new(cache, 1024).is_err());
    assert_eq!(std::fs::read(&original).unwrap(), b"immutable file");
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn version_manifest_entries_are_bound_to_their_publication() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-versions-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ));
    let mut mirror = MirrorStore::new(directory.clone(), 1024).unwrap();
    mirror
        .bind_dataset("s3://bucket/root/namespaces/ns/dataset.lance")
        .unwrap();
    let original = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("root/namespaces/ns/dataset.lance/_versions/1.manifest");
    let read = |mirror: &MirrorStore| {
        let store = mirror.wrap("s3$bucket", original.clone());
        let path = path.clone();
        async move { store.get(&path).await.unwrap().bytes().await.unwrap() }
    };
    original.put(&path, "first".into()).await.unwrap();
    assert_eq!(read(&mirror).await, "first");
    assert_eq!(
        std::fs::read_dir(&directory).unwrap().count(),
        1,
        "an unbound version manifest is never cached"
    );
    mirror.publication = Some("first-publication".into());
    assert_eq!(read(&mirror).await, "first");
    // A namespace recreated at the same URI rewrites the same name.
    original.put(&path, "second".into()).await.unwrap();
    assert_eq!(read(&mirror).await, "first", "the bound entry is a hit");
    mirror.publication = Some("second-publication".into());
    assert_eq!(read(&mirror).await, "second");
    std::fs::remove_dir_all(directory).unwrap();
}

/// Lance heads a version under its other manifest name each time it opens
/// the dataset. A publication lists its version manifests, so the mirror
/// answers that miss itself.
#[cfg(feature = "test-store")]
#[tokio::test]
async fn a_version_manifest_the_publication_lacks_needs_no_storage_request() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-absent-version-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ));
    let mut mirror = MirrorStore::new(directory.clone(), 1024).unwrap();
    mirror
        .bind_dataset("s3://bucket/root/namespaces/ns/dataset.lance")
        .unwrap();
    let root = "root/namespaces/ns/dataset.lance";
    let listed = Path::from(format!("{root}/_versions/13.manifest"));
    let other = Path::from(format!("{root}/_versions/18446744073709551602.manifest"));
    let original = Arc::new(object_store::memory::InMemory::new());
    original.put(&listed, "manifest".into()).await.unwrap();
    let source =
        fyrr_storage::test_store::latency::LatencyStore::new(original, std::time::Duration::ZERO);
    let absent = |error: object_store::Error| matches!(error, object_store::Error::NotFound { .. });

    // Without a publication the mirror cannot know, and asks storage.
    let store = mirror.wrap("s3$bucket", Arc::new(source.clone()));
    assert!(absent(store.head(&other).await.unwrap_err()));
    assert_eq!(source.requests(), 1);

    mirror.publication = Some("publication".into());
    let file = |path: &str| file_ref(path, b"manifest");
    // A publication that lists no version manifest decides nothing.
    mirror.version_manifests = Some(MirrorStore::version_manifests(&[file("data/a.lance")]));
    let store = mirror.wrap("s3$bucket", Arc::new(source.clone()));
    assert!(absent(store.head(&other).await.unwrap_err()));
    assert_eq!(source.requests(), 2);

    mirror.version_manifests = Some(MirrorStore::version_manifests(&[
        file("data/a.lance"),
        file("_versions/13.manifest"),
    ]));
    let store = mirror.wrap("s3$bucket", Arc::new(source.clone()));
    assert!(absent(store.head(&other).await.unwrap_err()));
    assert!(absent(store.get(&other).await.unwrap_err()));
    assert_eq!(source.requests(), 2, "the publication settles it");
    assert_eq!(
        store.get(&listed).await.unwrap().bytes().await.unwrap(),
        "manifest"
    );
    assert_eq!(source.requests(), 3);
    std::fs::remove_dir_all(directory).unwrap();
}

/// The same process-kill boundary mechanism used by the local storage tests.
pub(super) fn pause(stage: &str) {
    if std::env::var("FYRR_TEST_MIRROR_STAGE").as_deref() == Ok(stage) {
        std::fs::write(std::env::var_os("FYRR_TEST_MIRROR_MARKER").unwrap(), b"").unwrap();
        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
        }
    }
}

/// A mirror in `cache` of the crash test's dataset, as a publication that
/// pins `data/<name>` with the bytes the test writes there. It fails rather
/// than panics, so that the parent can stop its child first.
async fn crash_publication(
    cache: &std::path::Path,
    name: &str,
) -> Result<(Arc<MirrorStore>, Arc<MirrorLease>), String> {
    let mirror = MirrorStore::new(cache.to_owned(), 1024).map_err(|e| format!("{e:?}"))?;
    mirror
        .bind_dataset("s3://bucket/namespace/dataset.lance")
        .map_err(|e| format!("{e:?}"))?;
    let bytes: &[u8] = match name {
        "file.lance" => b"immutable file",
        _ => b"other",
    };
    let handle = Arc::new(mirror.expecting(&[file_ref(&format!("data/{name}"), bytes)]));
    let lease = handle.pin().await.map_err(|e| e.to_string())?;
    Ok((handle, lease))
}

#[tokio::test]
#[ignore = "child of mirror population crash test"]
#[allow(clippy::print_stderr, clippy::print_stdout)]
async fn mirror_population_child_process() {
    let root = PathBuf::from(std::env::var_os("FYRR_TEST_MIRROR_ROOT").unwrap());
    if std::env::var_os("FYRR_TEST_MIRROR_HOLD_RELEASE").is_some() {
        let (mirror, lease) = crash_publication(&root.join("mirror"), "file.lance")
            .await
            .unwrap();
        let target = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.join("source")).unwrap(),
        );
        let store = mirror.wrap("s3$bucket", target);
        let path = Path::from("namespace/dataset.lance/data/file.lance");
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            b"immutable file".as_slice()
        );
        let blob = mirror
            .shared
            .directory
            .join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
        let owner_id = mirror.files.as_deref().unwrap().owner_id;
        if OpenBlobs::shared().capacity > 0 {
            assert!(OpenBlobs::shared().contains(owner_id, &blob));
        }
        // Release the lease while keeping `mirror` and `store` alive so the
        // parent can evict the blob and inspect `/proc/<pid>/fd`.
        drop(lease);
        assert_eq!(OpenBlobs::shared().count_in(&mirror.shared.directory), 0);
        // Yield so the background sweep spawned by lease release runs freely on
        // this single-threaded runtime while we wait asynchronously on stdin.
        tokio::task::yield_now().await;
        let marker = PathBuf::from(std::env::var_os("FYRR_TEST_MIRROR_MARKER").unwrap());
        let tmp = marker.with_extension("tmp");
        std::fs::write(&tmp, blob.to_string_lossy().as_bytes()).unwrap();
        std::fs::rename(&tmp, &marker).unwrap();
        let mut line = String::new();
        let _ = tokio::io::AsyncBufReadExt::read_line(
            &mut tokio::io::BufReader::new(tokio::io::stdin()),
            &mut line,
        )
        .await;
        drop(store);
        drop(mirror);
        return;
    }
    let (mirror, _lease) = crash_publication(&root.join("mirror"), "file.lance")
        .await
        .unwrap();
    let target = Arc::new(
        object_store::local::LocalFileSystem::new_with_prefix(root.join("source")).unwrap(),
    );
    mirror
        .wrap("s3$bucket", target)
        .get(&Path::from("namespace/dataset.lance/data/file.lance"))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    if let Ok(hits) = std::env::var("FYRR_TEST_MIRROR_HITS") {
        let hits: usize = hits.parse().unwrap();
        let (mirror, _lease) = crash_publication(&root.join("mirror"), "file.lance")
            .await
            .unwrap();
        let target = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.join("source")).unwrap(),
        );
        let store = mirror.wrap("s3$bucket", target);
        let path = Path::from("namespace/dataset.lance/data/file.lance");
        store.get(&path).await.unwrap().bytes().await.unwrap();
        eprintln!("phase=warm-mirror-hits");
        let start = std::time::Instant::now();
        for _ in 0..hits {
            assert_eq!(
                store.get(&path).await.unwrap().bytes().await.unwrap(),
                "immutable file"
            );
        }
        eprintln!(
            "phase=done hits={hits} elapsed_ns={}",
            start.elapsed().as_nanos()
        );
        assert_eq!(mirror.totals().hits, hits as u64 + 1);
    }
}

/// A child process that is killed and waited for when this is dropped, so
/// that no exit of the parent, a panic included, leaves it running.
struct KilledOnDrop(std::process::Child);

impl Drop for KilledOnDrop {
    fn drop(&mut self) {
        // It may have exited already; either way it is reaped.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn mirror_population_crash_boundaries_recover_verified_bytes() {
    for stage in ["downloaded", "proof", "published"] {
        let root =
            std::env::temp_dir().join(format!("fyrr-mirror-crash-{}-{stage}", std::process::id()));
        std::fs::create_dir_all(root.join("source/namespace/dataset.lance/data")).unwrap();
        std::fs::write(
            root.join("source/namespace/dataset.lance/data/file.lance"),
            b"immutable file",
        )
        .unwrap();
        let marker = root.join("paused");
        let child = KilledOnDrop(
            std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "--ignored",
                    "mirror::tests::mirror_population_child_process",
                ])
                .env("FYRR_TEST_MIRROR_ROOT", &root)
                .env("FYRR_TEST_MIRROR_STAGE", stage)
                .env("FYRR_TEST_MIRROR_MARKER", &marker)
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap(),
        );
        let start = std::time::Instant::now();
        while !marker.exists() {
            assert!(
                start.elapsed() < std::time::Duration::from_secs(30),
                "{stage} boundary"
            );
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        if stage == "downloaded" {
            let cache = root.join("mirror");
            std::fs::write(
                root.join("source/namespace/dataset.lance/data/other.lance"),
                b"other",
            )
            .unwrap();
            let target = Arc::new(
                object_store::local::LocalFileSystem::new_with_prefix(root.join("source")).unwrap(),
            );
            // The paused child never finishes its download, so any finite
            // timeout on the open, the pin and the whole read, body included,
            // tells waiting behind it apart from not waiting.
            let result = tokio::time::timeout(std::time::Duration::from_secs(30), async {
                let (mirror, lease) = crash_publication(&cache, "other.lance").await?;
                let store = mirror.wrap("s3$bucket", target);
                let path = Path::from("namespace/dataset.lance/data/other.lance");
                let read = async { store.get(&path).await?.bytes().await };
                let bytes = read.await.map_err(|e| e.to_string())?;
                Ok::<_, String>((mirror, lease, bytes))
            })
            .await;
            let Ok(Ok((mirror, _lease, bytes))) = result else {
                panic!("unrelated object blocked behind a paused download: {result:?}");
            };
            assert_eq!(bytes, "other");
            mirror.evict_unpinned().await.unwrap();
            assert!(
                std::fs::read_dir(&cache).unwrap().any(|entry| entry
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|ext| ext == "partial")),
                "startup and sweep preserve the active download"
            );
        }
        drop(child);
        let cache = root.join("mirror");
        // A power loss may retain either file, truncate it, or lose its pair.
        for entry in std::fs::read_dir(&cache).unwrap() {
            let path = entry.unwrap().path();
            if path
                .extension()
                .is_some_and(|extension| extension == "blob")
            {
                std::fs::write(path, b"corrupt").unwrap();
            }
        }
        let checksums = |cache: &std::path::Path| {
            std::fs::read_dir(cache)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|e| e == "checksum"))
                .map(|path| path.with_extension("blob").exists())
                .collect::<Vec<_>>()
        };
        if stage == "proof" {
            assert_eq!(checksums(&cache), [false], "the crash left its checksum");
        }
        let (mirror, _lease) = crash_publication(&cache, "file.lance").await.unwrap();
        assert!(
            checksums(&cache).iter().all(|blob| *blob),
            "{stage}: a checksum without its blob is removed at start"
        );
        let target = Arc::new(
            object_store::local::LocalFileSystem::new_with_prefix(root.join("source")).unwrap(),
        );
        let store = mirror.wrap("s3$bucket", target);
        assert_eq!(
            store
                .get(&Path::from("namespace/dataset.lance/data/file.lance"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap(),
            "immutable file"
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    // Two-process check: releasing a lease in Process A drops its cached FD before
    // Process B evicts the unpinned blob under a tight mirror_max_bytes.
    let two_proc = temporary_directory("open-blob-two-proc");
    let two_source = two_proc.join("source");
    let two_mirror = two_proc.join("mirror");
    std::fs::create_dir_all(two_source.join("namespace/dataset.lance/data")).unwrap();
    std::fs::write(
        two_source.join("namespace/dataset.lance/data/file.lance"),
        b"immutable file",
    )
    .unwrap();
    std::fs::write(
        two_source.join("namespace/dataset.lance/data/other.lance"),
        b"other",
    )
    .unwrap();
    let marker = two_proc.join("released");
    let mut child = KilledOnDrop(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "--ignored",
                "mirror::tests::mirror_population_child_process",
            ])
            .env("FYRR_TEST_MIRROR_ROOT", &two_proc)
            .env("FYRR_TEST_MIRROR_HOLD_RELEASE", "1")
            .env("FYRR_TEST_MIRROR_MARKER", &marker)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    #[cfg(target_os = "linux")]
    let child_pid = child.0.id();
    let start = std::time::Instant::now();
    while !marker.exists() {
        if let Some(status) = child.0.try_wait().unwrap() {
            panic!("child exited before releasing lease: {status}");
        }
        assert!(
            start.elapsed() < std::time::Duration::from_secs(30),
            "child timed out waiting to release lease"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let released_blob = std::fs::read_to_string(&marker).unwrap();
    // Process B (this process) opens the same mirror with a tight budget and evicts file.lance.
    let b_mirror = MirrorStore::new(two_mirror.clone(), 16).unwrap();
    b_mirror
        .bind_dataset("s3://bucket/namespace/dataset.lance")
        .unwrap();
    let b_expect = b_mirror.expecting(&[file_ref("data/other.lance", b"other")]);
    let b_source =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&two_source).unwrap());
    assert_eq!(
        b_expect
            .wrap("s3$bucket", b_source)
            .get(&Path::from("namespace/dataset.lance/data/other.lance"))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        b"other".as_slice()
    );
    assert!(
        !std::path::Path::new(&released_blob).exists(),
        "Process B must evict the unpinned blob under tight max_bytes"
    );
    #[cfg(target_os = "linux")]
    {
        let fd_dir = format!("/proc/{child_pid}/fd");
        for entry in std::fs::read_dir(&fd_dir).unwrap() {
            let Ok(entry) = entry else {
                continue;
            };
            if let Ok(target) = std::fs::read_link(entry.path()) {
                let target_str = target.to_string_lossy();
                assert!(
                    !target_str.contains(&released_blob),
                    "child still holds evicted blob descriptor: {target_str}"
                );
            }
        }
    }
    drop(child.0.stdin.take());
    assert!(child.0.wait().unwrap().success());
    let _ = std::fs::remove_dir_all(two_proc);
}

#[test]
fn a_sweep_checks_every_batch_with_only_one_blocking_worker() {
    let directory = temporary_directory("single-worker");
    let mirror = bound_mirror(&directory, 1024);
    for i in 0..2050 {
        MirrorStore::private_file(&directory.join(format!("{i:064x}.blob")), true).unwrap();
    }
    let invalid = directory.join("unexpected-directory");
    std::fs::create_dir(&invalid).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    let result = runtime.block_on(async {
        tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let rejected = mirror.evict_unpinned().await.is_err();
            std::fs::remove_dir(invalid).unwrap();
            (rejected, mirror.evict_unpinned().await)
        })
        .await
    });
    runtime.shutdown_background();
    let (rejected, sweep) = result.expect("the sweep must not wait for a queued helper");
    assert!(rejected);
    sweep.unwrap();
    let remaining = std::fs::read_dir(&directory).unwrap().count();
    std::fs::remove_dir_all(directory).unwrap();
    assert_eq!(remaining, 1, "only mirror.lock should remain");
}

/// A pin alone does not mean the blob is present. A sweep keeps the checksum
/// only for the pinned file that survived an interrupted removal.
#[tokio::test]
async fn a_sweep_removes_a_checksum_left_without_its_blob() {
    let directory = temporary_directory("orphan-checksum");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 2, 100).await;
    let mirror = bound_mirror(&directory, 1000);
    let (mirror, _lease) = pinned(&mirror, &files).await;
    mirror.prewarm(source, &files).await.unwrap();
    let path = format!("dataset.lance/{}", files[0].path);
    let blob = directory.join(mirror.blob_name("s3$bucket", &path).unwrap());
    std::fs::remove_file(&blob).unwrap();
    let orphan = blob.with_extension("checksum");
    assert!(orphan.exists());
    mirror.evict_unpinned().await.unwrap();
    assert!(!orphan.exists());
    let kept: Vec<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "checksum"))
        .collect();
    assert_eq!(kept.len(), 1);
    assert!(kept[0].with_extension("blob").exists());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A download writes and hashes its body off the runtime: while one write is
/// held, the runtime that awaits it runs its other tasks. The write that
/// completes the object begins only after the end of its body was asked for, so
/// a slow one is not taken for a silent connection.
#[tokio::test(flavor = "current_thread")]
async fn a_download_writes_off_the_runtime() {
    let directory = temporary_directory("write-off-runtime");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, MirrorStore::WRITE_BATCH).await;
    let mirror = bound_mirror(&directory, 1 << 20);
    let ended = Arc::new(AtomicBool::new(false));
    let noting = {
        let ended = ended.clone();
        fyrr_storage::hooked::Hooked::new(source).on_get(move |inner, location, options| {
            let ended = ended.clone();
            async move {
                let result = inner.get_opts(&location, options).await?;
                let (meta, range) = (result.meta.clone(), result.range.clone());
                let end = futures::stream::poll_fn(move |_| {
                    ended.store(true, Ordering::SeqCst);
                    std::task::Poll::Ready(None)
                });
                let body = result.into_stream().chain(end);
                Ok(object_store::GetResult {
                    payload: object_store::GetResultPayload::Stream(Box::pin(body)),
                    meta,
                    range,
                    attributes: Default::default(),
                    extensions: Default::default(),
                })
            }
        })
    };
    let (release, held) = std::sync::mpsc::channel();
    *crate::sync::lock(&mirror.shared.test.write_hold.release) = Some(held);
    // Another thread releases the write after a while, so that a write held
    // on the runtime's own thread ends too, and tells whether it had to.
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let late = std::thread::spawn(move || {
        let timed_out = stopped
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_err();
        let _ = release.send(());
        timed_out
    });
    let fill = tokio::spawn({
        let (mirror, files) = (mirror.clone(), files.clone());
        async move { mirror.prewarm(Arc::new(noting), &files).await }
    });
    while !mirror.shared.test.write_hold.entered.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    // This task runs while the write is held.
    let ended = ended.load(Ordering::SeqCst);
    let _ = stop.send(());
    assert!(
        !late.join().unwrap(),
        "the held write stopped the runtime until another thread released it"
    );
    fill.await.unwrap().unwrap();
    assert!(ended, "the last write began before the end of the body");
    assert_eq!(blob_bytes(&directory), MirrorStore::WRITE_BATCH as u64);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn only_background_downloads_wait_for_writeback_after_publication() {
    let directory = temporary_directory("warm-writeback");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 3, 1 << 20).await;
    let (mirror, _lease) = pinned(&bound_mirror(&directory, 4 << 20), &files).await;
    let hold = &mirror.shared.test.writeback;
    // A request-time fill must ignore a writeback fault.
    *crate::sync::lock(&hold.release) = Some(std::sync::mpsc::channel().1);
    mirror
        .prewarm_if_room(source.clone(), &files[..1])
        .await
        .unwrap();
    assert!(!hold.entered.load(Ordering::SeqCst));

    for (index, file) in files.iter().enumerate().skip(1) {
        let (release, held) = std::sync::mpsc::channel();
        *crate::sync::lock(&hold.release) = Some(held);
        hold.entered.store(false, Ordering::SeqCst);
        let fill = tokio::spawn({
            let (mirror, source, file) = (mirror.clone(), source.clone(), file.clone());
            async move { mirror.prewarm(source, &[file]).await }
        });
        while !hold.entered.load(Ordering::SeqCst) {
            assert!(!fill.is_finished(), "warming skipped writeback");
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        assert!(mirror.shared.lock.try_lock().is_ok());
        let store = mirror.wrap("s3$bucket", source.clone());
        let path = Path::from(format!("dataset.lance/{}", file.path));
        let name = mirror.blob_name("s3$bucket", path.as_ref()).unwrap();
        assert!(!directory.join(name).with_extension("download").exists());
        assert_eq!(
            store.get_range(&path, 0..1).await.unwrap()[0],
            u8::try_from(index).unwrap()
        );
        if index == 1 {
            fill.abort();
            assert!(fill.await.unwrap_err().is_cancelled());
            release.send(()).unwrap();
        } else {
            drop(release);
            assert_eq!(fill.await.unwrap(), Err(StorageUnavailable));
        }
    }
    // The verified copies survive cancellation and failure without another GET.
    *crate::sync::lock(&hold.release) = Some(std::sync::mpsc::channel().1);
    mirror.prewarm(source, &files).await.unwrap();
    assert_eq!(mirror.totals().requests, 3);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A mirror binds its dataset once (#1072): a later generation binds the
/// same one again, and another dataset is refused without renaming the files
/// the mirror holds.
#[test]
fn a_mirror_binds_its_dataset_once() {
    let directory = temporary_directory("bound-once");
    let mirror = MirrorStore::new(directory.clone(), 1000).unwrap();
    mirror.bind_dataset("s3://bucket/dataset.lance").unwrap();
    mirror.bind_dataset("s3://bucket/dataset.lance").unwrap();
    assert!(matches!(
        mirror.bind_dataset("s3://bucket/other.lance"),
        Err(StorageConfigurationInvalid)
    ));
    assert_eq!(
        mirror.shared.dataset_cache_key.get(),
        Some(&("s3$bucket".to_owned(), "dataset.lance".to_owned()))
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// Waits until a walk reaches its hold, for at most 5 s: a walk that fails
/// before it gets there fails the test instead of hanging it.
async fn walk_entered(mirror: &MirrorStore) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !mirror.shared.test.walk_hold.entered.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the walk never reached its hold");
}

/// Whether the runtime that awaits `walk` runs its other tasks while the
/// walk is held: another thread releases it after 5 s otherwise.
async fn runs_while_walk_is_held<T: Send + 'static>(
    mirror: &MirrorStore,
    walk: impl std::future::Future<Output = T> + Send + 'static,
) -> T {
    let (release, held) = std::sync::mpsc::channel();
    *crate::sync::lock(&mirror.shared.test.walk_hold.release) = Some(held);
    mirror
        .shared
        .test
        .walk_hold
        .entered
        .store(false, Ordering::SeqCst);
    let (stop, stopped) = std::sync::mpsc::channel::<()>();
    let late = std::thread::spawn(move || {
        let timed_out = stopped
            .recv_timeout(std::time::Duration::from_secs(5))
            .is_err();
        let _ = release.send(());
        timed_out
    });
    let walk = tokio::spawn(walk);
    walk_entered(mirror).await;
    // This task runs while the walk is held.
    let _ = stop.send(());
    assert!(
        !late.join().unwrap(),
        "the held walk stopped the runtime until another thread released it"
    );
    walk.await.unwrap()
}

/// A sweep and an eviction walk the directory off the runtime (#1072): while
/// one is held, the runtime that awaits it runs its other tasks.
#[tokio::test(flavor = "current_thread")]
async fn a_sweep_and_an_eviction_walk_the_directory_off_the_runtime() {
    let directory = temporary_directory("walk-off-runtime");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 2, 100).await;
    let mirror = bound_mirror(&directory, 150);
    mirror.prewarm(source.clone(), &files[..1]).await.unwrap();
    assert_eq!(blob_bytes(&directory), 100);
    // The second file fits only once the first, unpinned, is evicted.
    let fill = {
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files[1..]).await }
    };
    runs_while_walk_is_held(&mirror, fill).await.unwrap();
    assert_eq!(probes(&mirror).2, 1, "the fill evicted");
    assert_eq!(blob_bytes(&directory), 100);
    let sweep = {
        let mirror = mirror.clone();
        async move { mirror.evict_unpinned().await }
    };
    runs_while_walk_is_held(&mirror, sweep).await.unwrap();
    assert_eq!(
        blob_bytes(&directory),
        0,
        "the sweep removed the unpinned blob"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// The room check of a small data file, which does not evict, also counts
/// the directory off the runtime (#1072).
#[tokio::test(flavor = "current_thread")]
async fn a_room_check_without_eviction_runs_off_the_runtime() {
    let expected = PagedFixture::bytes(0);
    let (directory, mirror, store, _lease, path) =
        small_file("room-off-runtime", 10 * PAGED_SIZE as u64, expected.clone()).await;
    let read = async move { store.get_range(&path, 0..4096).await };
    assert_eq!(
        runs_while_walk_is_held(&mirror, read).await.unwrap(),
        expected[..4096]
    );
    assert_eq!(
        blob_bytes(&directory),
        PAGED_SIZE as u64,
        "the file was kept whole"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A caller that gives up during a sweep does not release the locks before
/// the sweep ends: a fill meanwhile waits for it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_that_gives_up_during_a_sweep_keeps_the_locks_until_it_ends() {
    let directory = temporary_directory("sweep-cancelled");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 100).await;
    let mirror = bound_mirror(&directory, 1000);
    let (release, held) = std::sync::mpsc::channel();
    *crate::sync::lock(&mirror.shared.test.walk_hold.release) = Some(held);
    let sweep = tokio::spawn({
        let mirror = mirror.clone();
        async move { mirror.evict_unpinned().await }
    });
    walk_entered(&mirror).await;
    sweep.abort();
    assert!(sweep.await.unwrap_err().is_cancelled());
    let fill = tokio::spawn({
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!fill.is_finished(), "a fill ran during the sweep");
    assert_eq!(blob_bytes(&directory), 0);
    release.send(()).unwrap();
    fill.await.unwrap().unwrap();
    assert_eq!(blob_bytes(&directory), 100);
    std::fs::remove_dir_all(directory).unwrap();
}

/// The lock of a directory does not follow its `mirror.lock`: a mirror
/// opened after the file was replaced shares the in-process lock of the
/// mirror opened before, and so does not race it on the new file's `flock`.
#[test]
fn a_replaced_lock_file_keeps_the_directory_lock() {
    use std::os::unix::fs::MetadataExt;
    let directory = temporary_directory("directory-lock-replaced");
    let first = MirrorStore::new(directory.clone(), 1000).unwrap();
    let lock_file = directory.join("mirror.lock");
    let before = std::fs::metadata(&lock_file).unwrap().ino();
    // Kept open, so the new file cannot reuse the old inode.
    let _old = std::fs::File::open(&lock_file).unwrap();
    std::fs::remove_file(&lock_file).unwrap();
    let second = MirrorStore::new(directory.clone(), 1000).unwrap();
    assert_ne!(std::fs::metadata(&lock_file).unwrap().ino(), before);
    assert!(Arc::ptr_eq(&first.shared.lock, &second.shared.lock));
    std::fs::remove_dir_all(directory).unwrap();
}

/// Two mirrors of one directory in one process, reached by two paths, share
/// its in-process lock, and every task takes it before the host lock (#1072):
/// while one holds both, a pin and a fill of the other queue in the process
/// and never poll the `flock`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn tasks_of_one_process_queue_for_the_mirror_without_polling_its_flock() {
    let directory = temporary_directory("directory-lock");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 2, 100).await;
    let ours = bound_mirror(&directory, 1000);
    // The same directory by another path.
    let theirs = bound_mirror(
        &directory.join("..").join(directory.file_name().unwrap()),
        1000,
    );
    assert!(Arc::ptr_eq(&ours.shared.lock, &theirs.shared.lock));
    let other = temporary_directory("directory-lock-other");
    assert!(!Arc::ptr_eq(
        &ours.shared.lock,
        &bound_mirror(&other, 1000).shared.lock
    ));
    std::fs::remove_dir_all(other).unwrap();
    let lock = ours.shared.lock.lock().await;
    let host = ours.host_lock().await.unwrap();
    let pin = tokio::spawn({
        let handle = Arc::new(theirs.expecting(&files[..1]));
        async move { handle.pin().await.map(|_| ()) }
    });
    let fill = tokio::spawn({
        let (theirs, source, files) = (theirs.clone(), source.clone(), files.clone());
        async move { theirs.prewarm(source, &files[1..]).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(!pin.is_finished() && !fill.is_finished());
    drop(host);
    drop(lock);
    pin.await.unwrap().unwrap();
    fill.await.unwrap().unwrap();
    assert_eq!(blob_bytes(&directory), 100);
    assert_eq!(
        theirs.shared.test.host_polls.load(Ordering::SeqCst),
        0,
        "a task of this process polled the flock"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A download's end and its cleanup after a cancel take the directory's
/// in-process lock before its `flock` too (#1072): while another mirror of the
/// directory holds both, they wait in the process without polling, and run
/// once the locks are free.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_download_ends_and_is_cleaned_up_without_polling_the_flock() {
    let directory = temporary_directory("download-lock-end");
    let ours = bound_mirror(&directory, 1000);
    let theirs = bound_mirror(&directory, 1000);
    let finished = directory.join(format!("{}.blob", "1".repeat(64)));
    let cancelled = directory.join(format!("{}.blob", "2".repeat(64)));
    let finishing = theirs.download_lock(&finished).await.unwrap();
    let dropping = theirs.download_lock(&cancelled).await.unwrap();
    for blob in [&finished, &cancelled] {
        assert!(blob.with_extension("download").exists());
    }
    // A second task in the same process waits on the per-blob in-process mutex
    // rather than polling the `.download` flock or global directory lock.
    let waiter = tokio::spawn({
        let ours = ours.clone();
        let finished = finished.clone();
        async move { ours.download_lock(&finished).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    assert!(!waiter.is_finished());
    let lock = ours.shared.lock.lock().await;
    let host = ours.host_lock().await.unwrap();
    let finish = tokio::spawn(finishing.finish());
    drop(dropping);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(
        !finish.is_finished(),
        "a download ended under another's locks"
    );
    for blob in [&finished, &cancelled] {
        assert!(blob.with_extension("download").exists());
    }
    drop(host);
    drop(lock);
    finish.await.unwrap().unwrap();
    waiter.await.unwrap().unwrap().finish().await.unwrap();
    assert!(!finished.with_extension("download").exists());
    let started = std::time::Instant::now();
    while cancelled.with_extension("download").exists() {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(5),
            "the cancelled download was never cleaned up"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(
        theirs.shared.test.host_polls.load(Ordering::SeqCst),
        0,
        "a task of this process polled the flock"
    );
    assert_eq!(
        ours.shared.test.download_polls.load(Ordering::SeqCst),
        0,
        "a same-process waiter polled the per-blob download flock"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A mirror opened while a task of this process holds the directory's
/// in-process lock skips its startup cleanup: it takes that lock before the
/// `flock`, as every task does, so it never holds the `flock` that task is
/// about to take (#1072).
#[tokio::test]
async fn a_mirror_opened_while_the_directory_is_held_skips_its_cleanup() {
    let directory = temporary_directory("held-at-open");
    let ours = bound_mirror(&directory, 1000);
    let partial = directory.join(format!("{}.partial", "3".repeat(64)));
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&partial)
        .unwrap();
    {
        let _lock = ours.shared.lock.lock().await;
        MirrorStore::new(directory.clone(), 1000).unwrap();
        assert!(partial.exists(), "cleanup ran under another task's lock");
    }
    MirrorStore::new(directory.clone(), 1000).unwrap();
    assert!(!partial.exists(), "an idle directory was not cleaned up");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A caller that gives up while its download is published does not end the
/// publication early: the locks stay held until the blob is renamed, so a
/// sweep meanwhile neither removes the partial nor the checksum, and a second
/// fill of the same file waits and then reads the published blob.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_caller_that_gives_up_during_publication_leaves_it_whole() {
    let extensions = |directory: &std::path::Path| {
        let mut found: Vec<_> = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter_map(|path| Some(path.extension()?.to_string_lossy().into_owned()))
            .filter(|extension| extension != "lease")
            .collect();
        found.sort();
        found
    };
    let directory = temporary_directory("publication-cancelled");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 100).await;
    let mirror = bound_mirror(&directory, 1000);
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let (release, held) = std::sync::mpsc::channel();
    *crate::sync::lock(&mirror.shared.test.write_hold.release) = Some(held);
    mirror
        .shared
        .test
        .write_hold
        .publication
        .store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files).await }
    });
    while !mirror.shared.test.write_hold.entered.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    // The checksum is written, the blob not yet renamed, the caller gone.
    let publishing = ["checksum", "download", "lock", "partial"];
    assert_eq!(extensions(&directory), publishing);
    let sweep = tokio::spawn({
        let mirror = mirror.clone();
        async move { mirror.evict_unpinned().await }
    });
    let second = tokio::spawn({
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!sweep.is_finished(), "a sweep ran during the publication");
    assert!(
        !second.is_finished(),
        "a second fill ran during the publication"
    );
    assert_eq!(extensions(&directory), publishing);
    release.send(()).unwrap();
    sweep.await.unwrap().unwrap();
    second.await.unwrap().unwrap();
    assert_eq!(extensions(&directory), ["blob", "checksum", "lock"]);
    assert_eq!(
        mirror.totals().requests,
        1,
        "the published blob is read again"
    );
    assert_eq!(blob_bytes(&directory), 100);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn verified_descriptor_never_serves_a_swapped_or_rewritten_blob() {
    let root = std::env::temp_dir().join(format!(
        "fyrr-mirror-descriptor-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    ));
    let source = root.join("source");
    std::fs::create_dir_all(source.join("namespace/dataset.lance/data")).unwrap();
    std::fs::write(
        source.join("namespace/dataset.lance/data/file.lance"),
        b"immutable file",
    )
    .unwrap();
    let cache = root.join("mirror");
    let mirror = MirrorStore::new(cache.clone(), 1024).unwrap();
    let target = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(source).unwrap());
    let store = mirror.wrap("namespace", target);
    let path = Path::from("namespace/dataset.lance/data/file.lance");
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file"
    );
    let blob = cache.join(format!(
        "{}.blob",
        &digest(format!("namespace:{path}").as_bytes())[7..]
    ));
    let gate = mirror.shared.test.verified_read.clone();
    gate.enabled.store(true, Ordering::SeqCst);
    let reading = tokio::spawn({
        let store = store.clone();
        let path = path.clone();
        async move { store.get(&path).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    let replacement = blob.with_extension("replacement");
    std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&replacement)
        .unwrap()
        .write_all(b"corrupted file")
        .unwrap();
    std::fs::rename(replacement, &blob).unwrap();
    gate.release.add_permits(1);
    assert_eq!(
        reading.await.unwrap().unwrap().bytes().await.unwrap(),
        "immutable file",
        "serve the verified inode, not the replacement path"
    );
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file",
        "the replacement must be fetched again"
    );
    // Rewrite the same inode after checksum memoization; its new fingerprint
    // must force verification and refetch rather than trusting the old memo.
    std::fs::write(&blob, b"corrupted file").unwrap();
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file"
    );
    let external = root.join("external");
    std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&external)
        .unwrap()
        .write_all(b"corrupted file")
        .unwrap();
    std::fs::remove_file(&blob).unwrap();
    std::os::unix::fs::symlink(&external, &blob).unwrap();
    assert!(
        store.get(&path).await.is_err(),
        "a symlink must never be followed"
    );
    assert_eq!(std::fs::read(external).unwrap(), b"corrupted file");

    // A cold range on a large file must return the very bytes it checked.
    // Rewriting the descriptor between get_opts and bytes cannot change them.
    let directory = root.join("large");
    let source = Arc::new(object_store::memory::InMemory::new());
    let bytes = (0..(2 << 20) + 37)
        .map(|i| (i % 251) as u8)
        .collect::<Vec<_>>();
    let files = [file_ref("data/f.lance", &bytes)];
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    let mirror = bound_mirror(&directory, 4 << 20);
    mirror.prewarm(source.clone(), &files).await.unwrap();
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let cold = bound_mirror(&directory, 4 << 20).expecting(&files);
    let store = cold.wrap("s3$bucket", source.clone());
    let range = 4095..4100;
    let result = store
        .get_opts(
            &path,
            GetOptions {
                range: Some(range.clone().into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(cold.shared.test.digests.load(Ordering::SeqCst), 0);
    let mut damaged = bytes.clone();
    damaged[4096] ^= 1;
    std::fs::write(&blob, &damaged).unwrap();
    assert_eq!(result.bytes().await.unwrap(), &bytes[4095..4100]);
    let ranges = [range.clone(), 4096..4097];
    let got = store.get_ranges(&path, &ranges).await.unwrap();
    assert_eq!(got[0], &bytes[4095..4100]);
    assert_eq!(got[1], &bytes[4096..4097]);
    assert_eq!(
        (cold.totals().requests, cold.totals().bytes),
        (1, bytes.len() as u64),
        "one whole download heals the edit"
    );

    // A stale local proof cannot authorize another publication of equal size.
    let other = [file_ref("data/f.lance", &damaged)];
    let newer = bound_mirror(&directory, 4 << 20).expecting(&other);
    let store = newer.wrap("s3$bucket", source.clone());
    source.delete(&path).await.unwrap();
    assert!(store.get_range(&path, range.clone()).await.is_err());
    source.put(&path, damaged.clone().into()).await.unwrap();
    assert_eq!(
        store.get_range(&path, range).await.unwrap(),
        &damaged[4095..4100]
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn warm_index_alias_rechecks_the_shared_blob() {
    let directory = temporary_directory("warm-alias");
    let mirror = bound_mirror(&directory, 4096);
    let files = ["_indices/a/index.idx", "_indices/b/index.idx"].map(|p| file_ref(p, b"index"));
    let (mirror, lease) = pinned(&mirror, &files).await;
    let [first, second] = files
        .each_ref()
        .map(|f| Path::from(format!("dataset.lance/{}", f.path)));
    let source = Arc::new(object_store::memory::InMemory::new());
    source.put(&first, "index".into()).await.unwrap();
    let store = mirror.wrapped("s3$bucket", source);
    let alias = store.resolve_blob(&store.prefix, second.as_ref()).unwrap();
    assert!(matches!(alias, std::borrow::Cow::Borrowed(_)));
    assert_ne!(alias.path, *alias.whole());
    assert!(!mirror.has_verified_copy(&files[1].path));
    assert_eq!(
        store.get(&first).await.unwrap().bytes().await.unwrap(),
        "index"
    );
    let blob = alias.whole();
    let digest = store.open_verified_blob(blob).await.unwrap().unwrap().2;
    assert!(mirror.has_verified_copy(&files[1].path));
    assert!(!mirror.has_verified_copy("_indices/unknown/index.idx"));
    assert_eq!(store.get_range(&second, 1..4).await.unwrap(), "nde");
    assert_eq!(
        store.get_ranges(&second, &[0..2, 3..5]).await.unwrap(),
        ["in", "ex"]
    );
    let warm = store.open_verified_blob(blob).await.unwrap().unwrap().2;
    assert!(Arc::ptr_eq(&digest, &warm));
    assert_eq!(mirror.totals().requests, 1);

    let replacement = directory.join("replacement");
    std::fs::write(&replacement, b"wrong").unwrap();
    std::fs::set_permissions(&replacement, std::fs::Permissions::from_mode(0o600)).unwrap();
    std::fs::rename(replacement, blob).unwrap();
    assert!(!mirror.has_verified_copy(&files[1].path));
    assert!(store.open_verified_blob(blob).await.unwrap().is_none());
    assert_eq!(
        store.get(&first).await.unwrap().bytes().await.unwrap(),
        "index"
    );
    std::fs::set_permissions(blob, std::fs::Permissions::from_mode(0o644)).unwrap();
    assert!(!mirror.has_verified_copy(&files[1].path));
    assert!(store.get(&second).await.is_err());
    assert_eq!(mirror.totals().requests, 2);
    drop(lease);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn prewarm_rejects_manifest_size_mismatch() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-size-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    ));
    let mirror = MirrorStore::new(directory.clone(), 1024).unwrap();
    mirror.bind_dataset("s3://bucket/dataset.lance").unwrap();
    let store = Arc::new(object_store::memory::InMemory::new());
    store
        .put(&Path::from("dataset.lance/data/file.lance"), "data".into())
        .await
        .unwrap();
    let mut files = vec![file_ref("data/file.lance", b"data!")];
    assert_eq!(
        mirror.prewarm(store.clone(), &files).await,
        Err(StorageUnavailable)
    );
    assert_eq!(
        std::fs::read_dir(&directory)
            .unwrap()
            .filter(|entry| {
                let path = entry.as_ref().unwrap().path();
                ["blob", "partial", "checksum"]
                    .iter()
                    .any(|extension| path.extension().is_some_and(|e| e == *extension))
            })
            .count(),
        0,
        "an object of another size is kept in no form"
    );
    files[0] = file_ref("data/file.lance", b"data");
    assert!(mirror.prewarm(store, &files).await.is_ok());
    std::fs::remove_dir_all(directory).unwrap();
}

#[test]
fn lease_inventory_buffering_bounds_underlying_reads() {
    struct Counted<'a> {
        bytes: &'a [u8],
        reads: &'a std::cell::Cell<usize>,
    }
    impl std::io::Read for Counted<'_> {
        fn read(&mut self, output: &mut [u8]) -> std::io::Result<usize> {
            self.reads.set(self.reads.get() + 1);
            std::io::Read::read(&mut self.bytes, output)
        }
    }
    let paths = vec![format!("{}.blob", "a".repeat(64)); 1000];
    let bytes = serde_json::to_vec(&paths).unwrap();
    let reads = std::cell::Cell::new(0);
    let raw: Vec<String> = serde_json::from_reader(Counted {
        bytes: &bytes,
        reads: &reads,
    })
    .unwrap();
    let before = reads.replace(0);
    let buffered: Vec<String> = serde_json::from_reader(std::io::BufReader::new(Counted {
        bytes: &bytes,
        reads: &reads,
    }))
    .unwrap();
    assert_eq!(raw, buffered);
    assert_eq!(buffered, paths);
    assert!(before >= bytes.len());
    assert!(reads.get() <= bytes.len().div_ceil(8192) + 1);
}

#[tokio::test]
async fn oversized_objects_use_direct_ranges_after_first_read() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-oversized-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    ));
    let mirror = MirrorStore::new(directory.clone(), 2).unwrap();
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("namespace/dataset.lance/data/large.lance");
    source.put(&path, "0123456789".into()).await.unwrap();
    let store = mirror.wrap("namespace", source);
    assert_eq!(store.get_range(&path, 2..4).await.unwrap(), "23");
    assert_eq!(
        std::fs::read_dir(&directory)
            .unwrap()
            .filter(|entry| entry
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "download"))
            .count(),
        0,
        "completed downloads leave no lock files"
    );
    let before = mirror.totals();
    assert_eq!(before.requests, 2);
    assert_eq!(store.get_range(&path, 6..8).await.unwrap(), "67");
    let after = mirror.totals();
    assert_eq!(after.requests - before.requests, 1);
    assert_eq!(after.bytes - before.bytes, 2);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn retired_request_drops_schedule_one_sweep() {
    let directory = std::env::temp_dir().join(format!(
        "fyrr-mirror-retired-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_micros()
    ));
    let mirror = Arc::new(MirrorStore::new(directory.clone(), 1024).unwrap());
    mirror
        .bind_dataset("s3://bucket/namespace/dataset.lance")
        .unwrap();
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("namespace/dataset.lance/data/file.lance");
    source.put(&path, "data".into()).await.unwrap();
    let store = mirror.wrap("s3$bucket", source);
    store.get(&path).await.unwrap().bytes().await.unwrap();
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let (_, lease) = pinned(&mirror, &[file_ref("data/file.lance", b"data")]).await;
    let first = lease.request().unwrap();
    let last = lease.request().unwrap();
    assert_eq!(mirror.requests(), 2);
    lease.retire();
    drop(first);
    assert_eq!(mirror.requests(), 1);
    assert!(
        !lease.sweep_requested.load(Ordering::SeqCst),
        "a drop while the lease flock is held cannot consume final cleanup"
    );
    lease.release(true);
    tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    assert_eq!(
        mirror.shared.test.sweep_runs.load(Ordering::SeqCst),
        0,
        "release must not spawn a wasted sweep while a request still holds the lease flock"
    );
    mirror.evict_unpinned().await.unwrap();
    assert!(blob.exists(), "the remaining request still pins the blob");
    drop(last);
    assert_eq!(mirror.requests(), 0);
    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        while blob.exists() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(lease.sweep_requested.load(Ordering::SeqCst));
    drop(lease);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Bytes of the blobs and partials in `directory`. A fill in flight renames
/// its partial to a blob, or removes it, off the runtime: a name listed and
/// gone before its stat is a listing taken mid-change, so the directory is
/// listed again.
fn blob_bytes(directory: &std::path::Path) -> u64 {
    'listing: loop {
        let mut total = 0;
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if !MirrorStore::cache_name(&name, ".blob")
                && !MirrorStore::cache_name(&name, ".partial")
            {
                continue;
            }
            match entry.metadata() {
                Ok(metadata) => total += metadata.len(),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue 'listing,
                Err(error) => panic!("{name}: {error}"),
            }
        }
        return total;
    }
}

fn temporary_directory(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "fyrr-mirror-{name}-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ))
}

/// `count` objects of `size` bytes under `dataset.lance/data/`, named in manifest order.
async fn numbered_files(
    source: &object_store::memory::InMemory,
    count: usize,
    size: usize,
) -> Vec<fyrr_core::envelope::FileRef> {
    let mut files = Vec::new();
    for index in 0..count {
        let path = format!("data/f{index:03}.lance");
        let bytes = vec![u8::try_from(index % 251).unwrap(); size];
        files.push(file_ref(&path, &bytes));
        source
            .put(&Path::from(format!("dataset.lance/{path}")), bytes.into())
            .await
            .unwrap();
    }
    files
}

/// A mirror bound to `s3://bucket/dataset.lance` that reads every pinned
/// data file in pages, however small.
fn bound_mirror(directory: &std::path::Path, max_bytes: u64) -> Arc<MirrorStore> {
    let mut mirror = MirrorStore::new(directory.to_owned(), max_bytes).unwrap();
    Arc::get_mut(&mut mirror.shared).unwrap().whole_bytes = 0;
    mirror.bind_dataset("s3://bucket/dataset.lance").unwrap();
    Arc::new(mirror)
}

fn probes(mirror: &MirrorStore) -> (u64, u64, u64) {
    let probes = &mirror.shared.test.room_probes;
    (
        probes.listings.load(Ordering::SeqCst),
        probes.stats.load(Ordering::SeqCst),
        probes.scans.load(Ordering::SeqCst),
    )
}

#[tokio::test]
async fn make_room_scans_only_when_a_fill_does_not_fit() {
    let directory = temporary_directory("room-fit");
    let mirror = bound_mirror(&directory, 1000);
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 8, 10).await;
    // One file at a time: a fill's partial is created and renamed before the
    // next fill counts. Concurrent fills may count between the two, which
    // reports the partial's name to two counts and stats it twice.
    for file in &files {
        mirror
            .prewarm(source.clone(), std::slice::from_ref(file))
            .await
            .unwrap();
    }
    let (listings, stats, scans) = probes(&mirror);
    #[cfg(target_os = "linux")]
    assert_eq!(listings, 1, "one listing, then the changes reported");
    #[cfg(not(target_os = "linux"))]
    assert!(
        listings >= files.len() as u64,
        "each fill checks the directory"
    );
    assert_eq!(scans, 0, "nothing needed eviction, so nothing was scanned");
    assert!(
        stats <= 16,
        "each file is stat-ed when first seen, as a partial and as a blob: {stats}"
    );
    // Every entry is a hit now: no miss, no make_room, no directory work.
    mirror.prewarm(source.clone(), &files).await.unwrap();
    assert_eq!(probes(&mirror), (listings, stats, 0));
    assert_eq!(mirror.totals().hits, 8);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn make_room_accounts_files_left_by_an_earlier_process() {
    let directory = temporary_directory("room-earlier");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 5, 100).await;
    let earlier = bound_mirror(&directory, 1000);
    earlier.prewarm(source.clone(), &files[..3]).await.unwrap();
    assert_eq!(blob_bytes(&directory), 300);
    drop(earlier);
    // A new process with a smaller budget starts on the same directory.
    let mirror = bound_mirror(&directory, 350);
    let store = mirror.wrap("s3$bucket", source.clone());
    store
        .get(&Path::from("dataset.lance/data/f003.lance"))
        .await
        .unwrap();
    // 300 + 100 > 350: the files of the earlier process were counted, so one
    // of them was evicted to make room.
    assert_eq!(probes(&mirror).2, 1);
    assert_eq!(blob_bytes(&directory), 300);
    // A budget the earlier files leave room in needs no scan.
    let roomy = bound_mirror(&directory, 1000);
    roomy
        .wrap("s3$bucket", source.clone())
        .get(&Path::from("dataset.lance/data/f004.lance"))
        .await
        .unwrap();
    assert_eq!(probes(&roomy).2, 0);
    assert_eq!(blob_bytes(&directory), 400);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn make_room_sees_files_another_process_added_since_its_last_call() {
    let directory = temporary_directory("room-foreign");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 6, 100).await;
    let ours = bound_mirror(&directory, 300);
    let other = bound_mirror(&directory, 300);
    ours.prewarm(source.clone(), &files[..1]).await.unwrap();
    // The other process fills two more files. Our last view held one.
    other.prewarm(source.clone(), &files[1..3]).await.unwrap();
    let store = ours.wrap("s3$bucket", source.clone());
    store
        .get(&Path::from("dataset.lance/data/f003.lance"))
        .await
        .unwrap();
    assert!(blob_bytes(&directory) <= 300, "{}", blob_bytes(&directory));
    assert_eq!(
        probes(&ours).2,
        1,
        "the stale view did not fit and was scanned"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A file another process adds or removes is counted from the kernel's
/// report of it, without a listing; one written while the watch is lost is
/// counted by the listing after.
#[tokio::test]
async fn the_count_follows_files_another_process_adds_without_a_listing() {
    let directory = temporary_directory("room-reported");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 2, 100).await;
    let mirror = bound_mirror(&directory, 10_000);
    mirror.prewarm(source.clone(), &files).await.unwrap();
    assert_eq!(mirror.used_bytes().unwrap(), 200);
    let listings = probes(&mirror).0;
    // As another process writes them, under its own host lock.
    let foreign = directory.join(format!("{}.blob", "a".repeat(64)));
    let write = |path: &std::path::Path, len: u64| {
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .unwrap();
        file.set_len(len).unwrap();
    };
    write(&foreign, 700);
    assert_eq!(mirror.used_bytes().unwrap(), 900);
    std::fs::remove_file(&foreign).unwrap();
    assert_eq!(mirror.used_bytes().unwrap(), 200);
    #[cfg(not(target_os = "linux"))]
    let listings = listings + 2;
    assert_eq!(probes(&mirror).0, listings);
    // After a lost report, the directory is listed again.
    crate::sync::lock(&mirror.shared.usage).count_failed();
    write(&foreign, 300);
    assert_eq!(mirror.used_bytes().unwrap(), 500);
    assert_eq!(probes(&mirror).0, listings + 1);
    std::fs::remove_dir_all(directory).unwrap();
}

/// On a mirror full of pinned files, a read that cannot make room scans the
/// directory and the leases once; later reads find that scan standing until
/// a counted file or a lease changes, or a lease or download it found held
/// is no longer held, as when another process dies holding one.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_full_mirror_is_scanned_again_only_once_its_scan_could_differ() {
    let directory = temporary_directory("room-full");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 8, 100).await;
    let mirror = bound_mirror(&directory, 400);
    mirror.prewarm(source.clone(), &files[..4]).await.unwrap();
    // Another process pins the four files and holds its lease.
    let blobs: Vec<_> = files[..4]
        .iter()
        .map(|file| {
            mirror
                .blob_name("s3$bucket", &format!("dataset.lance/{}", file.path))
                .unwrap()
        })
        .collect();
    let lease = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join(format!("{}.lease", "b".repeat(64))))
        .unwrap();
    lease.lock().unwrap();
    serde_json::to_writer(&lease, &blobs).unwrap();
    let store = mirror.wrap("s3$bucket", source.clone());
    let read = async |index: usize| {
        let path = Path::from(format!("dataset.lance/{}", files[index].path));
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(bytes.as_ref(), vec![u8::try_from(index).unwrap(); 100]);
    };
    read(4).await;
    read(5).await;
    read(4).await;
    assert_eq!(
        probes(&mirror).2,
        1,
        "one scan, standing for the later reads"
    );
    // An unpinned file appears: a scan evicts it.
    let foreign = directory.join(format!("{}.blob", "c".repeat(64)));
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&foreign)
        .unwrap()
        .set_len(10)
        .unwrap();
    read(5).await;
    assert_eq!(probes(&mirror).2, 2);
    assert!(!foreign.exists());
    read(5).await;
    assert_eq!(probes(&mirror).2, 2);
    // The lease's holder ends: the directory is unchanged, the lock is gone.
    drop(lease);
    read(6).await;
    assert_eq!(
        probes(&mirror).2,
        3,
        "the lease no longer held, a scan evicts"
    );
    assert_eq!(blob_bytes(&directory), 400);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A full scan's result never lets a later fill past the budget, with a
/// watch on the directory or without one (here the directory reached by a
/// second path, which shares the first path's watch and gets none): a file
/// added since is evicted first, as on main.
#[test]
fn a_full_scan_lets_no_fill_past_the_budget_with_or_without_a_watch() {
    for second_path in [false, true] {
        let directory = temporary_directory(if second_path {
            "full-unwatched"
        } else {
            "full-watched"
        });
        let watched = MirrorStore::new(directory.clone(), 450).unwrap();
        watched.used_bytes().unwrap();
        let mirror = if second_path {
            let alias = directory.join("..").join(directory.file_name().unwrap());
            MirrorStore::new(alias, 450).unwrap()
        } else {
            watched
        };
        let write = |name: &str, len: u64| {
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(directory.join(name))
                .unwrap()
                .set_len(len)
                .unwrap();
        };
        let pinned: Vec<String> = (0..4)
            .map(|i| format!("{}.blob", i.to_string().repeat(64)))
            .collect();
        for name in &pinned {
            write(name, 100);
        }
        let lease = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(directory.join(format!("{}.lease", "b".repeat(64))))
            .unwrap();
        lease.lock().unwrap();
        serde_json::to_writer(&lease, &pinned).unwrap();
        assert!(!mirror.make_room(100, 100).unwrap(), "full of pinned files");
        assert!(mirror.make_room(50, 50).unwrap());
        write(&format!("{}.blob", "e".repeat(64)), 50);
        assert!(
            mirror.make_room(50, 50).unwrap(),
            "the unpinned file is evicted"
        );
        let used = mirror.used_bytes().unwrap();
        assert!(
            used + 50 <= 450,
            "second path {second_path}: room granted past the budget: {used} + 50 > 450"
        );
        drop(lease);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

#[cfg(feature = "test-store")]
mod latency {
    use super::*;
    use fyrr_storage::test_store::latency::LatencyStore;
    use std::time::Duration;

    const LATENCY: Duration = Duration::from_secs(1);

    struct Fixture {
        directory: PathBuf,
        mirror: Arc<MirrorStore>,
        source: Arc<object_store::memory::InMemory>,
        files: Vec<fyrr_core::envelope::FileRef>,
    }
    async fn fixture(name: &str, count: usize, size: usize, max_bytes: u64) -> Fixture {
        let directory = temporary_directory(name);
        let mirror = bound_mirror(&directory, max_bytes);
        let source = Arc::new(object_store::memory::InMemory::new());
        let files = numbered_files(&source, count, size).await;
        Fixture {
            directory,
            mirror,
            source,
            files,
        }
    }

    /// Runs in a process of its own: between its fork and `execve`, a process
    /// another test of this executable spawns holds every descriptor of this
    /// one, `mirror.lock` included, and the paused clock skips through the
    /// lock polls of the fills meanwhile, minutes of time in which no read is
    /// in flight (#399, N107).
    #[test]
    fn prewarm_fills_files_within_the_concurrency_bound() {
        let child = "mirror::tests::latency::prewarm_rounds_child_process";
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "--ignored", child])
            .output()
            .unwrap();
        let report = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(output.status.success(), "{report}");
        assert!(report.contains("test result: ok. 1 passed"), "{report}");
    }

    #[tokio::test(start_paused = true)]
    #[ignore = "child of prewarm_fills_files_within_the_concurrency_bound"]
    async fn prewarm_rounds_child_process() {
        let Fixture {
            directory,
            mirror,
            source,
            files,
        } = fixture("prewarm-rounds", 40, 10, 1024).await;
        let (mirror, _lease) = pinned(&mirror, &files).await;
        let store = LatencyStore::new(source, LATENCY);
        let start = tokio::time::Instant::now();
        mirror
            .prewarm(Arc::new(store.clone()), &files)
            .await
            .unwrap();
        let elapsed = start.elapsed();
        assert_eq!(store.requests(), 40, "one object GET per file");
        assert_eq!(store.bytes(), 400);
        assert!(
            store
                .reads()
                .iter()
                .all(|read| !read.head && read.range.is_none())
        );
        assert_eq!(store.peak_in_flight(), MirrorStore::PREWARM_CONCURRENCY);
        assert_eq!(
            store.rounds(elapsed),
            40_u128.div_ceil(MirrorStore::PREWARM_CONCURRENCY as u128),
            "40 fills at the concurrency bound take ceil(40 / bound) rounds: {elapsed:?}"
        );
        let totals = mirror.totals();
        assert_eq!((totals.requests, totals.bytes), (40, 400));
        for file in &files {
            let path = Path::from(format!("dataset.lance/{}", file.path));
            let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
            assert!(
                mirror
                    .verified_file(&blob, Some(&file.digest))
                    .await
                    .unwrap()
            );
            assert!(blob.with_extension("checksum").exists());
        }
        assert_eq!(blob_bytes(&directory), 400);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn warming_downloads_nothing_while_a_request_runs() {
        let Fixture {
            directory,
            mirror,
            source,
            files,
        } = fixture("prewarm-yields", 20, 10, 1024).await;
        let (mirror, lease) = pinned(&mirror, &files).await;
        let store = LatencyStore::new(source, LATENCY);
        let request = lease.request().unwrap();
        // The request's own fill does not stop for it.
        mirror
            .prewarm_if_room(Arc::new(store.clone()), &files[..1])
            .await
            .unwrap();
        assert_eq!(store.requests(), 1);
        // Warming takes what the mirror holds, and stops before a download.
        assert_eq!(
            mirror.prewarm(Arc::new(store.clone()), &files).await,
            Err(Busy)
        );
        assert_eq!(store.requests(), 1, "no download while a request runs");
        drop(request);
        mirror
            .prewarm(Arc::new(store.clone()), &files)
            .await
            .unwrap();
        assert_eq!(store.requests(), 20, "the rest once no request runs");
        // With every file here, a request stops nothing.
        let _request = lease.request().unwrap();
        mirror
            .prewarm(Arc::new(store.clone()), &files)
            .await
            .unwrap();
        assert_eq!(store.requests(), 20);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn prewarm_failure_stops_new_fills_and_keeps_the_error() {
        let Fixture {
            directory,
            mirror,
            source,
            mut files,
        } = fixture("prewarm-missing", 60, 10, 4096).await;
        source
            .delete(&Path::from("dataset.lance/data/f007.lance"))
            .await
            .unwrap();
        let (mirror, _lease) = pinned(&mirror, &files).await;
        let store = LatencyStore::new(source.clone(), LATENCY);
        assert_eq!(
            mirror.prewarm(Arc::new(store.clone()), &files).await,
            Err(StorageUnavailable)
        );
        assert!(
            store.requests() < 2 * MirrorStore::PREWARM_CONCURRENCY,
            "no new fill starts once one failed: {}",
            store.requests()
        );
        // A size mismatch is the same failure as a missing object.
        source
            .put(&Path::from("dataset.lance/data/f007.lance"), "x".into())
            .await
            .unwrap();
        files[7].size_bytes = 10;
        assert_eq!(
            mirror.prewarm(source.clone(), &files).await,
            Err(StorageUnavailable)
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn prewarm_reports_a_storage_failure_before_a_capacity_failure() {
        // The first file is larger than the whole budget and the second is
        // missing. A capacity failure can be caused by another failure in the
        // batch, so the storage failure is the one reported.
        let Fixture {
            directory,
            mirror,
            source,
            mut files,
        } = fixture("prewarm-order", 6, 10, 25).await;
        source
            .put(
                &Path::from("dataset.lance/data/f000.lance"),
                vec![0u8; 30].into(),
            )
            .await
            .unwrap();
        files[0].size_bytes = 30;
        source
            .delete(&Path::from("dataset.lance/data/f001.lance"))
            .await
            .unwrap();
        let (mirror, _lease) = pinned(&mirror, &files).await;
        let store = LatencyStore::new(source.clone(), LATENCY);
        assert_eq!(
            mirror.prewarm(Arc::new(store), &files).await,
            Err(StorageUnavailable)
        );
        std::fs::remove_dir_all(directory).unwrap();
        // Now the missing file comes first: file 0 fits, 1 is missing, and
        // later files beyond the budget are out of capacity.
        let Fixture {
            directory,
            mirror,
            source,
            files,
        } = fixture("prewarm-order-second", 6, 10, 25).await;
        source
            .delete(&Path::from("dataset.lance/data/f001.lance"))
            .await
            .unwrap();
        let (mirror, _lease) = pinned(&mirror, &files).await;
        let store = LatencyStore::new(source, LATENCY);
        assert_eq!(
            mirror.prewarm(Arc::new(store), &files).await,
            Err(StorageUnavailable)
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn concurrent_fills_never_exceed_the_byte_budget() {
        let budget = 205;
        let Fixture {
            directory,
            mirror,
            source,
            files,
        } = fixture("prewarm-budget", 40, 10, budget).await;
        let (mirror, _lease) = pinned(&mirror, &files).await;
        let worst = Arc::new(AtomicU64::new(0));
        let store = LatencyStore::new(source, LATENCY).observed({
            let (directory, worst) = (directory.clone(), worst.clone());
            move |_| {
                worst.fetch_max(blob_bytes(&directory), Ordering::SeqCst);
            }
        });
        // 40 pinned files of 10 bytes cannot all fit 205 bytes, so the fill fails
        // the way a sequential one fails: out of capacity.
        assert_eq!(
            mirror.prewarm(Arc::new(store.clone()), &files).await,
            Err(ReaderError::MirrorCapacityExhausted)
        );
        assert!(store.peak_in_flight() <= MirrorStore::PREWARM_CONCURRENCY);
        assert!(worst.load(Ordering::SeqCst) <= budget);
        let used = blob_bytes(&directory);
        assert!(used <= budget && used >= 190, "{used}");
        std::fs::remove_dir_all(directory).unwrap();
    }
}

/// A mirror bound to `dataset.lance` with one pinned `data/` object of `size`
/// bytes, and the store a reader of that mirror sees.
struct PagedFixture {
    directory: PathBuf,
    mirror: Arc<MirrorStore>,
    source: Arc<object_store::memory::InMemory>,
    store: Arc<dyn ObjectStore>,
    files: Vec<fyrr_core::envelope::FileRef>,
    lease: Option<Arc<MirrorLease>>,
    path: Path,
    blob: PathBuf,
}
const PAGED_SIZE: usize = 100_000;
impl PagedFixture {
    async fn new(name: &str, max_bytes: u64) -> Self {
        Self::at(name, max_bytes, "data/f.lance").await
    }
    /// The object at `relative` to the dataset root.
    async fn at(name: &str, max_bytes: u64, relative: &str) -> Self {
        Self::in_directory(temporary_directory(name), max_bytes, relative).await
    }
    /// The same, with the mirror in `directory`.
    async fn in_directory(directory: PathBuf, max_bytes: u64, relative: &str) -> Self {
        let mirror = bound_mirror(&directory, max_bytes);
        let source = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from(format!("dataset.lance/{relative}"));
        source.put(&path, Self::bytes(0).into()).await.unwrap();
        let files = vec![file_ref(relative, &Self::bytes(0))];
        let (mirror, lease) = pinned(&mirror, &files).await;
        let lease = Some(lease);
        let store = mirror.wrap("s3$bucket", source.clone());
        let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
        Self {
            directory,
            mirror,
            source,
            store,
            files,
            lease,
            path,
            blob,
        }
    }
    /// The object's content; `seed` changes every byte.
    fn bytes(seed: usize) -> Vec<u8> {
        (0..PAGED_SIZE)
            .map(|i| u8::try_from((i * 7 + seed) % 251).unwrap())
            .collect()
    }
    async fn read(&self, range: std::ops::Range<u64>) -> object_store::Result<Vec<u8>> {
        Ok(self.store.get_range(&self.path, range).await?.to_vec())
    }
    fn exists(&self, extension: &str) -> bool {
        self.blob.with_extension(extension).exists()
    }
}
impl Drop for PagedFixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// A small data file in a mirror of `max_bytes`, pinned at `PAGED_SIZE`,
/// whose stored object holds `content`.
async fn small_file(
    name: &str,
    max_bytes: u64,
    content: Vec<u8>,
) -> (
    PathBuf,
    Arc<MirrorStore>,
    Arc<dyn ObjectStore>,
    Arc<MirrorLease>,
    Path,
) {
    let directory = temporary_directory(name);
    let mirror = Arc::new({
        let mirror = MirrorStore::new(directory.clone(), max_bytes).unwrap();
        mirror.bind_dataset("s3://bucket/dataset.lance").unwrap();
        mirror
    });
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    // The manifest states `content` when it has the pinned size, and the
    // fixture's bytes otherwise.
    let stated = if content.len() == PAGED_SIZE {
        content.clone()
    } else {
        PagedFixture::bytes(0)
    };
    source.put(&path, content.into()).await.unwrap();
    let (mirror, lease) = pinned(&mirror, &[file_ref("data/f.lance", &stated)]).await;
    let store = mirror.wrap("s3$bucket", source);
    (directory, mirror, store, lease, path)
}

/// A small data file larger than the mirror, or than its disk has room for,
/// is read past it, one request per read, and one whose stored size differs
/// from the manifest fails.
#[tokio::test]
async fn a_small_data_file_that_cannot_be_kept_whole_is_not_downloaded_whole() {
    let expected = PagedFixture::bytes(0);
    for (name, max_bytes, free) in [
        ("small-no-room", 50_000, None),
        ("small-no-disk", 1 << 20, Some(DISK_RESERVE)),
    ] {
        let (directory, mirror, store, _lease, path) =
            small_file(name, max_bytes, expected.clone()).await;
        mirror.shared.test.disk.set(free);
        for range in [90_000..100_000_usize, 0..4096] {
            let bytes = range.start as u64..range.end as u64;
            assert_eq!(
                store.get_range(&path, bytes).await.unwrap(),
                expected[range]
            );
        }
        let totals = mirror.totals();
        assert_eq!(totals.requests, 2, "{name}: one ranged request per read");
        assert!(
            totals.bytes < PAGED_SIZE as u64,
            "{name}: never the whole file"
        );
        std::fs::remove_dir_all(directory).unwrap();
    }

    // A file that fits alone but not next to a pinned one: no whole GET.
    let (directory, mirror, store, _lease, path) =
        small_file("small-full", 150_000, expected.clone()).await;
    let other = Path::from("dataset.lance/data/g.lance");
    let source = Arc::new(object_store::memory::InMemory::new());
    source.put(&path, expected.clone().into()).await.unwrap();
    source.put(&other, expected.clone().into()).await.unwrap();
    let both = [
        file_ref("data/f.lance", &expected),
        file_ref("data/g.lance", &expected),
    ];
    let (mirror, _other_lease) = pinned(&mirror, &both).await;
    let store_both = mirror.wrap("s3$bucket", source);
    drop(store);
    store_both.get_range(&other, 0..4096).await.unwrap();
    let before = mirror.totals();
    assert_eq!((before.requests, before.bytes), (1, PAGED_SIZE as u64));
    for range in [90_000..100_000_usize, 0..4096] {
        let bytes = range.start as u64..range.end as u64;
        assert_eq!(
            store_both.get_range(&path, bytes).await.unwrap(),
            expected[range]
        );
    }
    let after = mirror.totals();
    assert_eq!(
        after.requests - before.requests,
        2,
        "one ranged request per read"
    );
    assert!(
        after.bytes - before.bytes < PAGED_SIZE as u64,
        "never the whole file"
    );
    std::fs::remove_dir_all(directory).unwrap();

    let (directory, _mirror, store, _lease, path) =
        small_file("small-changed", 1 << 20, vec![0; 10]).await;
    assert!(store.get_range(&path, 0..5).await.is_err());
    assert!(
        !std::fs::read_dir(&directory).unwrap().any(|entry| entry
            .unwrap()
            .path()
            .extension()
            .is_some_and(|e| e == "blob")),
        "a file of another size is not kept"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A data or index file no larger than `WHOLE_FILE_BYTES` is downloaded whole by its
/// first ranged read: one request instead of one per scattered range.
#[tokio::test]
async fn a_small_data_file_is_downloaded_whole_on_its_first_read() {
    for relative in ["data/f.lance", "_indices/u/index.idx"] {
        small_file_is_downloaded_whole(relative).await;
    }
}

async fn small_file_is_downloaded_whole(relative: &str) {
    let directory = temporary_directory("small-whole");
    let mirror = Arc::new({
        let mirror = MirrorStore::new(directory.clone(), 1 << 20).unwrap();
        assert!(mirror.shared.whole_bytes >= PAGED_SIZE as u64);
        mirror.bind_dataset("s3://bucket/dataset.lance").unwrap();
        mirror
    });
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from(format!("dataset.lance/{relative}"));
    let expected = PagedFixture::bytes(0);
    source.put(&path, expected.clone().into()).await.unwrap();
    let (mirror, _lease) = pinned(&mirror, &[file_ref(relative, &expected)]).await;
    let store = mirror.wrap("s3$bucket", source);
    assert_eq!(store.head(&path).await.unwrap().size, PAGED_SIZE as u64);
    assert_eq!(
        mirror.totals().requests,
        0,
        "a pinned head needs no request"
    );
    for range in [90_000..100_000_usize, 0..4096, 50_000..50_010] {
        let bytes = range.start as u64..range.end as u64;
        assert_eq!(
            store.get_range(&path, bytes).await.unwrap(),
            expected[range]
        );
    }
    assert_eq!(
        (mirror.totals().requests, mirror.totals().bytes),
        (1, PAGED_SIZE as u64),
        "one whole download serves every range"
    );
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    assert!(blob.exists() && !blob.with_extension("sparse").exists());
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn data_ranges_fetch_only_the_pages_they_lack() {
    let f = PagedFixture::new("pages", 1 << 20).await;
    let expected = PagedFixture::bytes(0);
    let head = f.store.head(&f.path).await.unwrap();
    assert_eq!(head.size, PAGED_SIZE as u64);
    assert_eq!(
        f.mirror.totals().requests,
        0,
        "a pinned head needs no request"
    );
    assert_eq!(
        f.read(10_000..10_100).await.unwrap(),
        expected[10_000..10_100]
    );
    assert_eq!(
        (f.mirror.totals().requests, f.mirror.totals().bytes),
        (1, 4096),
        "one page"
    );
    assert_eq!(
        f.read(10_000..10_100).await.unwrap(),
        expected[10_000..10_100]
    );
    assert_eq!(
        f.mirror.totals().requests,
        1,
        "a held page is not fetched again"
    );
    assert_eq!(
        f.read(10_000..20_000).await.unwrap(),
        expected[10_000..20_000]
    );
    assert_eq!(
        (f.mirror.totals().requests, f.mirror.totals().bytes),
        (2, 3 * 4096),
        "only the two missing pages"
    );
    // A cold span checks `.map` first and issues no `.sparse` pread when all
    // entries are absent; reading the warm span afterwards reads `.sparse`.
    f.mirror.shared.test.sparse_reads.store(0, Ordering::SeqCst);
    assert_eq!(f.read(90_000..100_000).await.unwrap(), expected[90_000..]);
    assert_eq!(
        f.mirror.shared.test.sparse_reads.load(Ordering::SeqCst),
        0,
        "cold span must not pread .sparse before checking .map"
    );
    assert_eq!(f.read(90_000..100_000).await.unwrap(), expected[90_000..]);
    assert_eq!(
        f.mirror.shared.test.sparse_reads.load(Ordering::SeqCst),
        1,
        "warm span reads .sparse once"
    );
    assert_eq!(
        f.mirror.totals().bytes,
        3 * 4096 + (100_000 - 21 * 4096),
        "the last page is short"
    );
    // Missing pages a few pages apart are fetched by one request.
    assert_eq!(f.read(0..1).await.unwrap(), expected[..1]);
    let before = f.mirror.totals();
    let mut ranges = f
        .store
        .get_ranges(&f.path, &[30_000..30_010, 50_000..50_010])
        .await
        .unwrap()
        .into_iter();
    assert_eq!(ranges.next().unwrap(), expected[30_000..30_010]);
    assert_eq!(ranges.next().unwrap(), expected[50_000..50_010]);
    assert_eq!(f.mirror.totals().requests - before.requests, 1);
    assert!(f.exists("sparse") && f.exists("map") && !f.exists("blob"));
    assert_eq!(
        std::fs::metadata(f.blob.with_extension("map"))
            .unwrap()
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
}

/// An `_indices/` file above the threshold is read in verified pages like a
/// data file, and warming replaces its pages with the complete file.
#[tokio::test]
async fn index_ranges_fetch_only_the_pages_they_lack() {
    let f = PagedFixture::at("pages-index", 1 << 20, "_indices/u/index.idx").await;
    let expected = PagedFixture::bytes(0);
    assert_eq!(f.store.head(&f.path).await.unwrap().size, PAGED_SIZE as u64);
    assert_eq!(
        f.mirror.totals().requests,
        0,
        "a pinned head needs no request"
    );
    assert_eq!(
        f.read(10_000..10_100).await.unwrap(),
        expected[10_000..10_100]
    );
    assert_eq!(
        (f.mirror.totals().requests, f.mirror.totals().bytes),
        (1, 4096),
        "one page"
    );
    assert_eq!(
        f.read(10_000..20_000).await.unwrap(),
        expected[10_000..20_000]
    );
    assert_eq!(
        (f.mirror.totals().requests, f.mirror.totals().bytes),
        (2, 3 * 4096),
        "only the two missing pages"
    );
    assert!(f.exists("sparse") && f.exists("map") && !f.exists("blob"));
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob") && !f.exists("sparse") && !f.exists("map"));
    let requests = f.mirror.totals().requests;
    assert_eq!(
        f.read(60_000..70_000).await.unwrap(),
        expected[60_000..70_000]
    );
    assert_eq!(f.mirror.totals().requests, requests);
}

/// An index file that fits the mirror but not together with its page map is
/// downloaded whole by one request, not read past the mirror range by range.
#[tokio::test]
async fn an_index_file_that_fits_only_without_its_map_is_downloaded_whole() {
    let size = PAGED_SIZE as u64;
    let f = PagedFixture::at("pages-no-map-room", size, "_indices/u/index.idx").await;
    assert!(!f.mirror.pages_fit(size));
    let expected = PagedFixture::bytes(0);
    for range in [90_000..100_000_usize, 0..4096] {
        let bytes = range.start as u64..range.end as u64;
        assert_eq!(f.read(bytes).await.unwrap(), expected[range]);
    }
    assert_eq!(
        (f.mirror.totals().requests, f.mirror.totals().bytes),
        (1, size),
        "one whole download serves every range"
    );
    assert!(f.exists("blob") && !f.exists("sparse"));
}

#[tokio::test]
async fn a_damaged_or_unrecorded_page_is_fetched_again() {
    let f = PagedFixture::new("pages-damaged", 1 << 20).await;
    let expected = PagedFixture::bytes(0);
    assert_eq!(f.read(0..20_000).await.unwrap(), expected[..20_000]);
    let requests = f.mirror.totals().requests;
    {
        let sparse = std::fs::OpenOptions::new()
            .write(true)
            .open(f.blob.with_extension("sparse"))
            .unwrap();
        std::os::unix::fs::FileExt::write_all_at(&sparse, &[0xff; 10], 4096).unwrap();
        let map = std::fs::OpenOptions::new()
            .write(true)
            .open(f.blob.with_extension("map"))
            .unwrap();
        // The entry of page 3 is lost, as after a crash between page and entry.
        std::os::unix::fs::FileExt::write_all_at(&map, &[0; 16], 128 + 3 * 16).unwrap();
    }
    // A restarted process verifies each page before serving it.
    let mut restarted = MirrorStore::new(f.directory.clone(), 1 << 20).unwrap();
    Arc::get_mut(&mut restarted.shared).unwrap().whole_bytes = 0;
    restarted.bind_dataset("s3://bucket/dataset.lance").unwrap();
    let (restarted, _lease) = pinned(&restarted, &f.files).await;
    let store = restarted.wrap("s3$bucket", f.source.clone());
    assert_eq!(
        store.get_range(&f.path, 0..20_000).await.unwrap().to_vec(),
        expected[..20_000]
    );
    assert_eq!(
        (restarted.totals().requests, restarted.totals().bytes),
        (1, 3 * 4096),
        "pages 1 to 3 are fetched again in one request"
    );
    assert_eq!(f.mirror.totals().requests, requests);
}

/// An object whose bytes changed, at its size or longer, fails closed and
/// drops the pages kept of it.
#[tokio::test]
async fn a_changed_object_fails_closed_and_drops_its_pages() {
    for (name, changed) in [
        ("pages-changed", PagedFixture::bytes(1)),
        ("pages-size", vec![0; 2 * PAGED_SIZE]),
    ] {
        let f = PagedFixture::new(name, 1 << 20).await;
        f.read(0..100).await.unwrap();
        assert!(f.exists("sparse"), "{name}");
        f.source.put(&f.path, changed.into()).await.unwrap();
        assert!(f.read(50_000..50_100).await.is_err(), "{name}");
        assert!(!f.exists("sparse") && !f.exists("map"), "{name}");
        // A size that differs from the manifest fails too.
        f.source.put(&f.path, vec![0; 10].into()).await.unwrap();
        assert!(f.read(0..5).await.is_err(), "{name}");
    }
}

#[tokio::test]
async fn prewarm_replaces_pages_with_the_complete_file() {
    let f = PagedFixture::new("pages-prewarm", 1 << 20).await;
    let expected = PagedFixture::bytes(0);
    f.read(0..100).await.unwrap();
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob") && !f.exists("sparse") && !f.exists("map"));
    let requests = f.mirror.totals().requests;
    assert_eq!(
        f.read(60_000..70_000).await.unwrap(),
        expected[60_000..70_000]
    );
    assert_eq!(f.mirror.totals().requests, requests);
}

#[tokio::test]
async fn pages_obey_the_byte_budget_and_the_pins() {
    // The object does not fit the budget, or its page and map the disk:
    // ranges are served and nothing is kept.
    let first = range::PAGE + MirrorStore::map_len(PAGED_SIZE as u64);
    for (name, max_bytes, free) in [
        ("pages-budget", 50_000, None),
        ("pages-disk", 1 << 20, Some(DISK_RESERVE + first - 1)),
    ] {
        let small = PagedFixture::new(name, max_bytes).await;
        small.mirror.shared.test.disk.set(free);
        let expected = PagedFixture::bytes(0);
        assert_eq!(small.read(0..10).await.unwrap(), expected[..10]);
        assert_eq!(small.read(0..10).await.unwrap(), expected[..10]);
        assert_eq!(small.mirror.totals().requests, 2, "{name}");
        assert!(!small.exists("sparse") && !small.exists("map"), "{name}");
    }

    let mut f = PagedFixture::new("pages-pins", 1 << 20).await;
    f.read(0..10).await.unwrap();
    f.mirror.evict_unpinned().await.unwrap();
    assert!(f.exists("sparse") && f.exists("map"), "pinned pages stay");
    drop(f.lease.take());
    f.mirror.evict_unpinned().await.unwrap();
    assert!(!f.exists("sparse") && !f.exists("map"), "unpinned pages go");
}

/// On a disk without room for a run the pages it holds stay and serve, the
/// run is answered and not kept, and a fill that would replace the pages asks
/// nothing. With room again the file is kept whole.
#[tokio::test]
async fn a_full_disk_keeps_the_pages_it_has() {
    let f = PagedFixture::new("pages-full-disk", 1 << 20).await;
    let expected = PagedFixture::bytes(0);
    let disk = |free: u64| f.mirror.shared.test.disk.set([free]);
    let requests = || f.mirror.totals().requests;
    f.read(0..10).await.unwrap();
    let kept = inode(&f.blob.with_extension("sparse"));
    disk(DISK_RESERVE + range::PAGE - 1);
    for asked in [2, 3] {
        assert_eq!(
            f.read(50_000..50_010).await.unwrap(),
            expected[50_000..50_010]
        );
        assert_eq!(requests(), asked, "served, not kept");
    }
    disk(DISK_RESERVE + PAGED_SIZE as u64 - 1);
    assert_eq!(
        f.mirror.prewarm(f.source.clone(), &f.files).await,
        Err(MirrorCapacityExhausted)
    );
    assert_eq!(f.read(0..10).await.unwrap(), expected[..10]);
    assert_eq!(requests(), 3, "no request for a file without room");
    assert_eq!(inode(&f.blob.with_extension("sparse")), kept);
    // Room before the request, taken by another download after it.
    let room = DISK_RESERVE + PAGED_SIZE as u64;
    f.mirror.shared.test.disk.set([room, room - 1]);
    assert_eq!(
        f.mirror.prewarm(f.source.clone(), &f.files).await,
        Err(MirrorCapacityExhausted)
    );
    assert_eq!(requests(), 4, "no second request for the same file");
    assert_eq!(inode(&f.blob.with_extension("sparse")), kept);
    // After the headers one question decides both that the file has its room
    // and that the pages go: room taken after it costs neither.
    f.mirror.shared.test.disk.set([room, room, room - 1]);
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob") && !f.exists("sparse"));
}

/// Runs stored at once may together break the disk's reserve, and a write may
/// fail: either way the read is answered from what it fetched and the stem's
/// pages, new or not, are dropped.
#[tokio::test]
async fn pages_that_break_the_disk_reserve_are_dropped_and_their_read_answered() {
    let expected = PagedFixture::bytes(0);
    for write_fails in [false, true] {
        for existing in [false, true] {
            let case = format!("write fails: {write_fails}, existing pages: {existing}");
            let f = PagedFixture::new("pages-reserve", 1 << 20).await;
            if existing {
                f.read(0..10).await.unwrap();
                assert!(f.exists("sparse"), "{case}");
            }
            let test = &f.mirror.shared.test;
            if write_fails {
                test.write_fails.store(true, Ordering::Relaxed);
            } else {
                // Room before the run is stored, none after.
                test.disk.set([u64::MAX, DISK_RESERVE - 1]);
            }
            assert_eq!(
                f.read(50_000..50_010).await.unwrap(),
                expected[50_000..50_010],
                "{case}"
            );
            assert!(!f.exists("sparse") && !f.exists("map"), "{case}");
        }
    }
}

/// Unpinned files give way to a full disk as to a full budget: only as many
/// as their blocks make room, though the disk reports the freed bytes late.
/// Pinned files stay, and the scan that found nothing more stands, but never
/// for the disk, which is asked again.
#[test]
fn eviction_for_a_full_disk_takes_only_what_it_needs() {
    const SIZE: u64 = 100_000;
    let directory = temporary_directory("disk-evict");
    let mirror = MirrorStore::new(directory.clone(), 1 << 20).unwrap();
    let disk = |free: &[u64]| mirror.shared.test.disk.set(free.iter().copied());
    let write = |digit: &str, extension: &str| {
        let path = directory.join(format!("{}.{extension}", digit.repeat(64)));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        file.write_all(&vec![1; usize::try_from(SIZE).unwrap()])
            .unwrap();
        path
    };
    for digit in ["0", "1", "2", "3"] {
        write(digit, "blob");
    }
    let pinned = write("4", "blob");
    let lease = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(directory.join(format!("{}.lease", "b".repeat(64))))
        .unwrap();
    lease.lock().unwrap();
    serde_json::to_writer(&lease, &[format!("{}.blob", "4".repeat(64))]).unwrap();

    // A proof gives way first, and a mirror could hold what it has and the
    // disk's free bytes, up to its budget.
    let proof = write("4", "proof");
    disk(&[DISK_RESERVE]);
    assert!(mirror.make_room(SIZE, SIZE).unwrap());
    assert!(!proof.exists());
    assert_eq!(blob_bytes(&directory), 5 * SIZE);
    // Pages give back their blocks, here none, not their length.
    let sparse = directory.join(format!("{}.sparse", "5".repeat(64)));
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&sparse)
        .unwrap()
        .set_len(3 * SIZE)
        .unwrap();
    assert_eq!(mirror.used_bytes().unwrap(), 8 * SIZE);
    disk(&[DISK_RESERVE + 50]);
    assert_eq!(mirror.capacity(), 5 * SIZE + 50);
    std::fs::remove_file(sparse).unwrap();
    disk(&[u64::MAX]);
    assert_eq!(mirror.capacity(), 1 << 20);

    // What counts against the budget is not what the disk must take now.
    disk(&[DISK_RESERVE]);
    assert!(mirror.make_room(SIZE, 0).unwrap());
    assert_eq!(blob_bytes(&directory), 5 * SIZE);
    assert!(mirror.make_room(2 * SIZE, 2 * SIZE).unwrap());
    assert_eq!(blob_bytes(&directory), 3 * SIZE, "two files were enough");

    assert!(!mirror.make_room(3 * SIZE, 3 * SIZE).unwrap());
    assert!(pinned.exists());
    assert_eq!(blob_bytes(&directory), SIZE, "all but the pinned file");
    let scans = probes(&mirror).2;
    assert!(!mirror.make_room(SIZE, SIZE).unwrap());
    disk(&[DISK_RESERVE, DISK_RESERVE + SIZE]);
    assert!(mirror.make_room(SIZE, SIZE).unwrap());
    #[cfg(target_os = "linux")]
    assert_eq!(probes(&mirror).2, scans, "the scan stands");
    #[cfg(not(target_os = "linux"))]
    assert_eq!(probes(&mirror).2, scans + 2, "each miss scans again");
    drop(lease);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A reservation has its blocks, or is no room: a disk that refuses them
/// fails nothing and leaves no partial.
#[tokio::test]
async fn a_reservation_takes_its_blocks_or_leaves_nothing() {
    let directory = temporary_directory("reserve");
    let mirror = MirrorStore::new(directory.clone(), u64::MAX).unwrap();
    mirror.shared.test.disk.set([u64::MAX]);
    let partial = directory.join(format!("{}.partial", "a".repeat(64)));
    let mut locked = mirror.locked().await.unwrap();
    for (size, taken) in [(0, true), (100_000, true), (1 << 63, false)] {
        let reserved;
        (locked, reserved) = mirror
            .reserve(locked, &partial, size, true, false)
            .await
            .unwrap();
        assert_eq!((reserved.is_some(), partial.exists()), (taken, taken));
        if let Some(file) = reserved {
            let meta = file.metadata().unwrap();
            assert_eq!(meta.len(), size);
            assert!(meta.blocks() * 512 >= size, "{size}: {}", meta.blocks());
            std::fs::remove_file(&partial).unwrap();
        }
    }
    drop(locked);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn unpinned_pages_are_evicted_to_make_room() {
    let mut f = PagedFixture::new("pages-evict", 150_000).await;
    f.read(0..10).await.unwrap();
    drop(f.lease.take());
    // Another object needs the room the unpinned pages hold.
    let other = Path::from("dataset.lance/data/g.lance");
    f.source.put(&other, vec![1; 100_000].into()).await.unwrap();
    assert_eq!(
        f.store
            .get(&other)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .len(),
        100_000
    );
    assert!(!f.exists("sparse") && !f.exists("map"));
}

#[tokio::test]
async fn pages_of_a_new_map_generation_are_verified_again() {
    let f = PagedFixture::new("pages-generation", 1 << 20).await;
    let expected = PagedFixture::bytes(0);
    f.read(0..40_000).await.unwrap();
    // The stem as another process would leave it after removing and creating
    // it again on the same inodes: a new generation, no pages held.
    {
        let map = std::fs::OpenOptions::new()
            .write(true)
            .open(f.blob.with_extension("map"))
            .unwrap();
        std::os::unix::fs::FileExt::write_all_at(&map, &[0x5a; 16], 16).unwrap();
        std::os::unix::fs::FileExt::write_all_at(&map, &[0; 10 * 16], 128).unwrap();
        let sparse = std::fs::OpenOptions::new()
            .write(true)
            .open(f.blob.with_extension("sparse"))
            .unwrap();
        sparse.set_len(0).unwrap();
        sparse.set_len(PAGED_SIZE as u64).unwrap();
    }
    let requests = f.mirror.totals().requests;
    assert_eq!(f.read(0..40_000).await.unwrap(), expected[..40_000]);
    assert_eq!(
        f.mirror.totals().requests,
        requests + 1,
        "pages verified under the old generation are not trusted"
    );
}

/// A complete copy that fails verification (corrupted bytes or a legacy
/// 64-byte flat-SHA256 `.checksum`) is downloaded again whole by the next read
/// of a new process, also when the mirror's free room is less than its size:
/// its own room is released first.
#[tokio::test]
async fn a_damaged_complete_file_is_downloaded_again() {
    for (name, max_bytes, legacy_checksum) in [
        ("pages-damaged-blob", 1 << 20, false),
        ("pages-damaged-tight", 150_000, false),
        ("pages-legacy-checksum", 1 << 20, true),
    ] {
        let f = PagedFixture::new(name, max_bytes).await;
        f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
        let expected = PagedFixture::bytes(0);
        if legacy_checksum {
            let checksum = f.blob.with_extension("checksum");
            std::fs::write(&checksum, hex::encode(Sha256::digest(&expected))).unwrap();
        } else {
            std::fs::OpenOptions::new()
                .write(true)
                .open(&f.blob)
                .unwrap()
                .write_all(b"rot")
                .unwrap();
        }
        // A new process verifies the complete file before trusting it.
        let restarted = Arc::new({
            let mut restarted = MirrorStore::new(f.directory.clone(), max_bytes).unwrap();
            Arc::get_mut(&mut restarted.shared).unwrap().whole_bytes = 0;
            restarted.bind_dataset("s3://bucket/dataset.lance").unwrap();
            restarted
        });
        let (restarted, _lease) = pinned(&restarted, &f.files).await;
        let store = restarted.wrap("s3$bucket", f.source.clone());
        for range in [0..10_usize, 5_000..5_010, 90_000..90_100] {
            assert_eq!(
                store
                    .get_range(&f.path, range.start as u64..range.end as u64)
                    .await
                    .unwrap()
                    .to_vec(),
                expected[range],
                "{name}"
            );
        }
        assert_eq!(
            restarted.totals().requests,
            1,
            "{name}: one whole download heals it"
        );
        assert!(!f.exists("sparse"), "{name}");
        assert!(
            restarted.verified_file(&f.blob, None).await.unwrap(),
            "{name}"
        );
    }
}

#[tokio::test]
async fn heads_and_ranges_of_paged_files_share_a_stable_tag() {
    let f = PagedFixture::new("pages-tag", 1 << 20).await;
    let head = f.store.head(&f.path).await.unwrap();
    let read = f
        .store
        .get_opts(
            &f.path,
            GetOptions {
                range: Some((0..10).into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(head.e_tag.is_some());
    assert_eq!(read.meta.e_tag, head.e_tag);
    // Suffix and offset ranges resolve against the manifest size.
    let expected = PagedFixture::bytes(0);
    let suffix = f
        .store
        .get_opts(
            &f.path,
            GetOptions {
                range: Some(GetRange::Suffix(10)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(suffix.range, 99_990..100_000);
    assert_eq!(suffix.bytes().await.unwrap(), expected[99_990..]);
    let offset = f
        .store
        .get_opts(
            &f.path,
            GetOptions {
                range: Some(GetRange::Offset(99_000)),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(offset.bytes().await.unwrap(), expected[99_000..]);
}

#[tokio::test]
async fn heads_of_other_files_are_not_answered_from_the_manifest() {
    let directory = temporary_directory("pages-index-head");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/_deletions/i/part.arrow");
    source.put(&path, vec![7; 100].into()).await.unwrap();
    let files = [file_ref("_deletions/i/part.arrow", &[7; 100])];
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", source);
    assert_eq!(store.head(&path).await.unwrap().size, 100);
    assert_eq!(mirror.totals().requests, 1, "the head reads the object");
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn a_paged_file_larger_than_the_budget_evicts_nothing() {
    let f = PagedFixture::new("pages-oversized", 60_000).await;
    // An unpinned file the oversized reads must leave in place.
    let other = Path::from("dataset.lance/data/g.lance");
    f.source.put(&other, vec![1; 1_000].into()).await.unwrap();
    f.store.get(&other).await.unwrap();
    let kept = f
        .directory
        .join(f.mirror.blob_name("s3$bucket", other.as_ref()).unwrap());
    assert!(kept.exists());
    let expected = PagedFixture::bytes(0);
    for _ in 0..2 {
        assert_eq!(f.read(0..10).await.unwrap(), expected[..10]);
    }
    assert!(kept.exists());
    assert!(!f.exists("sparse"));
    assert_eq!(f.mirror.totals().requests, 3);
}

#[tokio::test]
async fn prewarm_after_pages_needs_no_room_for_both() {
    // Room for the complete file, not for the file and its pages.
    let f = PagedFixture::new("pages-room", 150_000).await;
    f.read(0..100_000).await.unwrap();
    assert!(f.exists("sparse"));
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob") && !f.exists("sparse") && !f.exists("map"));
}

/// A whole copy for a walk that reads every partition costs one request, and
/// none where the mirror has no room for it: the walk then reads pages.
#[tokio::test]
async fn prewarm_if_room_copies_whole_only_what_fits_and_asks_nothing_otherwise() {
    let f = PagedFixture::at("room-fits", 1 << 20, "_indices/u/aux.idx").await;
    f.mirror
        .prewarm_if_room(f.source.clone(), &f.files)
        .await
        .unwrap();
    assert!(f.exists("blob"));
    assert_eq!(f.mirror.totals().requests, 1);

    let f = PagedFixture::at("room-short", 50_000, "_indices/u/aux.idx").await;
    for _ in 0..2 {
        assert_eq!(
            f.mirror.prewarm_if_room(f.source.clone(), &f.files).await,
            Err(MirrorCapacityExhausted)
        );
    }
    assert!(!f.exists("blob") && !f.exists("partial"));
    assert_eq!(f.mirror.totals().requests, 0, "no request, no head");

    // Room for the file, not beside what the mirror holds: nothing is evicted.
    let f = PagedFixture::at("room-held", 150_000, "_indices/u/aux.idx").await;
    let held = f.directory.join(format!("{}.blob", "a".repeat(64)));
    std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(&held)
        .unwrap()
        .write_all(&[0; 80_000])
        .unwrap();
    assert_eq!(
        f.mirror.prewarm_if_room(f.source.clone(), &f.files).await,
        Err(MirrorCapacityExhausted)
    );
    assert!(!f.exists("blob") && held.exists(), "nothing is evicted");
    assert_eq!(f.mirror.totals().requests, 0);
}

/// Room is reserved under the mirror's locks before any request: two files
/// that do not fit together are not both fetched, whatever their order, and
/// the one that is left costs nothing.
#[tokio::test]
async fn prewarm_if_room_reserves_room_for_one_of_two_files_that_do_not_fit_together() {
    let directory = temporary_directory("room-race");
    let mirror = bound_mirror(&directory, 150_000);
    let source = Arc::new(object_store::memory::InMemory::new());
    let mut files = Vec::new();
    for name in ["a", "b"] {
        let relative = format!("_indices/u/{name}.idx");
        source
            .put(
                &Path::from(format!("dataset.lance/{relative}")),
                PagedFixture::bytes(0).into(),
            )
            .await
            .unwrap();
        files.push(file_ref(&relative, &PagedFixture::bytes(0)));
    }
    let (mirror, _lease) = pinned(&mirror, &files).await;
    for _ in 0..2 {
        assert_eq!(
            mirror.prewarm_if_room(source.clone(), &files).await,
            Err(MirrorCapacityExhausted)
        );
    }
    let blobs = std::fs::read_dir(&directory)
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .path()
                .extension()
                .is_some_and(|e| e == "blob")
        })
        .count();
    assert_eq!(blobs, 1, "one of the two files was reserved");
    assert_eq!(mirror.totals().requests, 1, "the other asked nothing");
    assert!(
        std::fs::read_dir(&directory).unwrap().all(|entry| entry
            .unwrap()
            .path()
            .extension()
            .is_none_or(|e| e != "partial")),
        "no reservation is left behind"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A complete copy whose length is not the manifest's is never served: it is
/// removed with its checksum, and the read goes on from the object.
#[tokio::test]
async fn a_complete_copy_of_another_length_than_the_manifest_is_removed_not_served() {
    let f = PagedFixture::at("blob-length", 1 << 20, "_indices/u/aux.idx").await;
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob") && f.exists("checksum"));
    // A publication whose manifest states another length than the object's.
    let longer = file_ref(&f.files[0].path, &[0; PAGED_SIZE + 1]);
    let other = f
        .mirror
        .expecting(&[longer])
        .wrap("s3$bucket", f.source.clone());
    assert!(other.get_range(&f.path, 0..10).await.is_err());
    assert!(!f.exists("blob") && !f.exists("checksum"));
    // With the manifest right, the read is served from the object.
    assert_eq!(f.read(0..10).await.unwrap(), PagedFixture::bytes(0)[..10]);
}

/// A reader that found a copy of another length than the manifest's discards
/// only that copy: one another reader repaired meanwhile is served, not
/// removed and downloaded again.
#[tokio::test]
async fn a_copy_repaired_while_a_reader_waits_to_discard_it_is_kept() {
    let mut f = PagedFixture::at("blob-repaired", 1 << 20, "_indices/u/aux.idx").await;
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    // The object is created again with another length, which the manifest
    // now states: the kept copy is stale.
    let mut longer = PagedFixture::bytes(3);
    longer.push(7);
    f.source.put(&f.path, longer.clone().into()).await.unwrap();
    f.files[0] = file_ref(&f.files[0].path, &longer);
    f.mirror = Arc::new(f.mirror.expecting(&f.files));
    f.store = f.mirror.wrap("s3$bucket", f.source.clone());
    // One reader opens the stale copy and waits before it takes the locks.
    let gate = f.mirror.shared.test.verified_read.clone();
    gate.enabled.store(true, Ordering::SeqCst);
    let reading = tokio::spawn({
        let store = f.store.clone();
        let path = f.path.clone();
        async move { store.get_range(&path, 0..10).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    // Another reader repairs it.
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    let repaired = std::fs::metadata(&f.blob).unwrap().ino();
    let requests = f.mirror.totals().requests;
    gate.release.add_permits(1);
    assert_eq!(reading.await.unwrap().unwrap(), longer[..10]);
    assert!(f.exists("blob"), "the repaired copy is not discarded");
    assert_eq!(
        std::fs::metadata(&f.blob).unwrap().ino(),
        repaired,
        "the repaired copy is kept"
    );
    assert!(f.exists("checksum"));
    assert_eq!(
        f.mirror.totals().requests,
        requests,
        "the waiting reader is served by the repaired copy"
    );
}

/// A directory for a test on a disk file system, where a freed inode number is
/// given to the next file made, unlike on tmpfs; `None` without one.
fn disk_directory(name: &str) -> Option<PathBuf> {
    const TMPFS: u64 = 0x0102_1994;
    const RAMFS: u64 = 0x8584_58f6;
    let deps = std::env::current_exe().ok()?.parent()?.to_owned();
    [PathBuf::from("/var/tmp"), deps]
        .into_iter()
        .find_map(|parent| {
            let kind = (rustix::fs::statfs(&parent).ok()?.f_type as u64) & 0xffff_ffff;
            (kind != TMPFS && kind != RAMFS).then(|| {
                parent.join(format!(
                    "fyrr-mirror-{name}-{}-{}",
                    std::process::id(),
                    fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
                ))
            })
        })
}

/// A reader that found a copy stale holds it open while it waits for the
/// locks, so the copy another process publishes meanwhile cannot take its
/// inode number and be discarded in its place. On a disk file system the next
/// file made takes the lowest free inode, so a reader that closed the copy
/// first discards the repaired one.
#[tokio::test]
#[allow(clippy::print_stderr)]
async fn a_repaired_copy_never_takes_the_inode_a_waiting_reader_checked() {
    let Some(directory) = disk_directory("blob-inode") else {
        eprintln!("skipped: no disk file system for inode reuse (only tmpfs)");
        return;
    };
    let mut f = PagedFixture::in_directory(directory, 1 << 20, "_indices/u/aux.idx").await;
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    let stale = std::fs::metadata(&f.blob).unwrap().ino();
    // Written out, so that writeback holds no reference to the inode later.
    std::fs::File::open(&f.blob).unwrap().sync_all().unwrap();
    let checksum = f.blob.with_extension("checksum");
    std::fs::File::open(&checksum).unwrap().sync_all().unwrap();
    let mut longer = PagedFixture::bytes(3);
    longer.push(7);
    f.source.put(&f.path, longer.clone().into()).await.unwrap();
    f.files[0] = file_ref(&f.files[0].path, &longer);
    f.store = f
        .mirror
        .expecting(&f.files)
        .wrap("s3$bucket", f.source.clone());
    // The reader finds the copy stale and waits for the process lock.
    let held = f.mirror.shared.lock.clone().lock_owned().await;
    let reading = tokio::spawn({
        let store = f.store.clone();
        let path = f.path.clone();
        async move { store.get_range(&path, 0..10).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    assert!(!reading.is_finished());
    // Another process, under the host lock, discards the stale copy and
    // publishes the object again, as `populate` does. Files are made for up
    // to three seconds, each kept, until one gets the stale copy's number.
    let host = f.mirror.host_lock().await.unwrap();
    std::fs::remove_file(&checksum).unwrap();
    std::fs::remove_file(&f.blob).unwrap();
    let mut spares = Vec::new();
    let started = std::time::Instant::now();
    let (published, reused) = loop {
        let path = f.directory.join(format!("made-{}", spares.len()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        let reused = file.metadata().unwrap().ino() == stale;
        if reused || started.elapsed() > std::time::Duration::from_secs(3) {
            file.write_all(&longer).unwrap();
            break (path, reused);
        }
        spares.push(path);
        std::thread::sleep(std::time::Duration::from_millis(20));
    };
    let mut proof = MirrorStore::private_file(&checksum, true).unwrap();
    write!(proof, "{}", fyrr_core::pages::digest(&longer)).unwrap();
    drop(proof);
    std::fs::rename(published, &f.blob).unwrap();
    for spare in spares {
        std::fs::remove_file(spare).unwrap();
    }
    let repaired = std::fs::metadata(&f.blob).unwrap().ino();
    let requests = f.mirror.totals().requests;
    drop(host);
    drop(held);
    assert_eq!(reading.await.unwrap().unwrap(), longer[..10]);
    assert!(
        !reused,
        "the stale copy's inode was reused while a reader waited"
    );
    assert!(f.exists("blob"), "the repaired copy is not discarded");
    assert_eq!(std::fs::metadata(&f.blob).unwrap().ino(), repaired);
    assert!(f.exists("checksum"));
    assert_eq!(f.mirror.totals().requests, requests);
}

/// A copy put in place of a stale one while a reader waits to discard it, and
/// stale for that reader too, is discarded as the first: a range is then read
/// in pages, as main reads it, not by downloading the whole object.
#[tokio::test]
async fn a_replacement_stale_for_the_waiting_reader_keeps_its_range_read_paged() {
    let budget = 16 << 20;
    let f = PagedFixture::at("blob-replaced-stale", budget, "_indices/u/aux.idx").await;
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    // The object is created again with another length: the kept copy is stale.
    let mut files = f.files.clone();
    let first = vec![1u8; 3 << 20];
    f.source.delete(&f.path).await.unwrap();
    f.source.put(&f.path, first.clone().into()).await.unwrap();
    files[0] = file_ref(&files[0].path, &first);
    // A reader of that publication. A pin of it here would be refused, the
    // fixture's pin stating another file under the name; another process
    // has claims of its own, and reads as this unpinned handle does.
    let older = bound_mirror(&f.directory, budget).expecting(&files);
    // One reader opens the stale copy and waits before it takes the locks.
    let gate = older.shared.test.verified_read.clone();
    gate.enabled.store(true, Ordering::SeqCst);
    let reading = tokio::spawn({
        let store = older.wrap("s3$bucket", f.source.clone());
        let path = f.path.clone();
        async move { store.get_range(&path, 0..10).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.notified())
        .await
        .unwrap();
    // Another process keeps a later object of another length.
    let second = vec![2u8; first.len() + 1];
    f.source.delete(&f.path).await.unwrap();
    f.source.put(&f.path, second.clone().into()).await.unwrap();
    files[0] = file_ref(&files[0].path, &second);
    let newer = bound_mirror(&f.directory, budget).expecting(&files);
    newer.prewarm(f.source.clone(), &files).await.unwrap();
    // The object of the waiting reader's length is created again.
    f.source.delete(&f.path).await.unwrap();
    f.source
        .put(&f.path, vec![3u8; first.len()].into())
        .await
        .unwrap();
    let before = older.totals();
    gate.release.add_permits(1);
    assert_eq!(reading.await.unwrap().unwrap().as_ref(), &[3u8; 10]);
    let after = older.totals();
    assert_eq!(after.requests - before.requests, 1);
    assert_eq!(
        after.bytes - before.bytes,
        4096,
        "one page, as main reads it"
    );
}

/// An object whose size is not the manifest's is never kept, so no later read
/// serves it.
#[tokio::test]
async fn prewarm_if_room_keeps_no_object_of_another_size() {
    let mut f = PagedFixture::at("room-size", 1 << 20, "_indices/u/aux.idx").await;
    f.files[0].size_bytes += 1;
    assert!(
        f.mirror
            .prewarm_if_room(f.source.clone(), &f.files)
            .await
            .is_err()
    );
    assert!(!f.exists("blob") && !f.exists("partial"));
}

/// A partial that a crash left goes when pages are read, and with the lock
/// of a new download, before a count takes it for that download's.
#[tokio::test]
async fn a_partial_left_by_a_failed_download_does_not_stop_pages() {
    let f = PagedFixture::new("pages-stale-partial", 1 << 20).await;
    let interrupted = || {
        std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(f.blob.with_extension("partial"))
            .unwrap()
            .write_all(b"interrupted")
            .unwrap();
    };
    interrupted();
    f.read(0..10).await.unwrap();
    assert!(f.exists("sparse") && !f.exists("partial"));
    interrupted();
    let lock = f.mirror.download_lock(&f.blob).await.unwrap();
    assert!(f.exists("sparse") && !f.exists("partial"));
    lock.finish().await.unwrap();
}

/// A fill without room makes no request and counts no byte: the pinned size
/// is checked against the room before the request, so no body is fetched to
/// be dropped and no head stands in for it.
#[tokio::test]
async fn an_evicting_fill_without_room_makes_no_request() {
    let directory = temporary_directory("fill-no-room");
    let mirror = bound_mirror(&directory, 150_000);
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 2, 100_000).await;
    let (mirror, _lease) = pinned(&mirror, &files).await;
    mirror.shared.test.disk.set([DISK_RESERVE + 99_999]);
    assert_eq!(
        mirror.prewarm(source.clone(), &files).await,
        Err(MirrorCapacityExhausted)
    );
    assert_eq!(mirror.totals().requests, 0, "neither fits the disk");
    mirror.shared.test.disk.set([]);
    // One file fits; the other cannot evict the first, which is pinned.
    assert_eq!(
        mirror.prewarm(source.clone(), &files).await,
        Err(MirrorCapacityExhausted)
    );
    let totals = mirror.totals();
    assert_eq!((totals.requests, totals.bytes), (1, 100_000));
    assert_eq!(blob_bytes(&directory), 100_000);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A pinned file read past a mirror without room for it has the size its
/// manifest states, or the read fails: a body of another length is never
/// served, nor is the file then sent past the mirror unchecked.
#[tokio::test]
async fn a_read_without_room_refuses_a_size_the_manifest_does_not_state() {
    let directory = temporary_directory("room-size");
    let mirror = bound_mirror(&directory, 150_000);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, vec![7; 190_000].into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &[7; 200_000])];
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", source);
    for _ in 0..2 {
        assert!(store.get(&path).await.is_err());
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// `len` bytes that differ from one offset to the next.
fn content(len: usize) -> Vec<u8> {
    (0..len).map(|i| u8::try_from(i % 251).unwrap()).collect()
}

/// A pinned file of 100,000 bytes on a mirror of 60,000, read past it.
async fn past_the_mirror(
    name: &str,
    object: usize,
) -> (
    PathBuf,
    Arc<MirrorStore>,
    Arc<object_store::memory::InMemory>,
    Vec<fyrr_core::envelope::FileRef>,
) {
    let directory = temporary_directory(name);
    let mirror = bound_mirror(&directory, 60_000);
    let source = Arc::new(object_store::memory::InMemory::new());
    source
        .put(
            &Path::from("dataset.lance/data/f.lance"),
            content(object).into(),
        )
        .await
        .unwrap();
    let files = vec![file_ref("data/f.lance", &content(100_000))];
    (directory, mirror, source, files)
}

/// A range read past the mirror lies within the manifest's size, of an
/// object of that size: not past its end, after a fill that asked nothing.
#[tokio::test]
async fn a_range_past_the_mirror_stays_within_the_manifest() {
    let (directory, mirror, source, files) = past_the_mirror("past-range", 110_000).await;
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let _ = mirror.prewarm(source.clone(), &files).await;
    assert_eq!(mirror.totals().requests, 0, "the fill asks nothing");
    let store = mirror.wrap("s3$bucket", source);
    let path = Path::from("dataset.lance/data/f.lance");
    assert!(store.get_range(&path, 100_000..100_010).await.is_err());
    assert!(store.get_range(&path, 0..10).await.is_err());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A file read past the mirror once is read past it again with the same
/// checks: an object replaced by one of another size is refused.
#[tokio::test]
async fn a_file_read_past_the_mirror_before_is_checked_again() {
    let (directory, mirror, source, files) = past_the_mirror("past-again", 100_000).await;
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", source.clone());
    let path = Path::from("dataset.lance/data/f.lance");
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        content(100_000)
    );
    source.put(&path, content(90_000).into()).await.unwrap();
    assert!(store.get(&path).await.is_err());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A body read past the mirror that ends before the manifest's size is an
/// error, not a short answer.
#[tokio::test]
async fn a_short_body_past_the_mirror_is_an_error() {
    let (directory, mirror, source, files) = past_the_mirror("past-short", 100_000).await;
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", stalled_bodies(source, Arc::default(), true));
    let path = Path::from("dataset.lance/data/f.lance");
    let read = async { store.get(&path).await?.bytes().await };
    assert!(read.await.is_err());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A conditional read of a pinned file is checked like any other: an object
/// replaced by one of another size is refused, whatever its entity tag.
#[tokio::test]
async fn a_conditional_read_of_a_replaced_file_is_refused() {
    let (directory, mirror, source, files) = past_the_mirror("conditional", 100_000).await;
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", source.clone());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, content(90_000).into()).await.unwrap();
    let tag = source.head(&path).await.unwrap().e_tag.unwrap();
    let options = object_store::GetOptions {
        if_match: Some(tag),
        ..Default::default()
    };
    let read = async { store.get_opts(&path, options).await?.bytes().await };
    assert!(read.await.is_err());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A pinned file outside `data/` and `_indices/` has the size its manifest
/// states too: after a prewarm, an object of another size is refused.
#[tokio::test]
async fn a_pinned_transaction_of_another_size_is_refused() {
    let directory = temporary_directory("transaction-size");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/_transactions/0-a.txn");
    source.put(&path, content(90_000).into()).await.unwrap();
    let files = vec![file_ref("_transactions/0-a.txn", &content(100_000))];
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let _ = mirror.prewarm(source.clone(), &files).await;
    let store = mirror.wrap("s3$bucket", source);
    let read = async { store.get(&path).await?.bytes().await };
    assert!(read.await.is_err());
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    assert!(!blob.exists(), "refused before it is kept");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A range that reaches past the manifest's end is refused, not clipped to
/// the bytes before it.
#[tokio::test]
async fn a_range_past_the_end_is_refused_not_clipped() {
    let (directory, mirror, source, files) = past_the_mirror("past-end", 100_000).await;
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", source);
    let path = Path::from("dataset.lance/data/f.lance");
    assert!(store.get_range(&path, 99_990..100_010).await.is_err());
    assert_eq!(
        store.get_range(&path, 99_990..100_000).await.unwrap(),
        content(100_000)[99_990..]
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// Apparent bytes of every file the budget counts, read from the disk now.
fn counted_on_disk(directory: &std::path::Path) -> u64 {
    std::fs::read_dir(directory)
        .unwrap()
        .map(Result::unwrap)
        .filter(|entry| {
            let name = entry.file_name().to_string_lossy().into_owned();
            [".blob", ".partial", ".sparse", ".map", ".proof"]
                .iter()
                .any(|suffix| MirrorStore::cache_name(&name, suffix))
        })
        // A file deleted between the listing and its `stat` holds nothing.
        .filter_map(|entry| match entry.metadata() {
            Ok(meta) => Some(meta.len()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(error) => panic!("{error}"),
        })
        .sum()
}
/// Removes a test's directory however the test ends. The sweep a dropped
/// lease starts may create the host lock while the directory is removed, so
/// the removal is tried again until the directory is gone.
struct RemoveOnDrop(PathBuf);
impl Drop for RemoveOnDrop {
    fn drop(&mut self) {
        for _ in 0..100 {
            match std::fs::remove_dir_all(&self.0) {
                Ok(()) => return,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
                Err(_) => std::thread::sleep(std::time::Duration::from_millis(10)),
            }
        }
    }
}
fn inode(path: &std::path::Path) -> Option<u64> {
    use std::os::unix::fs::MetadataExt;
    std::fs::symlink_metadata(path).ok().map(|meta| meta.ino())
}
/// The manifest entry of `bytes` at `path`.
fn file_ref(path: &str, bytes: &[u8]) -> fyrr_core::envelope::FileRef {
    fyrr_core::envelope::FileRef {
        path: path.into(),
        size_bytes: bytes.len() as u64,
        digest: fyrr_core::pages::digest(bytes),
    }
}

/// A handle of `mirror` that reads `files` as a publication of them states
/// them, with them pinned.
async fn pinned(
    mirror: &MirrorStore,
    files: &[fyrr_core::envelope::FileRef],
) -> (Arc<MirrorStore>, Arc<MirrorLease>) {
    let handle = Arc::new(mirror.expecting(files));
    let lease = handle.pin().await.unwrap();
    (handle, lease)
}

/// The points at which a [`gated_bodies`] store holds a GET.
#[derive(Default)]
struct Gates {
    entered: tokio::sync::Notify,
    headers: tokio::sync::Notify,
    half: tokio::sync::Notify,
    body: tokio::sync::Notify,
}

/// A store that holds the whole GET of `path` before its headers, and again
/// before the second half of its body.
fn gated_bodies(
    inner: &Arc<object_store::memory::InMemory>,
    path: &Path,
) -> (Arc<dyn ObjectStore>, Arc<Gates>) {
    let gate = Arc::new(Gates::default());
    let (path, gates) = (path.clone(), gate.clone());
    let store =
        fyrr_storage::hooked::Hooked::new(inner.clone()).on_get(move |inner, location, options| {
            let (gate, gated) = (
                gates.clone(),
                location == path && !options.head && options.range.is_none(),
            );
            async move {
                if !gated {
                    return inner.get_opts(&location, options).await;
                }
                gate.entered.notify_one();
                gate.headers.notified().await;
                let result = inner.get_opts(&location, options).await?;
                let meta = result.meta.clone();
                let bytes = result.bytes().await?;
                let cut = bytes.len() / 2;
                let (first, rest) = (bytes.slice(..cut), bytes.slice(cut..));
                gate.half.notify_one();
                let stream =
                    futures::stream::iter([Ok(first)]).chain(futures::stream::once(async move {
                        gate.body.notified().await;
                        Ok(rest)
                    }));
                Ok(object_store::GetResult {
                    payload: object_store::GetResultPayload::Stream(Box::pin(stream)),
                    range: 0..meta.size,
                    meta,
                    attributes: Default::default(),
                    extensions: Default::default(),
                })
            }
        });
    (Arc::new(store), gate)
}

/// A request that fails leaves the pages of its file, as on main: a fill and
/// a whole read, after the object is gone at the source or answers with
/// another size, fail and keep the same page files, no partial and the same
/// counted bytes. Once the object is back, the complete file replaces them.
#[tokio::test]
async fn a_failed_request_keeps_the_pages_it_would_replace() {
    for whole in [false, true] {
        let name = if whole { "kept-read" } else { "kept-fill" };
        let f = PagedFixture::new(name, 1 << 20).await;
        assert_eq!(f.read(0..100).await.unwrap(), PagedFixture::bytes(0)[..100]);
        let before = counted_on_disk(&f.directory);
        let pages = || {
            (
                inode(&f.blob.with_extension("sparse")),
                inode(&f.blob.with_extension("map")),
            )
        };
        let kept = pages();
        let attempt = async || {
            if whole {
                assert!(f.store.get(&f.path).await.is_err(), "{name}");
            } else {
                assert!(
                    f.mirror.prewarm(f.source.clone(), &f.files).await.is_err(),
                    "{name}"
                );
            }
        };
        f.source.delete(&f.path).await.unwrap();
        attempt().await;
        assert_eq!(pages(), kept, "{name}: the same page files");
        assert!(!f.exists("partial") && !f.exists("blob"), "{name}");
        assert_eq!(counted_on_disk(&f.directory), before, "{name}");
        assert_eq!(
            f.read(0..100).await.unwrap(),
            PagedFixture::bytes(0)[..100],
            "{name}: the pages still serve"
        );
        f.source.put(&f.path, vec![9; 90_000].into()).await.unwrap();
        attempt().await;
        assert_eq!(pages(), kept, "{name}: another size keeps them too");
        assert!(!f.exists("partial") && !f.exists("blob"), "{name}");
        f.source
            .put(&f.path, PagedFixture::bytes(0).into())
            .await
            .unwrap();
        if whole {
            assert_eq!(
                f.store.get(&f.path).await.unwrap().bytes().await.unwrap(),
                PagedFixture::bytes(0)
            );
        } else {
            f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
        }
        assert!(f.exists("blob") && !f.exists("sparse") && !f.exists("partial"));
        assert_eq!(counted_on_disk(&f.directory), PAGED_SIZE as u64, "{name}");
    }
}

/// The complete file replaces pages within the budget at every step: no
/// partial before the headers, the pages serving meanwhile; a full partial
/// in their place during the body; the complete file at the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_complete_file_replaces_pages_within_the_budget() {
    let f = PagedFixture::new("swap-steps", 150_000).await;
    f.read(0..100).await.unwrap();
    let (gated, gate) = gated_bodies(&f.source, &f.path);
    let fill = {
        let (mirror, store, files) = (f.mirror.clone(), gated.clone(), f.files.clone());
        tokio::spawn(async move { mirror.prewarm(store, &files).await })
    };
    gate.entered.notified().await;
    assert!(!f.exists("partial") && f.exists("sparse") && f.exists("map"));
    assert_eq!(f.read(0..100).await.unwrap(), PagedFixture::bytes(0)[..100]);
    assert!(counted_on_disk(&f.directory) <= 150_000);
    gate.headers.notify_one();
    gate.half.notified().await;
    // The partial takes the place of the pages under the host lock, which a
    // listing of the mirror takes too, so this test waits for it.
    let partial = f.blob.with_extension("partial");
    while std::fs::metadata(&partial).map_or(0, |meta| meta.len()) != PAGED_SIZE as u64 {
        tokio::task::yield_now().await;
    }
    drop(f.mirror.locked().await.unwrap());
    assert!(!f.exists("sparse") && !f.exists("map"));
    assert!(counted_on_disk(&f.directory) <= 150_000);
    gate.body.notify_one();
    fill.await.unwrap().unwrap();
    assert!(f.exists("blob") && !f.exists("partial"));
    assert_eq!(counted_on_disk(&f.directory), PAGED_SIZE as u64);
}

/// A file takes the place of its pages in one step: whoever is next in line
/// for the locks, before the cleanup of the fill, counts the file or the
/// pages, never both. So it is when the fill is given up meanwhile, and when
/// the pages cannot be removed, which fails the fill.
#[tokio::test]
async fn a_file_and_the_pages_it_replaces_are_never_counted_together() {
    for stuck in [false, true] {
        let f = PagedFixture::new("swap-one-step", 150_000).await;
        f.read(0..100).await.unwrap();
        let hold = &f.mirror.shared.test.reserve_hold;
        let (release, held) = std::sync::mpsc::channel();
        *crate::sync::lock(&hold.release) = Some(held);
        let fill = tokio::spawn({
            let (mirror, source, files) = (f.mirror.clone(), f.source.clone(), f.files.clone());
            async move { mirror.prewarm(source, &files).await }
        });
        while !hold.entered.load(Ordering::SeqCst) {
            assert!(!fill.is_finished(), "the fill reserved nothing");
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let mut next = std::pin::pin!(f.mirror.locked());
        assert!(futures::poll!(next.as_mut()).is_pending());
        let failing = if stuck {
            // The mirror removes only files that are private to it.
            let sparse = f.blob.with_extension("sparse");
            std::fs::set_permissions(sparse, std::fs::Permissions::from_mode(0o644)).unwrap();
            Some(fill)
        } else {
            fill.abort();
            assert!(fill.await.unwrap_err().is_cancelled());
            None
        };
        release.send(()).unwrap();
        let locked = next.await.unwrap();
        let there = ["partial", "sparse", "map"].map(|extension| f.exists(extension));
        assert_eq!(there, [!stuck, stuck, stuck]);
        assert!(counted_on_disk(&f.directory) <= 150_000);
        drop(locked);
        if let Some(fill) = failing {
            assert_eq!(fill.await.unwrap(), Err(StorageUnavailable));
        }
    }
}

/// What another process, or the same one, counts while pages are replaced
/// is what the disk holds, so a second pinned file that does not fit beside
/// the first is refused: the budget holds whatever inode numbers the file
/// system gives out again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_count_after_pages_are_replaced_is_what_the_disk_holds() {
    for same in [false, true] {
        const MAX: u64 = 150_000;
        // On the disk of the working tree, which gives freed inode numbers
        // out again, unlike the tmpfs that runs the other tests.
        let directory = crate::repo().join("target/tmp").join(format!(
            "fyrr-mirror-count-{same}-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(directory.parent().unwrap()).unwrap();
        let _remove = RemoveOnDrop(directory.clone());
        let ours = bound_mirror(&directory, MAX);
        let other = if same {
            ours.clone()
        } else {
            bound_mirror(&directory, MAX)
        };
        let source = Arc::new(object_store::memory::InMemory::new());
        let put = async |name: &str, bytes: Vec<u8>| {
            let path = Path::from(format!("dataset.lance/{name}"));
            source.put(&path, bytes.into()).await.unwrap();
            path
        };
        // Two older files, evicted below, free low inode numbers.
        put("data/o1.lance", vec![1; 10]).await;
        put("data/o2.lance", vec![2; 10]).await;
        ours.prewarm(
            source.clone(),
            &[
                file_ref("data/o1.lance", &[1; 10]),
                file_ref("data/o2.lance", &[2; 10]),
            ],
        )
        .await
        .unwrap();
        let f = put("data/f.lance", PagedFixture::bytes(0)).await;
        put("data/g.lance", vec![7; PAGED_SIZE]).await;
        put("data/h.lance", vec![8; 10]).await;
        let pinned_files = [
            file_ref("data/f.lance", &PagedFixture::bytes(0)),
            file_ref("data/g.lance", &[7; PAGED_SIZE]),
        ];
        let (ours, _lease) = pinned(&ours, &pinned_files).await;
        let store = ours.wrap("s3$bucket", source.clone());
        store.get_range(&f, 0..100).await.unwrap();
        ours.evict_unpinned().await.unwrap();
        let (gated, gate) = gated_bodies(&source, &f);
        let fill = {
            let (mirror, store) = (ours.clone(), gated.clone());
            let files = [file_ref("data/f.lance", &PagedFixture::bytes(0))];
            tokio::spawn(async move { mirror.prewarm(store, &files).await })
        };
        gate.entered.notified().await;
        // The other one fills a small file meanwhile, so its count lists the
        // directory as it is before the headers.
        other
            .prewarm(source.clone(), &[file_ref("data/h.lance", &[8; 10])])
            .await
            .unwrap();
        gate.headers.notify_one();
        gate.half.notified().await;
        let blob = directory.join(ours.blob_name("s3$bucket", f.as_ref()).unwrap());
        let partial = blob.with_extension("partial");
        while std::fs::metadata(&partial).map_or(0, |meta| meta.len()) != PAGED_SIZE as u64 {
            tokio::task::yield_now().await;
        }
        drop(ours.locked().await.unwrap());
        let disk = counted_on_disk(&directory);
        assert_eq!(other.used_bytes().unwrap(), disk, "same process: {same}");
        assert_eq!(ours.used_bytes().unwrap(), disk, "same process: {same}");
        let second = other
            .prewarm(
                source.clone(),
                &[file_ref("data/g.lance", &[7; PAGED_SIZE])],
            )
            .await;
        assert!(second.is_err(), "same process: {same}: {second:?}");
        assert!(counted_on_disk(&directory) <= MAX);
        gate.body.notify_one();
        fill.await.unwrap().unwrap();
        assert!(counted_on_disk(&directory) <= MAX);
    }
}

/// Pages that are evicted while the request that replaces them waits for its
/// headers leave their room to others: the complete file then makes room as
/// any download, within the budget.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pages_evicted_during_their_replacement_keep_the_budget() {
    const MAX: u64 = 150_000;
    let mut f = PagedFixture::new("evicted-pages", MAX).await;
    f.read(0..100).await.unwrap();
    drop(f.lease.take());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    let other = Path::from("dataset.lance/data/g.lance");
    f.source
        .put(&other, vec![1; PAGED_SIZE].into())
        .await
        .unwrap();
    let (gated, gate) = gated_bodies(&f.source, &f.path);
    let fill = {
        let (mirror, store, files) = (f.mirror.clone(), gated.clone(), f.files.clone());
        tokio::spawn(async move { mirror.prewarm(store, &files).await })
    };
    gate.entered.notified().await;
    assert_eq!(
        f.store
            .get(&other)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .len(),
        PAGED_SIZE
    );
    gate.headers.notify_one();
    gate.half.notified().await;
    // The partial is made and sized under the host lock, after the fill has
    // made its room; this test lists without it, so it waits.
    let partial = f.blob.with_extension("partial");
    while std::fs::metadata(&partial).map_or(0, |meta| meta.len()) != PAGED_SIZE as u64 {
        tokio::task::yield_now().await;
    }
    assert!(counted_on_disk(&f.directory) <= MAX);
    gate.body.notify_one();
    let _ = fill.await.unwrap();
    assert!(counted_on_disk(&f.directory) <= MAX);
}

/// A fill that may not evict counts the pages of its file, as main does:
/// without room beside them it answers from the head, asks nothing and keeps
/// the pages.
#[tokio::test]
async fn a_fill_that_may_not_evict_counts_the_pages_and_asks_nothing() {
    let f = PagedFixture::new("room-pages", 150_000).await;
    f.read(0..100).await.unwrap();
    let requests = f.mirror.totals().requests;
    assert!(
        f.mirror
            .prewarm_if_room(f.source.clone(), &f.files)
            .await
            .is_err()
    );
    assert_eq!(f.mirror.totals().requests, requests, "no request");
    assert!(f.exists("sparse") && f.exists("map") && !f.exists("blob"));
}

/// A checksum proof that cannot be read fails the read and leaves the
/// complete file in place; only a digest that differs replaces it.
#[tokio::test]
async fn a_checksum_read_error_keeps_the_file() {
    let directory = temporary_directory("proof-read-error");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes: Vec<u8> = (0..5_000_u32)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    source.put(&path, bytes.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    mirror.prewarm(source.clone(), &files).await.unwrap();
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let digest = std::fs::read(blob.with_extension("checksum")).unwrap();
    // A new process: nothing is verified yet.
    let restarted = bound_mirror(&directory, 1 << 20);
    restarted
        .shared
        .test
        .checksum_read_fails
        .store(true, Ordering::SeqCst);
    let (restarted, _lease) = pinned(&restarted, &files).await;
    let store = restarted.wrap("s3$bucket", source);
    assert!(store.get(&path).await.is_err());
    assert_eq!(restarted.totals().requests, 0);
    assert_eq!(std::fs::read(&blob).unwrap(), bytes, "the file stays");
    assert_eq!(
        std::fs::read(blob.with_extension("checksum")).unwrap(),
        digest
    );
    restarted
        .shared
        .test
        .checksum_read_fails
        .store(false, Ordering::SeqCst);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert_eq!(restarted.totals().requests, 0, "served from the mirror");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A file prewarmed and not yet verified by a new process: `(directory, mirror, blob, bytes)`.
async fn verifiable(name: &str) -> (PathBuf, Arc<MirrorStore>, PathBuf, Vec<u8>) {
    let directory = temporary_directory(name);
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes: Vec<u8> = (0..150_000_u32)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect();
    source.put(&path, bytes.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    mirror.prewarm(source, &files).await.unwrap();
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    // A new process: nothing is verified yet.
    (
        directory.clone(),
        bound_mirror(&directory, 1 << 20),
        blob,
        bytes,
    )
}

/// A read of the file interrupted midway is read again: the verification goes
/// on from where it was and accepts the file, with one digest.
#[tokio::test]
async fn an_interrupted_read_does_not_fail_the_verification() {
    let (directory, mirror, blob, _) = verifiable("interrupted-read").await;
    mirror
        .shared
        .test
        .data_read_interrupted
        .store(true, Ordering::SeqCst);
    assert!(mirror.verified_file(&blob, None).await.unwrap());
    assert!(
        !mirror
            .shared
            .test
            .data_read_interrupted
            .load(Ordering::SeqCst),
        "it was interrupted"
    );
    assert_eq!(mirror.shared.test.digests.load(Ordering::SeqCst), 1);
    assert!(
        !crate::sync::lock(&Verifications::shared().files)
            .contains_key(&std::path::absolute(&blob).unwrap()),
        "completed verification entry must be removed from the shared map"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A failed verification is no verdict: callers that come after it share one
/// new verification of the unchanged file, which accepts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn callers_after_a_failed_verification_share_one_retry() {
    let (directory, mirror, blob, _) = verifiable("retry-after-error").await;
    mirror
        .shared
        .test
        .checksum_read_fails
        .store(true, Ordering::SeqCst);
    assert!(mirror.verified_file(&blob, None).await.is_err());
    mirror
        .shared
        .test
        .checksum_read_fails
        .store(false, Ordering::SeqCst);
    let before = mirror.shared.test.digests.load(Ordering::SeqCst);
    let (first, second) = tokio::join!(
        mirror.verified_file(&blob, None),
        mirror.verified_file(&blob, None)
    );
    assert!(first.unwrap() && second.unwrap());
    assert_eq!(
        mirror.shared.test.digests.load(Ordering::SeqCst) - before,
        1,
        "one shared digest"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A file whose bytes do not match its checksum fails every verification: a
/// mismatch is a verdict, kept as one, and never taken for a passing error.
#[tokio::test]
async fn a_corrupt_file_fails_every_verification() {
    let (directory, mirror, blob, mut bytes) = verifiable("corrupt").await;
    bytes[70_000] ^= 1;
    let mode = std::fs::metadata(&blob).unwrap().permissions();
    let mut writable = mode.clone();
    std::os::unix::fs::PermissionsExt::set_mode(&mut writable, 0o600);
    std::fs::set_permissions(&blob, writable).unwrap();
    std::fs::write(&blob, &bytes).unwrap();
    std::fs::set_permissions(&blob, mode).unwrap();
    // The first verification computes the digest, through an interrupted read.
    mirror
        .shared
        .test
        .data_read_interrupted
        .store(true, Ordering::SeqCst);
    assert!(!mirror.verified_file(&blob, None).await.unwrap());
    assert!(
        !mirror
            .shared
            .test
            .data_read_interrupted
            .load(Ordering::SeqCst),
        "the read was interrupted"
    );
    assert_eq!(mirror.shared.test.digests.load(Ordering::SeqCst), 1);
    // The negative verdict is memoized for the same corrupt `(fingerprint, checksum)`:
    // repeated checks fail without re-hashing under `populate`'s global lock.
    for _ in 0..3 {
        assert!(!mirror.verified_file(&blob, None).await.unwrap());
    }
    assert_eq!(mirror.shared.test.digests.load(Ordering::SeqCst), 1);
    // Once replaced with matching bytes, the stale negative memo is replaced,
    // verification succeeds, and the completed `Ok(Some(_))` entry is removed.
    let valid = std::fs::read(&blob).unwrap();
    let checksum_path = blob.with_extension("checksum");
    let valid_digest = crate::file_digest::page_tree(&mut std::io::Cursor::new(&valid)).unwrap();
    let mut writable_checksum = std::fs::metadata(&checksum_path).unwrap().permissions();
    writable_checksum.set_mode(0o600);
    std::fs::set_permissions(&checksum_path, writable_checksum).unwrap();
    std::fs::write(&checksum_path, valid_digest.as_bytes()).unwrap();
    assert!(mirror.verified_file(&blob, None).await.unwrap());
    assert_eq!(mirror.shared.test.digests.load(Ordering::SeqCst), 2);
    assert!(
        !crate::sync::lock(&Verifications::shared().files)
            .contains_key(&std::path::absolute(&blob).unwrap()),
        "completed Ok(true) verification entry must be removed from the shared map"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// `prewarm_if_room` goes on past a file without room: the later files that
/// fit are copied whole.
#[tokio::test]
async fn prewarm_if_room_copies_the_files_after_one_without_room() {
    let directory = temporary_directory("room-after");
    let mirror = bound_mirror(&directory, 150_000);
    let source = Arc::new(object_store::memory::InMemory::new());
    let mut files = Vec::new();
    for index in 0..20 {
        let size = if index == 0 { 200_000 } else { 5_000 };
        let path = format!("data/f{index:03}.lance");
        let bytes = vec![u8::try_from(index).unwrap(); size];
        files.push(file_ref(&path, &bytes));
        source
            .put(&Path::from(format!("dataset.lance/{path}")), bytes.into())
            .await
            .unwrap();
    }
    let (mirror, _lease) = pinned(&mirror, &files).await;
    assert_eq!(
        mirror.prewarm_if_room(source.clone(), &files).await,
        Err(MirrorCapacityExhausted)
    );
    assert_eq!(blob_bytes(&directory), 19 * 5_000);
    let totals = mirror.totals();
    assert_eq!((totals.requests, totals.bytes), (19, 19 * 5_000));
    std::fs::remove_dir_all(directory).unwrap();
}

/// An object store whose bodies stop halfway until `release` is notified,
/// or, when `short`, end there without an error.
fn stalled_bodies(
    inner: Arc<object_store::memory::InMemory>,
    release: Arc<tokio::sync::Notify>,
    short: bool,
) -> Arc<dyn ObjectStore> {
    Arc::new(
        fyrr_storage::hooked::Hooked::new(inner).on_get(move |inner, location, options| {
            let release = release.clone();
            async move {
                let result = inner.get_opts(&location, options).await?;
                let bytes = result.bytes().await?;
                let half = bytes.len() / 2;
                let (first, rest) = (bytes.slice(..half), bytes.slice(half..));
                let body = futures::stream::iter([Ok(first)]).chain(
                    futures::stream::once(async move {
                        release.notified().await;
                        Ok(rest)
                    })
                    .take(usize::from(!short)),
                );
                let head = object_store::GetOptions {
                    head: true,
                    ..Default::default()
                };
                let head = inner.get_opts(&location, head).await?;
                Ok(object_store::GetResult {
                    payload: object_store::GetResultPayload::Stream(Box::pin(body)),
                    range: 0..head.meta.size,
                    ..head
                })
            }
        }),
    )
}

/// A whole download cancelled halfway through its body keeps nothing and
/// holds no room: the next read downloads the file again and serves it whole.
#[tokio::test]
async fn a_download_cancelled_mid_body_keeps_nothing() {
    let (directory, mirror, _store, _lease, path) =
        small_file("cancel-mid-body", 1 << 20, PagedFixture::bytes(3)).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    source
        .put(&path, PagedFixture::bytes(3).into())
        .await
        .unwrap();
    let release = Arc::new(tokio::sync::Notify::new());
    let stalled = mirror.wrap(
        "s3$bucket",
        stalled_bodies(source.clone(), release.clone(), false),
    );
    let cut = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        stalled.get_range(&path, 0..10),
    )
    .await;
    assert!(cut.is_err(), "the body never finished");
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    // The cancelled download's cleanup runs on its own task: its reservation,
    // the partial file, is removed and holds no room.
    let removed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while blob.with_extension("partial").exists() {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(removed.is_ok(), "the partial of the cut download stays");
    assert_eq!(blob_bytes(&directory), 0, "the cut download holds room");
    assert!(!blob.exists() && !blob.with_extension("checksum").exists());
    let store = mirror.wrap("s3$bucket", source);
    let before = mirror.totals().requests;
    assert_eq!(
        store
            .get_range(&path, 0..PAGED_SIZE as u64)
            .await
            .unwrap()
            .to_vec(),
        PagedFixture::bytes(3)
    );
    assert_eq!(mirror.totals().requests - before, 1);
    assert!(mirror.verified_file(&blob, None).await.unwrap());
    assert_eq!(blob_bytes(&directory), PAGED_SIZE as u64);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Two readers of one file at once: one download, both answered with its bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_readers_of_one_file_download_it_once() {
    let (directory, mirror, store, _lease, path) =
        small_file("two-readers", 1 << 20, PagedFixture::bytes(5)).await;
    let expected = PagedFixture::bytes(5);
    let (a, b) = tokio::join!(
        store.get_range(&path, 0..1_000),
        store.get_range(&path, 50_000..PAGED_SIZE as u64)
    );
    assert_eq!(a.unwrap().to_vec(), expected[..1_000]);
    assert_eq!(b.unwrap().to_vec(), expected[50_000..]);
    assert_eq!(mirror.totals().requests, 1);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Reads of one paged file that share pages not stored yet: the whole-file
/// read may read a page's hole while a one-byte read stores and verifies it.
/// Each serves the stored bytes, never the hole.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reads_sharing_a_page_being_stored_serve_its_bytes() {
    const SIZE: usize = 16 << 20;
    const SINGLES: usize = 64;
    let bytes: Vec<u8> = (0..SIZE)
        .map(|i| u8::try_from(i % 251 + 1).unwrap())
        .collect();
    // Without the fix the second trial already serves a hole.
    for trial in 0..8 {
        let directory = temporary_directory("shared-page");
        let mirror = bound_mirror(&directory, 1 << 30);
        let source = Arc::new(object_store::memory::InMemory::new());
        let path = Path::from("dataset.lance/data/f.lance");
        source.put(&path, bytes.clone().into()).await.unwrap();
        let files = vec![file_ref("data/f.lance", &bytes)];
        let (mirror, _lease) = pinned(&mirror, &files).await;
        let store = mirror.wrap("s3$bucket", source);
        // The last page creates the page files, so the whole-file read below
        // reads the holes the one-byte reads are storing.
        store
            .get_range(&path, SIZE as u64 - 1..SIZE as u64)
            .await
            .unwrap();
        let singles: Vec<usize> = (0..SINGLES).map(|k| k * (SIZE / SINGLES) + 17).collect();
        let (all, ones) = tokio::join!(
            store.get_range(&path, 0..SIZE as u64),
            futures::future::join_all(
                singles
                    .iter()
                    .map(|&at| store.get_range(&path, at as u64..at as u64 + 1))
            )
        );
        let all = all.unwrap();
        if all != bytes {
            let at = (0..SIZE).find(|&at| all[at] != bytes[at]).unwrap();
            panic!("trial {trial}: byte {at} is {}, not {}", all[at], bytes[at]);
        }
        for (at, one) in singles.iter().zip(ones) {
            assert_eq!(one.unwrap().to_vec(), bytes[*at..=*at], "{trial}");
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
}

/// Two live publications that pin one file each read it as their own
/// manifest states it, and a handle without a publication states nothing.
#[tokio::test]
async fn two_live_publications_read_one_file_against_their_own_digest() {
    let directory = temporary_directory("two-publications");
    let source = Arc::new(object_store::memory::InMemory::new());
    let size = (2 << 20) + 17;
    let files = numbered_files(&source, 1, size).await;
    let size = size as u64;
    let budget = size + fyrr_core::pages::sidecar_len(size);
    let path = Path::from(format!("dataset.lance/{}", files[0].path));
    let original = bound_mirror(&directory, budget);
    original.prewarm(source.clone(), &files).await.unwrap();
    let mirror = bound_mirror(&directory, budget);
    let (first, first_lease) = pinned(&mirror, &files).await;
    let (second, second_lease) = pinned(&mirror, &files).await;
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let proof = blob.with_extension("proof");
    assert_eq!(mirror.used_bytes().unwrap(), budget);
    assert_eq!(counted_on_disk(&directory), budget);
    for handle in [&first, &second] {
        assert_eq!(handle.manifest_size(&blob), Some(size));
        let store = handle.wrap("s3$bucket", source.clone());
        let ranges = [
            size - 10..size,
            1_048_575..1_048_578,
            0..10,
            4..7,
            size - 10..size,
        ];
        let got = store.get_ranges(&path, &ranges).await.unwrap();
        for (r, bytes) in ranges.iter().zip(got) {
            assert_eq!(bytes, vec![0; usize::try_from(r.end - r.start).unwrap()]);
        }
        assert!(
            !mirror
                .shared
                .verified
                .read()
                .expect("verified lock")
                .contains_key(&blob)
        );
    }
    assert_eq!(mirror.manifest_size(&blob), None);
    drop(first_lease);
    mirror.evict_unpinned().await.unwrap();
    assert_eq!(second.manifest_size(&blob), Some(size));
    assert!(proof.exists());
    second.prewarm(source.clone(), &files).await.unwrap();
    assert_eq!(
        mirror.shared.test.digests.load(Ordering::SeqCst),
        1,
        "warmth requires a full check"
    );
    assert_eq!(mirror.totals().requests, 0);

    let original = std::fs::read(&proof).unwrap();
    let mut edited = original.clone();
    // Change a sibling entry. Checking just the requested leaf would accept it.
    edited[fyrr_core::pages::ENTRY_BYTES] ^= 1;
    for invalid in [edited.as_slice(), &original[..original.len() - 1]] {
        std::fs::write(&proof, invalid).unwrap();
        let cold = bound_mirror(&directory, budget).expecting(&files);
        let store = cold.wrap("s3$bucket", source.clone());
        assert_eq!(store.get_range(&path, 0..10).await.unwrap(), vec![0; 10]);
        assert_eq!(cold.shared.test.digests.load(Ordering::SeqCst), 1);
        assert_eq!(cold.totals().requests, 0);
    }
    std::fs::write(&proof, original).unwrap();
    // Even a pinned file gives up its optional proof before a fill goes past the mirror.
    let small = file_ref("data/another.lance", b"one");
    source
        .put(
            &Path::from("dataset.lance/data/another.lance"),
            "one".into(),
        )
        .await
        .unwrap();
    mirror
        .prewarm_if_room(source.clone(), &[small])
        .await
        .unwrap();
    assert!(!proof.exists() && blob.exists());
    assert_eq!(mirror.used_bytes().unwrap(), size + 3);
    assert_eq!(counted_on_disk(&directory), size + 3);
    mirror.evict_unpinned().await.unwrap();
    for free in [DISK_RESERVE, u64::MAX] {
        let cold = bound_mirror(&directory, budget).expecting(&files);
        cold.shared.test.disk.set([free]);
        assert_eq!(
            cold.wrap("s3$bucket", source.clone())
                .get_range(&path, 0..10)
                .await
                .unwrap(),
            vec![0; 10]
        );
        assert_eq!(cold.shared.test.digests.load(Ordering::SeqCst), 1);
        assert_eq!(cold.totals().requests, 0);
        assert_eq!(
            proof.exists(),
            free > DISK_RESERVE,
            "a full check backfills an older mirror whose disk has room"
        );
    }
    drop(second_lease);
    mirror.evict_unpinned().await.unwrap();
    assert!(!blob.exists() && !proof.exists());
    assert_eq!(mirror.used_bytes().unwrap(), 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A pin that states another file for a name a live pin of this process
/// holds in the directory, through any mirror of it, is refused before its
/// lease exists; the first pin stands.
#[tokio::test]
async fn a_second_digest_for_a_pinned_name_is_refused_and_logged() {
    let directory = temporary_directory("pin-conflict");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 5_000).await;
    let (_first, _lease) = pinned(&mirror, &files).await;
    let leases = |directory: &std::path::Path| {
        std::fs::read_dir(directory)
            .unwrap()
            .filter(|entry| {
                entry
                    .as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|e| e == "lease")
            })
            .count()
    };
    assert_eq!(leases(&directory), 1);
    let resized = fyrr_core::envelope::FileRef {
        size_bytes: 5_001,
        ..files[0].clone()
    };
    // Another mirror of the directory in this process: one store per lineage.
    let another = bound_mirror(&directory, 1 << 20);
    for (store, other) in [
        (&mirror, file_ref(&files[0].path, &[9; 5_000])),
        (&mirror, file_ref(&files[0].path, &[0; 5_001])),
        (&mirror, resized.clone()),
        (&another, file_ref(&files[0].path, &[9; 5_000])),
        (&another, resized),
    ] {
        let refused = Arc::new(store.expecting(std::slice::from_ref(&other)));
        assert!(refused.pin().await.is_err(), "{other:?}");
        assert_eq!(leases(&directory), 1, "no lease for a refused pin");
    }
    // Logged once for the name, though refused twice.
    let path = format!("dataset.lance/{}", files[0].path);
    let name = mirror.blob_name("s3$bucket", &path).unwrap();
    assert!(!crate::sync::lock(&super::PIN_CONFLICTS_LOGGED).insert(name));
    // The same file again is no conflict, and a lease the disk refuses is gone.
    let again = Arc::new(mirror.expecting(&files));
    mirror
        .shared
        .test
        .write_fails
        .store(true, Ordering::Relaxed);
    assert!(again.pin().await.is_err());
    assert_eq!(leases(&directory), 1, "no lease for a refused pin");
    mirror
        .shared
        .test
        .write_fails
        .store(false, Ordering::Relaxed);
    let _again_lease = again.pin().await.unwrap();
    assert_eq!(leases(&directory), 2);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A released pin's claim ends with the sweep that finds no lease of its
/// name, the sweep that keeps the last cache included: another file under
/// that name then pins.
#[tokio::test]
async fn a_released_claim_ends_with_the_next_sweep() {
    let directory = temporary_directory("released-claim");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 5_000).await;
    let (_, lease) = pinned(&mirror, &files).await;
    lease.release(true);
    drop(lease);
    mirror.sweep(true).await.unwrap();
    let other = [file_ref(&files[0].path, &[9; 5_000])];
    let (_, _lease) = pinned(&mirror, &other).await;
    std::fs::remove_dir_all(directory).unwrap();
}

/// A read after a sweep trimmed the claims still has the size its
/// publication states: an object of another length put there since is
/// refused, not kept. Main forgot the size with the claim and served it.
#[tokio::test]
async fn a_read_after_a_sweep_trimmed_the_claims_stays_verified() {
    let directory = temporary_directory("trimmed-claims");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 5_000).await;
    let path = Path::from(format!("dataset.lance/{}", files[0].path));
    let (publication, lease) = pinned(&mirror, &files).await;
    publication.prewarm(source.clone(), &files).await.unwrap();
    // The lease is released and swept: the claim and the copy are gone.
    lease.release(true);
    drop(lease);
    mirror.evict_unpinned().await.unwrap();
    assert!(crate::sync::lock(&mirror.shared.claims).is_empty());
    assert_eq!(blob_bytes(&directory), 0);
    source.put(&path, vec![1; 6_000].into()).await.unwrap();
    // A worker handle of that publication reads it.
    let store = publication.worker().wrap("s3$bucket", source.clone());
    let read = async { store.get(&path).await?.bytes().await };
    assert!(read.await.is_err());
    assert_eq!(blob_bytes(&directory), 0, "refused before it is kept");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A mirror keeps the directory it was opened in: a symlink above it
/// retargeted later moves neither its leases nor its claims, and a mirror
/// opened through the symlink since is the other directory's.
#[tokio::test]
async fn a_mirror_keeps_its_directory_when_a_symlink_above_it_is_retargeted() {
    let root = temporary_directory("retargeted");
    let (first, second, link) = (root.join("a"), root.join("b"), root.join("current"));
    std::fs::create_dir_all(&first).unwrap();
    std::fs::create_dir_all(&second).unwrap();
    std::os::unix::fs::symlink(&first, &link).unwrap();
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 100).await;
    let older = bound_mirror(&link.join("cache"), 1000);
    std::fs::remove_file(&link).unwrap();
    std::os::unix::fs::symlink(&second, &link).unwrap();
    let newer = bound_mirror(&link.join("cache"), 1000);
    let leases = |directory: &std::path::Path| {
        std::fs::read_dir(directory)
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|e| e == "lease")
            })
            .count()
    };
    let (_, _older_lease) = pinned(&older, &files).await;
    assert_eq!(leases(&first.join("cache")), 1);
    assert_eq!(leases(&second.join("cache")), 0);
    // Another file under the name pins in the other directory, and is
    // refused in the first, through any path to it.
    let other = [file_ref(&files[0].path, &[9; 100])];
    let (_, _newer_lease) = pinned(&newer, &other).await;
    assert_eq!(leases(&second.join("cache")), 1);
    let again = bound_mirror(&first.join("cache"), 1000);
    assert!(Arc::new(again.expecting(&other)).pin().await.is_err());
    std::fs::remove_dir_all(root).unwrap();
}

/// Dropping the last `Usage` handle for a directory removes its entry from
/// `by_watch` and releases the underlying kernel `inotify` watch descriptor.
#[cfg(target_os = "linux")]
#[test]
fn dropping_usage_releases_its_inotify_watch() {
    let directory = temporary_directory("inotify-drop");
    let mirror = bound_mirror(&directory, 1024);
    assert_eq!(mirror.used_bytes().unwrap(), 0);
    let wd = watch::watch_descriptor(&mirror.shared.usage)
        .expect("used_bytes should register an inotify watch");
    assert!(watch::watch_is_tracked(wd));
    drop(mirror);
    assert!(
        !watch::watch_is_tracked(wd),
        "dropping Usage must remove its watch from by_watch"
    );
    assert!(
        watch::watch_is_removed_from_kernel(wd),
        "dropping Usage must remove the kernel inotify watch"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// `get_ranges` respects `range::GAP_PAGES` (64 KiB) coalescing instead of
/// `object_store`'s 1 MiB default, handles empty and out-of-order inputs, and
/// serves both paged and warm `.blob` hits without extra remote requests.
#[tokio::test]
async fn get_ranges_respects_page_gap_coalescing_order_and_empty_input() {
    const SIZE: usize = 300_000;
    let directory = temporary_directory("get-ranges");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/wide.lance");
    let expected: Vec<u8> = (0..SIZE)
        .map(|i| u8::try_from((i * 13) % 251).unwrap())
        .collect();
    source.put(&path, expected.clone().into()).await.unwrap();
    let files = vec![file_ref("data/wide.lance", &expected)];
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let store = mirror.wrap("s3$bucket", source.clone());

    // Empty input issues no requests and no hits.
    assert!(store.get_ranges(&path, &[]).await.unwrap().is_empty());
    assert_eq!(mirror.totals(), IoSnapshot::default());

    // Ranges < 64 KiB apart coalesce into 1 remote request.
    let close = store
        .get_ranges(&path, &[0..100, 40_000..40_100])
        .await
        .unwrap();
    assert_eq!(close[0], expected[0..100]);
    assert_eq!(close[1], expected[40_000..40_100]);
    assert_eq!(mirror.totals().requests, 1);

    // Ranges > 64 KiB apart are NOT merged into a 150 KiB GET: 2 requests of 1 page each.
    let before = mirror.totals();
    let far = store
        .get_ranges(&path, &[100_000..100_100, 250_000..250_100])
        .await
        .unwrap();
    assert_eq!(far[0], expected[100_000..100_100]);
    assert_eq!(far[1], expected[250_000..250_100]);
    assert_eq!(mirror.totals().requests - before.requests, 2);
    assert_eq!(mirror.totals().bytes - before.bytes, 2 * range::PAGE);

    // Out-of-order, overlapping and duplicate ranges on warm pages preserve order with 1 hit.
    let before = mirror.totals();
    let queries = [250_000..250_100, 0..100, 50..150, 0..100];
    let warm = store.get_ranges(&path, &queries).await.unwrap();
    for (range, got) in queries.iter().zip(warm) {
        assert_eq!(
            got,
            expected[usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap()]
        );
    }
    assert_eq!(mirror.totals().requests - before.requests, 0);
    assert_eq!(mirror.totals().hits - before.hits, 1);

    // After prewarm, the warm `.blob` fast path serves all ranges in 1 hit too.
    mirror.prewarm(source, &files).await.unwrap();
    let before = mirror.totals();
    let blob_got = store.get_ranges(&path, &queries).await.unwrap();
    for (range, got) in queries.iter().zip(blob_got) {
        assert_eq!(
            got,
            expected[usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap()]
        );
    }
    assert_eq!(mirror.totals().requests - before.requests, 0);
    assert_eq!(mirror.totals().hits - before.hits, 1);
    assert!(store.get_ranges(&path, &[]).await.unwrap().is_empty());
    std::fs::remove_dir_all(directory).unwrap();
}

/// `list_with_offset` forwards directly to the inner store's `list_with_offset`
/// (not `list`) and records the same request counter as `list`.
#[tokio::test]
async fn list_with_offset_forwards_to_inner_and_accounts_requests() {
    #[derive(Debug)]
    struct ListRecorder {
        inner: Arc<object_store::memory::InMemory>,
        list_calls: AtomicU64,
        list_with_offset_calls: AtomicU64,
    }
    impl Display for ListRecorder {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.write_str("list recorder")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for ListRecorder {
        async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
            self.inner.get_opts(location, options).await
        }
        async fn put_opts(
            &self,
            location: &Path,
            payload: PutPayload,
            opts: PutOptions,
        ) -> Result<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &Path,
            opts: PutMultipartOptions,
        ) -> Result<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        fn delete_stream(
            &self,
            locations: BoxStream<'static, Result<Path>>,
        ) -> BoxStream<'static, Result<Path>> {
            self.inner.delete_stream(locations)
        }
        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
            self.list_calls.fetch_add(1, Ordering::SeqCst);
            self.inner.list(prefix)
        }
        fn list_with_offset(
            &self,
            prefix: Option<&Path>,
            offset: &Path,
        ) -> BoxStream<'static, Result<ObjectMeta>> {
            self.list_with_offset_calls.fetch_add(1, Ordering::SeqCst);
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

    let directory = temporary_directory("list-with-offset");
    let mirror = bound_mirror(&directory, 1024);
    let inner = Arc::new(object_store::memory::InMemory::new());
    for name in ["a", "b", "c"] {
        inner.put(&Path::from(name), "x".into()).await.unwrap();
    }
    let recorder = Arc::new(ListRecorder {
        inner,
        list_calls: AtomicU64::new(0),
        list_with_offset_calls: AtomicU64::new(0),
    });
    let store = mirror.wrap("s3$bucket", recorder.clone());
    let listed: Vec<String> = store
        .list_with_offset(None, &Path::from("a"))
        .map(|item| item.unwrap().location.to_string())
        .collect()
        .await;
    assert_eq!(listed, vec!["b", "c"]);
    assert_eq!(recorder.list_with_offset_calls.load(Ordering::SeqCst), 1);
    assert_eq!(recorder.list_calls.load(Ordering::SeqCst), 0);
    assert_eq!(mirror.totals().requests, 1);
    assert_eq!(mirror.counters().requests, 1);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Concurrent cold page misses on overlapping runs issue one remote range GET,
/// cancelling one waiter does not stall or poison siblings, and errors are
/// never cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_cold_page_misses_coalesce_and_survive_cancellation_and_errors() {
    let directory = temporary_directory("page-single-flight");
    let mirror = bound_mirror(&directory, 1 << 20);
    let inner = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let expected = PagedFixture::bytes(9);
    inner.put(&path, expected.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &expected)];
    let (mirror, _lease) = pinned(&mirror, &files).await;

    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let entered = Arc::new(tokio::sync::Notify::new());
    let fail_next = Arc::new(AtomicBool::new(false));
    let hooked = Arc::new(fyrr_storage::hooked::Hooked::new(inner.clone()).on_get({
        let gate_rx = gate_rx.clone();
        let entered = entered.clone();
        let fail_next = fail_next.clone();
        move |inner, location, options| {
            let mut gate_rx = gate_rx.clone();
            let entered = entered.clone();
            let fail_next = fail_next.clone();
            async move {
                entered.notify_one();
                let _ = gate_rx.wait_for(|open| *open).await;
                if fail_next.swap(false, Ordering::SeqCst) {
                    return Err(Error::Generic {
                        store: "test",
                        source: "transient".into(),
                    });
                }
                inner.get_opts(&location, options).await
            }
        }
    }));
    let store = mirror.wrap("s3$bucket", hooked.clone());

    // 1. Overlapping cold misses coalesce into one remote GET.
    let initiator = tokio::spawn({
        let (store, path) = (store.clone(), path.clone());
        async move { store.get_range(&path, 0..8192).await }
    });
    // Wait until the wide run is in flight, then launch overlapping siblings.
    tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified())
        .await
        .expect("initiator entered get");
    let sibling_ranges = [0..4096_u64, 4096..8192, 100..200];
    let mut siblings = Vec::new();
    for range in &sibling_ranges {
        let (store, path, range) = (store.clone(), path.clone(), range.clone());
        siblings.push(tokio::spawn(
            async move { store.get_range(&path, range).await },
        ));
    }
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    gate_tx.send_replace(true);
    assert_eq!(initiator.await.unwrap().unwrap(), expected[0..8192]);
    for (range, task) in sibling_ranges.into_iter().zip(siblings) {
        let got = task.await.unwrap().unwrap();
        assert_eq!(
            got,
            expected[usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap()]
        );
    }
    assert_eq!(mirror.totals().requests, 1, "one coalesced remote GET");
    assert!(crate::sync::lock(&mirror.shared.page_fetches).is_empty());

    // 2. Cancelling the initiator does not stall or poison a sibling waiter.
    gate_tx.send_replace(false);
    let before = mirror.totals().requests;
    let first = tokio::spawn({
        let (store, path) = (store.clone(), path.clone());
        async move { store.get_range(&path, 20_000..24_096).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified())
        .await
        .expect("first entered get");
    let sibling = tokio::spawn({
        let (store, path) = (store.clone(), path.clone());
        async move { store.get_range(&path, 20_100..20_200).await }
    });
    tokio::time::sleep(std::time::Duration::from_millis(40)).await;
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    gate_tx.send_replace(true);
    assert_eq!(sibling.await.unwrap().unwrap(), expected[20_100..20_200]);
    assert_eq!(mirror.totals().requests - before, 1);
    assert!(crate::sync::lock(&mirror.shared.page_fetches).is_empty());

    // 3. Errors are never cached: a retry after failure succeeds.
    let before = mirror.totals().requests;
    fail_next.store(true, Ordering::SeqCst);
    assert!(store.get_range(&path, 40_000..44_096).await.is_err());
    assert!(crate::sync::lock(&mirror.shared.page_fetches).is_empty());
    assert_eq!(
        store.get_range(&path, 40_000..44_096).await.unwrap(),
        expected[40_000..44_096]
    );
    assert_eq!(mirror.totals().requests - before, 2);

    // 4. Cancelling the sole cold GET (before any `.map` exists) cancels the
    // in-flight fetch immediately so a subsequent sweep is never undone by a
    // late write creating stale `.map`/`.sparse` files.
    let path_b = Path::from("dataset.lance/data/abandoned-cold.lance");
    let expected_b = PagedFixture::bytes(9);
    inner.put(&path_b, expected_b.clone().into()).await.unwrap();
    let files_b = vec![
        file_ref("data/f.lance", &expected),
        file_ref("data/abandoned-cold.lance", &expected_b),
    ];
    let (mirror_b, lease_b) = pinned(&mirror, &files_b).await;
    let store_b = mirror_b.wrap("s3$bucket", hooked.clone());
    gate_tx.send_replace(false);
    let abandoned = tokio::spawn({
        let (store_b, path_b) = (store_b.clone(), path_b.clone());
        async move { store_b.get_range(&path_b, 0..4096).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified())
        .await
        .expect("abandoned entered get");
    abandoned.abort();
    assert!(abandoned.await.unwrap_err().is_cancelled());
    assert!(crate::sync::lock(&mirror_b.shared.page_fetches).is_empty());
    drop(lease_b);
    mirror_b.evict_unpinned().await.unwrap();
    gate_tx.send_replace(true);
    tokio::time::sleep(std::time::Duration::from_millis(30)).await;
    let blob_b = directory.join(
        mirror_b
            .blob_name("s3$bucket", path_b.as_ref())
            .expect("blob name"),
    );
    assert!(
        !blob_b.with_extension("map").exists() && !blob_b.with_extension("sparse").exists(),
        "abandoned cold GET must not create .map/.sparse after cancel and sweep"
    );
    // 5. `plan_avoiding` never bridges across an active in-flight page run.
    assert_eq!(
        MirrorStore::plan_avoiding(&[0, 2], &[(1, 2)]),
        vec![(0, 1), (2, 3)]
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// Long ETags (> 94 bytes) still cache pages on disk using a distinct hashed
/// header marker, unlinked page files are never recorded in `verified_pages`,
/// and eviction/map size arithmetic saturates instead of overflowing.
#[tokio::test]
async fn long_etags_cache_pages_and_guard_unlinked_pages_and_eviction_overflow() {
    // 1. Long ETag round-trip and non-collision with inline ETag holding the raw SHA-256 bytes.
    let long_etag = vec![b'e'; 120];
    let hashed = range::HeaderTag::from_raw(&long_etag);
    let inline_digest = range::HeaderTag::from_raw(&Sha256::digest(&long_etag));
    assert_ne!(hashed, inline_digest);
    let generation = [7_u8; 16];
    let encoded = MirrorStore::header(PAGED_SIZE as u64, generation, &hashed);
    let (decoded_gen, decoded_tag) =
        MirrorStore::parse_header(&encoded, PAGED_SIZE as u64).unwrap();
    assert_eq!(decoded_gen, generation);
    assert_eq!(decoded_tag, hashed);
    assert_ne!(decoded_tag, inline_digest);

    // 2. End-to-end paged caching with a 120-byte ETag, plus mismatch detection.
    let directory = temporary_directory("long-etag");
    let mirror = bound_mirror(&directory, 1 << 20);
    let inner = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let expected = PagedFixture::bytes(4);
    inner.put(&path, expected.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &expected)];
    let (mirror, _lease) = pinned(&mirror, &files).await;
    let etag = Arc::new(std::sync::Mutex::new(format!("\"{}\"", "a".repeat(120))));
    let hooked = Arc::new(fyrr_storage::hooked::Hooked::new(inner).on_get({
        let etag = etag.clone();
        move |inner, location, options| {
            let etag = etag.clone();
            async move {
                let mut result = inner.get_opts(&location, options).await?;
                result.meta.e_tag = Some(crate::sync::lock(&etag).clone());
                Ok(result)
            }
        }
    }));
    let store = mirror.wrap("s3$bucket", hooked.clone());
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    assert_eq!(
        store.get_range(&path, 0..100).await.unwrap(),
        expected[0..100]
    );
    assert!(blob.with_extension("map").exists() && blob.with_extension("sparse").exists());
    assert_eq!(mirror.totals().requests, 1);
    assert_eq!(
        store.get_range(&path, 0..100).await.unwrap(),
        expected[0..100]
    );
    assert_eq!(mirror.totals().requests, 1, "long ETag must hit disk cache");
    assert_eq!(mirror.totals().hits, 1);

    // 3. Guard `store_pages` against unlinked page files: never insert into `verified_pages`.
    let opened = MirrorStore::open_pages(&blob, PAGED_SIZE as u64)
        .unwrap()
        .unwrap();
    {
        let _locked = mirror.locked().await.unwrap();
        mirror.remove_pages(&blob).unwrap();
    }
    assert!(!crate::sync::lock(&mirror.shared.verified_pages).contains_key(&blob));
    mirror
        .store_pages(
            &blob,
            &opened,
            &range::Fetched {
                first: 1,
                end: 2,
                size: PAGED_SIZE as u64,
                bytes: axum::body::Bytes::copy_from_slice(&expected[4096..8192]),
            },
        )
        .unwrap();
    assert!(
        !crate::sync::lock(&mirror.shared.verified_pages).contains_key(&blob),
        "unlinked pages must never re-populate verified_pages"
    );

    // Changing the long ETag fails closed and drops pages.
    assert_eq!(
        store.get_range(&path, 0..100).await.unwrap(),
        expected[0..100]
    );
    *crate::sync::lock(&etag) = format!("\"{}\"", "b".repeat(120));
    assert!(store.get_range(&path, 8192..8200).await.is_err());
    assert!(!blob.with_extension("map").exists());

    // 4. Saturating eviction and map size arithmetic never overflow on extreme inputs.
    assert!(!mirror.pages_fit(u64::MAX));
    assert!(MirrorStore::map_len(u64::MAX) > 0);
    // Put a counted file on disk so `used > 0` enters the eviction loop with `incoming = u64::MAX`.
    let dummy = directory.join(format!("{}.blob", "c".repeat(64)));
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&dummy)
        .unwrap()
        .write_all(b"counted")
        .unwrap();
    let _locked = mirror.locked().await.unwrap();
    assert!(!mirror.make_room_by_eviction(u64::MAX, 0).unwrap());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A remote object with the exact same length as `Expected.size` but tampered
/// bytes fails download, prewarm, and whole-file pass-through with
/// `storage_unavailable`, publishes no `.blob`/`.checksum`/`.partial`, and
/// never serves the tampered bytes.
#[tokio::test]
async fn a_tampered_remote_object_of_the_expected_size_is_refused_and_never_published() {
    let directory = temporary_directory("tampered-remote");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let authentic = content(10_000);
    let mut tampered = authentic.clone();
    tampered[5_000] ^= 0xff;
    assert_eq!(authentic.len(), tampered.len());
    source.put(&path, tampered.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &authentic)];
    let (pinned_mirror, _lease) = pinned(&mirror, &files).await;
    let store = pinned_mirror.wrap("s3$bucket", source.clone());
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());

    // 1. Whole-file read into mirror fails closed with `storage_unavailable`.
    let err = store.get(&path).await.unwrap_err();
    assert!(
        err.to_string().contains("storage_unavailable"),
        "expected storage_unavailable, got {err}"
    );
    assert!(!blob.exists());
    assert!(!blob.with_extension("partial").exists());
    assert!(!blob.with_extension("checksum").exists());

    // 2. Prewarm fails with `StorageUnavailable`, not `MirrorCapacityExhausted`.
    assert_eq!(
        pinned_mirror.prewarm(source.clone(), &files).await,
        Err(StorageUnavailable)
    );
    assert!(!blob.exists());
    assert!(!blob.with_extension("partial").exists());
    assert!(!blob.with_extension("checksum").exists());

    // 3. Whole-file pass-through (`max_bytes == 0`) refuses the final chunk
    // even when a consumer stops at the declared length without polling EOF.
    let zero_dir = temporary_directory("tampered-passthrough");
    let zero_mirror = bound_mirror(&zero_dir, 0);
    let zero_handle = zero_mirror.expecting(&files);
    let zero_store = zero_handle.wrap("s3$bucket", source.clone());
    let mut stream = zero_store.get(&path).await.unwrap().into_stream();
    let mut read = 0usize;
    let mut stream_err = None;
    while read < authentic.len() {
        match stream.next().await {
            Some(Ok(chunk)) => read += chunk.len(),
            Some(Err(err)) => {
                stream_err = Some(err);
                break;
            }
            None => break,
        }
    }
    let err = stream_err.expect("tampered pass-through must fail before yielding all bytes");
    assert!(
        err.to_string().contains("storage_unavailable"),
        "expected storage_unavailable on stream pass-through, got {err}"
    );
    assert!(read < authentic.len());

    // 4. Local filesystem pass-through (`GetResultPayload::File`) verifies the
    // bytes actually read, refusing both a tampered file and an in-place
    // overwrite of the same inode after `get()`, and serves authentic bytes.
    let local_root = temporary_directory("tampered-local-passthrough");
    std::fs::create_dir_all(&local_root).unwrap();
    let local_source =
        Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&local_root).unwrap());
    local_source
        .put(&path, tampered.clone().into())
        .await
        .unwrap();
    let local_zero = zero_handle.wrap("s3$bucket", local_source.clone());
    let err = async { local_zero.get(&path).await?.bytes().await }
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("storage_unavailable"),
        "expected storage_unavailable on local pass-through, got {err}"
    );
    local_source
        .put(&path, authentic.clone().into())
        .await
        .unwrap();
    let pending = local_zero.get(&path).await.unwrap();
    let disk_path = local_root.join(path.as_ref());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&disk_path)
        .unwrap()
        .write_all(&tampered)
        .unwrap();
    let err = pending.bytes().await.unwrap_err();
    assert!(
        err.to_string().contains("storage_unavailable"),
        "expected storage_unavailable after in-place inode overwrite, got {err}"
    );
    local_source
        .put(&path, authentic.clone().into())
        .await
        .unwrap();
    let truncated = local_zero.get(&path).await.unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(&disk_path)
        .unwrap()
        .set_len((authentic.len() / 2) as u64)
        .unwrap();
    let err = tokio::time::timeout(std::time::Duration::from_secs(5), truncated.bytes())
        .await
        .expect("truncated local pass-through must terminate, not loop")
        .unwrap_err();
    assert!(
        err.to_string().contains("storage_unavailable"),
        "expected storage_unavailable after in-place truncation, got {err}"
    );
    local_source
        .put(&path, authentic.clone().into())
        .await
        .unwrap();
    assert_eq!(
        local_zero.get(&path).await.unwrap().bytes().await.unwrap(),
        authentic
    );
    std::fs::remove_dir_all(local_root).unwrap();
    std::fs::remove_dir_all(zero_dir).unwrap();

    // 5. Paged `get_ranges` covering the whole file (`0..size`) verifies the
    // digest, fails closed, and drops cached pages on mismatch.
    let paged_dir = temporary_directory("tampered-paged-ranges");
    let mut paged_mirror = bound_mirror(&paged_dir, 1 << 20);
    Arc::get_mut(&mut Arc::get_mut(&mut paged_mirror).unwrap().shared)
        .unwrap()
        .whole_bytes = 0;
    let (paged_pinned, _paged_lease) = pinned(&paged_mirror, &files).await;
    let paged_store = paged_pinned.wrap("s3$bucket", source.clone());
    let paged_blob = paged_dir.join(paged_mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let whole = 0..authentic.len() as u64;
    let err = paged_store
        .get_ranges(&path, std::slice::from_ref(&whole))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("storage_unavailable"),
        "expected storage_unavailable on paged whole-file get_ranges, got {err}"
    );
    assert!(!paged_blob.with_extension("map").exists());
    assert!(!paged_blob.with_extension("sparse").exists());

    // 6. Restoring authentic bytes succeeds on both mirror download and paged `get_ranges`.
    source.put(&path, authentic.clone().into()).await.unwrap();
    assert_eq!(
        paged_store
            .get_ranges(&path, std::slice::from_ref(&whole))
            .await
            .unwrap(),
        vec![axum::body::Bytes::from(authentic.clone())]
    );
    std::fs::remove_dir_all(paged_dir).unwrap();
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        authentic
    );
    assert!(blob.exists() && blob.with_extension("checksum").exists());
    assert!(
        pinned_mirror
            .verified_file(&blob, Some(&files[0].digest))
            .await
            .unwrap()
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A previously cached and verified `.blob` for `(path, size, digest_A)` is
/// rejected when a handle states `(path, size, digest_B)`: neither
/// `shared.verified` nor process-wide `Verifications::shared()` accepts the
/// wrong digest, and reading discards the stale copy instead of serving it.
#[tokio::test]
async fn a_cached_blob_of_another_digest_is_rejected_by_shared_and_process_verifications() {
    let directory = temporary_directory("cached-digest-mismatch");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes_a = vec![0x11_u8; 10_000];
    let bytes_b = vec![0x22_u8; 10_000];
    let ref_a = file_ref("data/f.lance", &bytes_a);
    let ref_b = file_ref("data/f.lance", &bytes_b);
    assert_eq!(ref_a.size_bytes, ref_b.size_bytes);
    assert_ne!(ref_a.digest, ref_b.digest);

    source.put(&path, bytes_a.clone().into()).await.unwrap();
    let handle_a = mirror.expecting(std::slice::from_ref(&ref_a));
    let handle_b = mirror.expecting(std::slice::from_ref(&ref_b));
    handle_a
        .prewarm(source.clone(), std::slice::from_ref(&ref_a))
        .await
        .unwrap();
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());

    // 1. `shared.verified` accepts digest_A and rejects digest_B on the same inode/size.
    assert!(
        handle_a
            .verified_file(&blob, Some(&ref_a.digest))
            .await
            .unwrap()
    );
    assert!(
        !handle_b
            .verified_file(&blob, Some(&ref_b.digest))
            .await
            .unwrap()
    );
    assert!(!handle_b.verified_file(&blob, None).await.unwrap());

    // 2. Cold `Verifications::shared()` does not cross-contaminate two handles
    // expecting different digests for the same path and fingerprint.
    let restarted = bound_mirror(&directory, 1 << 20);
    let cold_a = restarted.expecting(std::slice::from_ref(&ref_a));
    let cold_b = restarted.expecting(std::slice::from_ref(&ref_b));
    let (ok_a, ok_b) = tokio::join!(
        cold_a.verified_file(&blob, Some(&ref_a.digest)),
        cold_b.verified_file(&blob, Some(&ref_b.digest)),
    );
    assert!(ok_a.unwrap());
    assert!(!ok_b.unwrap());
    assert_eq!(restarted.shared.test.digests.load(Ordering::SeqCst), 1);

    // 3. Reading through `handle_b` discards the stale `.blob`; while remote
    // still holds `bytes_a`, the read fails closed and publishes nothing.
    let store_b = handle_b.wrap("s3$bucket", source.clone());
    let err = store_b.get(&path).await.unwrap_err();
    assert!(err.to_string().contains("storage_unavailable"), "{err}");
    assert!(!blob.exists() && !blob.with_extension("checksum").exists());

    // 4. Once remote holds `bytes_b`, `handle_b` downloads, verifies, and serves it.
    source.put(&path, bytes_b.clone().into()).await.unwrap();
    assert_eq!(
        store_b.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes_b
    );
    assert!(
        handle_b
            .verified_file(&blob, Some(&ref_b.digest))
            .await
            .unwrap()
    );
    assert!(
        !handle_a
            .verified_file(&blob, Some(&ref_a.digest))
            .await
            .unwrap()
    );
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn open_blob_cache_reuses_descriptors_bounds_entries_and_evicts_on_tamper_or_drop() {
    let directory = temporary_directory("open-blob-cache");
    let mirror = bound_mirror(&directory, 8 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let small = b"warm mirror payload".to_vec();
    let large = (0..(MirrorStore::INLINE_READ_BYTES + 1234))
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect::<Vec<_>>();
    let empty = Vec::<u8>::new();
    let files = [
        file_ref("data/small.lance", &small),
        file_ref("data/large.lance", &large),
        file_ref("data/empty.lance", &empty),
    ];
    let paths = files
        .each_ref()
        .map(|f| Path::from(format!("dataset.lance/{}", f.path)));
    source.put(&paths[0], small.clone().into()).await.unwrap();
    source.put(&paths[1], large.clone().into()).await.unwrap();
    source.put(&paths[2], empty.clone().into()).await.unwrap();

    let (pinned_mirror, lease) = pinned(&mirror, &files).await;
    let store = pinned_mirror.wrap("s3$bucket", source.clone());

    // First read populates and opens once; subsequent get/get_range/get_ranges reuse the FD.
    assert_eq!(
        store.get(&paths[0]).await.unwrap().bytes().await.unwrap(),
        small
    );
    let opens_after_first = mirror.shared.test.blob_opens.load(Ordering::SeqCst);
    assert_eq!(opens_after_first, 1);
    for _ in 0..4 {
        assert_eq!(
            store.get(&paths[0]).await.unwrap().bytes().await.unwrap(),
            small
        );
        assert_eq!(
            store.get_range(&paths[0], 5..11).await.unwrap(),
            &small[5..11]
        );
        assert_eq!(
            store.get_ranges(&paths[0], &[0..4, 12..19]).await.unwrap(),
            [&small[0..4], &small[12..19]]
        );
    }
    let cache_cap = OpenBlobs::shared().capacity;
    let cache_enabled = cache_cap > 0;
    let owner_id = pinned_mirror.files.as_deref().unwrap().owner_id;
    if cache_enabled {
        assert_eq!(
            mirror.shared.test.blob_opens.load(Ordering::SeqCst),
            opens_after_first,
            "warm reads must reuse the cached descriptor"
        );
    }

    // Large (> INLINE_READ_BYTES) ranged/whole and empty blobs stream exact bytes and reuse FDs.
    assert_eq!(
        store.get(&paths[1]).await.unwrap().bytes().await.unwrap(),
        large
    );
    assert_eq!(
        store.get(&paths[1]).await.unwrap().bytes().await.unwrap(),
        large
    );
    let ranged_end = (MirrorStore::INLINE_READ_BYTES + 1100) as u64;
    assert_eq!(
        store.get_range(&paths[1], 1000..ranged_end).await.unwrap(),
        &large[1000..(MirrorStore::INLINE_READ_BYTES + 1100)]
    );
    assert_eq!(
        store.get(&paths[2]).await.unwrap().bytes().await.unwrap(),
        empty
    );
    assert_eq!(
        store.get(&paths[2]).await.unwrap().bytes().await.unwrap(),
        empty
    );
    if cache_cap >= 3 {
        assert_eq!(mirror.shared.test.blob_opens.load(Ordering::SeqCst), 3);
        assert_eq!(OpenBlobs::shared().count_in(&mirror.shared.directory), 3);
    }

    // A hard link raises nlink to 2, invalidating the cached FD and failing closed.
    let small_blob = mirror
        .shared
        .directory
        .join(mirror.blob_name("s3$bucket", paths[0].as_ref()).unwrap());
    let hardlink = directory.join("extra-link");
    std::fs::hard_link(&small_blob, &hardlink).unwrap();
    assert!(store.get_range(&paths[0], 0..4).await.is_err());
    assert!(!OpenBlobs::shared().contains(owner_id, &small_blob));
    std::fs::remove_file(&hardlink).unwrap();
    assert_eq!(
        store.get_range(&paths[0], 0..4).await.unwrap(),
        &small[0..4]
    );
    if cache_enabled {
        assert!(OpenBlobs::shared().contains(owner_id, &small_blob));
    }

    // Replacing a cached blob in place with a different inode invalidates the cache.
    let replacement = directory.join("replacement-blob");
    let mut rep = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&replacement)
        .unwrap();
    std::io::Write::write_all(&mut rep, b"tampered replacement").unwrap();
    drop(rep);
    std::fs::rename(&replacement, &small_blob).unwrap();
    assert_eq!(
        store.get_range(&paths[0], 0..4).await.unwrap(),
        &small[0..4],
        "tampered blob must be evicted, rejected on verification, and redownloaded"
    );
    if cache_enabled {
        assert!(OpenBlobs::shared().contains(owner_id, &small_blob));
    }

    // Renaming the whole mirror directory invalidates path identity even though the
    // cached FD still has nlink == 1 on the moved directory.
    let moved_dir = temporary_directory("open-blob-cache-moved");
    std::fs::rename(&directory, &moved_dir).unwrap();
    std::fs::create_dir(&directory).unwrap();
    std::fs::set_permissions(
        &directory,
        std::os::unix::fs::PermissionsExt::from_mode(0o700),
    )
    .unwrap();
    assert!(
        pinned_mirror
            .open_verified_blob(&small_blob)
            .await
            .unwrap()
            .is_none(),
        "renamed directory must miss instead of serving the old moved inode"
    );
    assert!(!OpenBlobs::shared().contains(owner_id, &small_blob));
    std::fs::remove_dir(&directory).unwrap();
    std::fs::rename(&moved_dir, &directory).unwrap();
    assert_eq!(
        store.get_range(&paths[0], 0..4).await.unwrap(),
        &small[0..4]
    );
    if cache_enabled {
        assert!(OpenBlobs::shared().contains(owner_id, &small_blob));
    }

    // Externally unlinking a cached blob is pruned by sweep.
    let empty_blob = mirror
        .shared
        .directory
        .join(mirror.blob_name("s3$bucket", paths[2].as_ref()).unwrap());
    if cache_cap >= 3 {
        assert!(OpenBlobs::shared().contains(owner_id, &empty_blob));
    }
    std::fs::remove_file(&empty_blob).unwrap();
    mirror.sweep(true).await.unwrap();
    assert!(!OpenBlobs::shared().contains(owner_id, &empty_blob));

    // RLIMIT_NOFILE sizing reserves headroom and disables caching on tight limits.
    assert_eq!(OpenBlobs::capacity_for_nofile(Some(128)), 0);
    assert_eq!(OpenBlobs::capacity_for_nofile(Some(256)), 0);
    assert_eq!(OpenBlobs::capacity_for_nofile(Some(512)), 64);
    assert_eq!(OpenBlobs::capacity_for_nofile(Some(1024)), 192);
    assert_eq!(
        OpenBlobs::capacity_for_nofile(Some(4096)),
        OpenBlobs::MAX_ENTRIES
    );
    assert_eq!(OpenBlobs::capacity_for_nofile(None), OpenBlobs::MAX_ENTRIES);
    assert!(OpenBlobs::shared().capacity <= OpenBlobs::MAX_ENTRIES);

    // Clock eviction respects cap, disables at cap == 0, and gives hot entries a second chance.
    let local_cache = OpenBlobs {
        entries: RwLock::default(),
        dir_epochs: std::sync::Mutex::default(),
        capacity: 3,
    };
    let dummy = Arc::new(std::fs::File::open(&small_blob).unwrap());
    let fp = CachedFile::of(&dummy.metadata().unwrap());
    let entry = || {
        Arc::new(OpenBlob {
            file: dummy.clone(),
            fingerprint: fp.clone(),
            digest: Arc::from("d"),
            accessed: AtomicBool::new(false),
        })
    };
    let hot = PathBuf::from("hot.blob");
    local_cache.insert_with_cap(1, hot.clone(), entry(), 0);
    assert!(!local_cache.contains(1, &hot));
    local_cache.insert_with_cap(1, hot.clone(), entry(), 3);
    local_cache.insert_with_cap(1, PathBuf::from("cold-1.blob"), entry(), 3);
    local_cache.insert_with_cap(1, PathBuf::from("cold-2.blob"), entry(), 3);
    assert!(local_cache.get(1, &hot).is_some());
    local_cache.insert_with_cap(1, PathBuf::from("cold-3.blob"), entry(), 3);
    assert!(
        local_cache.contains(1, &hot),
        "hot entry gets a second chance"
    );
    assert!(!local_cache.contains(1, std::path::Path::new("cold-1.blob")));

    // Releasing the lease immediately evicts cached FDs before the flock closes.
    if cache_enabled {
        assert!(OpenBlobs::shared().count_in(&mirror.shared.directory) > 0);
    }
    drop(lease);
    assert_eq!(OpenBlobs::shared().count_in(&mirror.shared.directory), 0);

    // Unpinned reads never park FDs in the cache.
    assert_eq!(
        store.get_range(&paths[0], 0..4).await.unwrap(),
        &small[0..4]
    );
    assert_eq!(OpenBlobs::shared().count_in(&mirror.shared.directory), 0);

    // Per-manifest pin scoping on the same Shared: releasing publication A evicts
    // A's FDs and prevents handle A from re-caching even while publication B stays pinned.
    let (pinned_a, lease_a) = pinned(&mirror, &files[..1]).await;
    let (pinned_b, lease_b) = pinned(&mirror, &files[1..2]).await;
    let owner_a = pinned_a.files.as_deref().unwrap().owner_id;
    let owner_b = pinned_b.files.as_deref().unwrap().owner_id;
    let large_blob = mirror
        .shared
        .directory
        .join(mirror.blob_name("s3$bucket", paths[1].as_ref()).unwrap());
    let store_a = pinned_a.wrap("s3$bucket", source.clone());
    let store_b = pinned_b.wrap("s3$bucket", source.clone());
    assert_eq!(
        store_a.get_range(&paths[0], 0..4).await.unwrap(),
        &small[0..4]
    );
    assert_eq!(
        store_b.get(&paths[1]).await.unwrap().bytes().await.unwrap(),
        large
    );
    if cache_cap >= 2 {
        assert!(OpenBlobs::shared().contains(owner_a, &small_blob));
        assert!(OpenBlobs::shared().contains(owner_b, &large_blob));
    }
    drop(lease_a);
    assert!(!OpenBlobs::shared().contains(owner_a, &small_blob));
    if cache_cap >= 2 {
        assert!(
            OpenBlobs::shared().contains(owner_b, &large_blob),
            "releasing publication A must not evict live publication B on the same Shared"
        );
    }
    // Reading through handle A after lease A released must NOT re-cache even while B is pinned.
    assert_eq!(
        store_a.get_range(&paths[0], 0..4).await.unwrap(),
        &small[0..4]
    );
    assert!(
        !OpenBlobs::shared().contains(owner_a, &small_blob),
        "handle A must not re-cache after its own pin released while B stays pinned"
    );
    // Dropping a ManifestFiles directly clears its own owner's entries without affecting B.
    let extra_manifest = mirror.expecting(&files[..1]);
    let owner_c = extra_manifest.files.as_deref().unwrap().owner_id;
    OpenBlobs::shared().insert_with_cap(owner_c, small_blob.clone(), entry(), 256);
    assert!(OpenBlobs::shared().contains(owner_c, &small_blob));
    drop(extra_manifest);
    assert!(!OpenBlobs::shared().contains(owner_c, &small_blob));
    if cache_cap >= 2 {
        assert!(OpenBlobs::shared().contains(owner_b, &large_blob));
    }
    let dir_path = mirror.shared.directory.clone();
    drop(store_a);
    drop(pinned_a);
    drop(lease_b);
    drop(store_b);
    drop(pinned_b);
    drop(store);
    drop(pinned_mirror);
    drop(mirror);
    assert_eq!(OpenBlobs::shared().count_in(&dir_path), 0);
    std::fs::remove_dir_all(directory).unwrap();
}
