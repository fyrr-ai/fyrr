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
    let files = [file_ref("data/file.lance", b"immutable file")];
    let stated = |mirror: MirrorStore| {
        mirror
            .bind_dataset("s3://bucket/namespace/dataset.lance")
            .unwrap();
        mirror.expecting(&files)
    };
    let mirror = stated(MirrorStore::new(cache.clone(), 1024).unwrap());
    let target = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(source).unwrap());
    let store = mirror.wrap("s3$bucket", target.clone());
    let path = Path::from("namespace/dataset.lance/data/file.lance");
    let blob = cache.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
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
    let restarted = stated(MirrorStore::new(cache.clone(), 1024).unwrap());
    assert!(!partial.exists(), "startup clears incomplete writes");
    let store = restarted.wrap("s3$bucket", target);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file"
    );
    assert_eq!(
        std::fs::metadata(&blob).unwrap().permissions().mode() & 0o777,
        0o600
    );
    // Startup checks run only on an idle directory: work the reads left on
    // the runtime ends first.
    drop(restarted.locked().await.unwrap());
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
    // A handle of the publication that states `bytes` for the manifest.
    let read = |mirror: &MirrorStore, bytes: &[u8]| {
        let store = mirror
            .expecting(&[file_ref("_versions/1.manifest", bytes)])
            .wrap("s3$bucket", original.clone());
        let path = path.clone();
        async move { store.get(&path).await.unwrap().bytes().await.unwrap() }
    };
    original.put(&path, "first".into()).await.unwrap();
    assert_eq!(read(&mirror, b"first").await, "first");
    assert_eq!(
        std::fs::read_dir(&directory).unwrap().count(),
        1,
        "an unbound version manifest is never cached"
    );
    mirror.publication = Some("first-publication".into());
    assert_eq!(read(&mirror, b"first").await, "first");
    // A namespace recreated at the same URI rewrites the same name.
    original.put(&path, "second".into()).await.unwrap();
    assert_eq!(
        read(&mirror, b"first").await,
        "first",
        "the bound entry is a hit"
    );
    mirror.publication = Some("second-publication".into());
    assert_eq!(read(&mirror, b"second").await, "second");
    std::fs::remove_dir_all(directory).unwrap();
}

/// Lance heads a version under its other manifest name each time it opens
/// the dataset. A publication lists its version manifests, so the mirror
/// answers that miss itself.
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
        crate::storage::test_store::latency::LatencyStore::new(original, std::time::Duration::ZERO);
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
/// A child given `FYRR_TEST_MIRROR_RESUME` goes on once that file exists.
pub(super) fn pause(stage: &str) {
    if std::env::var("FYRR_TEST_MIRROR_STAGE").as_deref() == Ok(stage) {
        std::fs::write(std::env::var_os("FYRR_TEST_MIRROR_MARKER").unwrap(), b"").unwrap();
        let resume = std::env::var_os("FYRR_TEST_MIRROR_RESUME").map(PathBuf::from);
        while !resume.as_ref().is_some_and(|resume| resume.exists()) {
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
    }
}

/// A file whose next read fails as interrupted once `interrupt` is set.
pub(super) struct Interrupting {
    pub(super) file: std::fs::File,
    pub(super) interrupt: Arc<AtomicBool>,
}
impl FileExt for Interrupting {
    fn read_at(&self, buffer: &mut [u8], offset: u64) -> std::io::Result<usize> {
        if self.interrupt.swap(false, Ordering::SeqCst) {
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        self.file.read_at(buffer, offset)
    }
    fn write_at(&self, buffer: &[u8], offset: u64) -> std::io::Result<usize> {
        self.file.write_at(buffer, offset)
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
#[allow(clippy::print_stderr)]
async fn mirror_population_child_process() {
    let root = PathBuf::from(std::env::var_os("FYRR_TEST_MIRROR_ROOT").unwrap());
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
    for stage in ["downloaded", "nodes", "renamed_nodes", "published"] {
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
        let nodes = |cache: &std::path::Path| {
            std::fs::read_dir(cache)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| path.extension().is_some_and(|e| e == "nodes"))
                .map(|path| path.with_extension("blob").exists())
                .collect::<Vec<_>>()
        };
        if stage == "renamed_nodes" {
            assert_eq!(
                nodes(&cache),
                [false],
                "the crash left nodes without a blob"
            );
        }
        let (mirror, _lease) = crash_publication(&cache, "file.lance").await.unwrap();
        assert!(
            nodes(&cache).iter().all(|blob| *blob),
            "{stage}: nodes without their blob are removed at start"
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
}

/// Nodes whose blob is not there, as a process that died between the two
/// renames leaves them, serve nothing: a sweep removes them and keeps the
/// nodes of a pinned blob, and making room evicts them first.
#[tokio::test]
async fn an_orphan_nodes_file_is_swept_and_evicted() {
    let directory = temporary_directory("orphan-nodes");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 100).await;
    let mirror = bound_mirror(&directory, 1000);
    let (mirror, _lease) = pinned(&mirror, &files).await;
    mirror.prewarm(source.clone(), &files).await.unwrap();
    let orphan = directory.join(format!("{}.nodes", "d".repeat(64)));
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&orphan)
        .unwrap();
    mirror.evict_unpinned().await.unwrap();
    assert!(!orphan.exists());
    let kept: Vec<_> = std::fs::read_dir(&directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|e| e == "nodes"))
        .collect();
    assert_eq!(kept.len(), 1);
    assert!(kept[0].with_extension("blob").exists());
    // An orphan made after the sweep is evicted when room is needed; the
    // pinned blob and its nodes stay.
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&orphan)
        .unwrap()
        .write_all(&[0; 500])
        .unwrap();
    assert!(mirror.make_room(400).unwrap());
    assert!(!orphan.exists(), "the orphan is evicted");
    assert!(kept[0].exists() && kept[0].with_extension("blob").exists());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A download writes and hashes its body off the runtime: while one write is
/// held, the runtime that awaits it runs its other tasks.
#[tokio::test(flavor = "current_thread")]
async fn a_download_writes_off_the_runtime() {
    let directory = temporary_directory("write-off-runtime");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 100).await;
    let mirror = bound_mirror(&directory, 1000);
    let (release, held) = std::sync::mpsc::channel();
    *crate::sync::lock(&mirror.shared.write_hold.release) = Some(held);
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
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files).await }
    });
    while !mirror.shared.write_hold.entered.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    // This task runs while the write is held.
    let _ = stop.send(());
    assert!(
        !late.join().unwrap(),
        "the held write stopped the runtime until another thread released it"
    );
    fill.await.unwrap().unwrap();
    assert_eq!(blob_bytes(&directory), kept(100));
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
        while !mirror.shared.walk_hold.entered.load(Ordering::SeqCst) {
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
    *crate::sync::lock(&mirror.shared.walk_hold.release) = Some(held);
    mirror
        .shared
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
    let mirror = bound_mirror(&directory, 270);
    mirror.prewarm(source.clone(), &files[..1]).await.unwrap();
    assert_eq!(blob_bytes(&directory), 180);
    // The second file fits only once the first, unpinned, is evicted.
    let fill = {
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files[1..]).await }
    };
    runs_while_walk_is_held(&mirror, fill).await.unwrap();
    assert_eq!(probes(&mirror).2, 1, "the fill evicted");
    assert_eq!(blob_bytes(&directory), kept(100));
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
        kept(PAGED_SIZE as u64),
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
    *crate::sync::lock(&mirror.shared.walk_hold.release) = Some(held);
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
    assert_eq!(blob_bytes(&directory), kept(100));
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
    assert_eq!(blob_bytes(&directory), kept(100));
    assert_eq!(
        theirs.shared.host_polls.load(Ordering::SeqCst),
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
        theirs.shared.host_polls.load(Ordering::SeqCst),
        0,
        "a task of this process polled the flock"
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
/// sweep meanwhile removes neither partial, and a second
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
    *crate::sync::lock(&mirror.shared.write_hold.release) = Some(held);
    mirror
        .shared
        .write_hold
        .publication
        .store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let (mirror, source, files) = (mirror.clone(), source.clone(), files.clone());
        async move { mirror.prewarm(source, &files).await }
    });
    while !mirror.shared.write_hold.entered.load(Ordering::SeqCst) {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    // The nodes are written, neither renamed yet, the caller gone.
    let publishing = ["download", "lock", "npartial", "partial"];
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
    assert_eq!(extensions(&directory), ["blob", "lock", "nodes"]);
    assert_eq!(
        mirror.totals().requests,
        1,
        "the published blob is read again"
    );
    assert_eq!(blob_bytes(&directory), kept(100));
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
    mirror
        .bind_dataset("s3://bucket/namespace/dataset.lance")
        .unwrap();
    let mirror = mirror.expecting(&[file_ref("data/file.lance", b"immutable file")]);
    let target = Arc::new(object_store::local::LocalFileSystem::new_with_prefix(source).unwrap());
    let store = mirror.wrap("s3$bucket", target);
    let path = Path::from("namespace/dataset.lance/data/file.lance");
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file"
    );
    let blob = cache.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let gate = mirror.shared.verified_read.clone();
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
    // The replacement fails its pages: that read fails and drops it, and
    // the next one fetches the object again.
    let replaced = async { store.get(&path).await?.bytes().await };
    assert!(replaced.await.is_err(), "the replacement is never served");
    assert!(!blob.exists() && !blob.with_extension("nodes").exists());
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        "immutable file",
        "the replacement must be fetched again"
    );
    // The same inode rewritten after an earlier read is checked again too.
    std::fs::write(&blob, b"corrupted file").unwrap();
    let rewritten = async { store.get(&path).await?.bytes().await };
    assert!(
        rewritten.await.is_err(),
        "the rewritten file is never served"
    );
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
    std::fs::remove_dir_all(root).unwrap();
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
                ["blob", "partial", "nodes", "npartial"]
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
    mirror
        .bind_dataset("s3://bucket/namespace/dataset.lance")
        .unwrap();
    let mirror = mirror.expecting(&[file_ref("data/large.lance", b"0123456789")]);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("namespace/dataset.lance/data/large.lance");
    source.put(&path, "0123456789".into()).await.unwrap();
    let store = mirror.wrap("s3$bucket", source);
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
    // The manifest states its size: past the mirror at once, no download.
    let before = mirror.totals();
    assert_eq!(before.requests, 1);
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
    let (handle, lease) = pinned(&mirror, &[file_ref("data/file.lance", b"data")]).await;
    let store = handle.wrap("s3$bucket", source);
    store.get(&path).await.unwrap().bytes().await.unwrap();
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    let first = lease.request().unwrap();
    let last = lease.request().unwrap();
    lease.retire();
    drop(first);
    assert!(
        !lease.sweep_requested.load(Ordering::SeqCst),
        "a drop while the lease flock is held cannot consume final cleanup"
    );
    lease.release(true);
    mirror.evict_unpinned().await.unwrap();
    assert!(blob.exists(), "the remaining request still pins the blob");
    drop(last);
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
/// Bytes a complete copy of a file of `size` bytes takes: the file and its nodes.
fn kept(size: u64) -> u64 {
    size + nodes::nodes_len(size)
}

fn blob_bytes(directory: &std::path::Path) -> u64 {
    'listing: loop {
        let mut total = 0;
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            if ![".blob", ".nodes", ".partial", ".npartial"]
                .iter()
                .any(|suffix| MirrorStore::cache_name(&name, suffix))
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
    let probes = &mirror.shared.room_probes;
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
    assert_eq!(listings, 1, "one listing, then the changes reported");
    assert_eq!(scans, 0, "nothing needed eviction, so nothing was scanned");
    assert!(
        stats <= 32,
        "each file is stat-ed when first seen, as partials and as a blob with nodes: {stats}"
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
    // Each file of 100 bytes is kept with 80 bytes of nodes.
    assert_eq!(blob_bytes(&directory), 540);
    drop(earlier);
    // A new process with a smaller budget starts on the same directory.
    let mirror = bound_mirror(&directory, 630);
    let store = mirror.expecting(&files).wrap("s3$bucket", source.clone());
    store
        .get(&Path::from("dataset.lance/data/f003.lance"))
        .await
        .unwrap();
    // 540 + 180 > 630: the files of the earlier process were counted, so one
    // of them was evicted to make room.
    assert_eq!(probes(&mirror).2, 1);
    assert_eq!(blob_bytes(&directory), 540);
    // A budget the earlier files leave room in needs no scan.
    let roomy = bound_mirror(&directory, 2000);
    roomy
        .expecting(&files)
        .wrap("s3$bucket", source.clone())
        .get(&Path::from("dataset.lance/data/f004.lance"))
        .await
        .unwrap();
    assert_eq!(probes(&roomy).2, 0);
    assert_eq!(blob_bytes(&directory), 720);
    std::fs::remove_dir_all(directory).unwrap();
}

#[tokio::test]
async fn make_room_sees_files_another_process_added_since_its_last_call() {
    let directory = temporary_directory("room-foreign");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 6, 100).await;
    // Three files of 100 bytes with their nodes.
    let ours = bound_mirror(&directory, 540);
    let other = bound_mirror(&directory, 540);
    ours.prewarm(source.clone(), &files[..1]).await.unwrap();
    // The other process fills two more files. Our last view held one.
    other.prewarm(source.clone(), &files[1..3]).await.unwrap();
    let store = ours.expecting(&files).wrap("s3$bucket", source.clone());
    store
        .get(&Path::from("dataset.lance/data/f003.lance"))
        .await
        .unwrap();
    assert!(blob_bytes(&directory) <= 540, "{}", blob_bytes(&directory));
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
    // Two files of 100 bytes with 80 bytes of nodes each.
    assert_eq!(mirror.used_bytes().unwrap(), 360);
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
    assert_eq!(mirror.used_bytes().unwrap(), 1060);
    std::fs::remove_file(&foreign).unwrap();
    assert_eq!(mirror.used_bytes().unwrap(), 360);
    assert_eq!(probes(&mirror).0, listings, "no listing");
    // After a lost report, the directory is listed again.
    crate::sync::lock(&mirror.shared.usage).count_failed();
    write(&foreign, 300);
    assert_eq!(mirror.used_bytes().unwrap(), 660);
    assert_eq!(probes(&mirror).0, listings + 1);
    std::fs::remove_dir_all(directory).unwrap();
}

/// On a mirror full of pinned files, a read that cannot make room scans the
/// directory and the leases once; later reads find that scan standing until
/// a counted file or a lease changes, or a lease or download it found held
/// is no longer held, as when another process dies holding one.
#[tokio::test]
async fn a_full_mirror_is_scanned_again_only_once_its_scan_could_differ() {
    let directory = temporary_directory("room-full");
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 8, 100).await;
    // Four files of 100 bytes with their nodes.
    let mirror = bound_mirror(&directory, 720);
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
    let store = mirror.expecting(&files).wrap("s3$bucket", source.clone());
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
    assert_eq!(blob_bytes(&directory), 720);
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
        assert!(!mirror.make_room(100).unwrap(), "full of pinned files");
        assert!(mirror.make_room(50).unwrap());
        write(&format!("{}.blob", "e".repeat(64)), 50);
        assert!(
            mirror.make_room(50).unwrap(),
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
    use crate::storage::test_store::latency::LatencyStore;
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
        } = fixture("prewarm-rounds", 40, 10, 4096).await;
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
            assert!(verified(&mirror, &blob).await);
        }
        // Each file of 10 bytes is kept with 80 bytes of nodes.
        assert_eq!(blob_bytes(&directory), 3600);
        std::fs::remove_dir_all(directory).unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn warming_downloads_nothing_while_a_request_runs() {
        let Fixture {
            directory,
            mirror,
            source,
            files,
        } = fixture("prewarm-yields", 20, 10, 4096).await;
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
        // The first file is larger than the whole budget, which holds two
        // files of 10 bytes with their nodes, and the second is missing. A capacity failure can be caused by another failure in the
        // batch, so the storage failure is the one reported.
        let Fixture {
            directory,
            mirror,
            source,
            mut files,
        } = fixture("prewarm-order", 6, 10, 200).await;
        source
            .put(
                &Path::from("dataset.lance/data/f000.lance"),
                vec![0u8; 300].into(),
            )
            .await
            .unwrap();
        files[0].size_bytes = 300;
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
        } = fixture("prewarm-order-second", 6, 10, 200).await;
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
        // Two files of 10 bytes with 80 bytes of nodes each, not three.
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
        // 40 pinned files of 10 bytes cannot all fit, so the fill fails
        // the way a sequential one fails: out of capacity.
        assert_eq!(
            mirror.prewarm(Arc::new(store.clone()), &files).await,
            Err(ReaderError::MirrorCapacityExhausted)
        );
        assert!(store.peak_in_flight() <= MirrorStore::PREWARM_CONCURRENCY);
        assert!(worst.load(Ordering::SeqCst) <= budget);
        let used = blob_bytes(&directory);
        assert!(used <= budget && used + 90 > budget, "{used}");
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

/// A small data file larger than the mirror is read past it, one request per
/// read, and one whose stored size differs from the manifest fails.
#[tokio::test]
async fn a_small_data_file_that_cannot_be_kept_whole_is_not_downloaded_whole() {
    let expected = PagedFixture::bytes(0);
    let (directory, mirror, store, _lease, path) =
        small_file("small-no-room", 50_000, expected.clone()).await;
    for range in [90_000..100_000_usize, 0..4096] {
        let bytes = range.start as u64..range.end as u64;
        assert_eq!(
            store.get_range(&path, bytes).await.unwrap(),
            expected[range]
        );
    }
    assert_eq!(mirror.totals().requests, 2, "one ranged request per read");
    assert!(
        mirror.totals().bytes < PAGED_SIZE as u64,
        "never the whole file"
    );
    std::fs::remove_dir_all(directory).unwrap();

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
    assert_eq!(f.read(90_000..100_000).await.unwrap(), expected[90_000..]);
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
    let budget = size + nodes::nodes_len(size);
    let f = PagedFixture::at("pages-no-map-room", budget, "_indices/u/index.idx").await;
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
    // The object does not fit: ranges are served and nothing is kept.
    let small = PagedFixture::new("pages-budget", 50_000).await;
    let expected = PagedFixture::bytes(0);
    assert_eq!(small.read(0..10).await.unwrap(), expected[..10]);
    assert_eq!(small.read(0..10).await.unwrap(), expected[..10]);
    assert_eq!(small.mirror.totals().requests, 2);
    assert!(!small.exists("sparse") && !small.exists("map"));

    let mut f = PagedFixture::new("pages-pins", 1 << 20).await;
    f.read(0..10).await.unwrap();
    f.mirror.evict_unpinned().await.unwrap();
    assert!(f.exists("sparse") && f.exists("map"), "pinned pages stay");
    drop(f.lease.take());
    f.mirror.evict_unpinned().await.unwrap();
    assert!(!f.exists("sparse") && !f.exists("map"), "unpinned pages go");
}

#[tokio::test]
async fn unpinned_pages_are_evicted_to_make_room() {
    let mut f = PagedFixture::new("pages-evict", 150_000).await;
    f.read(0..10).await.unwrap();
    drop(f.lease.take());
    // Another object needs the room the unpinned pages hold.
    let other = Path::from("dataset.lance/data/g.lance");
    f.source.put(&other, vec![1; 100_000].into()).await.unwrap();
    let files = [f.files[0].clone(), file_ref("data/g.lance", &[1; 100_000])];
    let store = f
        .mirror
        .expecting(&files)
        .wrap("s3$bucket", f.source.clone());
    assert_eq!(
        store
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

/// A complete copy its nodes do not fit (here one grown past its length) is
/// downloaded again whole by the next read of a new process, also when the
/// mirror's free room is less than its size: its own room is released first.
/// A damaged page of a copy of the right length is
/// `a_corrupt_local_page_ends_the_body_before_its_run`.
#[tokio::test]
async fn a_damaged_complete_file_is_downloaded_again() {
    for (name, max_bytes) in [
        ("pages-damaged-blob", 1 << 20),
        ("pages-damaged-tight", 150_000),
    ] {
        let f = PagedFixture::new(name, max_bytes).await;
        f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
        std::fs::OpenOptions::new()
            .append(true)
            .open(&f.blob)
            .unwrap()
            .write_all(b"rot")
            .unwrap();
        // A new process verifies the complete file before trusting it.
        let restarted = Arc::new({
            let mut restarted = MirrorStore::new(f.directory.clone(), max_bytes).unwrap();
            Arc::get_mut(&mut restarted.shared).unwrap().whole_bytes = 0;
            restarted.bind_dataset("s3://bucket/dataset.lance").unwrap();
            restarted
        });
        let (restarted, _lease) = pinned(&restarted, &f.files).await;
        let store = restarted.wrap("s3$bucket", f.source.clone());
        let expected = PagedFixture::bytes(0);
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
        assert!(verified(&restarted, &f.blob).await, "{name}");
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
    let files = [f.files[0].clone(), file_ref("data/g.lance", &[1; 1_000])];
    f.mirror
        .expecting(&files)
        .wrap("s3$bucket", f.source.clone())
        .get(&other)
        .await
        .unwrap();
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
/// removed with its nodes, and the read goes on from the object.
#[tokio::test]
async fn a_complete_copy_of_another_length_than_the_manifest_is_removed_not_served() {
    let f = PagedFixture::at("blob-length", 1 << 20, "_indices/u/aux.idx").await;
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob") && f.exists("nodes"));
    // A publication whose manifest states another length than the object's.
    let longer = file_ref(&f.files[0].path, &[0; PAGED_SIZE + 1]);
    let other = f
        .mirror
        .expecting(&[longer])
        .wrap("s3$bucket", f.source.clone());
    assert!(other.get_range(&f.path, 0..10).await.is_err());
    assert!(!f.exists("blob") && !f.exists("nodes"));
    // With the manifest right, the read is served from the object.
    assert_eq!(f.read(0..10).await.unwrap(), PagedFixture::bytes(0)[..10]);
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

#[tokio::test]
async fn a_partial_left_by_a_failed_download_does_not_stop_pages() {
    let f = PagedFixture::new("pages-stale-partial", 1 << 20).await;
    std::fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .mode(0o600)
        .open(f.blob.with_extension("partial"))
        .unwrap()
        .write_all(b"interrupted")
        .unwrap();
    f.read(0..10).await.unwrap();
    assert!(f.exists("sparse") && !f.exists("partial"));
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
    // One file fits; the other cannot evict the first, which is pinned.
    assert_eq!(
        mirror.prewarm(source.clone(), &files).await,
        Err(MirrorCapacityExhausted)
    );
    let totals = mirror.totals();
    assert_eq!((totals.requests, totals.bytes), (1, 100_000));
    assert_eq!(blob_bytes(&directory), kept(100_000));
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
            [
                ".blob",
                ".nodes",
                ".partial",
                ".npartial",
                ".sparse",
                ".map",
            ]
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
    let store = crate::storage::hooked::Hooked::new(inner.clone()).on_get(
        move |inner, location, options| {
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
        },
    );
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
        assert_eq!(
            counted_on_disk(&f.directory),
            super::tests::kept(PAGED_SIZE as u64),
            "{name}"
        );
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
    // The partial is made and sized under the host lock, which a listing of
    // the mirror takes too; this test reads without it, so it waits.
    let partial = f.blob.with_extension("partial");
    while std::fs::metadata(&partial).map_or(0, |meta| meta.len()) != PAGED_SIZE as u64 {
        tokio::task::yield_now().await;
    }
    assert!(!f.exists("sparse") && !f.exists("map"));
    assert!(counted_on_disk(&f.directory) <= 150_000);
    gate.body.notify_one();
    fill.await.unwrap().unwrap();
    assert!(f.exists("blob") && !f.exists("partial"));
    assert_eq!(counted_on_disk(&f.directory), kept(PAGED_SIZE as u64));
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
        let nodes = blob.with_extension("npartial");
        let len = |path: &std::path::Path| std::fs::metadata(path).map_or(0, |meta| meta.len());
        // The nodes file is created after the partial one.
        while len(&partial) != PAGED_SIZE as u64
            || len(&nodes) != nodes::nodes_len(PAGED_SIZE as u64)
        {
            tokio::task::yield_now().await;
        }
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

/// Whether `mirror` opens the complete file at `blob` with nodes that name
/// the digest its handle states.
async fn verified(mirror: &MirrorStore, blob: &std::path::Path) -> bool {
    let digest = mirror.expected_digest(blob);
    mirror
        .open_blob(blob, digest.as_deref())
        .await
        .unwrap()
        .is_some()
}

/// The bytes of the file [`verifiable`] prewarms: 37 pages, the last short.
fn verifiable_bytes() -> Vec<u8> {
    (0..150_000_u32)
        .map(|i| u8::try_from(i % 251).unwrap())
        .collect()
}

/// A file prewarmed, as a new process finds it: `(directory, mirror, blob, bytes)`.
async fn verifiable(name: &str) -> (PathBuf, Arc<MirrorStore>, PathBuf, Vec<u8>) {
    let directory = temporary_directory(name);
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes = verifiable_bytes();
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
    assert_eq!(blob_bytes(&directory), 19 * kept(5_000));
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
        crate::storage::hooked::Hooked::new(inner).on_get(move |inner, location, options| {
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
    assert!(!blob.exists() && !blob.with_extension("nodes").exists());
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
    assert!(verified(&mirror, &blob).await);
    assert_eq!(blob_bytes(&directory), kept(PAGED_SIZE as u64));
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
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let files = numbered_files(&source, 1, 5_000).await;
    let path = Path::from(format!("dataset.lance/{}", files[0].path));
    let (first, first_lease) = pinned(&mirror, &files).await;
    let (second, _second_lease) = pinned(&mirror, &files).await;
    let blob = directory.join(mirror.blob_name("s3$bucket", path.as_ref()).unwrap());
    for handle in [&first, &second] {
        assert_eq!(handle.manifest_size(&blob), Some(5_000));
        let store = handle.wrap("s3$bucket", source.clone());
        assert_eq!(store.get_range(&path, 0..10).await.unwrap(), vec![0; 10]);
    }
    assert_eq!(mirror.manifest_size(&blob), None);
    // The first publication ends and a sweep trims the claims: the second
    // still states the file.
    drop(first_lease);
    mirror.evict_unpinned().await.unwrap();
    assert_eq!(second.manifest_size(&blob), Some(5_000));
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
    // The same file again is no conflict.
    let (_again, _again_lease) = pinned(&mirror, &files).await;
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

/// A complete file left without nodes, as main's format or a crash leaves
/// it, has them built once for any number of readers, and is served without
/// a request; a later process reads only their trailer.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blob_without_nodes_is_rebuilt_once() {
    let (directory, mirror, blob, bytes) = verifiable("rebuild-once").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    // Every request fails: only the mirror can answer.
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    let read = || async { store.get(&path).await?.bytes().await };
    let deadline = std::time::Duration::from_secs(30);
    let (first, second) = tokio::time::timeout(deadline, async { tokio::join!(read(), read()) })
        .await
        .unwrap();
    assert_eq!(first.unwrap(), bytes);
    assert_eq!(second.unwrap(), bytes);
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    assert_eq!(handle.totals().requests, 0);
    // A restarted reader finds them and builds nothing.
    let restarted = bound_mirror(&directory, 1 << 20);
    let (restarted, _lease) = pinned(&restarted, &files).await;
    let store = restarted.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert_eq!(restarted.shared.rebuilds.load(Ordering::SeqCst), 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A page of the copy that fails its entry ends the body before its run:
/// the runs before it are yielded, no byte of it is, and the copy and its
/// nodes are gone, so the next read takes the miss path.
#[tokio::test]
async fn a_corrupt_local_page_ends_the_body_before_its_run() {
    let (directory, mirror, blob, bytes) = verifiable("corrupt-page").await;
    let mut corrupt = bytes.clone();
    corrupt[70_000] ^= 1;
    std::fs::write(&blob, &corrupt).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    let store = handle.wrap("s3$bucket", source);
    let mut body = store.get(&path).await.unwrap().into_stream();
    let mut yielded = Vec::new();
    let failed = loop {
        match body.next().await {
            Some(Ok(chunk)) => yielded.extend_from_slice(&chunk),
            Some(Err(_)) => break true,
            None => break false,
        }
    };
    assert!(failed, "the body ends with an error");
    assert_eq!(yielded, bytes[..65_536], "only the run before the bad page");
    assert!(!blob.exists() && !blob.with_extension("nodes").exists());
    assert_eq!(handle.totals().requests, 0);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert_eq!(handle.totals().requests, 1, "read again from the object");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A chunk of the nodes that fails its parent ends the body and drops the
/// nodes alone; the next read builds them again from the copy, which is
/// served without a request.
#[tokio::test]
async fn a_corrupt_node_chunk_is_rebuilt_on_the_next_read() {
    let (directory, mirror, blob, bytes) = verifiable("corrupt-node").await;
    let nodes = blob.with_extension("nodes");
    let mut corrupt = std::fs::read(&nodes).unwrap();
    corrupt[0] ^= 1;
    std::fs::write(&nodes, &corrupt).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    let read = || async { store.get(&path).await?.bytes().await };
    assert!(read().await.is_err());
    assert!(blob.exists() && !nodes.exists(), "only the nodes go");
    assert_eq!(read().await.unwrap(), bytes);
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    assert_eq!(handle.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A read of 4 KiB from a complete copy reads the one or two pages it lies in.
#[tokio::test]
async fn a_four_kib_read_of_a_blob_reads_at_most_two_pages() {
    let (directory, mirror, _, bytes) = verifiable("four-kib").await;
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    for (range, pages) in [(8192..12_288_u64, 1), (10_000..14_096, 2)] {
        let before = handle.shared.pages_read.load(Ordering::SeqCst);
        let read = store.get_range(&path, range.clone()).await.unwrap();
        let span = usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap();
        assert_eq!(read, bytes[span]);
        assert_eq!(
            handle.shared.pages_read.load(Ordering::SeqCst) - before,
            pages
        );
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// An object replaced by other bytes of the stated size is refused at the
/// end of its download and kept in no form; each read downloads it again.
#[tokio::test]
async fn a_tampered_object_of_the_stated_size_is_refused_and_not_kept() {
    let directory = temporary_directory("tampered");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes = vec![7_u8; 5_000];
    source.put(&path, vec![8_u8; 5_000].into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", source);
    for reads in 1..=2 {
        assert!(store.get(&path).await.is_err());
        assert_eq!(handle.totals().requests, reads, "one download per read");
        let kept = std::fs::read_dir(&directory)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                ["blob", "nodes", "partial", "npartial"]
                    .iter()
                    .any(|e| path.extension().is_some_and(|x| x == *e))
            })
            .count();
        assert_eq!(kept, 0, "nothing of it is kept");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// `future`, which must end within 30 seconds: a deadlock fails the test
/// instead of hanging it.
async fn within<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(30), future)
        .await
        .expect("ends within its deadline")
}

/// Holds the next build of nodes of `mirror` once its room is reserved.
fn hold_rebuild(mirror: &MirrorStore) {
    mirror
        .shared
        .rebuild_hold
        .enabled
        .store(true, Ordering::SeqCst);
}

/// A complete file without nodes in a mirror that has room for it but not
/// for them gets none: the build checks it whole instead, and the copy is
/// kept and served without a request, as main serves a checked copy.
#[tokio::test]
async fn a_copy_without_room_for_its_nodes_is_checked_whole_and_kept() {
    let (directory, _, blob, bytes) = verifiable("rebuild-no-room").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let size = bytes.len() as u64;
    let mirror = bound_mirror(&directory, kept(size) - 1);
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    let store = handle.wrap("s3$bucket", source);
    for _ in 0..2 {
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            bytes
        );
    }
    assert_eq!(handle.shared.builds.load(Ordering::SeqCst), 1, "built once");
    assert_eq!(
        handle.shared.rebuilds.load(Ordering::SeqCst),
        1,
        "hashed whole"
    );
    assert_eq!(handle.totals().requests, 0, "served from the copy");
    assert!(blob.exists());
    for extension in ["nodes", "npartial"] {
        assert!(!blob.with_extension(extension).exists(), "{extension}");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// A complete file replaced while its nodes are built gets none from that
/// build: the build drops what it wrote, serves nothing, and leaves the
/// replacement in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_blob_replaced_during_its_rebuild_gets_no_nodes() {
    let (directory, mirror, blob, bytes) = verifiable("rebuild-replaced").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    hold_rebuild(&handle);
    let build = tokio::spawn({
        let (handle, blob) = (handle.clone(), blob.clone());
        let size = bytes.len() as u64;
        async move {
            let digest = handle.expected_digest(&blob);
            handle
                .open_or_rebuild(&blob, digest.as_deref(), Some(size), true)
                .await
                .map(|opened| opened.is_some())
        }
    });
    within(handle.shared.rebuild_hold.entered.notified()).await;
    assert!(blob.with_extension("npartial").exists(), "room reserved");
    // A copy of the same bytes takes the name meanwhile.
    let replacement = blob.with_extension("replacement");
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&replacement)
        .unwrap()
        .write_all(&bytes)
        .unwrap();
    std::fs::rename(&replacement, &blob).unwrap();
    let replaced = inode(&blob);
    handle.shared.rebuild_hold.release.add_permits(1);
    assert!(!within(build).await.unwrap().unwrap(), "nothing is served");
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1, "hashed");
    assert_eq!(inode(&blob), replaced, "the replacement stays");
    assert!(!blob.with_extension("nodes").exists());
    assert!(!blob.with_extension("npartial").exists());
    std::fs::remove_dir_all(directory).unwrap();
}

/// The child of [`a_rebuild_in_one_process_survives_a_sweep_in_another`]:
/// it reads the copy without nodes in `FYRR_TEST_MIRROR_ROOT`, its build
/// paused once its room is reserved.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "child of the rebuild sweep test"]
async fn rebuild_child_process() {
    let directory = PathBuf::from(std::env::var_os("FYRR_TEST_MIRROR_ROOT").unwrap());
    let bytes = verifiable_bytes();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let mirror = bound_mirror(&directory, 1 << 20);
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    assert_eq!(handle.totals().requests, 0);
}

/// A build of nodes in one process, paused once its room is reserved, keeps
/// its reservation through the start, a sweep and a scan for room of another
/// process, and ends with valid nodes.
#[tokio::test]
async fn a_rebuild_in_one_process_survives_a_sweep_in_another() {
    let (directory, _, blob, bytes) = verifiable("rebuild-sweep").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let marker = directory.with_extension("paused");
    let resume = directory.with_extension("resume");
    let mut child = KilledOnDrop(
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "--ignored",
                "mirror::tests::rebuild_child_process",
            ])
            .env("FYRR_TEST_MIRROR_ROOT", &directory)
            .env("FYRR_TEST_MIRROR_STAGE", "rebuilding")
            .env("FYRR_TEST_MIRROR_MARKER", &marker)
            .env("FYRR_TEST_MIRROR_RESUME", &resume)
            .stdout(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    within(async {
        while !marker.exists() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    let reserved = blob.with_extension("npartial");
    assert!(reserved.exists(), "room reserved before the pause");
    // Another process: its start, a sweep, and a scan for more room than
    // anything unpinned frees.
    let other = bound_mirror(&directory, 1 << 20);
    other.evict_unpinned().await.unwrap();
    other.make_room(1 << 20).unwrap();
    assert!(reserved.exists(), "the reservation survives");
    std::fs::write(&resume, b"").unwrap();
    let status = within(async {
        loop {
            if let Some(status) = child.0.try_wait().unwrap() {
                return status;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(status.success(), "the child read the copy: {status}");
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&other, &files).await;
    assert!(verified(&handle, &blob).await, "valid nodes");
    assert!(!reserved.exists());
    drop(child);
    std::fs::remove_dir_all(directory).unwrap();
    std::fs::remove_file(marker).unwrap();
    std::fs::remove_file(resume).unwrap();
}

/// A prewarm fill of a complete file without nodes builds them from the
/// copy, with no request.
#[tokio::test]
async fn a_prewarm_fill_of_a_main_format_blob_rebuilds_its_nodes() {
    let (directory, mirror, blob, bytes) = verifiable("prewarm-rebuild").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    // Every request fails: only the copy can fill it.
    handle
        .prewarm(Arc::new(object_store::memory::InMemory::new()), &files)
        .await
        .unwrap();
    assert!(verified(&handle, &blob).await);
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    assert_eq!(handle.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Two reads of a complete file without nodes, the second while the first
/// one's build is held, share that build: one build, one hash, both served
/// from the copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_concurrent_reads_of_a_main_format_blob_rebuild_once() {
    let (directory, mirror, blob, bytes) = verifiable("two-reads").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let read = || {
        let store = store.clone();
        tokio::spawn(within(async move {
            let path = Path::from("dataset.lance/data/f.lance");
            store.get(&path).await?.bytes().await
        }))
    };
    hold_rebuild(&handle);
    let first = read();
    within(handle.shared.rebuild_hold.entered.notified()).await;
    let second = read();
    // Time for the second read to reach the build it waits for.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert!(!second.is_finished(), "the second read waits");
    handle.shared.rebuild_hold.release.add_permits(1);
    assert_eq!(first.await.unwrap().unwrap(), bytes);
    assert_eq!(second.await.unwrap().unwrap(), bytes);
    assert_eq!(handle.shared.builds.load(Ordering::SeqCst), 1, "one build");
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1, "one hash");
    assert_eq!(handle.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Nodes removed between their rename and the open after publication fail
/// that read at the open, which builds nothing under its download lock. A
/// Lance reader's retry of the request, with no lock held, builds them and is
/// served from the copy. A prewarm fill in the same window ends with that
/// file failed, and the next round builds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nodes_removed_after_publication_do_not_block_the_read() {
    use lance_io::traits::Reader;
    let bytes = verifiable_bytes();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let path = Path::from("dataset.lance/data/f.lance");
    let source = Arc::new(object_store::memory::InMemory::new());
    source.put(&path, bytes.clone().into()).await.unwrap();
    for fill in [false, true] {
        let directory = temporary_directory("unpublished-nodes");
        let mirror = bound_mirror(&directory, 1 << 20);
        let (handle, _lease) = pinned(&mirror, &files).await;
        let blob = directory.join(handle.blob_name("s3$bucket", path.as_ref()).unwrap());
        handle.shared.unpublish_nodes.store(true, Ordering::SeqCst);
        if fill {
            assert_eq!(
                within(handle.prewarm(source.clone(), &files)).await,
                Err(StorageUnavailable)
            );
            assert!(!verified(&handle, &blob).await);
            within(handle.prewarm(source.clone(), &files))
                .await
                .unwrap();
        } else {
            let reader = lance_io::object_reader::CloudObjectReader::new(
                handle.wrap("s3$bucket", source.clone()),
                path.clone(),
                4096,
                None,
                3,
            )
            .unwrap();
            assert_eq!(within(reader.get_all()).await.unwrap(), bytes);
        }
        assert_eq!(
            handle.shared.published_misses.load(Ordering::SeqCst),
            1,
            "fill {fill}: the open after publication found no nodes"
        );
        assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
        assert_eq!(handle.totals().requests, 1, "downloaded once");
        assert!(verified(&handle, &blob).await);
        std::fs::remove_dir_all(directory).unwrap();
    }
}

/// A page of the copy that fails its entry in the middle of a range read
/// through Lance's reader fails that body and drops the copy. The reader
/// sends the request again, which reads the file again whole and checks it
/// against the digest, never in pages: of a tampered object nothing is
/// served or kept, and of the right one the bytes come with a verified copy.
#[tokio::test]
async fn a_corrupt_local_run_mid_range_is_read_again_whole_and_verified() {
    use lance_io::traits::Reader;
    let (directory, mirror, blob, bytes) = verifiable("corrupt-run").await;
    let mut corrupt = bytes.clone();
    corrupt[70_000] ^= 1;
    std::fs::write(&blob, &corrupt).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let mut tampered = bytes.clone();
    tampered[100_000] ^= 1;
    source.put(&path, tampered.into()).await.unwrap();
    let reader = lance_io::object_reader::CloudObjectReader::new(
        handle.wrap("s3$bucket", source.clone()),
        path.clone(),
        4096,
        None,
        3,
    )
    .unwrap();
    // The first run is served from the copy; the second holds the bad page.
    let range = 10_000..140_000;
    assert!(
        within(reader.get_range(range.clone())).await.is_err(),
        "nothing of a tampered object is served"
    );
    for extension in ["blob", "nodes", "sparse", "map", "partial", "npartial"] {
        assert!(!blob.with_extension(extension).exists(), "{extension}");
    }
    source.put(&path, bytes.clone().into()).await.unwrap();
    assert_eq!(
        within(reader.get_range(range.clone())).await.unwrap(),
        bytes[range]
    );
    assert!(verified(&handle, &blob).await && !blob.with_extension("sparse").exists());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A copy dropped for a corrupt page, without room to be read again whole
/// once another pinned file took its room, fails closed: no request, and
/// no byte past the mirror.
#[tokio::test]
async fn a_corrupt_copy_without_room_to_be_read_again_whole_fails_closed() {
    let (directory, _, blob, bytes) = verifiable("refetch-no-room").await;
    let mut corrupt = bytes.clone();
    corrupt[70_000] ^= 1;
    std::fs::write(&blob, &corrupt).unwrap();
    let mirror = bound_mirror(&directory, kept(bytes.len() as u64));
    let other = vec![9_u8; bytes.len()];
    let files = vec![
        file_ref("data/f.lance", &bytes),
        file_ref("data/g.lance", &other),
    ];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    source
        .put(&Path::from("dataset.lance/data/g.lance"), other.into())
        .await
        .unwrap();
    let store = handle.wrap("s3$bucket", source.clone());
    let read = || async { store.get(&path).await?.bytes().await };
    assert!(read().await.is_err(), "the bad page fails the body");
    assert!(!blob.exists());
    handle.prewarm(source.clone(), &files[1..]).await.unwrap();
    let before = handle.totals().requests;
    assert!(read().await.is_err(), "fails closed");
    assert_eq!(handle.totals().requests, before, "no request");
    std::fs::remove_dir_all(directory).unwrap();
}

/// An immutable path the handle states no digest for is read past the
/// mirror: a complete copy of it there is not served, and none is kept.
#[tokio::test]
async fn a_path_without_a_stated_digest_is_neither_served_from_nor_kept_in_the_mirror() {
    let (directory, mirror, blob, bytes) = verifiable("unstated").await;
    assert!(blob.exists());
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let other = Path::from("dataset.lance/data/g.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    source.put(&other, vec![9_u8; 5_000].into()).await.unwrap();
    // This handle states nothing.
    let store = mirror.wrap("s3$bucket", source);
    for _ in 0..2 {
        assert_eq!(
            store.get(&path).await.unwrap().bytes().await.unwrap(),
            bytes
        );
        store.get(&other).await.unwrap().bytes().await.unwrap();
    }
    assert_eq!(mirror.totals().requests, 4, "every read past the mirror");
    assert_eq!(mirror.totals().hits, 0);
    let kept = directory.join(mirror.blob_name("s3$bucket", other.as_ref()).unwrap());
    for extension in ["blob", "nodes", "partial", "npartial"] {
        assert!(!kept.with_extension(extension).exists(), "{extension}");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// A prewarm that finds a complete copy checks it whole before it counts as
/// warm: a damaged page under its original nodes is found, and the copy is
/// downloaded again. A copy checked once in this process is not read again.
#[tokio::test]
async fn a_prewarm_hit_checks_the_copy_whole_before_it_counts_as_warm() {
    let (directory, mirror, blob, bytes) = verifiable("prewarm-hit").await;
    let mut corrupt = bytes.clone();
    corrupt[70_000] ^= 1;
    std::fs::write(&blob, &corrupt).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    handle.prewarm(source.clone(), &files).await.unwrap();
    assert_eq!(handle.totals().requests, 1, "downloaded again");
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    let pages = handle.shared.pages_read.load(Ordering::SeqCst);
    handle.prewarm(source, &files).await.unwrap();
    assert_eq!(handle.shared.pages_read.load(Ordering::SeqCst), pages);
    assert_eq!(handle.totals().requests, 1);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Pages that hold all of a file but fall short of its complete copy with
/// nodes are replaced by it in a mirror of exactly that budget: only the
/// difference is asked for while they still count.
#[tokio::test]
async fn pages_short_of_the_complete_file_by_its_nodes_are_replaced_at_an_exact_budget() {
    let size = 8_usize << 20;
    let directory = temporary_directory("pages-exact");
    let mirror = bound_mirror(&directory, kept(size as u64));
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes: Vec<u8> = (0..size).map(|i| u8::try_from(i % 251).unwrap()).collect();
    source.put(&path, bytes.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let blob = directory.join(handle.blob_name("s3$bucket", path.as_ref()).unwrap());
    let store = handle.wrap("s3$bucket", source.clone());
    store.get_range(&path, 0..100).await.unwrap();
    let len = |extension| {
        std::fs::metadata(blob.with_extension(extension))
            .unwrap()
            .len()
    };
    let paged = len("sparse") + len("map");
    assert!(paged < kept(size as u64), "{paged}");
    handle.prewarm(source, &files).await.unwrap();
    assert!(verified(&handle, &blob).await);
    assert!(!blob.with_extension("sparse").exists() && !blob.with_extension("map").exists());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A complete copy of another length than the reader's publication states
/// is stale: it is discarded, and a range of the file is read in pages, one
/// page, as main reads it.
#[tokio::test]
async fn a_range_of_a_file_whose_copy_is_stale_reads_one_page() {
    let budget = 16 << 20;
    let f = PagedFixture::at("stale-range", budget, "_indices/u/aux.idx").await;
    f.mirror.prewarm(f.source.clone(), &f.files).await.unwrap();
    assert!(f.exists("blob"));
    let later = vec![3_u8; 3 << 20];
    f.source.put(&f.path, later.clone().into()).await.unwrap();
    let files = vec![file_ref(&f.files[0].path, &later)];
    let reader = bound_mirror(&f.directory, budget).expecting(&files);
    let store = reader.wrap("s3$bucket", f.source.clone());
    assert_eq!(
        store.get_range(&f.path, 0..10).await.unwrap().as_ref(),
        &[3_u8; 10]
    );
    let totals = reader.totals();
    assert_eq!(totals.requests, 1);
    assert_eq!(totals.bytes, 4096, "one page, as main reads it");
    assert!(!f.exists("blob") && !f.exists("nodes"));
}

/// A read of the copy interrupted while its nodes are built is tried again
/// at the same offset: the build ends with valid nodes.
#[tokio::test]
async fn an_interrupted_read_does_not_stop_a_rebuild() {
    let (directory, mirror, blob, bytes) = verifiable("interrupted-build").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    handle
        .shared
        .interrupt_rebuild
        .store(true, Ordering::SeqCst);
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert!(!handle.shared.interrupt_rebuild.load(Ordering::SeqCst));
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    assert_eq!(handle.totals().requests, 0);
    assert!(verified(&handle, &blob).await);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A copy with two levels of nodes serves runs on both sides of the second
/// chunk of level 0, every chunk checked up to the digest. A damaged chunk
/// of level 1 ends the body and drops the nodes alone; the next read builds
/// them again.
#[tokio::test]
async fn a_copy_with_two_levels_of_nodes_checks_its_upper_level() {
    let size = 3_u64 << 20;
    assert_eq!(fyrr_core::pages::levels(size).len(), 2);
    let directory = temporary_directory("two-levels");
    let mirror = bound_mirror(&directory, 16 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes: Vec<u8> = (0..size)
        .map(|i| u8::try_from((i * 7 + i / 4096) % 251).unwrap())
        .collect();
    source.put(&path, bytes.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    handle.prewarm(source, &files).await.unwrap();
    let blob = directory.join(handle.blob_name("s3$bucket", path.as_ref()).unwrap());
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    // Page 256, at 1 MiB, starts the second chunk of level 0.
    for range in [1_040_000..1_120_000, 0..size] {
        let span = usize::try_from(range.start).unwrap()..usize::try_from(range.end).unwrap();
        assert_eq!(store.get_range(&path, range).await.unwrap(), bytes[span]);
    }
    let nodes = blob.with_extension("nodes");
    let mut damaged = std::fs::read(&nodes).unwrap();
    damaged[usize::try_from(fyrr_core::pages::level_offsets(size)[1]).unwrap()] ^= 1;
    std::fs::write(&nodes, &damaged).unwrap();
    assert!(store.get_range(&path, 0..100).await.is_err());
    assert!(blob.exists() && !nodes.exists(), "only the nodes go");
    assert_eq!(
        store.get_range(&path, 2_000_000..2_000_100).await.unwrap(),
        bytes[2_000_000..2_000_100]
    );
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    assert_eq!(handle.totals().requests, 1, "the prewarm's download");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A read of the copy that fails with an I/O error, not a mismatch, ends
/// the body and keeps the copy and its nodes: the next read serves them.
#[tokio::test]
async fn a_read_error_keeps_the_copy() {
    let (directory, mirror, blob, bytes) = verifiable("read-error").await;
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    let read = || async { store.get(&path).await?.bytes().await };
    handle
        .shared
        .fail_verified_read
        .store(true, Ordering::SeqCst);
    assert!(read().await.is_err());
    assert!(blob.exists() && blob.with_extension("nodes").exists());
    assert_eq!(read().await.unwrap(), bytes);
    assert_eq!(handle.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A build of nodes started by a fill that may not evict, joined by a read
/// that may, evicts for both: the copy is kept and served, not discarded and
/// downloaded again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_joined_by_an_evicting_read_makes_room_by_eviction() {
    let (directory, _, blob, bytes) = verifiable("joined-evict").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let size = bytes.len() as u64;
    let other = vec![9_u8; 100_000];
    // Room for the copy and an unpinned file, not for the copy's nodes too.
    let mirror = bound_mirror(
        &directory,
        size + kept(other.len() as u64) + nodes::nodes_len(size) - 1,
    );
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let other_path = Path::from("dataset.lance/data/g.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    source.put(&other_path, other.clone().into()).await.unwrap();
    mirror
        .prewarm(source.clone(), &[file_ref("data/g.lance", &other)])
        .await
        .unwrap();
    let unpinned = directory.join(mirror.blob_name("s3$bucket", other_path.as_ref()).unwrap());
    assert!(unpinned.exists());
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let requests = handle.totals().requests;
    // The build waits for the stem's download lock, held here, until the
    // read has joined it.
    let stem = handle.download_lock(&blob).await.unwrap();
    let warming = tokio::spawn({
        let (handle, source, files) = (handle.clone(), source.clone(), files.clone());
        async move { handle.prewarm_if_room(source, &files).await }
    });
    within(async {
        while handle.shared.builds.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    let reading = tokio::spawn({
        let store = handle.wrap("s3$bucket", source.clone());
        async move { store.get(&path).await?.bytes().await }
    });
    joined(&handle).await;
    stem.finish().await.unwrap();
    assert_eq!(within(reading).await.unwrap().unwrap(), bytes);
    within(warming).await.unwrap().unwrap();
    assert_eq!(handle.totals().requests, requests, "served from the copy");
    assert_eq!(handle.shared.builds.load(Ordering::SeqCst), 1);
    assert!(!unpinned.exists(), "evicted");
    assert!(verified(&handle, &blob).await);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Waits until a caller has joined the build of nodes running on `mirror`.
async fn joined(mirror: &MirrorStore) {
    within(async {
        while mirror.shared.joins.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// A build of nodes that found no room even after its last check for a
/// caller that may evict, joined by a read only then, keeps the copy: both
/// are served from it, nothing is downloaded again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_build_joined_after_its_last_room_check_keeps_the_copy() {
    let (directory, _, blob, bytes) = verifiable("joined-late").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let size = bytes.len() as u64;
    let other = vec![9_u8; 100_000];
    // Room for the copy and an unpinned file, not for the copy's nodes too.
    let mirror = bound_mirror(
        &directory,
        size + kept(other.len() as u64) + nodes::nodes_len(size) - 1,
    );
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let other_path = Path::from("dataset.lance/data/g.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    source.put(&other_path, other.clone().into()).await.unwrap();
    mirror
        .prewarm(source.clone(), &[file_ref("data/g.lance", &other)])
        .await
        .unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let requests = handle.totals().requests;
    handle
        .shared
        .rebuild_room
        .enabled
        .store(true, Ordering::SeqCst);
    let warming = tokio::spawn({
        let (handle, source, files) = (handle.clone(), source.clone(), files.clone());
        async move { handle.prewarm_if_room(source, &files).await }
    });
    within(handle.shared.rebuild_room.entered.notified()).await;
    let reading = tokio::spawn({
        let store = handle.wrap("s3$bucket", source.clone());
        async move { store.get(&path).await?.bytes().await }
    });
    joined(&handle).await;
    handle.shared.rebuild_room.release.add_permits(1);
    assert_eq!(within(reading).await.unwrap().unwrap(), bytes);
    within(warming).await.unwrap().unwrap();
    assert_eq!(handle.totals().requests, requests, "served from the copy");
    assert_eq!(handle.shared.builds.load(Ordering::SeqCst), 1);
    assert!(blob.exists());
    std::fs::remove_dir_all(directory).unwrap();
}

/// A range read whose build of nodes finds the copy changed reads the file
/// again whole and verified in that same request: no page of a changed
/// object is read from storage and served.
#[tokio::test]
async fn a_range_whose_rebuild_finds_a_changed_copy_is_read_again_whole() {
    let (directory, mirror, blob, bytes) = verifiable("rebuild-changed").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let mut changed = bytes.clone();
    changed[70_000] ^= 1;
    std::fs::write(&blob, &changed).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, changed.into()).await.unwrap();
    let store = handle.wrap("s3$bucket", source);
    assert!(
        within(store.get_range(&path, 70_000..70_100))
            .await
            .is_err(),
        "no page of a changed object is served"
    );
    assert_eq!(handle.shared.rebuilds.load(Ordering::SeqCst), 1);
    for extension in ["blob", "nodes", "sparse", "map", "partial", "npartial"] {
        assert!(!blob.with_extension(extension).exists(), "{extension}");
    }
    std::fs::remove_dir_all(directory).unwrap();
}

/// A prewarm hit counts as warm without a check only while both the copy
/// and its nodes are the ones checked: nodes changed since are checked
/// again, dropped and built again.
#[tokio::test]
async fn a_prewarm_hit_checks_the_copy_again_once_its_nodes_change() {
    let (directory, mirror, blob, bytes) = verifiable("prewarm-nodes").await;
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    handle.prewarm(source.clone(), &files).await.unwrap();
    let nodes = blob.with_extension("nodes");
    let mut damaged = std::fs::read(&nodes).unwrap();
    damaged[0] ^= 1;
    std::fs::write(&nodes, &damaged).unwrap();
    handle.prewarm(source, &files).await.unwrap();
    assert_eq!(
        handle.shared.rebuilds.load(Ordering::SeqCst),
        1,
        "the damaged nodes are found and built again"
    );
    assert_eq!(handle.totals().requests, 0);
    assert!(verified(&handle, &blob).await);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Pages of a file whose complete copy finds no room once downloaded stay:
/// the read goes past the mirror, and a later range of a page they hold
/// makes no request.
#[tokio::test]
async fn pages_a_complete_copy_finds_no_room_for_are_kept() {
    let size = 8_usize << 20;
    let directory = temporary_directory("pages-kept");
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes: Vec<u8> = (0..size).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let other = vec![5_u8; 4096];
    source.put(&path, bytes.clone().into()).await.unwrap();
    source
        .put(
            &Path::from("dataset.lance/data/g.lance"),
            other.clone().into(),
        )
        .await
        .unwrap();
    let files = vec![
        file_ref("data/f.lance", &bytes),
        file_ref("data/g.lance", &other),
    ];
    let roomy = bound_mirror(&directory, 64 << 20);
    let (handle, lease) = pinned(&roomy, &files).await;
    handle.prewarm(source.clone(), &files[1..]).await.unwrap();
    let store = handle.wrap("s3$bucket", source.clone());
    store.get_range(&path, 0..100).await.unwrap();
    let blob = directory.join(handle.blob_name("s3$bucket", path.as_ref()).unwrap());
    let len = |extension| {
        std::fs::metadata(blob.with_extension(extension))
            .unwrap()
            .len()
    };
    let paged = len("sparse") + len("map");
    assert!(paged < kept(size as u64), "{paged}");
    // The pages and the other pinned file fill the budget; the complete
    // copy with its nodes holds more than the pages.
    let tight = bound_mirror(&directory, paged + kept(other.len() as u64));
    let (handle, _tight_lease) = pinned(&tight, &files).await;
    drop((store, lease));
    let store = handle.wrap("s3$bucket", source);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert!(
        blob.with_extension("sparse").exists() && blob.with_extension("map").exists(),
        "the pages stay"
    );
    let requests = handle.totals().requests;
    assert_eq!(store.get_range(&path, 0..100).await.unwrap(), bytes[..100]);
    assert_eq!(handle.totals().requests, requests, "a page they hold");
    std::fs::remove_dir_all(directory).unwrap();
}

/// Child of [`a_paused_stream_holds_no_pool_bytes`]: one stream pauses after
/// its first run, and another reads on a pool of one run's need.
#[tokio::test]
#[ignore = "child of the paused stream test"]
async fn paused_stream_child_process() {
    let (directory, mirror, _, bytes) = verifiable("paused-child").await;
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    let mut paused = store.get(&path).await.unwrap().into_stream();
    paused.next().await.unwrap().unwrap();
    let mut reading = store.get(&path).await.unwrap().into_stream();
    let run = tokio::time::timeout(std::time::Duration::from_secs(5), reading.next())
        .await
        .expect("a paused stream holds no pool bytes");
    assert_eq!(run.unwrap().unwrap(), bytes[..64 * 1024]);
    drop((paused, reading));
    std::fs::remove_dir_all(directory).unwrap();
}

/// A stream paused between its runs holds no bytes of the pool: another
/// stream reads on a pool of one run's need, in a process of its own.
#[tokio::test]
async fn a_paused_stream_holds_no_pool_bytes() {
    let need = reserve::run_need(verifiable_bytes().len() as u64);
    let output = tokio::task::spawn_blocking(move || {
        std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "--ignored",
                "mirror::tests::paused_stream_child_process",
            ])
            .env("FYRR_TEST_SMALL_POOL_UNITS", need.to_string())
            .output()
            .unwrap()
    })
    .await
    .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

/// A range read that starts while a copy with a corrupt page is dropped
/// reads the file again whole and verified: no page of a changed object
/// is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_range_read_while_a_corrupt_copy_is_dropped_is_read_again_whole() {
    let (directory, mirror, blob, bytes) = verifiable("drop-race").await;
    let mut corrupt = bytes.clone();
    corrupt[70_000] ^= 1;
    std::fs::write(&blob, &corrupt).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let mut tampered = bytes.clone();
    tampered[100_000] ^= 1;
    source.put(&path, tampered.into()).await.unwrap();
    let store = handle.wrap("s3$bucket", source);
    handle
        .shared
        .drop_hold
        .enabled
        .store(true, Ordering::SeqCst);
    let first = tokio::spawn({
        let (store, path) = (store.clone(), path.clone());
        async move { store.get_range(&path, 60_000..80_000).await }
    });
    within(handle.shared.drop_hold.entered.notified()).await;
    let decided = handle.shared.range_decisions.load(Ordering::SeqCst);
    let second = tokio::spawn({
        let (store, path) = (store.clone(), path.clone());
        async move { store.get_range(&path, 100_000..100_100).await }
    });
    within(async {
        while handle.shared.range_decisions.load(Ordering::SeqCst) == decided {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    handle.shared.drop_hold.release.add_permits(1);
    assert!(within(first).await.unwrap().is_err());
    assert!(
        within(second).await.unwrap().is_err(),
        "no page of a changed object is served"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A healthy pinned copy without room for its nodes is kept, checked whole
/// and served, as main serves it, also once its object is deleted.
#[tokio::test]
async fn a_pinned_copy_without_room_for_its_nodes_is_served_after_its_object_is_deleted() {
    let (directory, _, blob, bytes) = verifiable("no-room-kept").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let size = bytes.len() as u64;
    let mirror = bound_mirror(&directory, size + nodes::nodes_len(size) - 1);
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    assert_eq!(
        within(store.get_range(&path, 70_000..70_100))
            .await
            .unwrap(),
        bytes[70_000..70_100]
    );
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert!(blob.exists() && !blob.with_extension("nodes").exists());
    assert_eq!(handle.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A complete copy takes the room its pages free and the room of an
/// evicted file: the pages count once.
#[tokio::test]
async fn a_complete_copy_takes_the_room_of_its_pages_and_of_an_evicted_file() {
    let size = 8_usize << 20;
    let directory = temporary_directory("pages-and-evicted");
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes: Vec<u8> = (0..size).map(|i| u8::try_from(i % 251).unwrap()).collect();
    let other = vec![5_u8; 4096];
    let other_path = Path::from("dataset.lance/data/g.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    source.put(&other_path, other.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let roomy = bound_mirror(&directory, 64 << 20);
    roomy
        .prewarm(source.clone(), &[file_ref("data/g.lance", &other)])
        .await
        .unwrap();
    let unpinned = directory.join(roomy.blob_name("s3$bucket", other_path.as_ref()).unwrap());
    let (handle, lease) = pinned(&roomy, &files).await;
    let store = handle.wrap("s3$bucket", source.clone());
    store.get_range(&path, 0..100).await.unwrap();
    let blob = directory.join(handle.blob_name("s3$bucket", path.as_ref()).unwrap());
    let len = |extension| {
        std::fs::metadata(blob.with_extension(extension))
            .unwrap()
            .len()
    };
    let paged = len("sparse") + len("map");
    let budget = paged + kept(other.len() as u64);
    assert!(kept(size as u64) <= budget && paged + kept(size as u64) > budget);
    let tight = bound_mirror(&directory, budget);
    let (handle, _tight_lease) = pinned(&tight, &files).await;
    drop((store, lease));
    let store = handle.wrap("s3$bucket", source);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert!(verified(&handle, &blob).await, "the complete copy is kept");
    assert!(!blob.with_extension("sparse").exists());
    assert!(!unpinned.exists(), "evicted");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A copy put in place of a stale one while a reader waits to discard it,
/// and stale for that reader too, is discarded as the first: a range is
/// then read in pages, as main reads it, not by downloading the whole
/// object.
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
    // A reader of that publication, unpinned, as another process reads.
    let older = bound_mirror(&f.directory, budget).expecting(&files);
    // One reader opens the stale copy and waits before it takes the locks.
    let gate = older.shared.verified_read.clone();
    gate.enabled.store(true, Ordering::SeqCst);
    let reading = tokio::spawn({
        let store = older.wrap("s3$bucket", f.source.clone());
        let path = f.path.clone();
        async move { store.get_range(&path, 0..10).await }
    });
    within(gate.entered.notified()).await;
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

/// Nodes changed after their download is published, before the copy is
/// taken as checked, are checked again: the prewarm finds them damaged and
/// builds them again.
#[tokio::test]
async fn nodes_changed_once_published_are_checked_again() {
    let directory = temporary_directory("published-change");
    let mirror = bound_mirror(&directory, 1 << 20);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let bytes = verifiable_bytes();
    source.put(&path, bytes.clone().into()).await.unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let blob = directory.join(handle.blob_name("s3$bucket", path.as_ref()).unwrap());
    handle
        .shared
        .alter_published_nodes
        .store(true, Ordering::SeqCst);
    handle.prewarm(source, &files).await.unwrap();
    assert_eq!(
        handle.shared.rebuilds.load(Ordering::SeqCst),
        1,
        "the changed nodes are found and built again"
    );
    assert!(verified(&handle, &blob).await);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A healthy pinned copy whose nodes have a damaged trailer, without room
/// for new ones, has no nodes: it is checked whole and served, as main
/// serves it, also once its object is deleted.
#[tokio::test]
async fn a_pinned_copy_with_damaged_nodes_and_no_room_is_served_after_its_object_is_deleted() {
    let (directory, _, blob, bytes) = verifiable("damaged-trailer").await;
    let nodes = blob.with_extension("nodes");
    let mut damaged = std::fs::read(&nodes).unwrap();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    std::fs::write(&nodes, &damaged).unwrap();
    let size = bytes.len() as u64;
    let mirror = bound_mirror(&directory, size + nodes::nodes_len(size) - 1);
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    assert_eq!(
        within(store.get_range(&path, 70_000..70_100))
            .await
            .unwrap(),
        bytes[70_000..70_100]
    );
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        bytes
    );
    assert!(blob.exists());
    assert_eq!(handle.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Two mirrors of one directory that read a pinned copy without room for
/// its nodes at once share its check: both serve it, also once its object
/// is deleted, and neither removes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_mirrors_share_the_check_of_a_copy_without_nodes() {
    let (directory, _, blob, bytes) = verifiable("two-mirrors").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let size = bytes.len() as u64;
    let budget = size + nodes::nodes_len(size) - 1;
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (first, _first_lease) = pinned(&bound_mirror(&directory, budget), &files).await;
    let (second, _second_lease) = pinned(&bound_mirror(&directory, budget), &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let read = |mirror: &Arc<MirrorStore>| {
        let store = mirror.wrap("s3$bucket", source.clone());
        let path = path.clone();
        tokio::spawn(async move { store.get(&path).await?.bytes().await })
    };
    // The build waits for the stem's download lock, held here, until the
    // second mirror has joined it.
    let stem = first.download_lock(&blob).await.unwrap();
    let reading = read(&first);
    within(async {
        while first.shared.builds.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await;
    let joining = read(&second);
    joined(&second).await;
    stem.finish().await.unwrap();
    assert_eq!(within(reading).await.unwrap().unwrap(), bytes);
    assert_eq!(within(joining).await.unwrap().unwrap(), bytes);
    assert!(blob.exists());
    assert_eq!(first.totals().requests + second.totals().requests, 0);
    std::fs::remove_dir_all(directory).unwrap();
}

/// Nodes with a damaged trailer are no nodes: their room goes to new ones,
/// so a mirror with room for the copy and one nodes file builds them and
/// serves the copy without a request.
#[tokio::test]
async fn damaged_nodes_give_their_room_to_new_ones() {
    let (directory, _, blob, bytes) = verifiable("damaged-room").await;
    let nodes = blob.with_extension("nodes");
    let mut damaged = std::fs::read(&nodes).unwrap();
    let last = damaged.len() - 1;
    damaged[last] ^= 1;
    std::fs::write(&nodes, &damaged).unwrap();
    let mirror = bound_mirror(&directory, kept(bytes.len() as u64));
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
    let path = Path::from("dataset.lance/data/f.lance");
    assert_eq!(
        within(store.get(&path))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap(),
        bytes
    );
    assert_eq!(
        handle.shared.rebuilds.load(Ordering::SeqCst),
        1,
        "new nodes"
    );
    assert_ne!(std::fs::read(&nodes).unwrap(), damaged);
    std::fs::remove_dir_all(directory).unwrap();
}

/// A build of nodes dropped with its runtime before it ends leaves no
/// entry behind in the builds of the process.
#[test]
fn a_build_dropped_with_its_runtime_leaves_no_entry() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (directory, key) = runtime.block_on(async {
        let (directory, mirror, blob, bytes) = verifiable("build-dropped").await;
        std::fs::remove_file(blob.with_extension("nodes")).unwrap();
        let files = vec![file_ref("data/f.lance", &bytes)];
        let (handle, lease) = pinned(&mirror, &files).await;
        let digest = handle.expected_digest(&blob).unwrap();
        hold_rebuild(&handle);
        let store = handle.wrap("s3$bucket", Arc::new(object_store::memory::InMemory::new()));
        tokio::spawn(async move {
            let _lease = lease;
            store.get(&Path::from("dataset.lance/data/f.lance")).await
        });
        within(handle.shared.rebuild_hold.entered.notified()).await;
        (directory, (std::path::absolute(&blob).unwrap(), digest))
    });
    drop(runtime);
    assert!(
        !crate::sync::lock(&Rebuilds::shared().running).contains_key(&key),
        "no entry is left"
    );
    std::fs::remove_dir_all(directory).unwrap();
}

/// A copy dropped for a corrupt page leaves its path as main leaves one
/// without a copy: a later range of it is read in pages, not whole.
#[tokio::test]
async fn a_range_after_a_dropped_copy_is_read_in_pages() {
    let (directory, mirror, blob, bytes) = verifiable("dropped-pages").await;
    let mut corrupt = bytes.clone();
    corrupt[70_000] ^= 1;
    std::fs::write(&blob, &corrupt).unwrap();
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    source.put(&path, bytes.clone().into()).await.unwrap();
    let store = handle.wrap("s3$bucket", source);
    assert!(
        within(store.get_range(&path, 60_000..80_000))
            .await
            .is_err()
    );
    assert!(!blob.exists());
    assert_eq!(
        within(store.get_range(&path, 100_000..100_100))
            .await
            .unwrap(),
        bytes[100_000..100_100]
    );
    assert!(!blob.exists(), "not read whole");
    assert!(blob.with_extension("sparse").exists(), "read in pages");
    std::fs::remove_dir_all(directory).unwrap();
}

/// A copy without nodes checked whole in this process, of another length
/// than a later publication states, is stale: it goes, and a range is read
/// in one page, as main reads a stale copy it checked.
#[tokio::test]
async fn a_checked_copy_without_nodes_stale_for_a_later_publication_reads_one_page() {
    let (directory, _, blob, bytes) = verifiable("stale-without-nodes").await;
    std::fs::remove_file(blob.with_extension("nodes")).unwrap();
    let size = bytes.len() as u64;
    let mirror = bound_mirror(&directory, size + nodes::nodes_len(size) - 1);
    let source = Arc::new(object_store::memory::InMemory::new());
    let path = Path::from("dataset.lance/data/f.lance");
    let files = vec![file_ref("data/f.lance", &bytes)];
    let (handle, _lease) = pinned(&mirror, &files).await;
    let store = handle.wrap("s3$bucket", source.clone());
    assert_eq!(
        within(store.get_range(&path, 0..10)).await.unwrap(),
        bytes[0..10]
    );
    // The object is created again, shorter.
    let shorter = bytes[..100_000].to_vec();
    source.put(&path, shorter.clone().into()).await.unwrap();
    let later = Arc::new(mirror.expecting(&[file_ref("data/f.lance", &shorter)]));
    let before = later.totals();
    assert_eq!(
        within(later.wrap("s3$bucket", source).get_range(&path, 0..10))
            .await
            .unwrap(),
        shorter[0..10]
    );
    let after = later.totals();
    assert_eq!(
        (after.requests - before.requests, after.bytes - before.bytes),
        (1, 4096),
        "one page, as main reads it"
    );
    assert!(!blob.exists());
    std::fs::remove_dir_all(directory).unwrap();
}
