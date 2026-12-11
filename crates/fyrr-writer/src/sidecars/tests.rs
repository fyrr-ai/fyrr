use super::*;

/// Where a test holds the job of a file: before its namespace check, or
/// between that check and its PUT.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Stage {
    Check,
    Put,
    /// A scan of the namespace whose space is the path, before it lists.
    List,
}

/// `SIDECAR_RETRY` while a test sets it.
pub(crate) static RETRY: Mutex<Option<Duration>> = Mutex::new(None);
/// `PART_BYTES` while a test sets it.
pub(crate) static PART: Mutex<Option<usize>> = Mutex::new(None);
/// `KEPT_FOR` and how often a waiting job gives its room back, while a test
/// sets them.
pub(crate) static KEPT: Mutex<Option<(Duration, Duration)>> = Mutex::new(None);
/// `STATE_MAP_MAX` while a test sets it.
pub(crate) static STATE_MAX: Mutex<Option<usize>> = Mutex::new(None);

struct Gate {
    path: String,
    stage: Stage,
    reached: Arc<Notify>,
    open: Arc<Semaphore>,
}

static GATES: Mutex<Vec<Gate>> = Mutex::new(Vec::new());

/// A job of `path` held at `stage` until [`Hold::open`].
pub(crate) struct Hold {
    reached: Arc<Notify>,
    open: Arc<Semaphore>,
}

impl Hold {
    pub(crate) fn at(path: &str, stage: Stage) -> Self {
        let (reached, open) = (Arc::new(Notify::new()), Arc::new(Semaphore::new(0)));
        GATES.lock().unwrap().push(Gate {
            path: path.to_owned(),
            stage,
            reached: reached.clone(),
            open: open.clone(),
        });
        Self { reached, open }
    }
    pub(crate) async fn reached(&self) {
        self.reached.notified().await;
    }
    pub(crate) fn open(&self) {
        self.open.add_permits(1 << 20);
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        self.open();
        let mut gates = GATES.lock().unwrap();
        gates.retain(|gate| !Arc::ptr_eq(&gate.open, &self.open));
    }
}

async fn gate(path: &str, stage: Stage) {
    let found = GATES
        .lock()
        .unwrap()
        .iter()
        .find(|gate| gate.path == path && gate.stage == stage)
        .map(|gate| (gate.reached.clone(), gate.open.clone()));
    if let Some((reached, open)) = found {
        reached.notify_one();
        if let Ok(permit) = open.acquire().await {
            permit.forget();
        }
    }
}

pub(crate) async fn before_put(path: &str) {
    gate(path, Stage::Check).await;
}

pub(crate) async fn after_check(path: &str) {
    gate(path, Stage::Put).await;
}

pub(crate) async fn before_list(space: &str) {
    gate(space, Stage::List).await;
}

use fyrr_core::envelope::FileRef;
use fyrr_core::publication::{ContentPointer, Lease};
use fyrr_reader::storage::namespace_store;

/// Tests that write sidecars run one at a time: they share the queues, W
/// and the gates of this process.
pub(crate) static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Above the threshold by a partial page.
const BIG: usize = (2 << 20) + 5;

fn bytes(seed: u8, len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8 ^ seed).collect()
}

/// `files` of `config`'s namespace, without sidecars, and a served
/// publication that lists them with the digests of `recorded` (of their bytes
/// when `None`), as a commit leaves them.
/// A file to store: its path, its bytes, and the bytes a publication records.
type Stored<'a> = (&'a str, Vec<u8>, Option<&'a [u8]>);

async fn served(config: &Config, files: &[Stored<'_>]) -> ContentManifest {
    served_as(config, "pub-000042", files).await
}

/// [`served`], as the publication `id`.
async fn served_as(config: &Config, id: &str, files: &[Stored<'_>]) -> ContentManifest {
    let (store, root) = namespace_store(config).unwrap();
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.publication_id = id.to_owned();
    manifest.files.clear();
    for (path, stored, recorded) in files {
        let location = Path::from(format!("{root}/dataset.lance/{path}"));
        store.put(&location, stored.clone().into()).await.unwrap();
        let recorded = recorded.unwrap_or(stored);
        manifest.files.push(FileRef {
            path: (*path).to_owned(),
            size_bytes: recorded.len() as u64,
            digest: fyrr_core::pages::digest(recorded),
        });
    }
    let path = format!("publications/{}.json", manifest.publication_id);
    let location = Path::from(format!("{root}/{path}"));
    let bytes = fyrr_core::write_contract(&manifest);
    store.put(&location, bytes.into()).await.unwrap();
    let mut head = fyrr_reader::storage::head_in(store.as_ref(), &root)
        .await
        .unwrap()
        .unwrap();
    head.content = Some(ContentPointer {
        publication_id: manifest.publication_id.clone(),
        sequence: manifest.sequence,
        lance_version: manifest.lance_version,
        manifest: path,
        committed_at: manifest.committed_at,
    });
    put_head(config, &head).await;
    manifest
}

async fn put_head(config: &Config, head: &ServingHead) {
    let (store, root) = namespace_store(config).unwrap();
    let bytes = fyrr_core::write_contract(head);
    store
        .put(&root.clone().join("head.json"), bytes.into())
        .await
        .unwrap();
}

async fn head(config: &Config) -> ServingHead {
    fyrr_reader::storage::optional_head(config)
        .await
        .unwrap()
        .unwrap()
}

async fn target(config: &Config) -> Target {
    Target::of(config, &head(config).await.incarnation).unwrap()
}

/// The sidecar of `file` in storage, if any.
async fn stored(config: &Config, file: &FileRef) -> Option<Vec<u8>> {
    let (store, root) = namespace_store(config).unwrap();
    let key = sidecar_key(&file.path, &file.digest).unwrap();
    match store.get(&Path::from(format!("{root}/{key}"))).await {
        Ok(object) => Some(object.bytes().await.unwrap().to_vec()),
        Err(object_store::Error::NotFound { .. }) => None,
        Err(error) => panic!("{error}"),
    }
}

async fn holds(config: &Config, file: &FileRef) -> bool {
    stored(config, file).await.is_some_and(|sidecar| {
        fyrr_core::pages::sidecar_holds(&sidecar, file.size_bytes, &file.digest)
    })
}

/// Every key under the namespace's prefix, relative to it.
async fn keys(config: &Config) -> Vec<String> {
    let (store, root) = namespace_store(config).unwrap();
    let mut keys: Vec<_> = store
        .list(Some(&root))
        .map_ok(|object| fyrr_reader::storage::relative_path(&object.location, &root))
        .try_collect()
        .await
        .unwrap();
    keys.sort();
    keys
}

/// Puts a deletion fence of `holder` and `epoch` on `config`'s namespace.
async fn fence(config: &Config, holder: &str, epoch: u64) {
    let (store, root) = namespace_store(config).unwrap();
    let fence = serde_json::json!({
        "version": 1,
        "namespace": config.namespace.name,
        "incarnation": head(config).await.incarnation,
        "holder": holder,
        "epoch": epoch,
    });
    store
        .put(
            &root.clone().join(".namespace-delete.json"),
            fence.to_string().into(),
        )
        .await
        .unwrap();
}

fn holder(seed: u8) -> String {
    format!("holder-{}", hex::encode([seed; 16]))
}

/// A file above the threshold gets a sidecar that holds: read from the file,
/// or as the recorder kept it, without reading the file. One at most the
/// threshold gets none, and a scan of a publication whose sidecars are all
/// there queues nothing and writes nothing.
#[tokio::test]
async fn a_file_above_the_threshold_gets_a_sidecar_that_holds() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-written").await;
    let kept = bytes(3, BIG + 4096);
    let manifest = served(
        &config,
        &[
            ("data/read.lance", bytes(1, BIG), None),
            ("data/small.lance", bytes(2, 1 << 20), None),
            ("data/kept.lance", kept.clone(), None),
        ],
    )
    .await;
    let target = target(&config).await;
    let [read, small, recorded] = &manifest.files[..] else {
        unreachable!()
    };
    for file in [read, small] {
        enqueue(
            &target,
            &file.path,
            file.size_bytes,
            &file.digest,
            How::Fresh,
        );
    }
    let mut table = Table::keeping();
    table.update(&kept);
    let parts = table.finish_sidecar().1.unwrap();
    let budget = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
    // The file is gone: a kept sidecar does not read it.
    let (store, ns) = namespace_store(&config).unwrap();
    store
        .delete(&Path::from(format!("{ns}/dataset.lance/{}", recorded.path)))
        .await
        .unwrap();
    let how = How::Kept(Sidecar { parts, budget });
    enqueue(
        &target,
        &recorded.path,
        recorded.size_bytes,
        &recorded.digest,
        how,
    );
    let tally = finished(&target).await;
    assert_eq!(tally.written, 2, "{tally:?}");
    assert!(holds(&config, read).await);
    assert!(holds(&config, recorded).await);
    assert_eq!(stored(&config, small).await, None);
    // Every sidecar there: nothing queued, nothing written.
    assert_eq!(scan_of(&target, &manifest).await.unwrap(), 0);
    assert_eq!(finished(&target).await, Tally::default());
    std::fs::remove_dir_all(root).unwrap();
}

/// A file whose bytes are not what the publication records writes no
/// sidecar, and nor does one whose sidecar needs more than W.
#[tokio::test]
async fn a_file_of_other_bytes_or_too_large_for_w_writes_no_sidecar() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-refused").await;
    let other = bytes(5, BIG);
    let manifest = served(&config, &[("data/a.lance", bytes(4, BIG), Some(&other))]).await;
    let target = target(&config).await;
    let file = &manifest.files[0];
    enqueue(
        &target,
        &file.path,
        file.size_bytes,
        &file.digest,
        How::Repair,
    );
    // 4 TiB: even streamed, its levels above 0 need more than W.
    let huge = 4 << 40;
    assert!(need(huge, false) > written::budget_bytes() as u64);
    enqueue(&target, "data/huge.lance", huge, &file.digest, How::Fresh);
    let tally = finished(&target).await;
    assert_eq!(
        (tally.mismatched, tally.too_large, tally.written),
        (1, 1, 0)
    );
    // `writer repair-sidecars` fails on them: no retry gives them a sidecar.
    assert_eq!(tally.failure(), Some(WriterError::FileDigestMismatch));
    let too_large = Tally {
        too_large: 1,
        ..tally
    };
    let too_large = Tally {
        mismatched: 0,
        ..too_large
    };
    assert_eq!(too_large.failure(), Some(WriterError::SidecarTooLarge));
    assert!(
        !keys(&config)
            .await
            .iter()
            .any(|key| key.starts_with("pages/"))
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A job drops only when the head is gone, is another incarnation, or a
/// deletion's fence matches the lease the head carries (`sources_allowed`'s
/// predicate); a fence a failed deletion left, under another lease, does not
/// stop it.
#[tokio::test]
async fn a_job_drops_only_when_its_namespace_is_gone_or_a_delete_holds_its_lease() {
    let (config, root) = crate::lease::tests::created("sidecar-gone").await;
    let target = target(&config).await;
    assert!(!gone(&target).await.unwrap());
    let other = Target::of(&config, &"0".repeat(32)).unwrap();
    assert!(gone(&other).await.unwrap());
    let mut head = head(&config).await;
    head.lease = Some(Lease {
        holder: holder(1),
        epoch: 7,
        expires_at: chrono::DateTime::UNIX_EPOCH,
    });
    put_head(&config, &head).await;
    fence(&config, &holder(2), 7).await;
    assert!(!gone(&target).await.unwrap(), "a fence of another lease");
    fence(&config, &holder(1), 6).await;
    assert!(!gone(&target).await.unwrap(), "a fence of an older epoch");
    fence(&config, &holder(1), 7).await;
    assert!(gone(&target).await.unwrap(), "the deleter's lease");
    let (store, ns) = namespace_store(&config).unwrap();
    store.delete(&ns.clone().join("head.json")).await.unwrap();
    assert!(gone(&target).await.unwrap(), "no head");
    std::fs::remove_dir_all(root).unwrap();
}

/// A deletion that fails leaves its fence, which drops the jobs queued
/// meanwhile, until the next lease is taken. Then `repair-sidecars` writes
/// them; and in the same process, a lease that scans nothing writes none, and
/// the next scanning one writes them: a dropped job is not left queued.
#[tokio::test]
async fn a_failed_delete_does_not_stop_sidecars() {
    let _serial = SERIAL.lock().await;
    let export = std::env::temp_dir().join(format!("fyrr-no-export-{}", std::process::id()));
    std::fs::create_dir_all(&export).unwrap();
    for name in ["sidecar-failed-a", "sidecar-failed-b"] {
        let (config, root) = crate::lease::tests::created(name).await;
        let manifest = served(&config, &[("data/a.lance", bytes(6, BIG), None)]).await;
        let file = &manifest.files[0];
        let refused = crate::commit::delete(&config, Some(&export), None).await;
        assert_eq!(refused, Err(WriterError::ExportInvalid));
        assert!(
            keys(&config)
                .await
                .contains(&".namespace-delete.json".to_owned())
        );
        let target = target(&config).await;
        enqueue(
            &target,
            &file.path,
            file.size_bytes,
            &file.digest,
            How::Fresh,
        );
        assert_eq!(finished(&target).await.dropped, 1);
        assert!(!holds(&config, file).await);
        if name.ends_with('a') {
            let repaired = repair(&config).await.unwrap();
            assert_eq!(repaired["written"], 1);
        } else {
            crate::commit::set_read_only(&config, true).await.unwrap();
            assert_eq!(finished(&target).await, Tally::default());
            let held = crate::lease::Held::acquire(&config).await.unwrap();
            held.release().await.unwrap();
            assert_eq!(finished(&target).await.written, 1);
        }
        assert!(holds(&config, file).await);
        std::fs::remove_dir_all(root).unwrap();
    }
    std::fs::remove_dir(export).unwrap();
}

/// `repair-sidecars` writes every missing sidecar, and one of the right length
/// that does not hold, and answers once a scan finds none missing; a file of
/// other bytes than its publication records fails it with
/// `file_digest_mismatch`.
#[tokio::test]
async fn repair_sidecars_writes_every_missing_sidecar() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-repair").await;
    let files: Vec<_> = (0..3)
        .map(|i| (format!("data/{i}.lance"), bytes(i, BIG)))
        .collect();
    let listed: Vec<_> = files
        .iter()
        .map(|(path, bytes)| (path.as_str(), bytes.clone(), None))
        .collect();
    let manifest = served(&config, &listed).await;
    assert_eq!(repair(&config).await.unwrap()["written"], 3);
    for file in &manifest.files {
        assert!(holds(&config, file).await, "{}", file.path);
    }
    assert_eq!(repair(&config).await.unwrap()["written"], 0);
    // One of the right length that does not hold is written again.
    let file = &manifest.files[1];
    let mut corrupt = stored(&config, file).await.unwrap();
    corrupt[7] ^= 1;
    let (store, ns) = namespace_store(&config).unwrap();
    let key = sidecar_key(&file.path, &file.digest).unwrap();
    store
        .put(&Path::from(format!("{ns}/{key}")), corrupt.into())
        .await
        .unwrap();
    assert!(!holds(&config, file).await);
    assert_eq!(repair(&config).await.unwrap()["written"], 1);
    assert!(holds(&config, file).await);
    let other = bytes(9, BIG);
    served(&config, &[("data/3.lance", bytes(8, BIG), Some(&other))]).await;
    assert_eq!(repair(&config).await, Err(WriterError::FileDigestMismatch));
    std::fs::remove_dir_all(root).unwrap();
}

/// `repair-sidecars` reads whole every sidecar of a publication made while it
/// waited: one of the right length that does not hold, of a file the first
/// publication did not list, is written again.
#[tokio::test]
async fn repair_sidecars_reads_whole_the_sidecars_of_a_publication_made_meanwhile() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-repair-meanwhile").await;
    let a: Stored = ("data/a.lance", bytes(11, BIG), None);
    let manifest = served(&config, std::slice::from_ref(&a)).await;
    let hold = Hold::at(&manifest.files[0].path, Stage::Check);
    let repairing = tokio::spawn({
        let config = config.clone();
        async move { repair(&config).await }
    });
    hold.reached().await;
    let b: Stored = ("data/b.lance", bytes(12, BIG), None);
    let later = served_as(&config, "pub-000043", &[a, b]).await;
    let file = &later.files[1];
    let mut table = Table::keeping();
    table.update(&bytes(12, BIG));
    let mut corrupt = table.finish_sidecar().1.unwrap().concat();
    corrupt[7] ^= 1;
    let (store, ns) = namespace_store(&config).unwrap();
    let key = sidecar_key(&file.path, &file.digest).unwrap();
    store
        .put(&Path::from(format!("{ns}/{key}")), corrupt.into())
        .await
        .unwrap();
    hold.open();
    assert_eq!(repairing.await.unwrap().unwrap()["written"], 2);
    for file in &later.files {
        assert!(holds(&config, file).await, "{}", file.path);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// `repair-sidecars` waits without the lease. A deletion that fails while it
/// waits drops its job, and it looks again under a new lease and answers; one
/// that deletes the namespace ends it with `namespace_deleting`.
#[tokio::test(start_paused = true)]
async fn a_delete_while_repair_sidecars_waits() {
    let _serial = SERIAL.lock().await;
    let export = std::env::temp_dir().join(format!("fyrr-no-export-r-{}", std::process::id()));
    std::fs::create_dir_all(&export).unwrap();
    for (name, deleted) in [
        ("sidecar-wait-failed", false),
        ("sidecar-wait-deleted", true),
    ] {
        let (config, root) = crate::lease::tests::created(name).await;
        let manifest = served(&config, &[("data/a.lance", bytes(7, BIG), None)]).await;
        let file = &manifest.files[0];
        let hold = Hold::at(&file.path, Stage::Check);
        let repairing = tokio::spawn({
            let config = config.clone();
            async move { repair(&config).await }
        });
        hold.reached().await;
        // The lease is free while it waits: the deletion takes it.
        let delete = if deleted {
            crate::commit::delete(&config, None, Some(name)).await
        } else {
            crate::commit::delete(&config, Some(&export), None).await
        };
        assert_eq!(delete.is_ok(), deleted, "{delete:?}");
        hold.open();
        let repaired = repairing.await.unwrap();
        if deleted {
            assert_eq!(repaired, Err(WriterError::NamespaceDeleting));
            assert!(keys(&config).await.is_empty());
        } else {
            assert_eq!(repaired.unwrap()["written"], 1);
            assert!(holds(&config, file).await);
        }
        let _ = std::fs::remove_dir_all(root);
    }
    std::fs::remove_dir(export).unwrap();
}

/// A sidecar that a job writes after its namespace was deleted, its check
/// passed before the deletion, never blocks creating the namespace again, and
/// the next deletion removes everything. A job held before its check drops.
#[tokio::test(start_paused = true)]
async fn a_sidecar_put_after_a_namespace_delete_does_not_block_recreation() {
    let _serial = SERIAL.lock().await;
    for (stage, lands) in [(Stage::Put, true), (Stage::Check, false)] {
        let (config, root) = crate::lease::tests::created("sidecar-late").await;
        let manifest = served(&config, &[("data/a.lance", bytes(10, BIG), None)]).await;
        let file = &manifest.files[0];
        let target = target(&config).await;
        let hold = Hold::at(&file.path, stage);
        enqueue(
            &target,
            &file.path,
            file.size_bytes,
            &file.digest,
            How::Fresh,
        );
        hold.reached().await;
        let name = config.namespace.name.clone();
        crate::commit::delete(&config, None, Some(&name))
            .await
            .unwrap();
        hold.open();
        let tally = finished(&target).await;
        assert_eq!(
            (tally.written, tally.dropped),
            (usize::from(lands), usize::from(!lands))
        );
        let late = keys(&config).await;
        assert_eq!(late.iter().any(|key| is_sidecar(key)), lands, "{late:?}");
        crate::commit::create(&config).await.unwrap();
        assert!(!keys(&config).await.iter().any(|key| is_sidecar(key)));
        crate::commit::delete(&config, None, Some(&name))
            .await
            .unwrap();
        assert!(keys(&config).await.is_empty());
        let _ = std::fs::remove_dir_all(root);
    }
}

/// A creation removes the sidecars a deleted namespace left without a head,
/// and lists again before it writes the head: a fence that appears meanwhile
/// refuses it. Any other key under `pages/`, outside the sidecars' grammar,
/// refuses it as before; and with a head in the listing it removes nothing.
#[tokio::test]
async fn create_new_removes_headless_sidecar_debris_and_checks_again() {
    let _serial = SERIAL.lock().await;
    let digest = fyrr_core::pages::digest(b"x");
    let sidecar = sidecar_key("data/a.lance", &digest).unwrap();
    for (debris, fenced, created) in [
        (sidecar.as_str(), false, true),
        (sidecar.as_str(), true, false),
        ("pages/data/a.lance", false, false),
        ("pages/data/a.lance.ABC", false, false),
    ] {
        let (config, root) = crate::lease::tests::local_config("sidecar-debris");
        let (store, ns) = namespace_store(&config).unwrap();
        store
            .put(&Path::from(format!("{ns}/{debris}")), "x".into())
            .await
            .unwrap();
        // With `fenced`, a deletion's fence appears as the creation removes the debris, before
        // it lists again.
        let fence = fenced.then(|| ns.clone().join(".namespace-delete.json"));
        let creating =
            fyrr_reader::storage::hooked::Hooked::new(store).on_delete(move |inner, path| {
                let fence = fence.clone();
                async move {
                    inner.delete(&path).await?;
                    if let Some(fence) = fence {
                        inner.put(&fence, "{}".into()).await?;
                    }
                    Ok(path)
                }
            });
        let mut config = config;
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let settings = crate::commit::namespace_settings(&config);
        let result =
            crate::commit::namespace_tests::create_in(&config, &creating, &ns, settings).await;
        assert_eq!(result.is_ok(), created, "{debris} {fenced}: {result:?}");
        if !created {
            assert_eq!(result, Err(WriterError::NamespaceDeleting));
        } else {
            assert!(!keys(&config).await.contains(&debris.to_owned()));
        }
        let _ = std::fs::remove_dir_all(root);
    }
}

/// W in permits, as the semaphore counts it.
fn w_permits() -> u32 {
    u32::try_from(written::budget_bytes()).unwrap()
}

/// A content-publishing caller's scan runs in the background: the lease is
/// given back, and taken by another writer, while it has not even listed.
/// Two leases a minute apart scan once, one after five minutes again; a peek
/// at the head, as an idle writer makes, scans nothing.
#[tokio::test(start_paused = true)]
async fn the_sidecar_scan_lists_once_per_five_minutes_of_leased_turns() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-scans").await;
    let manifest = served(&config, &[("data/a.lance", bytes(11, BIG), None)]).await;
    let file = manifest.files[0].clone();
    let target = target(&config).await;
    let (store, ns) = namespace_store(&config).unwrap();
    let sidecar = Path::from(format!(
        "{ns}/{}",
        sidecar_key(&file.path, &file.digest).unwrap()
    ));
    let hold = Hold::at(&target.space, Stage::List);
    let held = crate::lease::Held::acquire(&config).await.unwrap();
    hold.reached().await;
    held.release().await.unwrap();
    let other = crate::lease::LeaseGuard::acquire(&config).await.unwrap();
    other.release().await.unwrap();
    hold.open();
    assert_eq!(finished(&target).await.written, 1);
    assert!(stored(&config, &file).await.is_some());
    for (after, scans) in [(60, 0), (REPAIR_SCAN.as_secs(), 1)] {
        store.delete(&sidecar).await.unwrap();
        tokio::time::advance(Duration::from_secs(after)).await;
        let held = crate::lease::Held::acquire(&config).await.unwrap();
        held.release().await.unwrap();
        crate::lease::LeaseGuard::peek(&config).await.unwrap();
        let tally = finished(&target).await;
        assert_eq!(tally.written, scans, "{after} s later: {tally:?}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A killed writer's sidecar job leaves nothing under the namespace: stopped
/// before its PUT it wrote nothing, and its PUT is one `put` on local
/// storage, which has no multipart upload and stages outside every
/// namespace (`local_operation_boundaries_preserve_durability_and_release_killed_writers`
/// kills a writer inside one).
#[test]
fn a_killed_sidecar_upload_leaves_no_debris_on_local_storage() {
    let _serial = SERIAL.blocking_lock();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (config, root, target, file) = runtime.block_on(async {
        let (config, root) = crate::lease::tests::created("sidecar-killed").await;
        let manifest = served(&config, &[("data/k.lance", bytes(12, BIG), None)]).await;
        let target = target(&config).await;
        (config, root, target, manifest.files[0].clone())
    });
    let hold = Hold::at(&file.path, Stage::Put);
    runtime.block_on(async {
        enqueue(
            &target,
            &file.path,
            file.size_bytes,
            &file.digest,
            How::Fresh,
        );
        hold.reached().await;
    });
    runtime.shutdown_background();
    drop(hold);
    let check = tokio::runtime::Runtime::new().unwrap();
    check.block_on(async {
        assert_eq!(finished(&target).await.failed, 1);
        let keys = keys(&config).await;
        assert!(!keys.iter().any(|key| key.starts_with("pages")), "{keys:?}");
        let (store, ns) = namespace_store(&config).unwrap();
        let sidecar = Path::from(format!(
            "{ns}/{}",
            sidecar_key(&file.path, &file.digest).unwrap()
        ));
        assert!(store.put_multipart(&sidecar).await.is_err());
    });
    std::fs::remove_dir_all(root).unwrap();
}

/// W never deadlocks the queues: with W held whole, kept jobs whose PUTs fail
/// run out of retries and turn to reading, read jobs wait for W holding only
/// a slot, and once W is given back every job ends and W is whole again.
#[tokio::test]
async fn full_w_does_not_deadlock_the_sidecar_queues() {
    let _serial = SERIAL.lock().await;
    *RETRY.lock().unwrap() = Some(Duration::from_millis(300));
    let (config, root) = crate::lease::tests::created("sidecar-full-w").await;
    let files: Vec<_> = (0..6u8)
        .map(|i| (format!("data/{i}.lance"), bytes(20 + i, BIG)))
        .collect();
    let listed: Vec<_> = files
        .iter()
        .map(|(path, bytes)| (path.as_str(), bytes.clone(), None))
        .collect();
    let manifest = served(&config, &listed).await;
    // No sidecar can be stored: `pages` is an object, not a directory.
    let (store, ns) = namespace_store(&config).unwrap();
    let pages = Path::from(format!("{ns}/pages"));
    store.put(&pages, b"x".to_vec().into()).await.unwrap();
    let target = target(&config).await;
    let w = written::budget();
    let all = w.clone().acquire_many_owned(w_permits()).await.unwrap();
    for (at, file) in manifest.files.iter().enumerate() {
        let how = if at < TABLE_SLOTS {
            let mut table = Table::keeping();
            table.update(&files[at].1);
            How::Kept(Sidecar {
                parts: table.finish_sidecar().1.unwrap(),
                budget: Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap(),
            })
        } else {
            How::Fresh
        };
        enqueue(&target, &file.path, file.size_bytes, &file.digest, how);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    drop(all);
    let tally = finished(&target).await;
    assert_eq!(tally.failed, 6, "{tally:?}");
    assert_eq!(w.available_permits(), written::budget_bytes());
    *RETRY.lock().unwrap() = None;
    store.delete(&pages).await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A read job waiting for W is served before a later `try_acquire`, as the
/// recorder takes its room: a stream of recorded objects never starves it.
#[tokio::test]
async fn read_back_jobs_are_not_starved_by_recorder_puts() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-starved").await;
    let manifest = served(&config, &[("data/s.lance", bytes(13, BIG), None)]).await;
    let file = &manifest.files[0];
    let target = target(&config).await;
    let w = written::budget();
    let mut all = w.clone().acquire_many_owned(w_permits()).await.unwrap();
    enqueue(
        &target,
        &file.path,
        file.size_bytes,
        &file.digest,
        How::Fresh,
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Room for a recorded object, not yet for the waiting job.
    drop(all.split(4096).unwrap());
    assert!(w.try_acquire_many(1).is_err(), "the recorder went ahead");
    drop(all);
    assert_eq!(finished(&target).await.written, 1);
    std::fs::remove_dir_all(root).unwrap();
}

/// A backlog of repairs holds W only in its two running jobs, and a fresh
/// file waits behind at most one of them: one slot serves fresh files first.
#[tokio::test]
async fn a_repair_backlog_does_not_hold_w() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-backlog").await;
    let files: Vec<_> = (0..6u8)
        .map(|i| (format!("data/{i}.lance"), bytes(30 + i, BIG)))
        .collect();
    let listed: Vec<_> = files
        .iter()
        .map(|(path, bytes)| (path.as_str(), bytes.clone(), None))
        .collect();
    let manifest = served(&config, &listed).await;
    let target = target(&config).await;
    let holds: Vec<_> = manifest
        .files
        .iter()
        .map(|file| Hold::at(&file.path, Stage::Check))
        .collect();
    let (fresh, repairs) = manifest.files.split_last().unwrap();
    for file in repairs {
        enqueue(
            &target,
            &file.path,
            file.size_bytes,
            &file.digest,
            How::Repair,
        );
    }
    holds[0].reached().await;
    holds[1].reached().await;
    let each = usize::try_from(need(BIG as u64, false)).unwrap();
    let w = written::budget();
    assert_eq!(w.available_permits(), written::budget_bytes() - 2 * each);
    enqueue(
        &target,
        &fresh.path,
        fresh.size_bytes,
        &fresh.digest,
        How::Fresh,
    );
    holds[0].open();
    holds[1].open();
    let started = tokio::time::timeout(Duration::from_secs(30), holds[5].reached()).await;
    assert!(started.is_ok(), "the fresh file waited behind the repairs");
    for hold in &holds {
        hold.open();
    }
    assert_eq!(finished(&target).await.written, 6);
    std::fs::remove_dir_all(root).unwrap();
}

/// A target on `store`, a copy of the namespace of `config` (its head), that
/// takes multipart uploads as S3 does.
async fn on(config: &Config, store: Arc<dyn ObjectStore>) -> Target {
    let mut target = target(config).await;
    let head = (target
        .store
        .get(&target.root.clone().join("head.json"))
        .await)
        .unwrap()
        .bytes()
        .await
        .unwrap();
    store
        .put(&target.root.clone().join("head.json"), head.into())
        .await
        .unwrap();
    target.store = store;
    target
}

/// Holds W but `left` permits until dropped.
async fn leaving(left: u64) -> tokio::sync::OwnedSemaphorePermit {
    let held = w_permits() - u32::try_from(left).unwrap();
    written::budget().acquire_many_owned(held).await.unwrap()
}

/// A sidecar larger than one part streams level 0 in parts as it is built:
/// it is written, and holds, with W giving it only one part, what one feed
/// adds, and the levels above 0 (`need`), far less than the sidecar. On
/// local storage, which has no multipart upload, it is one PUT.
#[tokio::test]
async fn a_sidecar_larger_than_w_streams_in_parts() {
    let _serial = SERIAL.lock().await;
    *PART.lock().unwrap() = Some(4096);
    let (config, root) = crate::lease::tests::created("sidecar-streamed").await;
    let data = bytes(40, 3 << 20);
    let manifest = served(&config, &[("data/s.lance", data.clone(), None)]).await;
    let file = &manifest.files[0];
    let (size, digest) = (file.size_bytes, file.digest.as_str());
    let streamed = need(size, false);
    assert_eq!(streamed, 4096 + 3 * 16 + 64 + 2 * 256);
    assert!(streamed < sidecar_len(size) / 2);
    let memory: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let parts = on(&config, memory.clone()).await;
    memory
        .put(&parts.file(&file.path), data.into())
        .await
        .unwrap();
    let w = leaving(streamed).await;
    enqueue(&parts, &file.path, size, digest, How::Fresh);
    let tally = tokio::time::timeout(Duration::from_secs(30), finished(&parts)).await;
    assert_eq!(tally.expect("waited for more W than it needs").written, 1);
    drop(w);
    let key = sidecar_key(&file.path, digest).unwrap();
    let sidecar = (memory
        .get(&Path::from(format!("{}/{key}", parts.root)))
        .await)
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert!(fyrr_core::pages::sidecar_holds(&sidecar, size, digest));
    // Local storage: one PUT, of the whole sidecar. The same namespace in
    // this process: written already, unless repaired.
    let local = target(&config).await;
    enqueue(&local, &file.path, size, digest, How::Repair);
    assert_eq!(finished(&local).await.written, 1);
    assert!(holds(&config, file).await);
    *PART.lock().unwrap() = None;
    std::fs::remove_dir_all(root).unwrap();
}

/// A copy carries the source's sidecar, checked whole against the manifest
/// as it streams, without the file and with W giving it far less than the
/// sidecar. A source sidecar of the right length that does not hold, or of
/// another length, is not carried: the copy builds one from the copied file,
/// and a copied file of other bytes is `copy_incomplete`.
#[tokio::test]
async fn a_copy_carries_a_source_sidecar_that_holds_and_builds_the_rest() {
    let _serial = SERIAL.lock().await;
    *PART.lock().unwrap() = Some(4096);
    let data = bytes(41, 3 << 20);
    let mut table = Table::keeping();
    table.update(&data);
    let (digest, parts) = table.finish_sidecar();
    let sidecar = parts.unwrap().concat();
    let size = data.len() as u64;
    let path = "data/c.lance";
    let key = sidecar_key(path, &digest).unwrap();
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.files = vec![FileRef {
        path: path.to_owned(),
        size_bytes: size,
        digest: digest.clone(),
    }];
    let (from, to) = (Path::from("from"), Path::from("to"));
    let mut corrupt = sidecar.clone();
    corrupt[100] ^= 1;
    let longer = [sidecar.clone(), vec![0; 16]].concat();
    let other = bytes(42, data.len());
    for (source, copied, carried) in [
        (Some(&sidecar), None, Ok(())),
        (Some(&corrupt), Some(&data), Ok(())),
        (Some(&longer), Some(&data), Ok(())),
        (None, Some(&data), Ok(())),
        (
            Some(&corrupt),
            Some(&other),
            Err(WriterError::CopyIncomplete),
        ),
    ] {
        let source_store = object_store::memory::InMemory::new();
        let store = object_store::memory::InMemory::new();
        if let Some(source) = source {
            let location = Path::from(format!("{from}/{key}"));
            source_store
                .put(&location, source.clone().into())
                .await
                .unwrap();
        }
        if let Some(copied) = copied {
            let location = Path::from(format!("{to}/dataset.lance/{path}"));
            store.put(&location, copied.clone().into()).await.unwrap();
        }
        // What writing the sidecar needs: checking the source's takes no more.
        let w = leaving(need(size, false)).await;
        let copy = copy_into((&source_store, &from), (&store, &to), &manifest);
        let result = tokio::time::timeout(Duration::from_secs(30), copy).await;
        drop(w);
        assert_eq!(result.expect("waited for more W than it needs"), carried);
        let written = store.get(&Path::from(format!("{to}/{key}"))).await;
        match carried {
            Ok(()) => {
                let written = written.unwrap().bytes().await.unwrap();
                assert_eq!(written.as_ref(), &sidecar[..]);
            }
            Err(_) => assert!(written.is_err()),
        }
    }
    *PART.lock().unwrap() = None;
}

/// Checking a sidecar takes no more of W than writing it: with W giving only
/// what the write needs, one of the right length whose level 0 or upper levels
/// differ is found, and one that holds is not. A file whose sidecar W cannot
/// check is reported with them, so its job ends `sidecar_too_large` and
/// `repair-sidecars` never takes it as checked.
#[tokio::test]
async fn a_sidecar_check_takes_the_room_of_its_write() {
    let _serial = SERIAL.lock().await;
    *PART.lock().unwrap() = Some(4096);
    let data = bytes(45, 3 << 20);
    let mut table = Table::keeping();
    table.update(&data);
    let (digest, parts) = table.finish_sidecar();
    let sidecar = parts.unwrap().concat();
    let size = data.len() as u64;
    let level0 = levels(size)[0] as usize * ENTRY_BYTES;
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let target = Target {
        store: store.clone(),
        root: Path::from("check"),
        namespace: "check".to_owned(),
        incarnation: "check".to_owned(),
        space: "memory/check".to_owned(),
    };
    let file = FileRef {
        path: "data/k.lance".to_owned(),
        size_bytes: size,
        digest: digest.clone(),
    };
    let huge = FileRef {
        path: "data/huge.lance".to_owned(),
        size_bytes: 4 << 40,
        digest: digest.clone(),
    };
    let key = sidecar_key(&file.path, &digest).unwrap();
    let huge_key = sidecar_key(&huge.path, &digest).unwrap();
    let flipped = |at: usize| {
        let mut flipped = sidecar.clone();
        flipped[at] ^= 1;
        flipped
    };
    for (stored, broken_too) in [
        (sidecar.clone(), false),
        (flipped(100), true),
        (flipped(level0 + 10), true),
        (flipped(sidecar.len() - 1), true),
    ] {
        let location = Path::from(format!("{}/{key}", target.root));
        store.put(&location, stored.into()).await.unwrap();
        let w = leaving(need(size, false)).await;
        let present = vec![(&file, key.clone()), (&huge, huge_key.clone())];
        let check = broken(&target, present);
        let found = tokio::time::timeout(Duration::from_secs(30), check).await;
        drop(w);
        let found = found
            .expect("waited for more W than writing needs")
            .unwrap();
        let mut found: Vec<_> = found.iter().map(|file| file.path.as_str()).collect();
        found.sort_unstable();
        let expected = match broken_too {
            true => vec!["data/huge.lance", "data/k.lance"],
            false => vec!["data/huge.lance"],
        };
        assert_eq!(found, expected);
    }
    *PART.lock().unwrap() = None;
}

/// `need` is an upper bound of every buffer a job holds at once, measured as
/// allocated: the sink's buffer once it holds bytes, every level above 0 as
/// [`from_file`] and [`from_sidecar`] allocate them, the trailer, and level 0
/// between two takes and a take's vector. Over by a few KiB at most.
#[tokio::test]
async fn need_bounds_every_buffer_at_a_jobs_peak() {
    use fyrr_core::pages::TRAILER_BYTES;
    let _serial = SERIAL.lock().await;
    let store = object_store::memory::InMemory::new();
    let feed = FEED_BYTES / PAGE_BYTES * ENTRY_BYTES;
    // One part and its upper levels; a sidecar in parts; one PUT; one whole.
    for (size, whole) in [
        (1_336_934_400u64, false),
        (20 << 30, false),
        (3 << 20, false),
        (3 << 20, true),
    ] {
        let location = Path::from(format!("peak/{size}-{whole}"));
        let len = sidecar_len(size);
        let mut sink = Sink::new(&store, &location, len, whole);
        assert!(sink.write(&[0]).await.unwrap());
        let mut sized = levels(size);
        sized[0] = (FEED_BYTES / PAGE_BYTES) as u64;
        let built = Table::keeping_sized(&sized).kept_capacity();
        let checked = Table::keeping_sized(&levels(size)[1..]).kept_capacity();
        let peak = sink.buffer.capacity() + built.max(checked) + TRAILER_BYTES + feed;
        let bound = need(size, whole);
        assert!(bound >= peak as u64, "{size}: {bound} < {peak}");
        assert!(
            bound - peak as u64 <= 4096,
            "{size}: {bound} far above {peak}"
        );
        sink.abort().await;
    }
}

/// A sink allocates its buffer of one part or of the whole sidecar, and never
/// grows it: fed 256 B at a time, its capacity stays one part at most, and none
/// right after a part is put, so the next part's buffer exists only once the
/// last one went.
#[tokio::test]
async fn a_sink_never_grows_its_buffer() {
    let _serial = SERIAL.lock().await;
    *PART.lock().unwrap() = Some(4096);
    let store = object_store::memory::InMemory::new();
    let location = Path::from("sink/parts");
    let len = 3 * 4096 + 100;
    let mut sink = Sink::new(&store, &location, len, false);
    for piece in vec![7u8; len as usize].chunks(256) {
        assert!(sink.write(piece).await.unwrap());
        match sink.buffer.len() {
            0 => assert_eq!(sink.buffer.capacity(), 0),
            _ => assert_eq!(sink.buffer.capacity(), 4096),
        }
    }
    sink.finish().await.unwrap();
    let written = store.get(&location).await.unwrap().bytes().await.unwrap();
    assert_eq!(written.len() as u64, len);
    let whole = Path::from("sink/whole");
    let mut sink = Sink::new(&store, &whole, len, true);
    for piece in vec![7u8; len as usize].chunks(256) {
        assert!(sink.write(piece).await.unwrap());
        assert_eq!(sink.buffer.capacity(), len as usize);
    }
    sink.finish().await.unwrap();
    *PART.lock().unwrap() = None;
}

/// A read-back waiting for W takes the room the recorder holds for an object
/// no publication took within `KEPT_FOR`: [`room`] gives it back while the job
/// waits. W leaves the job one permit short but for the recorder's tree.
#[tokio::test]
async fn a_read_back_waiting_for_w_takes_the_room_of_a_tree_no_publication_took() {
    use arrow_array::{BinaryArray, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-kept-room").await;
    let manifest = served(&config, &[("data/w.lance", bytes(47, BIG), None)]).await;
    let file = &manifest.files[0];
    let target = target(&config).await;
    // An object above 1 MiB written through the recorder, which no
    // publication takes.
    written::enable();
    let (left, left_root) = crate::lease::tests::local_config("sidecar-kept-room-left");
    // Bytes no encoding shrinks below 1 MiB (xorshift).
    let mut state = 0x9E37_79B9_7F4A_7C15u64;
    let noise: Vec<u8> = (0..3 << 20)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state as u8
        })
        .collect();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "blob",
        DataType::Binary,
        false,
    )]));
    let blobs = Arc::new(BinaryArray::from_iter_values(noise.chunks(1 << 20)));
    let batch = RecordBatch::try_new(schema.clone(), vec![blobs]).unwrap();
    let params = lance::dataset::WriteParams {
        store_params: Some(fyrr_reader::storage::native_store_params(None)),
        ..Default::default()
    };
    let uri = fyrr_reader::storage::dataset_uri(&left);
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    lance::Dataset::write(reader, &uri, Some(params))
        .await
        .unwrap();
    let mut tree = 0;
    let mut pending = vec![left_root.clone()];
    while let Some(directory) = pending.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let entry = entry.unwrap();
            let len = entry.metadata().unwrap().len();
            match entry.path().is_dir() {
                true => pending.push(entry.path()),
                false if len > SIDECAR_MIN_BYTES => tree += sidecar_len(len),
                false => {}
            }
        }
    }
    assert!(tree > 0, "no object above 1 MiB");
    let w = leaving(need(file.size_bytes, false) - 1 + tree).await;
    *KEPT.lock().unwrap() = Some((Duration::ZERO, Duration::from_millis(20)));
    enqueue(
        &target,
        &file.path,
        file.size_bytes,
        &file.digest,
        How::Fresh,
    );
    let tally = tokio::time::timeout(Duration::from_secs(30), finished(&target)).await;
    *KEPT.lock().unwrap() = None;
    drop(w);
    assert_eq!(
        tally.expect("the recorder's room never came back").written,
        1
    );
    std::fs::remove_dir_all(root).unwrap();
    std::fs::remove_dir_all(left_root).unwrap();
}

/// A publication's sidecar jobs start only once its head is written: a
/// publication that fails before queues none, and gives back the room in W of
/// the sidecar the recorder kept.
#[tokio::test]
async fn no_sidecar_job_starts_before_its_head_is_written() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-pending").await;
    let data = bytes(43, BIG);
    let manifest = served(&config, &[("data/p.lance", data.clone(), None)]).await;
    let file = &manifest.files[0];
    let target = target(&config).await;
    let kept = || {
        let mut table = Table::keeping();
        table.update(&data);
        let parts = table.finish_sidecar().1.unwrap();
        let budget = written::budget().try_acquire_many_owned(1).unwrap();
        How::Kept(Sidecar { parts, budget })
    };
    let mut failed = Pending::new(target.clone());
    failed.push(&file.path, file.size_bytes, &file.digest, kept());
    drop(failed);
    assert_eq!(finished(&target).await, Tally::default());
    assert_eq!(stored(&config, file).await, None);
    assert_eq!(
        written::budget().available_permits(),
        written::budget_bytes()
    );
    let mut published = Pending::new(target.clone());
    published.push(&file.path, file.size_bytes, &file.digest, kept());
    published.start();
    assert_eq!(finished(&target).await.written, 1);
    assert!(holds(&config, file).await);
    std::fs::remove_dir_all(root).unwrap();
}

/// A restore's scan of what it publishes is the lease's one scan: none when
/// the namespace was scanned within `REPAIR_SCAN`, and one counts as that.
#[tokio::test(start_paused = true)]
async fn a_restore_scan_respects_the_five_minutes() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-restore-scan").await;
    let manifest = served(&config, &[("data/r.lance", bytes(44, BIG), None)]).await;
    let target = target(&config).await;
    let incarnation = target.incarnation.clone();
    for (after, written) in [(0, 1), (60, 0), (REPAIR_SCAN.as_secs(), 1)] {
        let file = &manifest.files[0];
        let key = sidecar_key(&file.path, &file.digest).unwrap();
        let _ = (target.store)
            .delete(&Path::from(format!("{}/{key}", target.root)))
            .await;
        tokio::time::advance(Duration::from_secs(after)).await;
        scan_published(&config, &incarnation, &manifest).await;
        // A lease taken now scans nothing either.
        crate::lease::Held::acquire(&config)
            .await
            .unwrap()
            .release()
            .await
            .unwrap();
        assert_eq!(finished(&target).await.written, written, "{after} s later");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A publication without a file above the threshold has nothing to scan: a
/// scan of it does not list `pages/` (it would stop at the gate).
#[tokio::test]
async fn a_scan_of_small_files_lists_nothing() {
    let _serial = SERIAL.lock().await;
    let (config, root) = crate::lease::tests::created("sidecar-small-scan").await;
    let manifest = served(&config, &[("data/small.lance", bytes(45, 1 << 20), None)]).await;
    let target = target(&config).await;
    let _hold = Hold::at(&target.space, Stage::List);
    let scanned = tokio::time::timeout(Duration::from_secs(5), scan_of(&target, &manifest)).await;
    assert_eq!(scanned.expect("it listed").unwrap(), 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// Counting wrapper over `InMemory` for multipart opens and data-file reads.
#[derive(Debug)]
struct CountingStore {
    inner: object_store::memory::InMemory,
    multipart_opens: std::sync::atomic::AtomicUsize,
    data_gets: std::sync::atomic::AtomicUsize,
    stream_reads: Arc<std::sync::atomic::AtomicUsize>,
}

impl CountingStore {
    fn new() -> Self {
        Self {
            inner: object_store::memory::InMemory::new(),
            multipart_opens: std::sync::atomic::AtomicUsize::new(0),
            data_gets: std::sync::atomic::AtomicUsize::new(0),
            stream_reads: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

impl std::fmt::Display for CountingStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("counting-store")
    }
}

#[async_trait::async_trait]
impl ObjectStore for CountingStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: object_store::PutOptions,
    ) -> object_store::Result<object_store::PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: object_store::PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.multipart_opens
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: object_store::GetOptions,
    ) -> object_store::Result<object_store::GetResult> {
        if location.as_ref().contains("/dataset.lance/") {
            self.data_gets
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
        let result = self.inner.get_opts(location, options).await?;
        if !location.as_ref().contains("/dataset.lance/") {
            return Ok(result);
        }
        let meta = result.meta.clone();
        let range = result.range.clone();
        let bytes = result.bytes().await?;
        let reads = self.stream_reads.clone();
        let stream = futures::stream::once(async move {
            reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(bytes)
        });
        Ok(object_store::GetResult {
            payload: object_store::GetResultPayload::Stream(Box::pin(stream)),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: futures::stream::BoxStream<'static, object_store::Result<Path>>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> object_store::Result<object_store::ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

/// Pre-stream checks avoid wasted I/O:
/// - `stream_once` drops immediately when the namespace is cancelled without
///   reading the file or opening a multipart upload;
/// - `from_file` rejects `meta.size != size` without streaming bytes or opening
///   a multipart upload;
/// - `copy_into` opens `Sink` lazily so a missing or wrong-size source sidecar
///   opens zero multipart uploads before falling back to `from_file`.
#[tokio::test]
async fn pre_checks_and_lazy_sink_avoid_wasted_streaming_and_multipart_opens() {
    use std::sync::atomic::Ordering::SeqCst;
    let _serial = SERIAL.lock().await;
    *PART.lock().unwrap() = Some(4096);
    let data = bytes(51, 3 << 20);
    let digest = fyrr_core::pages::digest(&data);
    let size = data.len() as u64;
    let path = "data/lazy.lance";
    let key = sidecar_key(path, &digest).unwrap();

    // 1. `stream_once` when namespace is cancelled: 0 data GETs, 0 multipart opens.
    let store = Arc::new(CountingStore::new());
    let root = Path::from("gone-ns");
    store
        .put(
            &Path::from(format!("{root}/dataset.lance/{path}")),
            data.clone().into(),
        )
        .await
        .unwrap();
    let target = Target {
        store: store.clone(),
        root: root.clone(),
        namespace: "gone-ns".to_owned(),
        incarnation: "inc-1".to_owned(),
        space: "memory/gone-ns".to_owned(),
    };
    cancel(&target);
    let job = Job {
        target,
        path: path.to_owned(),
        size,
        digest: digest.clone(),
        sidecar: Path::from(format!("{root}/{key}")),
        queued: Instant::now(),
    };
    assert_eq!(stream_once(&job, false).await, Ok(Some(Outcome::Dropped)));
    assert_eq!(store.data_gets.load(SeqCst), 0);
    assert_eq!(store.multipart_opens.load(SeqCst), 0);
    state()
        .cancelled
        .remove(&("memory/gone-ns".to_owned(), "inc-1".to_owned()));

    // 2. `from_file` with `meta.size != size`: 0 stream polls, 0 multipart opens.
    let truncated = Path::from(format!("{root}/dataset.lance/data/short.lance"));
    store
        .put(&truncated, bytes(52, (2 << 20) + 7).into())
        .await
        .unwrap();
    let sidecar_path = Path::from(format!("{root}/{key}"));
    let mut sink = Sink::new(store.as_ref(), &sidecar_path, sidecar_len(size), false);
    assert_eq!(
        from_file(store.as_ref(), &truncated, size, &digest, &mut sink)
            .await
            .unwrap(),
        Streamed::Mismatch
    );
    assert_eq!(store.stream_reads.load(SeqCst), 0);
    assert_eq!(store.multipart_opens.load(SeqCst), 0);

    // 3. `copy_into` with missing source sidecar and wrong-size source sidecar:
    //    only 1 multipart open (for `from_file`), never one for `from_sidecar`.
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.files = vec![FileRef {
        path: path.to_owned(),
        size_bytes: size,
        digest: digest.clone(),
    }];
    let (from, to) = (Path::from("from"), Path::from("to"));
    for source_bytes in [None, Some(vec![0u8; 100])] {
        let src = object_store::memory::InMemory::new();
        let dst = CountingStore::new();
        if let Some(bad) = source_bytes {
            src.put(&Path::from(format!("{from}/{key}")), bad.into())
                .await
                .unwrap();
        }
        dst.put(
            &Path::from(format!("{to}/dataset.lance/{path}")),
            data.clone().into(),
        )
        .await
        .unwrap();
        copy_into((&src, &from), (&dst, &to), &manifest)
            .await
            .unwrap();
        assert_eq!(
            dst.multipart_opens.load(SeqCst),
            1,
            "failed source sidecar must not open a multipart upload"
        );
    }

    *PART.lock().unwrap() = None;
}

/// `STATE::{cancelled, scanned, tallies}` stay bounded across dynamic namespaces
/// while protecting active namespaces and immediately pruning empty scan tallies.
#[tokio::test]
async fn state_maps_are_bounded_while_preserving_active_namespaces() {
    let _serial = SERIAL.lock().await;
    *STATE_MAX.lock().unwrap() = Some(3);
    {
        let mut s = state();
        s.cancelled.clear();
        s.scanned.clear();
        s.tallies.clear();
    }
    let mk_target = |i: usize| Target {
        store: Arc::new(object_store::memory::InMemory::new()),
        root: Path::from(format!("ns-{i}")),
        namespace: format!("ns-{i}"),
        incarnation: format!("inc-{i}"),
        space: format!("memory/ns-{i}"),
    };

    // Bounded `scanned`: 10 namespaces -> at most 3 entries, newest kept.
    for i in 0..10 {
        let t = mk_target(i);
        assert!(due(&t));
    }
    {
        let s = state();
        assert!(s.scanned.len() <= 3, "scanned grew to {}", s.scanned.len());
        assert!(s.scanned.contains_key("memory/ns-9"));
    }

    // Bounded `cancelled`: 10 namespaces -> at most 3 entries, newest kept.
    for i in 0..10 {
        cancel(&mk_target(i));
    }
    {
        let s = state();
        assert!(
            s.cancelled.len() <= 3,
            "cancelled grew to {}",
            s.cancelled.len()
        );
        assert!(
            s.cancelled
                .contains_key(&("memory/ns-9".to_owned(), "inc-9".to_owned()))
        );
    }

    // Empty `Scanning` tally is removed on drop; non-zero idle tallies evict down to cap
    // while never evicting an active (`running > 0`) namespace.
    let active = mk_target(99);
    let _active_scan = Scanning::start(&active);
    drop(Scanning::start(&mk_target(100)));
    assert!(!state().tallies.contains_key("memory/ns-100"));
    for i in 0..10 {
        let t = mk_target(i);
        let mut s = state();
        s.touch_tally(&t.space).written += 1;
        s.prune_idle_tallies(&t.space);
    }
    {
        let s = state();
        assert!(s.tallies.len() <= 3, "tallies grew to {}", s.tallies.len());
        assert!(
            s.tallies.contains_key("memory/ns-99"),
            "active namespace must not be evicted"
        );
        assert!(s.tallies.contains_key("memory/ns-9"));
    }
    drop(_active_scan);
    assert!(!state().tallies.contains_key("memory/ns-99"));

    *STATE_MAX.lock().unwrap() = None;
}
