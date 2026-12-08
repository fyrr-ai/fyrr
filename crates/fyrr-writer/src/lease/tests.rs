use super::*;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, PutMultipartOptions,
    PutPayload, PutResult,
};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

/// The delegated PUT can finish even if its caller drops the response, as with
/// LocalStore's blocking worker or an S3 request already received by the server.
#[derive(Debug)]
struct DelayedStore {
    inner: Arc<dyn ObjectStore>,
    armed: AtomicBool,
    /// Whether the held PUT is written at once and only its answer waits.
    written_first: bool,
    entered: Arc<Notify>,
    resume: Arc<Notify>,
}

impl std::fmt::Display for DelayedStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("held real-store write")
    }
}

#[async_trait::async_trait]
impl ObjectStore for DelayedStore {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if !self.armed.swap(false, Ordering::SeqCst) {
            return self.inner.put_opts(path, payload, options).await;
        }
        assert!(matches!(options.mode, PutMode::Update(_)));
        let (inner, path) = (self.inner.clone(), path.clone());
        let (entered, resume) = (self.entered.clone(), self.resume.clone());
        let written_first = self.written_first;
        tokio::spawn(async move {
            entered.notify_one();
            if written_first {
                let written = inner.put_opts(&path, payload, options).await;
                resume.notified().await;
                return written;
            }
            resume.notified().await;
            inner.put_opts(&path, payload, options).await
        })
        .await
        .unwrap()
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        self.inner.get_opts(path, options).await
    }

    fn delete_stream(
        &self,
        paths: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(paths)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &Path,
        to: &Path,
        options: CopyOptions,
    ) -> object_store::Result<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

pub(crate) fn delayed_store(
    inner: Arc<dyn ObjectStore>,
) -> (Arc<dyn ObjectStore>, Arc<Notify>, Arc<Notify>) {
    held_store(inner, false)
}

pub(crate) fn held_store(
    inner: Arc<dyn ObjectStore>,
    written_first: bool,
) -> (Arc<dyn ObjectStore>, Arc<Notify>, Arc<Notify>) {
    let entered = Arc::new(Notify::new());
    let resume = Arc::new(Notify::new());
    let store = Arc::new(DelayedStore {
        inner,
        armed: AtomicBool::new(true),
        written_first,
        entered: entered.clone(),
        resume: resume.clone(),
    });
    (store, entered, resume)
}

pub(crate) async fn finish_held_renewal(
    renewal: Renewal,
    entered: Arc<Notify>,
    resume: Arc<Notify>,
) {
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .expect("renewal reached the conditional write");
    let stopping = renewal.stop();
    tokio::pin!(stopping);
    // The gate acknowledgement establishes an in-flight request; shutdown must
    // remain pending while that explicitly held request has no response.
    assert!(
        tokio::time::timeout(Duration::from_millis(50), &mut stopping)
            .await
            .is_err(),
        "stop cancelled an in-flight renewal"
    );
    resume.notify_one();
    tokio::time::timeout(Duration::from_secs(10), stopping)
        .await
        .expect("renewal completed after its gate opened")
        .unwrap();
}

type Gate = (Arc<Notify>, Arc<Notify>);
/// Armed by one test: its publication announces that the flush of observed
/// objects is done, then waits, standing in for a flush that takes long.
static FLUSH_GATE: std::sync::Mutex<Option<Gate>> = std::sync::Mutex::new(None);

pub(super) async fn flushed() {
    let gate = FLUSH_GATE.lock().unwrap().take();
    if let Some((entered, resume)) = gate {
        entered.notify_one();
        resume.notified().await;
    }
}

/// A publication flushes what it observed before it takes the lease state.
/// While that flush is slow, a renewal still gets the state and the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn slow_observed_flush_does_not_block_renewal_on_local_storage() {
    let (config, root) = local_config("flush-renewal");
    let mut head: ServingHead = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/serving-head/head.json"
    ))
    .unwrap();
    head.namespace = config.namespace.name.clone();
    head.lease = None;
    let (store, namespace) = namespace_store(&config).unwrap();
    cas_put(
        store.as_ref(),
        &namespace.join("head.json"),
        &head,
        PutMode::Create,
    )
    .await
    .unwrap();
    let lease = LeaseGuard::acquire(&config).await.unwrap();
    let (entered, resume) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    *FLUSH_GATE.lock().unwrap() = Some((entered.clone(), resume.clone()));
    let publishing = {
        let (lease, head) = (lease.clone(), lease.head().await.unwrap());
        tokio::spawn(async move { lease.publish(head).await })
    };
    tokio::time::timeout(Duration::from_secs(10), entered.notified())
        .await
        .expect("the publication reached its flush");
    // The publication is held at its flush. One renewal runs to completion.
    let renewed = Arc::new(AtomicBool::new(false));
    let renewal = {
        let (guard, renewed) = (lease.clone(), renewed.clone());
        tokio::spawn(async move {
            let mut state = guard.state.lock().await;
            let written = (state.held)
                .renew(guard.store.as_ref(), &guard.path, guard.ttl)
                .await;
            renewed.store(written.is_ok(), Ordering::SeqCst);
        })
    };
    tokio::time::timeout(Duration::from_secs(10), renewal)
        .await
        .expect("a renewal waited for the publication's flush")
        .unwrap();
    assert!(renewed.load(Ordering::SeqCst));
    resume.notify_one();
    publishing
        .await
        .unwrap()
        .expect("the publication completes");
    lease.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// Of a lease whose renewals a test waits for: one every second. A renewal
/// gives a lease up that is older than this on the tokio clock, so the tests
/// on local storage pause it: on a loaded host the real clock passed it
/// before the first renewal, which then never wrote.
pub(crate) const SHORT_TTL: Duration = Duration::from_secs(3);

tokio::task_local! {
    /// How late `cas_put` answers a write made in this task's scope.
    static ANSWER_LATE: Duration;
}

pub(super) async fn answer_late() {
    if let Ok(late) = ANSWER_LATE.try_with(|late| *late) {
        tokio::time::sleep(late).await;
    }
}

/// Runs `operation` with each conditional write it makes in its own task
/// answered `late`, in the runtime's time.
pub(crate) async fn answered_late<T>(late: Duration, operation: impl Future<Output = T>) -> T {
    ANSWER_LATE.scope(late, operation).await
}

pub(crate) fn local_config(name: &str) -> (Config, std::path::PathBuf) {
    let root = std::env::temp_dir().join(format!(
        "fyrr-{name}-{}-{}",
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    ));
    let config = fyrr_core::config::parse(&format!(
        "[namespace]\nname='{name}'\n[storage]\nuri='file://{}'\n\
         [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        root.display()
    ))
    .unwrap()
    .config;
    (config, root)
}

/// A namespace `name` created on local storage, and the directory to remove.
pub(crate) async fn created(name: &str) -> (Config, std::path::PathBuf) {
    let (mut config, root) = local_config(name);
    config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
    crate::commit::create(&config).await.unwrap();
    (config, root)
}

/// Publishes a namespace: a source takes a cursor only in one that exists.
pub(crate) async fn put_head(config: &Config) -> ServingHead {
    let mut head: ServingHead = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/serving-head/head.json"
    ))
    .unwrap();
    head.namespace = config.namespace.name.clone();
    head.lease = None;
    // The manifest it names is not there.
    head.content = None;
    let (store, root) = namespace_store(config).unwrap();
    let path = root.join("head.json");
    cas_put(store.as_ref(), &path, &head, PutMode::Create)
        .await
        .unwrap();
    head
}

async fn namespace_renewal(config: &Config) {
    let head = put_head(config).await;
    let path = namespace_store(config).unwrap().1.join("head.json");
    let mut lease = LeaseGuard::acquire(config).await.unwrap();
    let (store, entered, resume) = delayed_store(lease.store.clone());
    let held = Arc::get_mut(&mut lease).unwrap();
    (held.store, held.ttl) = (store, SHORT_TTL);
    finish_held_renewal(lease.keepalive(), entered, resume).await;
    lease.release().await.unwrap();
    let released: ServingHead = fyrr_reader::storage::read_contract(lease.store.as_ref(), &path)
        .await
        .unwrap();
    assert_eq!(released.content, head.content);
    assert_eq!(released.policy, head.policy);
    assert_eq!(released.identity, head.identity);
    let next = LeaseGuard::acquire(config)
        .await
        .expect("a late renewal must not resurrect a released lease");
    assert!(next.holder().epoch > lease.holder().epoch);
    next.release().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn namespace_renewal_finishes_before_release_on_local_storage() {
    let (config, root) = local_config("namespace-renewal");
    namespace_renewal(&config).await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A renewal that takes longer than its interval is followed at once by the
/// next, not an interval later: with a TTL of three intervals, one an interval
/// later would come after the expiry the slow one wrote. In paused time, so the
/// schedule is exact whatever the host does.
#[tokio::test(start_paused = true)]
async fn a_renewal_that_outlasts_its_interval_is_followed_at_once() {
    let begun = tokio::time::Instant::now();
    let starts = Arc::new(std::sync::Mutex::new(Vec::new()));
    let renewal = Renewal::spawn(Duration::from_secs(1), {
        let starts = starts.clone();
        move || {
            let starts = starts.clone();
            async move {
                let count = {
                    let mut starts = starts.lock().unwrap();
                    starts.push(begun.elapsed());
                    starts.len()
                };
                if count == 1 {
                    tokio::time::sleep(Duration::from_millis(2100)).await;
                }
                count < 3
            }
        }
    });
    tokio::time::sleep(Duration::from_secs(10)).await;
    renewal.stop().await.unwrap();
    let ms = |ms| Duration::from_millis(ms);
    assert_eq!(*starts.lock().unwrap(), [ms(1000), ms(3100), ms(4100)]);
}

/// A renewal whose write takes longer than the renewal interval, but less than
/// the TTL, as on a busy disk, keeps the lease: before the expiry it wrote, a
/// newer renewal is stored, with an expiry a TTL ahead, and the renewals go on.
/// In paused time with a TTL of a minute, so a loaded host stretches neither the
/// hold nor, in wall time, the expiries written.
#[tokio::test(start_paused = true)]
async fn a_slow_renewal_within_the_ttl_keeps_the_lease_on_local_storage() {
    let (config, root) = local_config("slow-renewal");
    put_head(&config).await;
    let mut lease = LeaseGuard::acquire(&config).await.unwrap();
    let (inner, path) = (lease.store.clone(), lease.path.clone());
    // What the stored head is: its version, and the expiry of its lease.
    let stored = async || {
        let version = inner.head(&path).await.unwrap().e_tag;
        let head: ServingHead = fyrr_reader::storage::read_contract(inner.as_ref(), &path)
            .await
            .unwrap();
        (version, head.lease.unwrap().expires_at)
    };
    // The held renewal is written at once; only its answer waits.
    let (store, entered, resume) = held_store(lease.store.clone(), true);
    let slow = Arc::get_mut(&mut lease).unwrap();
    let ttl = Duration::from_secs(60);
    (slow.store, slow.ttl) = (store, ttl);
    // Renewals every 20 s. The first one starts at 20 s, writes an expiry a TTL
    // later and is answered 42 s later, past the next one's time.
    let renewal = lease.keepalive();
    tokio::time::timeout(ttl, entered.notified())
        .await
        .expect("the first renewal reached its write");
    let held = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(42)).await;
    let (slow_version, slow_expires) = stored().await;
    resume.notify_one();
    // Just before the expiry the slow renewal wrote, a newer one is stored, and
    // its expiry is a TTL after it (wall time barely moves in paused time).
    tokio::time::sleep_until(held + ttl - Duration::from_millis(1)).await;
    let (version, expires) = stored().await;
    assert_ne!(
        version, slow_version,
        "no renewal before the expiry the slow one wrote"
    );
    assert!(expires > slow_expires, "the renewal moved the expiry");
    let ahead = (expires - fyrr_core::clock::now()).to_std().unwrap();
    assert!(
        ahead > ttl * 3 / 4,
        "the renewal wrote an expiry {ahead:?} ahead"
    );
    // A TTL after the slow renewal was answered, the lease is live only if the
    // renewals went on after it; a lost lease never is again.
    tokio::time::sleep_until(held + Duration::from_secs(42) + ttl + Duration::from_secs(10)).await;
    let renewed = tokio::time::timeout(ttl, async {
        while lease.head().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(renewed.is_ok(), "the lease is renewed after the slow write");
    renewal.stop().await.unwrap();
    lease.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A renewal whose write is answered late holds the lease no longer than the
/// expiry it wrote: the local guard runs from when that expiry was computed,
/// not from the answer, so it never outlives the stored lease. In paused time,
/// where the wall clock barely moves and the local guard alone decides.
#[tokio::test(start_paused = true)]
async fn a_late_answered_renewal_holds_no_longer_than_the_expiry_it_wrote_on_local_storage() {
    let (config, root) = local_config("late-renewal");
    put_head(&config).await;
    let mut lease = LeaseGuard::acquire(&config).await.unwrap();
    let (store, entered, resume) = held_store(lease.store.clone(), true);
    let slow = Arc::get_mut(&mut lease).unwrap();
    let ttl = Duration::from_secs(60);
    (slow.store, slow.ttl) = (store, ttl);
    let renewal = lease.keepalive();
    tokio::time::timeout(ttl, entered.notified())
        .await
        .expect("the renewal reached its write");
    // Its expiry was computed as the write began; the answer comes 20 s later.
    let written = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_secs(20)).await;
    let stopping = renewal.stop();
    resume.notify_one();
    stopping.await.unwrap();
    tokio::time::sleep_until(written + ttl - Duration::from_millis(1)).await;
    assert!(
        lease.head().await.is_ok(),
        "live before the expiry it wrote"
    );
    tokio::time::sleep_until(written + ttl).await;
    assert!(
        matches!(lease.head().await, Err(WriterError::LeaseLost)),
        "the lease outlived the expiry its renewal wrote"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// An acquisition whose write is answered late holds the lease no longer than
/// the expiry it wrote, as a renewal does (#399, N94).
#[tokio::test(start_paused = true)]
async fn a_late_answered_acquisition_holds_no_longer_than_the_expiry_it_wrote_on_local_storage() {
    let (config, root) = local_config("late-acquisition");
    put_head(&config).await;
    let late = Duration::from_secs(20);
    let written = tokio::time::Instant::now();
    let lease = answered_late(late, LeaseGuard::acquire(&config))
        .await
        .unwrap();
    // Only the late answer took time: the expiry was counted from `written`.
    assert_eq!(written.elapsed(), late);
    tokio::time::sleep_until(written + lease.ttl - Duration::from_millis(1)).await;
    assert!(
        lease.head().await.is_ok(),
        "live before the expiry it wrote"
    );
    tokio::time::sleep_until(written + lease.ttl).await;
    assert!(
        matches!(lease.head().await, Err(WriterError::LeaseLost)),
        "the lease outlived the expiry its acquisition wrote"
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 conditional writes; scripts/ci"]
async fn renewals_finish_before_release_on_real_s3() {
    let (mut config, _) = local_config("s3-renewal");
    config.storage.uri = format!(
        "s3://{}/renewal-{}-{}",
        std::env::var("FYRR_TEST_S3_BUCKET").unwrap(),
        std::process::id(),
        fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
    );
    config.storage.endpoint = Some(std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap());
    config.storage.allow_http = true;
    config.storage.access_key_id = Some(fyrr_core::config::SecretRef {
        env: "FYRR_TEST_S3_ACCESS_KEY_ID".into(),
    });
    config.storage.secret_access_key = Some(fyrr_core::config::SecretRef {
        env: "FYRR_TEST_S3_SECRET_ACCESS_KEY".into(),
    });
    namespace_renewal(&config).await;
    crate::sync_lease::tests::renewal_finishes_before_release(&config).await;
}

/// Sets the stored lease of the document at `file` to have run out a second ago, as
/// a process whose clock is ahead finds it.
async fn lapse(config: &Config, file: &str) {
    rewrite(config, file, |document| {
        document["lease"]["expires_at"] =
            serde_json::to_value(fyrr_core::clock::now() - chrono::TimeDelta::seconds(1)).unwrap();
    })
    .await;
}

/// Changes the stored document at `file` with `change`.
async fn rewrite(config: &Config, file: &str, change: impl FnOnce(&mut serde_json::Value)) {
    let (store, root) = namespace_store(config).unwrap();
    let path = Path::from(format!("{root}/{file}"));
    let object = store.get(&path).await.unwrap();
    let version = version_of(&object.meta);
    let mut document: serde_json::Value =
        serde_json::from_slice(&object.bytes().await.unwrap()).unwrap();
    change(&mut document);
    store
        .put_opts(
            &path,
            serde_json::to_vec_pretty(&document).unwrap().into(),
            object_store::PutOptions {
                mode: PutMode::Update(version),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}

/// The namespace lease where it must be refused or kept: of two that race for it one
/// wins; a holder paused past its TTL is refused, though storage still names it;
/// once its stored expiry has passed another takes it over, with the next epoch; and
/// a write of a holder whose lease another took is refused.
#[tokio::test(start_paused = true)]
async fn the_namespace_lease_is_refused_where_it_lapsed_on_local_storage() {
    let (config, root) = local_config("lease-edges");
    let head = put_head(&config).await;
    let (a, b) = tokio::join!(LeaseGuard::acquire(&config), LeaseGuard::acquire(&config));
    let (first, refused) = match (a, b) {
        (Ok(won), Err(error)) | (Err(error), Ok(won)) => (won, error),
        _ => panic!("two holders"),
    };
    assert_eq!(refused, WriterError::CommitterBusy);
    tokio::time::sleep(first.ttl).await;
    assert_eq!(first.head().await.err(), Some(WriterError::LeaseLost));
    assert_eq!(
        first.publish(head.clone()).await.err(),
        Some(WriterError::LeaseLost)
    );
    lapse(&config, "head.json").await;
    let second = LeaseGuard::acquire(&config).await.unwrap();
    assert_eq!(second.holder().epoch, first.holder().epoch + 1);
    lapse(&config, "head.json").await;
    let third = LeaseGuard::acquire(&config).await.unwrap();
    // The second still holds it here, but storage holds the third.
    assert!(second.head().await.is_ok());
    assert_eq!(
        second.publish(head).await.err(),
        Some(WriterError::HeadCasFailed)
    );
    assert_eq!(second.head().await.err(), Some(WriterError::LeaseLost));
    third.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// The cursor lease where it must be refused or kept, as the namespace lease above.
#[tokio::test(start_paused = true)]
async fn the_cursor_lease_is_refused_where_it_lapsed_on_local_storage() {
    use crate::sync_lease::CursorLease;
    use fyrr_core::connector::{CursorState, SyncKind};
    let (config, root) = local_config("cursor-edges");
    put_head(&config).await;
    let file = "cursors/edges-members.json";
    let acquire = || CursorLease::acquire(&config, "edges", SyncKind::Members);
    let (a, b) = tokio::join!(acquire(), acquire());
    let (first, refused) = match (a, b) {
        (Ok(won), Err(error)) | (Err(error), Ok(won)) => (won, error),
        _ => panic!("two holders"),
    };
    assert_eq!(refused, WriterError::SyncBusy);
    let state = first.state().await.unwrap();
    tokio::time::sleep(fyrr_reader::storage::lease_ttl()).await;
    assert_eq!(first.state().await.err(), Some(WriterError::SyncLeaseLost));
    assert_eq!(
        first.write(state.clone()).await.err(),
        Some(WriterError::SyncLeaseLost)
    );
    lapse(&config, file).await;
    let second = acquire().await.unwrap();
    let epoch = |lease: &CursorState| lease.lease.as_ref().unwrap().epoch;
    assert_eq!(epoch(&second.state().await.unwrap()), epoch(&state) + 1);
    lapse(&config, file).await;
    let third = acquire().await.unwrap();
    assert!(second.state().await.is_ok());
    assert_eq!(
        second.write(state).await.err(),
        Some(WriterError::SyncLeaseLost)
    );
    third.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// When a held lease is renewed and when its holder stops counting it as held, in
/// paused time from `begun`, its acquisition: renewals start a third of the TTL
/// apart, and the lease is live until a TTL after the start of the last one.
async fn renewal_schedule(
    begun: tokio::time::Instant,
    ttl: Duration,
    renewal: Renewal,
    version: impl AsyncFn() -> Option<String>,
    live: impl AsyncFn() -> bool,
) {
    let moment = Duration::from_millis(1);
    let mut last = version().await;
    for third in 1..=3 {
        let at = begun + ttl * third / 3;
        tokio::time::sleep_until(at - moment).await;
        assert_eq!(version().await, last, "renewed before {third}/3 of the TTL");
        tokio::time::sleep_until(at + moment).await;
        let now = version().await;
        assert_ne!(now, last, "not renewed at {third}/3 of the TTL");
        last = now;
    }
    renewal.stop().await.unwrap();
    tokio::time::sleep_until(begun + ttl * 2 - moment).await;
    assert!(
        live().await,
        "lost before a TTL after the last renewal began"
    );
    tokio::time::sleep_until(begun + ttl * 2).await;
    assert!(
        !live().await,
        "held past a TTL after the last renewal began"
    );
}

/// Both leases on the same schedule (the namespace lease with its own TTL, the
/// cursor lease with the configured one).
#[tokio::test(start_paused = true)]
async fn both_leases_renew_on_the_same_schedule_on_local_storage() {
    use crate::sync_lease::CursorLease;
    use fyrr_core::connector::SyncKind;
    let (config, root) = local_config("lease-schedule");
    put_head(&config).await;
    let (store, root_path) = namespace_store(&config).unwrap();
    let version = |file: &str| {
        let (store, path) = (store.clone(), Path::from(format!("{root_path}/{file}")));
        async move || store.head(&path).await.unwrap().e_tag
    };
    let namespace = LeaseGuard::acquire(&config).await.unwrap();
    let begun = tokio::time::Instant::now();
    let live = async || namespace.head().await.is_ok();
    renewal_schedule(
        begun,
        namespace.ttl,
        namespace.keepalive(),
        version("head.json"),
        live,
    )
    .await;
    let cursor = CursorLease::acquire(&config, "schedule", SyncKind::Members)
        .await
        .unwrap();
    let begun = tokio::time::Instant::now();
    let live = async || cursor.state().await.is_ok();
    let file = "cursors/schedule-members.json";
    let ttl = fyrr_reader::storage::lease_ttl();
    renewal_schedule(begun, ttl, cursor.keepalive(), version(file), live).await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A cursor lease given back is held no more: its holder can neither read nor write
/// it. Once another takes it, a second release of the first holder is refused and
/// leaves the other holder's lease as it was.
#[tokio::test(start_paused = true)]
async fn a_released_cursor_lease_is_held_no_more_on_local_storage() {
    use crate::sync_lease::CursorLease;
    use fyrr_core::connector::{CursorState, SyncKind};
    let (config, root) = local_config("cursor-released");
    put_head(&config).await;
    let acquire = || CursorLease::acquire(&config, "released", SyncKind::Members);
    let first = acquire().await.unwrap();
    let state = first.state().await.unwrap();
    first.release().await.unwrap();
    assert_eq!(first.state().await.err(), Some(WriterError::SyncLeaseLost));
    assert_eq!(
        first.write(state.clone()).await.err(),
        Some(WriterError::SyncLeaseLost)
    );
    let second = acquire().await.unwrap();
    assert_eq!(
        first.release().await.err(),
        Some(WriterError::SyncLeaseLost)
    );
    let (store, namespace) = namespace_store(&config).unwrap();
    let path = Path::from(format!("{namespace}/cursors/released-members.json"));
    let stored: CursorState = fyrr_reader::storage::read_contract(store.as_ref(), &path)
        .await
        .unwrap();
    let held = second.state().await.unwrap().lease.unwrap();
    assert_eq!(stored.lease.as_ref(), Some(&held));
    assert_eq!(acquire().await.err(), Some(WriterError::SyncBusy));
    second.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A publication, which writes no new expiry, does not move the instant the local
/// guard counts from: the lease ends a TTL after its acquisition.
#[tokio::test(start_paused = true)]
async fn a_publication_does_not_extend_the_namespace_lease_on_local_storage() {
    let (config, root) = local_config("publication-guard");
    put_head(&config).await;
    let begun = tokio::time::Instant::now();
    let lease = LeaseGuard::acquire(&config).await.unwrap();
    tokio::time::sleep(lease.ttl / 2).await;
    lease.publish(lease.head().await.unwrap()).await.unwrap();
    tokio::time::sleep_until(begun + lease.ttl - Duration::from_millis(1)).await;
    assert!(lease.head().await.is_ok());
    tokio::time::sleep_until(begun + lease.ttl).await;
    assert_eq!(lease.head().await.err(), Some(WriterError::LeaseLost));
    std::fs::remove_dir_all(root).unwrap();
}

/// A cursor that replaces a lost one is written under the namespace lease. Its writes
/// are answered 20 s late, and at 30 s another process takes that lease over, so the
/// release after the cursor write fails: the acquisition answers that failure and gives
/// the cursor lease it took back, so that the next one takes it.
#[tokio::test(start_paused = true)]
async fn a_cursor_lease_whose_namespace_release_fails_is_given_back_on_local_storage() {
    use crate::sync_lease::CursorLease;
    use fyrr_core::connector::SyncKind;
    let (config, root) = local_config("failed-namespace-release");
    put_head(&config).await;
    let (source, kind) = ("replaced", SyncKind::Members);
    let id = fyrr_core::envelope::leased_envelope_id(
        &config.namespace.name,
        source,
        kind,
        1,
        0,
        None,
        0,
    );
    rewrite(&config, "head.json", |head| {
        head["rejected_envelope_ids"] = serde_json::json!([id]);
    })
    .await;
    let other = async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        lapse(&config, "head.json").await;
        LeaseGuard::acquire(&config).await
    };
    let late = Duration::from_secs(20);
    let (taken, other) = tokio::join!(
        answered_late(late, CursorLease::acquire(&config, source, kind)),
        other
    );
    let other = other.unwrap();
    assert_eq!(taken.err(), Some(WriterError::LeaseLost));
    let next = CursorLease::acquire(&config, source, kind).await;
    assert!(next.is_ok(), "{:?}", next.err());
    other.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A renewal that storage refuses ends the lease where it failed, not a TTL after
/// the last write: another process changed the stored cursor, so its holder can
/// neither read nor write it from then on. The namespace lease ends there too.
#[tokio::test(start_paused = true)]
async fn a_refused_renewal_ends_the_lease_at_once_on_local_storage() {
    use crate::sync_lease::CursorLease;
    use fyrr_core::connector::SyncKind;
    let (config, root) = local_config("refused-renewal");
    put_head(&config).await;
    let moment = Duration::from_millis(1);
    let ttl = fyrr_reader::storage::lease_ttl();
    let cursor = CursorLease::acquire(&config, "refused", SyncKind::Members)
        .await
        .unwrap();
    let state = cursor.state().await.unwrap();
    let begun = tokio::time::Instant::now();
    let renewal = cursor.keepalive();
    rewrite(&config, "cursors/refused-members.json", |cursor| {
        cursor["cursor"] = serde_json::json!("changed by another process");
    })
    .await;
    tokio::time::sleep_until(begun + ttl / 3 + moment).await;
    renewal.stop().await.unwrap();
    // Two thirds of the TTL are left of the expiry the acquisition wrote.
    assert_eq!(cursor.state().await.err(), Some(WriterError::SyncLeaseLost));
    assert_eq!(
        cursor.write(state).await.err(),
        Some(WriterError::SyncLeaseLost)
    );

    let namespace = LeaseGuard::acquire(&config).await.unwrap();
    let begun = tokio::time::Instant::now();
    let renewal = namespace.keepalive();
    rewrite(&config, "head.json", |head| {
        head["rejected_envelope_ids"] = serde_json::json!([]);
    })
    .await;
    tokio::time::sleep_until(begun + namespace.ttl / 3 + moment).await;
    renewal.stop().await.unwrap();
    assert_eq!(namespace.head().await.err(), Some(WriterError::LeaseLost));
    std::fs::remove_dir_all(root).unwrap();
}

/// A holder whose lease another process took over, while its own clock still
/// counts it as held, finds out from storage: it is not held there, and its
/// release is refused and leaves the new holder's lease as it was.
#[tokio::test(start_paused = true)]
async fn a_lease_taken_over_is_not_held_in_storage_nor_released_on_local_storage() {
    let (config, root) = local_config("taken-over");
    put_head(&config).await;
    let first = LeaseGuard::acquire(&config).await.unwrap();
    lapse(&config, "head.json").await;
    let second = LeaseGuard::acquire(&config).await.unwrap();
    assert_eq!(second.holder().epoch, first.holder().epoch + 1);
    assert!(first.head().await.is_ok());
    assert_eq!(
        first.held_in_storage().await.err(),
        Some(WriterError::LeaseLost)
    );
    assert_eq!(first.release().await.err(), Some(WriterError::LeaseLost));
    let (store, namespace) = namespace_store(&config).unwrap();
    let stored: ServingHead =
        fyrr_reader::storage::read_contract(store.as_ref(), &namespace.join("head.json"))
            .await
            .unwrap();
    let lease = stored.lease.unwrap();
    assert_eq!(
        (&lease.holder, lease.epoch),
        (&second.holder().holder, second.holder().epoch)
    );
    assert!(lease.expires_at > fyrr_core::clock::now(), "given back");
    assert!(second.held_in_storage().await.is_ok());
    second.release().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A lease at the last epoch is refused a takeover, not wrapped to an epoch that
/// a former holder may still hold.
#[test]
fn a_lease_at_its_last_epoch_is_not_taken_over() {
    let now = fyrr_core::clock::now();
    let held = Lease {
        holder: "holder".into(),
        epoch: u64::MAX,
        expires_at: now,
    };
    assert_eq!(
        new_lease(Some(&held), now, Duration::from_secs(1), b"seed").unwrap_err(),
        WriterError::LeaseEpochOverflow
    );
    let previous = Lease {
        epoch: u64::MAX - 1,
        ..held
    };
    let taken = new_lease(Some(&previous), now, Duration::from_secs(1), b"seed").unwrap();
    assert_eq!(taken.epoch, u64::MAX);
}

/// A head that names another namespace is not this one's: no lease is taken on it.
#[tokio::test]
async fn a_head_of_another_namespace_is_not_leased() {
    let (config, root) = created("head-namespace").await;
    let (store, namespace) = namespace_store(&config).unwrap();
    let path = namespace.join("head.json");
    let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut head: ServingHead = fyrr_core::parse_contract(&stored).unwrap();
    head.namespace = "other".into();
    store
        .put(&path, fyrr_core::write_contract(&head).into())
        .await
        .unwrap();
    assert_eq!(
        LeaseGuard::acquire(&config).await.err(),
        Some(WriterError::PublicationNamespaceInvalid)
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Taking the lease forgets what this process recorded under the namespace's
/// dataset, as another process may have written the same paths since: a stale
/// digest is never taken for them. What it recorded elsewhere stays.
#[tokio::test]
async fn taking_the_lease_forgets_the_recorded_files_of_its_dataset() {
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    fyrr_reader::storage::written::enable();
    let recorded = async |config: &Config| {
        let schema =
            std::sync::Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, false)]));
        let ids = std::sync::Arc::new(Int32Array::from(vec![1, 2]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids]).unwrap();
        let uri = fyrr_reader::storage::dataset_uri(config);
        let params = lance::dataset::WriteParams {
            store_params: Some(fyrr_reader::storage::native_store_params(None)),
            ..Default::default()
        };
        let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
        lance::Dataset::write(reader, &uri, Some(params))
            .await
            .unwrap();
        let mut keys = Vec::new();
        let mut pending = vec![std::path::PathBuf::from(
            uri.strip_prefix("file-object-store://").unwrap(),
        )];
        while let Some(directory) = pending.pop() {
            for entry in std::fs::read_dir(directory).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    pending.push(path);
                } else {
                    keys.push(path.to_str().unwrap().trim_start_matches('/').to_owned());
                }
            }
        }
        assert!(!keys.is_empty());
        keys
    };
    let ((leased, leased_root), (other, other_root)) = (
        local_config("forgets-leased"),
        local_config("forgets-other"),
    );
    put_head(&leased).await;
    let (leased_keys, other_keys) = (recorded(&leased).await, recorded(&other).await);
    LeaseGuard::acquire(&leased).await.unwrap();
    for key in leased_keys {
        assert!(fyrr_reader::storage::written::take(&key).is_none(), "{key}");
    }
    for key in other_keys {
        assert!(fyrr_reader::storage::written::take(&key).is_some(), "{key}");
    }
    std::fs::remove_dir_all(leased_root).unwrap();
    std::fs::remove_dir_all(other_root).unwrap();
}

/// A dataset at `uri` with a B-tree index of several files, and that index's
/// segment as Lance has it when it names none of them (`files` is `None`): it
/// lists them at every commit, so only a listing that failed leaves it so.
pub(crate) async fn unnamed_index(
    uri: &str,
) -> (lance::Dataset, lance::table::format::IndexMetadata) {
    use arrow_array::{Int32Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::DatasetIndexExt;
    let schema = std::sync::Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
    let rows = std::sync::Arc::new(Int32Array::from_iter_values(0..1000));
    let rows = RecordBatch::try_new(schema.clone(), vec![rows]).unwrap();
    let reader = RecordBatchIterator::new([Ok(rows)], schema);
    let mut dataset = lance::Dataset::write(reader, uri, None).await.unwrap();
    let params = lance_index::scalar::ScalarIndexParams::default();
    let btree = lance_index::IndexType::BTree;
    dataset
        .create_index(&["n"], btree, None, &params, false)
        .await
        .unwrap();
    let named = dataset.load_indices().await.unwrap()[0].clone();
    assert!(named.files.as_ref().is_some_and(|files| files.len() > 1));
    let unnamed = lance::table::format::IndexMetadata {
        files: None,
        ..named
    };
    (dataset, unnamed)
}
