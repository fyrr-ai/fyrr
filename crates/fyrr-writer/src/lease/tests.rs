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
            let head = state.head.clone();
            let written = guard.write(&mut state, head, HeadWriteStage::Renew).await;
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

/// Of a lease whose renewals a test waits for: one every second.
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
