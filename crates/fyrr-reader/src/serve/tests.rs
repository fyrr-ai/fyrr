use super::*;
use std::sync::atomic::Ordering;

mod embedding;
mod generations;

async fn enqueue(service: &McpService, request: ToolCall) -> oneshot::Receiver<CallToolResult> {
    submit(
        service,
        request,
        Duration::from_secs(10),
        &CancellationToken::new(),
    )
    .await
}
/// Sends `request` to the scheduler with `deadline`, cancelled by `token`.
async fn submit(
    service: &McpService,
    request: ToolCall,
    deadline: Duration,
    token: &CancellationToken,
) -> oneshot::Receiver<CallToolResult> {
    if let ToolCall::Search(args) = &request {
        args.validate().unwrap();
    }
    let response_claims = ResponseClaims::reserved(service);
    let (reply, receiver) = oneshot::channel();
    let now = Instant::now();
    service
        .sender
        .send(Job {
            request,
            reply: Reply::Mcp(reply),
            subject: None,
            response_claims,
            strong: false,
            queued: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            timing: RequestTiming {
                arrived: now,
                deadline: now + deadline,
                cancelled: token.clone(),
            },
        })
        .await
        .unwrap();
    tool_results(receiver)
}

#[tokio::test]
#[ignore = "real S3 publication supplied by the sampler fixture"]
async fn warming_waits_for_a_pin_that_outlives_its_request() {
    let mut config = fyrr_core::config::load(std::path::Path::new(
        &std::env::var("FYRR_TEST_RECALL_CONFIG").unwrap(),
    ))
    .unwrap()
    .config;
    // An empty mirror, so that warming has files to download.
    let mirror = std::env::temp_dir().join(format!("fyrr-warming-pin-{}", std::process::id()));
    config.reader.mirror_path = Some(mirror.to_string_lossy().into_owned());
    let reader = PreparedReader::open(&config).await.unwrap();
    let lease = reader.generation.publication.mirror_pin.clone();
    let hooks = reader.test_hooks.clone();
    hooks.cache_warming.enabled.store(true, Ordering::SeqCst);
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let service = start(reader).await.unwrap();
    let exercise = async {
        hooks.cache_warming.entered.notified().await;
        // A request runs, and a pin outlives it, as excerpt work can.
        let reply = enqueue(&service, ToolCall::Report).await;
        hooks.completion.entered.notified().await;
        let residue = lease.request().unwrap();
        hooks.cache_warming.release.add_permits(1);
        hooks.warming_busy.notified().await;
        hooks.completion.release.add_permits(1);
        reply.await.unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(2),
                hooks.cache_warming.entered.notified()
            )
            .await
            .is_err(),
            "warming started again while a pin was held"
        );
        drop(residue);
        hooks.cache_warming.entered.notified().await;
        hooks.cache_warming.enabled.store(false, Ordering::SeqCst);
        hooks.cache_warming.release.add_permits(1);
        while service.publication().await["warm_ready"] != true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(45), exercise)
        .await
        .unwrap();
    let _ = std::fs::remove_dir_all(mirror);
}

/// Warming never clears a failed version check: a warm-up that ends after a
/// check failed leaves readiness to the next check.
#[tokio::test]
#[ignore = "real S3 publication supplied by the sampler fixture"]
async fn warming_keeps_a_failed_check() {
    let mut config = fyrr_core::config::load(std::path::Path::new(
        &std::env::var("FYRR_TEST_RECALL_CONFIG").unwrap(),
    ))
    .unwrap()
    .config;
    // An empty mirror, so that warming has files to download, and checks as
    // rare as they get, so that no check ends while the warm-up does.
    let mirror = std::env::temp_dir().join(format!("fyrr-warming-check-{}", std::process::id()));
    config.reader.mirror_path = Some(mirror.to_string_lossy().into_owned());
    config.reader.version_check_interval = fyrr_core::units::ConfigDuration::from_secs(30);
    let reader = PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    hooks.cache_warming.enabled.store(true, Ordering::SeqCst);
    let service = start(reader).await.unwrap();
    let exercise = async {
        hooks.cache_warming.entered.notified().await;
        // As a version check that failed meanwhile records it.
        service.publication.write().await.check_failed = true;
        hooks.cache_warming.enabled.store(false, Ordering::SeqCst);
        hooks.cache_warming.release.add_permits(1);
        while service.publication().await["warm_ready"] != true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            service.check_failed().await,
            "warming cleared a failed check"
        );
    };
    tokio::time::timeout(Duration::from_secs(45), exercise)
        .await
        .unwrap();
    let _ = std::fs::remove_dir_all(mirror);
}

/// A request whose provider answers while its lexical lane still runs keeps
/// its native slot. One still waiting when the lane ends gives the slot up,
/// and waits for one when the provider has answered.
#[tokio::test]
async fn a_provider_that_answers_before_the_lexical_lane_ends_keeps_the_slot() {
    let pool = Arc::new(tokio::sync::Semaphore::new(1));
    let slot = || {
        ExecutionSlot::new(
            pool.clone(),
            Arc::default(),
            pool.clone().try_acquire_owned().unwrap(),
        )
    };
    // The provider answers while the lane still runs.
    let early = slot();
    let (_running, mut lane) = tokio::sync::oneshot::channel::<()>();
    let (ended, ()) = ExecutionSlot::wait_beside(Some(&early), &mut lane, async {})
        .await
        .unwrap();
    assert!(ended.is_none());
    assert!(early.held());
    // If both are ready on the same poll, the provider still wins.
    let mut done = std::future::ready(());
    let (ended, ()) = ExecutionSlot::wait_beside(Some(&early), &mut done, async {})
        .await
        .unwrap();
    assert!(ended.is_none() && early.held());
    drop(early);

    // The lane ends while the provider is still waited for.
    let late = slot();
    let (answer, provider) = tokio::sync::oneshot::channel::<()>();
    let mut lane = std::future::ready(());
    let mut waiting = Box::pin(ExecutionSlot::wait_beside(Some(&late), &mut lane, provider));
    assert!(futures::FutureExt::now_or_never(&mut waiting).is_none());
    assert!(!late.held());
    let taken = pool.clone().try_acquire_owned().unwrap();
    answer.send(()).unwrap();
    assert!(futures::FutureExt::now_or_never(&mut waiting).is_none());
    drop(taken);
    let (ended, _) = waiting.await.unwrap();
    assert!(ended.is_some());
    assert!(late.held());
}

/// The publication fixture served warm at a concurrency of 1, without live
/// embeddings, and a subject that may search it.
///
/// `hold_warming`: the first warming waits at its start, before its
/// generation's reservation takes the warm state; the helper returns once it
/// does. Otherwise it returns once the namespace is warm.
async fn served_at_concurrency_one(
    hold_warming: bool,
) -> (
    McpService,
    Arc<TestHooks>,
    crate::auth::AuthenticatedSubject,
) {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = 1;
    config.embedding.reader_live = false;
    let reader = PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    let subject = crate::auth::AuthenticatedSubject {
        read_storage: false,
        key: std::env::var("FYRR_TEST_SCHEDULER_SUBJECT").unwrap(),
        identity: Some(reader.head.identity.clone()),
        api_key: None,
        expires: fyrr_core::clock::now().timestamp() + 600,
    };
    hooks
        .cache_warming
        .enabled
        .store(hold_warming, Ordering::SeqCst);
    let service = start(reader).await.unwrap();
    if hold_warming {
        tokio::time::timeout(
            Duration::from_secs(60),
            hooks.cache_warming.entered.notified(),
        )
        .await
        .expect("the reader starts warming");
        return (service, hooks, subject);
    }
    tokio::time::timeout(Duration::from_secs(60), async {
        while service.publication().await["warm_ready"] != true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reader warms its namespace");
    (service, hooks, subject)
}

fn exactneedle(deadline_ms: u64) -> ToolCall {
    ToolCall::Search(Box::new(
        serde_json::from_value(json!({
            "query":"exactneedle", "limit":1, "output":"metadata", "deadline_ms": deadline_ms
        }))
        .unwrap(),
    ))
}

/// A job of `subject` with its JSON response channel.
fn job_of(
    subject: &crate::auth::AuthenticatedSubject,
    request: ToolCall,
) -> (Job, oneshot::Receiver<Result<Vec<u8>>>) {
    let (reply, receiver) = oneshot::channel();
    let now = Instant::now();
    let job = Job {
        request,
        reply: Reply::Json(reply),
        subject: Some(subject.clone()),
        response_claims: Arc::default(),
        strong: false,
        queued: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        timing: RequestTiming {
            arrived: now,
            deadline: now + Duration::from_secs(60),
            cancelled: CancellationToken::new(),
        },
    };
    (job, receiver)
}

/// A request that waits in the channel, behind `cap` requests that wait for a
/// worker, is answered `DeadlineExceeded` when its deadline passes, not only
/// once one in front of it leaves (#399 N115). With a concurrency of 1, A's
/// answer is held on the one worker, B waits for it, and C, with a deadline
/// of 500 ms, waits in the channel behind B.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and an answer held past a queued request's deadline"]
async fn a_queued_request_is_answered_at_its_deadline_on_storage() {
    let (service, hooks, subject) = served_at_concurrency_one(false).await;
    let search = exactneedle;
    // A and B come in with admission slots of their own, so that C's is free.
    let send = |request: ToolCall| job_of(&subject, request);
    // Every answer is held once it is computed, until released.
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let (a, a_reply) = send(search(60_000));
    service.sender.send(a).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), hooks.completion.entered.notified())
        .await
        .expect("A is answered and held on the one worker");
    let (b, b_reply) = send(search(60_000));
    service.sender.send(b).await.unwrap();
    // B leaves the channel for the scheduler's pending requests.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let arrived = tokio::time::Instant::now();
    let c = service.call_json(
        search(500),
        Some(subject.clone()),
        arrived,
        Arc::default(),
        false,
    );
    let answered = tokio::time::timeout(Duration::from_secs(3), c).await;
    let waited = arrived.elapsed();
    hooks.completion.enabled.store(false, Ordering::SeqCst);
    hooks.completion.release.add_permits(2);
    assert_eq!(
        answered.expect("C is answered while A's answer is still held"),
        Err(DeadlineExceeded)
    );
    assert!(waited < Duration::from_secs(2), "{waited:?}");
    assert!(a_reply.await.unwrap().is_ok());
    assert!(b_reply.await.unwrap().is_ok());
}

/// A finished request keeps its copy of the generation until the scheduler has
/// it back, also after its native slot and transport permit are free. With a
/// concurrency of 1, A's finished reader is held in its task while B comes
/// in: B waits for it, so that no more copies are alive than the generation's
/// memory reservation counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and a finished request held in its task"]
async fn a_finished_request_holds_its_copy_until_the_scheduler_has_it_on_storage() {
    let (service, hooks, subject) = served_at_concurrency_one(false).await;
    let send = |request: ToolCall| job_of(&subject, request);
    hooks.request_return.enabled.store(true, Ordering::SeqCst);
    let (a, a_reply) = send(exactneedle(60_000));
    service.sender.send(a).await.unwrap();
    tokio::time::timeout(
        Duration::from_secs(10),
        hooks.request_return.entered.notified(),
    )
    .await
    .expect("A finishes and is held in its task");
    assert!(a_reply.await.unwrap().is_ok());
    let (b, mut b_reply) = send(exactneedle(60_000));
    service.sender.send(b).await.unwrap();
    // B is pending, with the native slot and A's transport permit free: the
    // scheduler tries to dispatch it and finds A's copy still alive.
    tokio::time::timeout(Duration::from_secs(10), hooks.copy_waited.notified())
        .await
        .expect("B waits for a copy");
    assert!(
        matches!(
            b_reply.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ),
        "B ran beside A's copy"
    );
    hooks.request_return.release.add_permits(1);
    let b = tokio::time::timeout(Duration::from_secs(10), b_reply).await;
    assert!(
        b.expect("B is answered once A's copy is back")
            .unwrap()
            .is_ok()
    );
    assert_eq!(hooks.copies_max.load(Ordering::SeqCst), 1);
}

/// A warming copy counts among the copies of its generation for its whole life
/// so no more copies run than the reservation was taken for, and yields with
/// `Busy` when a foreground request needs its copy permit at concurrency 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and a warming held before its reservation"]
async fn a_warming_copy_counts_until_its_reservation_is_taken_on_storage() {
    let (service, hooks, subject) = served_at_concurrency_one(true).await;
    let (a, a_reply) = job_of(&subject, exactneedle(60_000));
    service.sender.send(a).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), hooks.warming_busy.notified())
        .await
        .expect("warming yields its copy permit to A");
    let a = tokio::time::timeout(Duration::from_secs(10), a_reply).await;
    assert!(
        a.expect("A is answered while cache_warming is still gated")
            .unwrap()
            .is_ok()
    );
    assert_eq!(hooks.copies_max.load(Ordering::SeqCst), 1);
    hooks.cache_warming.enabled.store(false, Ordering::SeqCst);
    hooks.cache_warming.release.add_permits(1);
    tokio::time::timeout(Duration::from_secs(30), async {
        while service.publication().await["warm_ready"] != true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("warming resumes and reaches warm_ready once A finishes");
}
