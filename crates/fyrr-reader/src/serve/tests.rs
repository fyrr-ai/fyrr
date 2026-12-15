use super::*;
use std::sync::atomic::Ordering;

#[path = "tests/embedding.rs"]
mod embedding;
#[path = "tests/generations.rs"]
mod generations;

async fn reader() -> (PreparedReader, QueryRequest, Vec<f32>) {
    let config = fyrr_core::config::load(std::path::Path::new(
        &std::env::var("FYRR_TEST_RECALL_CONFIG").unwrap(),
    ))
    .unwrap()
    .config;
    let query = std::env::var("FYRR_TEST_RECALL_QUERY").unwrap();
    let (args, vector) = query_of(&config.embedding, &query).await;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    assert_eq!(
        reader.generation_state,
        crate::generation::GenerationState::WarmReady
    );
    (reader, args, vector)
}
/// The search of `query` for one hit, and its vector as the namespace's
/// provider embeds it.
async fn query_of(
    config: &fyrr_core::config::EmbeddingConfig,
    query: &str,
) -> (QueryRequest, Vec<f32>) {
    let client = crate::embedding::EmbeddingClient::new(config, None).unwrap();
    let vector = client
        .embed(
            &[query],
            crate::embedding::Role::Query,
            &mut Default::default(),
        )
        .await
        .unwrap()
        .remove(0);
    let args = serde_json::from_value(json!({"query":query,"limit":1})).unwrap();
    (args, vector)
}
async fn enqueue(
    service: &McpService,
    request: ToolCall,
    cancelled: bool,
) -> oneshot::Receiver<CallToolResult> {
    let token = CancellationToken::new();
    if cancelled {
        token.cancel();
    }
    submit(service, request, Duration::from_secs(10), &token).await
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
    let permit = Arc::new(service.slots.clone().try_acquire_owned().unwrap());
    let (reply, receiver) = oneshot::channel();
    let now = Instant::now();
    service
        .sender
        .send(Job {
            request,
            reply,
            sent: crate::response_budget::Sent::Mcp,
            subject: None,
            _permit: permit,
            response_claims: Arc::default(),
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
async fn search(service: &McpService, args: &QueryRequest) {
    let reply = enqueue(service, ToolCall::Search(Box::new(args.clone())), false)
        .await
        .await
        .unwrap();
    assert_ne!(
        reply.is_error,
        Some(true),
        "tool error code: {}",
        reply
            .structured_content
            .as_ref()
            .map_or(Value::Null, |value| value["code"].clone())
    );
}
async fn hundred(service: &McpService, args: &QueryRequest) {
    for _ in 0..100 {
        search(service, args).await;
    }
}
async fn event(events: &mut tokio::sync::broadcast::Receiver<Value>, key: &str) -> Value {
    loop {
        let event = tokio::time::timeout(Duration::from_secs(30), events.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(event.as_object().unwrap().values().all(Value::is_number));
        if event.get(key).is_some() {
            return event;
        }
    }
}
/// Root ids of the dense candidates `search` ranks, nearest first.
async fn dense_roots(reader: &mut PreparedReader, args: &QueryRequest) -> Vec<String> {
    reader.record_stages();
    reader.search(args).await.unwrap();
    let stages = reader.take_stages().unwrap();
    let dense = stages["dense"].as_array().unwrap();
    assert_eq!(dense.len(), 75);
    assert!(dense.iter().all(|row| row[0] == "allowed"));
    dense
        .iter()
        .map(|row| row[1].as_str().unwrap().to_owned())
        .collect()
}
async fn reference_rows(
    reader: &PreparedReader,
    vector: &[f32],
    rows: usize,
) -> Vec<(String, f32)> {
    let mut scan = reader.dataset.scan();
    let query = arrow_array::FixedSizeListArray::new(
        Arc::new(arrow_schema::Field::new(
            "item",
            arrow_schema::DataType::Float32,
            false,
        )),
        i32::try_from(vector.len()).unwrap(),
        Arc::new(arrow_array::Float32Array::from(vector.to_vec())),
        None,
    );
    scan.nearest("vector", &query, rows)
        .unwrap()
        .use_index(false)
        .distance_metric(lance_linalg::distance::DistanceType::Cosine)
        .filter(&reader.request_predicate().unwrap())
        .unwrap()
        .prefilter(true)
        .with_row_id_prefilter(reader.rows.eligible().as_ref().clone());
    scan.project(&["root_id", "_distance"]).unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    let distances = batch
        .column_by_name("_distance")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Float32Array>()
        .unwrap();
    crate::search::strings(&batch, "root_id")
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, root)| (root.unwrap().to_owned(), distances.value(i)))
        .collect()
}

#[tokio::test]
#[ignore = "real S3 publication supplied by the sampler fixture"]
async fn recall_sampler_cadence_poor_ann_and_same_filtered_reference() {
    let (mut reader, args, _) = reader().await;
    // `k == 75` compares the sets; a smaller `k` compares by distance, so ties
    // at the cutoff count as found.
    let recall = |approximate: &[String], reference: &[(String, f32)], k: usize| {
        approximate[..k]
            .iter()
            .filter(|root| {
                reference.iter().any(|(exact, distance)| {
                    exact == *root && (k == 75 || *distance <= reference[k - 1].1)
                })
            })
            .count() as f64
            / k as f64
    };
    // The filtered index path probes until it has seen as many selected rows
    // as an unfiltered query, so recall on this fixture is high but the
    // RaBitQ shortlist still loses rows. The measured recall below only
    // proves something if it is not trivially 1. The index is trained anew
    // with each fixture, so one query may find all its rows (#399 N128): the
    // first of eight queries that does not is the one measured.
    let base = args.search.query.clone().unwrap();
    let mut found = Vec::new();
    let mut measured = None;
    for n in 0..8 {
        let query = if n == 0 {
            base.clone()
        } else {
            format!("{base} {n}")
        };
        let (args, vector) = query_of(reader.published().embedding(), &query).await;
        // The exact order of the subject's rows: 75 for the plain request, and
        // ten more for the request that excludes the ten nearest.
        let exact = reference_rows(&reader, &vector, 85).await;
        assert_eq!(exact.len(), 85);
        let approximate = dense_roots(&mut reader, &args).await;
        let at_75 = recall(&approximate, &exact[..75], 75);
        found.push(at_75);
        if at_75 < 1.0 {
            measured = Some((args, exact, approximate));
            break;
        }
    }
    let Some((args, exact, approximate)) = measured else {
        panic!("fixture must have imperfect ANN recall for one of eight queries: {found:?}");
    };
    let reference = &exact[..75];
    // The same request excluding the ten nearest: its reference is the same
    // filtered scan, so the sampler must measure against `exact[10..]`.
    let excluded: Vec<_> = exact[..10]
        .iter()
        .map(|(root, _)| json!({"source_id":"allowed","root_id":root}))
        .collect();
    let filtered: QueryRequest = serde_json::from_value(
        json!({"query":args.search.query,"limit":1,"sources":["allowed"],"exclude":excluded}),
    )
    .unwrap();
    let filtered_approximate = dense_roots(&mut reader, &filtered).await;
    assert!(
        exact[..10]
            .iter()
            .all(|(root, _)| !filtered_approximate.contains(root)),
        "an excluded root was returned"
    );
    let service = start(reader).await.unwrap();
    let mut events = service.sample_events.subscribe();
    for _ in 0..99 {
        search(&service, &args).await;
    }
    let cancelled = enqueue(&service, ToolCall::Search(Box::new(args.clone())), true)
        .await
        .await
        .unwrap();
    assert_eq!(cancelled.structured_content.unwrap()["code"], "cancelled");
    let lexical: QueryRequest =
        serde_json::from_value(json!({"query":"uncached-lexical-only","limit":1})).unwrap();
    search(&service, &lexical).await;
    let listing: QueryRequest =
        serde_json::from_value(json!({"sources":["allowed"],"order":"updated_at","limit":1}))
            .unwrap();
    search(&service, &listing).await;
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    search(&service, &args).await;
    let measured = event(&mut events, "recall_at_75").await;
    assert_eq!(measured["recall_successful"], 100);
    assert_eq!(measured["recall_selected"], 1);
    assert_eq!(measured["recall_completed"], 1);
    assert_eq!(measured["recall_coverage"], 0.01);
    for (key, k) in [("recall_at_10", 10), ("recall_at_75", 75)] {
        let expected = recall(&approximate, reference, k);
        assert!((measured[key].as_f64().unwrap() - expected).abs() < 1e-12);
    }
    hundred(&service, &filtered).await;
    let measured = event(&mut events, "recall_at_75").await;
    assert_eq!(measured["recall_successful"], 200);
    assert_eq!(measured["recall_completed"], 2);
    for (key, k) in [("recall_at_10", 10), ("recall_at_75", 75)] {
        let expected = recall(&filtered_approximate, &exact[10..], k);
        assert!((measured[key].as_f64().unwrap() - expected).abs() < 1e-12);
    }
}

#[tokio::test]
#[ignore = "real S3 publication supplied by the sampler fixture"]
async fn recall_sampler_cancellation_during_native_scan_leaves_foreground_work() {
    let (reader, args, _) = reader().await;
    let hooks = reader.test_hooks.clone();
    let read = reader.mirror.sample_read();
    hooks.sample_plan.store(true, Ordering::SeqCst);
    let service = start(reader).await.unwrap();
    let mut events = service.sample_events.subscribe();
    for _ in 0..99 {
        search(&service, &args).await;
    }
    // Finish dense foreground I/O before arming the one-shot read boundary.
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let hundredth = enqueue(&service, ToolCall::Search(Box::new(args.clone())), false).await;
    hooks.completion.entered.notified().await;
    read.enabled.store(true, Ordering::SeqCst);
    hooks.completion.enabled.store(false, Ordering::SeqCst);
    hooks.completion.release.add_permits(1);
    assert_ne!(hundredth.await.unwrap().is_error, Some(true));
    let started = event(&mut events, "recall_started").await;
    assert_eq!(started["recall_selected"], 1);
    tokio::time::timeout(Duration::from_secs(30), read.entered.notified())
        .await
        .unwrap();
    // The native flat scan is held at a data read, before it can finish.
    // Keep that read held while foreground work completes.
    let listing: QueryRequest =
        serde_json::from_value(json!({"sources":["allowed"],"order":"updated_at","limit":1}))
            .unwrap();
    let foreground = enqueue(&service, ToolCall::Search(Box::new(listing)), false).await;
    let skipped = event(&mut events, "recall_skip_cancelled").await;
    assert_eq!(skipped["recall_selected"], 1);
    assert_eq!(skipped["recall_completed"], 0);
    assert!(skipped.get("recall_at_10").is_none());
    assert!(skipped.get("recall_at_75").is_none());
    assert_ne!(foreground.await.unwrap().is_error, Some(true));
    assert_eq!(read.release.available_permits(), 0);
    assert!(matches!(
        events.try_recv(),
        Err(tokio::sync::broadcast::error::TryRecvError::Empty)
    ));
    read.release.add_permits(1);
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
        let reply = enqueue(&service, ToolCall::Report, false).await;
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

/// A job of `subject` with a transport permit of its own.
fn job_of(
    subject: &crate::auth::AuthenticatedSubject,
    request: ToolCall,
) -> (Job, oneshot::Receiver<Result<Value>>) {
    let permit = Arc::new(
        Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap(),
    );
    let (reply, receiver) = oneshot::channel();
    let now = Instant::now();
    let job = Job {
        request,
        reply,
        sent: crate::response_budget::Sent::Json,
        subject: Some(subject.clone()),
        _permit: permit,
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
