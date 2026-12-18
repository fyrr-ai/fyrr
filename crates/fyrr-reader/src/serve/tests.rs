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
            reply: Reply::Mcp(reply, 0),
            access: RequestAccess::Stdio,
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

/// The 75 rows nearest `vector` by an exact scan of the rows the reader's
/// last request selected, as `(row ID, root ID, distance)`, nearest first.
/// Fails when the 75th and 76th rows tie: the two copies of one text could
/// then fall on either side of the reader's own 75 and its recall at 75
/// would not have one answer.
async fn reference_rows(reader: &PreparedReader, vector: &[f32]) -> Vec<(u64, String, f32)> {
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
    scan.nearest("vector", &query, 76)
        .unwrap()
        .use_index(false)
        .distance_metric(lance_linalg::distance::DistanceType::Cosine)
        .with_row_id()
        .filter(&reader.request_predicate().unwrap())
        .unwrap()
        .prefilter(true)
        .with_row_id_prefilter(reader.selected_rows().as_ref().clone());
    scan.project(&["_rowid", "root_id", "_distance"]).unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    let ids = crate::search::ids(&batch).unwrap();
    let distances = batch
        .column_by_name("_distance")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::Float32Array>()
        .unwrap();
    let mut rows: Vec<_> = crate::search::strings(&batch, "root_id")
        .unwrap()
        .iter()
        .enumerate()
        .map(|(i, root)| (ids.value(i), root.unwrap().to_owned(), distances.value(i)))
        .collect();
    if rows.len() == 76 {
        assert!(
            rows[74].2 < rows[75].2,
            "rows 75 and 76 tie at {}",
            rows[74].2
        );
    }
    rows.truncate(75);
    rows
}

/// `POST /recall` reports the mean recall that this test computes from
/// the same stored vectors and the reader's dense search, against an exact
/// scan of its own, on a fixture whose index loses rows: once over every
/// row and once under a filter that removes the ten nearest rows of the
/// first sample. The fixture holds two copies of one text, so exact
/// distances tie (docs/operations.md, Vector recall).
#[tokio::test]
#[ignore = "real publication supplied by dense_path::embedding"]
async fn recall_matches_an_exact_reference_of_the_test() {
    const COUNT: usize = 50;
    let config = fyrr_core::config::load(std::path::Path::new(
        &std::env::var("FYRR_TEST_RECALL_CONFIG").unwrap(),
    ))
    .unwrap()
    .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    // Every reference below is one query for 75 rows: Lance's serial
    // flat-KNN loop, which leaves at most one distance job when dropped.
    reader.test_hooks.recall_plan.store(true, Ordering::SeqCst);
    assert_eq!(
        reader.published().settings().dense_metric,
        fyrr_core::config::DenseMetric::Cosine
    );
    let mut filter = Value::Null;
    let mut excluded = Vec::new();
    for filtered in [false, true] {
        let args: RecallInput =
            serde_json::from_value(json!({"count": COUNT, "filter": filter})).unwrap();
        let output = reader.recall(&args, None).await.unwrap();
        // `recall` ends its request; select its rows again for the searches below.
        reader
            .apply_filters(args.filter.as_ref(), None)
            .await
            .unwrap();
        assert_eq!(reader.selected_rows().max_len(), Some(output.rows));
        // The first rows of the selection, in storage order, as `recall` samples.
        let mut scan = reader.dataset.scan();
        scan.project(&["vector"])
            .unwrap()
            .filter(&reader.request_predicate().unwrap())
            .unwrap()
            .limit(Some(COUNT as i64), None)
            .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        let vectors = batch
            .column_by_name("vector")
            .unwrap()
            .as_any()
            .downcast_ref::<arrow_array::FixedSizeListArray>()
            .unwrap();
        assert_eq!(arrow_array::Array::len(vectors), COUNT);
        let (mut at_10, mut at_75) = (Vec::new(), Vec::new());
        let mut nearest_roots = Vec::new();
        for row in 0..COUNT {
            let vector = crate::embedding::stored_values(&*vectors.value(row)).unwrap();
            let (approximate, by_index) = reader
                .dense_traced(&vector, 75, false, None, &mut Default::default())
                .await
                .unwrap();
            let approximate = approximate.keys().unwrap();
            assert!(by_index);
            let exact = reference_rows(&reader, &vector).await;
            assert_eq!(exact.len(), 75);
            assert!(exact.iter().all(|(_, root, _)| !excluded.contains(root)));
            if row == 0 {
                nearest_roots = exact[..10]
                    .iter()
                    .map(|(_, root, _)| root.clone())
                    .collect();
            }
            let distance_of = |row: u64| {
                exact
                    .iter()
                    .find(|(id, _, _)| *id == row)
                    .map(|(_, _, distance)| *distance)
            };
            // Rank 75: the IDs both answers share.
            let shared = approximate
                .iter()
                .filter(|candidate| distance_of(candidate.row_id).is_some())
                .count();
            at_75.push(shared as f64 / 75.0);
            // Rank 10: rows closer than the tenth exact distance, then rows
            // at that distance, which fill only the places left. A row the
            // 75 exact IDs leave out is at it when they end on it too.
            let boundary = exact[9].2;
            let closer_places = exact.iter().filter(|(_, _, d)| *d < boundary).count();
            let (mut closer, mut tied) = (0, 0);
            for candidate in &approximate[..10] {
                match distance_of(candidate.row_id) {
                    Some(d) if d < boundary => closer += 1,
                    Some(d) if d == boundary => tied += 1,
                    Some(_) => {}
                    None if exact[74].2 == boundary && -candidate.score == f64::from(boundary) => {
                        tied += 1;
                    }
                    None => {}
                }
            }
            at_10.push((closer + tied.min(10 - closer_places)) as f64 / 10.0);
        }
        assert!(
            at_75.iter().any(|recall| *recall < 1.0),
            "the fixture's index must lose a row of one sample (filtered: {filtered})"
        );
        let mean = |values: &[f64]| values.iter().sum::<f64>() / values.len() as f64;
        assert_eq!(output.samples as usize, COUNT);
        assert!(output.approximate);
        for (reported, expected) in [
            (output.recall_at_10, mean(&at_10)),
            (output.recall_at_75, mean(&at_75)),
        ] {
            assert!(
                (reported.unwrap() - expected).abs() < 1e-12,
                "filtered {filtered}: reported {reported:?}, exact reference {expected}"
            );
        }
        filter = json!({"field": "root_id", "op": "not_in", "value": nearest_roots});
        excluded = nearest_roots;
    }
}

#[tokio::test]
#[ignore = "real publication supplied by dense_path::embedding"]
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
#[ignore = "real publication supplied by dense_path::embedding"]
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
    let admitted = Arc::new(tokio::sync::Semaphore::new(2));
    let helpers = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let slot = || {
        ExecutionSlot::new(
            pool.clone(),
            admitted.clone(),
            1,
            helpers.clone(),
            Arc::default(),
            pool.clone().try_acquire_owned().unwrap(),
        )
    };
    // The provider answers while the lane still runs.
    let early = slot();
    assert_eq!(early.demand(), (1, 1));
    let _queued = admitted.clone().try_acquire_many_owned(2).unwrap();
    assert_eq!(early.demand(), (2, 1));
    drop(_queued);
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
        access: RequestAccess::Authenticated(subject.clone()),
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
        crate::serve::RequestAccess::Authenticated(subject.clone()),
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
