use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication, HTTP readiness and a failed native request task"]
async fn readiness_refuses_failed_scheduler_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = Some(1);
    config.embedding.reader_live = false;
    let reader = crate::search::PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    let subject = crate::auth::AuthenticatedSubject {
        read_storage: false,
        key: std::env::var("FYRR_TEST_SCHEDULER_SUBJECT").unwrap(),
        identity: Some(reader.head.identity.clone()),
        admitted: None,
        api_key: None,
        expires: fyrr_core::clock::now().timestamp() + 600,
    };
    let api_keys = crate::head_cache::HeadCache::for_file(&config, fyrr_storage::API_KEYS_FILE);
    let admission = Served::admission_of(&reader, api_keys.clone());
    let (process, budget) = (
        reader.namespace.config.clone(),
        reader.namespace.budget.clone(),
    );
    let service = crate::serve::start(reader).await.unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    config.reader.http.as_mut().unwrap().public_url = format!("{url}/mcp");
    let state = Arc::new(HttpState {
        audit: None,
        namespaces: Arc::new(Namespaces::new(
            process,
            budget,
            api_keys,
            Arc::new(Served {
                config: Arc::new(config.clone()),
                admission: admission.clone(),
                service: service.clone(),
                room_reply: None,
            }),
            tokio::sync::mpsc::unbounded_channel().0,
        )),
        admission,
        service: service.clone(),
        public: config
            .reader
            .http
            .as_ref()
            .unwrap()
            .public_url
            .parse()
            .unwrap(),
        auth: Some(crate::auth::Authenticator::new(&Arc::new(config.clone())).unwrap()),
        config: Arc::new(config),
        controls: Arc::new(Semaphore::new(MAX_CONTROLS_IN_FLIGHT)),
        control_limits: Arc::new(Mutex::new(ControlLimits {
            subjects: Windows::default(),
            tokens: Windows::default(),
            attempts: (Instant::now(), 0),
        })),
        limits: Arc::new(Mutex::new(Windows::default())),
        refresh: Arc::new(Mutex::new(None)),
    });
    let router = Router::new()
        .route("/readyz", get(readiness))
        .layer(middleware::from_fn_with_state(state.clone(), boundary))
        .with_state(state);
    // The reader's own loop serves the same router on a second listener: the
    // configured namespace's failed scheduler ends it with an error, as the
    // process then ends with a nonzero code.
    let accepting = tokio::spawn({
        let (router, scheduler) = (router.clone(), service.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        async move { accept(listener, router, None, None, &scheduler, None).await }
    });
    let server = tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .unwrap();
    let before = client.get(format!("{url}/readyz")).send().await.unwrap();
    assert_eq!(before.status(), StatusCode::OK);
    assert_eq!(
        before.json::<serde_json::Value>().await.unwrap()["ready"],
        true
    );
    hooks
        .native_work
        .enabled
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let mut reply = crate::serve::cache_test_enqueue(
        &service,
        crate::serve::ToolCall::Search(Box::new(
            serde_json::from_value(json!({
                "query":"exactneedle", "limit":1, "output":"metadata"
            }))
            .unwrap(),
        )),
        subject,
    )
    .await;
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            () = hooks.native_work.entered.notified() => {},
            response = &mut reply => panic!("request failed before native work: {response:?}"),
        }
    })
    .await
    .expect("the bound request reaches native work");
    // Closing the existing gate panics its parked request task, without a product panic knob.
    hooks.native_work.release.close();
    assert!(
        tokio::time::timeout(Duration::from_secs(10), reply)
            .await
            .unwrap()
            .is_err()
    );
    // A dropped reply observes the request panic, not the scheduler's handling
    // of its JoinError. Wait for admission to close at that recorded boundary.
    tokio::time::timeout(Duration::from_secs(10), hooks.scheduler_failed.notified())
        .await
        .expect("scheduler records the failed request and closes admission");
    let after = client.get(format!("{url}/readyz")).send().await.unwrap();
    assert_eq!(
        after.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "HTTP readiness must refuse service after the scheduler stops"
    );
    assert_eq!(
        after.json::<serde_json::Value>().await.unwrap()["ready"],
        false
    );
    assert!(
        tokio::time::timeout(Duration::from_secs(10), service.refresh())
            .await
            .unwrap()
            .is_err()
    );
    let ended = tokio::time::timeout(Duration::from_secs(30), accepting)
        .await
        .expect("the reader stops serving once its scheduler failed")
        .unwrap();
    assert_eq!(ended.err(), Some(ReaderError::TransportUnavailable));
    server.abort();
}

/// The first request of a valid subject whose permission computation outlasts
/// the deadline answers `deadline_exceeded`: its admission never finished, but
/// the rights it started under did not change. The next request binds again.
/// It is answered at its deadline, before the cleanup after its binding ends,
/// here held for its whole second (#399 N126): main answered once the cleanup
/// gave up, a second later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and a held first admission past the deadline"]
async fn a_first_admission_past_the_deadline_answers_deadline_exceeded_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = Some(1);
    config.embedding.reader_live = false;
    let reader = crate::search::PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    let subject = crate::auth::AuthenticatedSubject {
        read_storage: false,
        key: std::env::var("FYRR_TEST_SCHEDULER_SUBJECT").unwrap(),
        identity: Some(reader.head.identity.clone()),
        admitted: None,
        api_key: None,
        expires: fyrr_core::clock::now().timestamp() + 600,
    };
    let service = crate::serve::start(reader).await.unwrap();
    let search = |deadline_ms: Option<u32>| {
        crate::serve::ToolCall::Search(Box::new(
            serde_json::from_value(json!({
                "query":"exactneedle", "limit":1, "output":"metadata", "deadline_ms": deadline_ms
            }))
            .unwrap(),
        ))
    };
    // The scheduler checks the publication and warms the namespace when it
    // starts. A request queued behind that work on a busy host passed its
    // deadline before its admission began; once the namespace is warm, the
    // deadline passes while the admission is held.
    tokio::time::timeout(Duration::from_secs(60), async {
        while service.publication().await["warm_ready"] != true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reader warms its namespace");
    // The admission scan is held, and never released, past the deadline; so
    // is the cleanup after it.
    hooks
        .admission_scan
        .enabled
        .store(true, std::sync::atomic::Ordering::SeqCst);
    hooks
        .cleanup
        .enabled
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let sent = std::time::Instant::now();
    let mut reply = tokio::spawn({
        let (service, subject) = (service.clone(), subject.clone());
        let call = search(Some(1000));
        async move {
            service
                .call_json(
                    call,
                    crate::serve::RequestAccess::Authenticated(subject),
                    tokio::time::Instant::now(),
                    Arc::default(),
                    false,
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            () = hooks.admission_scan.entered.notified() => {},
            response = &mut reply => panic!("request ended before its admission: {response:?}"),
        }
    })
    .await
    .expect("the first request reaches its admission scan");
    let stopped = tokio::time::timeout(Duration::from_secs(10), reply)
        .await
        .unwrap()
        .unwrap();
    let answered = sent.elapsed();
    assert_eq!(stopped, Err(DeadlineExceeded));
    // An answer that waited for the held cleanup comes 2 s after the call at
    // the earliest.
    assert!(
        answered < Duration::from_millis(1700),
        "answered {answered:?} after the call"
    );
    let next = service.call_json(
        search(None),
        crate::serve::RequestAccess::Authenticated(subject),
        tokio::time::Instant::now(),
        Arc::default(),
        false,
    );
    let next = tokio::time::timeout(Duration::from_secs(30), next)
        .await
        .unwrap();
    assert!(next.is_ok(), "{next:?}");
    // With one worker the next request ran once the cleanup had ended.
    assert!(
        !hooks
            .cleanup
            .enabled
            .load(std::sync::atomic::Ordering::SeqCst)
    );
}

/// A request the scheduler has taken is answered by the scheduler, also once
/// its deadline passes: its caller answers it only while it still waits in
/// the channel (#399 N115). Here the answer, computed in time, is held after
/// the deadline; the caller waits for it instead of answering
/// `DeadlineExceeded` itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and an answer held past the deadline"]
async fn a_taken_request_is_answered_by_the_scheduler_after_its_deadline_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = Some(1);
    config.embedding.reader_live = false;
    let reader = crate::search::PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    let subject = crate::auth::AuthenticatedSubject {
        read_storage: false,
        key: std::env::var("FYRR_TEST_SCHEDULER_SUBJECT").unwrap(),
        identity: Some(reader.head.identity.clone()),
        admitted: None,
        api_key: None,
        expires: fyrr_core::clock::now().timestamp() + 600,
    };
    let service = crate::serve::start(reader).await.unwrap();
    tokio::time::timeout(Duration::from_secs(60), async {
        while service.publication().await["warm_ready"] != true {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the reader warms its namespace");
    // Every answer is held once it is computed, until released.
    hooks
        .completion
        .enabled
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let deadline = Duration::from_millis(2_000);
    let arrived = tokio::time::Instant::now();
    let mut reply = tokio::spawn({
        let (service, subject) = (service.clone(), subject.clone());
        let call = crate::serve::ToolCall::Search(Box::new(
            serde_json::from_value(json!({
                "query":"exactneedle", "limit":1, "output":"metadata",
                "deadline_ms": deadline.as_millis()
            }))
            .unwrap(),
        ));
        async move {
            service
                .call_json(
                    call,
                    crate::serve::RequestAccess::Authenticated(subject),
                    arrived,
                    Arc::default(),
                    false,
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            () = hooks.completion.entered.notified() => {},
            response = &mut reply => panic!("request ended before its answer was held: {response:?}"),
        }
    })
    .await
    .expect("the request is answered in time and held");
    tokio::time::sleep_until(arrived + deadline + Duration::from_millis(500)).await;
    assert!(
        !reply.is_finished(),
        "the caller answered a request the scheduler had taken"
    );
    hooks
        .completion
        .enabled
        .store(false, std::sync::atomic::Ordering::SeqCst);
    hooks.completion.release.add_permits(1);
    let answer = tokio::time::timeout(Duration::from_secs(10), reply)
        .await
        .unwrap()
        .unwrap();
    assert!(answer.is_ok(), "{answer:?}");
}

async fn open_namespaces() -> (Arc<Namespaces>, crate::generation::MemoryPool) {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let reader = crate::search::PreparedReader::open(&config).await.unwrap();
    let api_keys = crate::head_cache::HeadCache::for_file(&config, fyrr_storage::API_KEYS_FILE);
    let admission = Served::admission_of(&reader, api_keys.clone());
    let (process, budget) = (
        reader.namespace.config.clone(),
        reader.namespace.budget.clone(),
    );
    let service = crate::serve::start(reader).await.unwrap();
    let namespaces = Namespaces::new(
        process,
        budget.clone(),
        api_keys,
        Arc::new(Served {
            config: Arc::new(config),
            admission,
            service,
            room_reply: None,
        }),
        tokio::sync::mpsc::unbounded_channel().0,
    );
    (Arc::new(namespaces), budget)
}

/// `fyrr_reader_open_namespaces` counts the namespaces that opened: a place
/// whose open is under way, or failed, is not one (#925, E595-02).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication for the configured namespace"]
async fn an_open_under_way_is_not_an_open_namespace_on_storage() {
    let (namespaces, _) = open_namespaces().await;
    let gauge = || {
        crate::metrics::render()
            .lines()
            .find_map(|line| line.strip_prefix("fyrr_reader_open_namespaces "))
            .map(|value| value.parse::<i64>().unwrap())
    };
    // A place is made for an open that has not ended, as for one that failed.
    let place = namespaces.cell("elsewhere", true).unwrap().unwrap();
    assert!(place.get().is_none());
    assert_eq!(gauge(), Some(1), "only the configured namespace is open");
}

#[tokio::test]
#[ignore = "the published siblings of the HTTP memory budget fixture"]
async fn an_exhausted_open_only_evicts_an_idle_namespace_on_storage() {
    let (namespaces, budget) = open_namespaces().await;
    let [first, second, third]: [String; 3] =
        serde_json::from_str(&std::env::var("FYRR_TEST_SIBLINGS").unwrap()).unwrap();
    let (active, _) = namespaces.get(&first).await.unwrap().unwrap();
    let (idle, _) = namespaces.get(&second).await.unwrap().unwrap();
    // Leave no room even for a cold generation. Both siblings are in use.
    let _pressure = budget
        .permits
        .clone()
        .try_acquire_many_owned(budget.permits.available_permits().try_into().unwrap())
        .unwrap();
    // Hold initialization while three callers join one attempt. Dropping
    // a caller must not let its detached task retry a failed open.
    let attempt = namespaces.cell(&third, true).unwrap().unwrap();
    let [first_waiter, second_waiter, cancelled] = {
        let gate = attempt.get_or_init(std::future::pending);
        tokio::pin!(gate);
        assert!(futures::poll!(&mut gate).is_pending());
        let waiters = std::array::from_fn(|_| {
            let (namespaces, name) = (namespaces.clone(), third.clone());
            tokio::spawn(async move { namespaces.get(&name).await.err() })
        });
        tokio::time::timeout(Duration::from_secs(5), async {
            // The map and this test each hold one more reference.
            while Arc::strong_count(&attempt) < waiters.len() + 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        waiters[2].abort();
        waiters
    };
    assert!(cancelled.await.unwrap_err().is_cancelled());
    for waiter in [first_waiter, second_waiter] {
        assert_eq!(waiter.await.unwrap(), Some(Busy));
    }
    assert!(
        attempt.get().is_some(),
        "open failure lost to another waiter"
    );
    assert!(namespaces.cell(&third, false).unwrap().is_none());
    let former = Arc::downgrade(&idle);
    drop(idle);
    assert!(namespaces.get(&third).await.unwrap().is_some());
    assert!(former.upgrade().is_none());
    let (still_active, read) = namespaces.get(&first).await.unwrap().unwrap();
    assert!(!read && Arc::ptr_eq(&active, &still_active));
}
