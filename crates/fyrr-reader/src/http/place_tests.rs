use super::*;

fn names<T>(open: &Open<T>) -> Vec<&str> {
    open.iter().map(|(name, _)| name.as_str()).collect()
}

fn live_u8(_: &u8) -> bool {
    true
}

#[test]
fn a_place_is_made_by_closing_an_idle_namespace_only() {
    let mut open = Open::<u8>::new();
    let a = place(&mut open, "a", true, 2, live_u8).0.unwrap().unwrap();
    assert!(a.set(Ok(Arc::new(1))).is_ok());
    // `b` is held by nothing once its place is dropped.
    place(&mut open, "b", true, 2, live_u8).0.unwrap();
    assert_eq!(names(&open), ["a", "b"]);
    // `a` is least recently used but a request holds its place: `b` closes.
    let c = place(&mut open, "c", true, 2, live_u8).0.unwrap().unwrap();
    assert_eq!(names(&open), ["a", "c"]);
    // Both are held, so no place is made, and nothing is closed.
    assert_eq!(place(&mut open, "d", true, 2, live_u8).0.unwrap_err(), Busy);
    assert_eq!(names(&open), ["a", "c"]);
    // A namespace that a request still serves is not idle either.
    let serving = a.get().unwrap().clone().unwrap();
    drop((a, c));
    assert!(place(&mut open, "d", true, 2, live_u8).0.unwrap().is_some());
    assert_eq!(names(&open), ["a", "d"]);
    drop(serving);
    // A lookup without `create` finds a place and makes it most recent; one
    // that is gone is opened again as a new place.
    assert!(
        place(&mut open, "a", false, 2, live_u8)
            .0
            .unwrap()
            .is_some()
    );
    assert_eq!(names(&open), ["d", "a"]);
    assert!(
        place(&mut open, "b", false, 2, live_u8)
            .0
            .unwrap()
            .is_none()
    );
    let b = place(&mut open, "b", true, 2, live_u8).0.unwrap().unwrap();
    assert!(b.get().is_none());
    assert_eq!(names(&open), ["a", "b"]);
}

#[test]
fn an_idle_namespace_is_closed_but_for_the_one_that_asks() {
    let mut open = Open::<u8>::new();
    for name in ["a", "b"] {
        let cell = place(&mut open, name, true, 3, live_u8).0.unwrap().unwrap();
        assert!(cell.set(Ok(Arc::new(1))).is_ok());
    }
    assert_eq!(
        close_idle(&mut open, Some("a"), live_u8)
            .map(|(name, _)| name)
            .as_deref(),
        Some("b")
    );
    assert!(close_idle(&mut open, Some("a"), live_u8).is_none());
    assert_eq!(
        close_idle(&mut open, None, live_u8)
            .map(|(name, _)| name)
            .as_deref(),
        Some("a")
    );
}

/// A failed open holds no memory and no mirror, so closing it frees neither:
/// the idle namespace after it is closed. It only takes a place, and gives
/// that up before a namespace that is open does.
#[test]
fn a_failed_open_is_not_an_idle_namespace() {
    let mut open = Open::<u8>::new();
    place(&mut open, "failed", true, 2, live_u8).0.unwrap();
    assert!(close_idle(&mut open, None, live_u8).is_none());
    let served = place(&mut open, "served", true, 2, live_u8)
        .0
        .unwrap()
        .unwrap();
    assert!(served.set(Ok(Arc::new(1))).is_ok());
    drop(served);
    place(&mut open, "failed", false, 2, live_u8).0.unwrap();
    assert_eq!(names(&open), ["served", "failed"]);
    place(&mut open, "next", true, 2, live_u8).0.unwrap();
    assert_eq!(names(&open), ["served", "next"]);
    place(&mut open, "served", false, 2, live_u8).0.unwrap();
    assert_eq!(
        close_idle(&mut open, None, live_u8)
            .map(|(name, _)| name)
            .as_deref(),
        Some("served")
    );
}

/// A namespace whose scheduler has closed is evicted on lookup or capacity
/// pressure instead of staying MRU and pinning its slot, even if another
/// caller still holds a reference to it.
#[test]
fn a_closed_namespace_is_evicted_instead_of_poisoning_its_slot() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let live = |state: &AtomicBool| state.load(Ordering::Acquire);
    let mut open = Open::<AtomicBool>::new();
    let a = place(&mut open, "a", true, 2, live).0.unwrap().unwrap();
    let a_state = Arc::new(AtomicBool::new(true));
    assert!(a.set(Ok(a_state.clone())).is_ok());
    let b = place(&mut open, "b", true, 2, live).0.unwrap().unwrap();
    let b_state = Arc::new(AtomicBool::new(true));
    assert!(b.set(Ok(b_state.clone())).is_ok());

    // `a` closes while a caller still holds `a` and `a_state`: lookup evicts
    // it instead of returning the dead entry or bumping it to MRU.
    a_state.store(false, Ordering::Release);
    let (found, evicted) = place(&mut open, "a", false, 2, live);
    assert!(found.unwrap().is_none());
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].0, "a");
    assert_eq!(names(&open), ["b"]);

    // With `open` full and `b` busy, a closed MRU entry is evicted to make
    // room for `c` without failing with `Busy`.
    let dead = place(&mut open, "dead", true, 2, live).0.unwrap().unwrap();
    let dead_state = Arc::new(AtomicBool::new(false));
    assert!(dead.set(Ok(dead_state)).is_ok());
    assert_eq!(names(&open), ["b", "dead"]);
    assert!(close_idle(&mut open, None, live).is_none());
    let (created, evicted) = place(&mut open, "c", true, 2, live);
    assert!(created.unwrap().is_some());
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].0, "dead");
    assert_eq!(names(&open), ["b", "c"]);

    // Creating a place for a closed namespace replaces it with a fresh cell.
    b_state.store(false, Ordering::Release);
    let (reopened, evicted) = place(&mut open, "b", true, 2, live);
    let reopened = reopened.unwrap().unwrap();
    assert!(reopened.get().is_none());
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].0, "b");
    assert_eq!(names(&open), ["c", "b"]);
}

#[test]
fn a_slot_returns_its_place_when_it_goes() {
    let slots = Arc::new(Semaphore::new(1));
    let slot = Slot {
        closed: Arc::default(),
        _permit: slots.clone().try_acquire_owned().unwrap(),
    };
    assert_eq!(slots.available_permits(), 0);
    drop(slot);
    assert_eq!(slots.available_permits(), 1);
}

#[tokio::test]
async fn tool_json_keeps_served_namespace_non_idle_while_in_flight() {
    let config = Arc::new(
        fyrr_core::config::parse(
            "[namespace]\nname='acme'\n[storage]\nuri='s3://served-in-flight'\n\
             [embedding]\nendpoint='https://embed.invalid'\n\
             [reader.http]\nlisten='127.0.0.1:0'\npublic_url='https://reader.invalid/mcp'\n",
        )
        .unwrap()
        .config,
    );
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let api_keys = crate::head_cache::HeadCache::with_file(
        Duration::from_secs(60),
        fyrr_storage::API_KEYS_FILE,
    );
    let admission = Arc::new(admission::Admission::new(
        store,
        object_store::path::Path::from("namespaces/acme"),
        Default::default(),
        crate::head_cache::HeadCache::with_interval(Duration::from_secs(60)),
        api_keys.clone(),
    ));
    let (configured_service, _configured_jobs) = crate::serve::McpService::test_channel();
    let (dynamic_service, mut dynamic_jobs) = crate::serve::McpService::test_channel();
    let configured = Arc::new(Served {
        config: config.clone(),
        admission: admission.clone(),
        service: configured_service.clone(),
        room_reply: None,
    });
    let dynamic = Arc::new(Served {
        config: Arc::new(config.named("other")),
        admission: admission.clone(),
        service: dynamic_service,
        room_reply: None,
    });
    let state = Arc::new(HttpState {
        audit: None,
        namespaces: Arc::new(Namespaces::new(
            config.clone(),
            crate::generation::MemoryPool::new(Arc::new(Semaphore::new(1)), 0),
            api_keys,
            configured,
            tokio::sync::mpsc::unbounded_channel().0,
        )),
        admission,
        service: configured_service,
        public: "https://reader.invalid/mcp".parse().unwrap(),
        auth: None,
        config,
        controls: Arc::new(Semaphore::new(MAX_CONTROLS_IN_FLIGHT)),
        control_limits: Arc::new(Mutex::new(ControlLimits {
            subjects: Windows::default(),
            tokens: Windows::default(),
            attempts: (Instant::now(), 0),
        })),
        limits: Arc::new(Mutex::new(Windows::default())),
        refresh: Arc::new(Mutex::new(None)),
    });

    let mut open = Open::<Served>::new();
    let cell = place(&mut open, "other", true, 2, Served::is_live)
        .0
        .unwrap()
        .unwrap();
    assert!(cell.set(Ok(dynamic.clone())).is_ok());
    drop(cell);

    let mut request = Request::builder()
        .method(Method::GET)
        .uri("/v1/namespaces/other")
        .body(axum::body::Body::empty())
        .unwrap();
    request.extensions_mut().insert(tokio::time::Instant::now());
    request
        .extensions_mut()
        .insert(Ok::<crate::serve::ToolCall, fyrr_core::mcp::Refused>(
            crate::serve::ToolCall::Report,
        ));
    request
        .extensions_mut()
        .insert(Arc::new(crate::serve::ResponseClaims::default()));
    request.extensions_mut().insert(Named::Served(dynamic));
    request
        .extensions_mut()
        .insert(crate::auth::AuthenticatedSubject {
            read_storage: false,
            key: "key:test".into(),
            identity: None,
            admitted: None,
            api_key: None,
            expires: i64::MAX,
        });

    let response = tokio::spawn(tool_json(State(state), request));
    let job = tokio::time::timeout(Duration::from_secs(5), dynamic_jobs.recv())
        .await
        .unwrap()
        .expect("dynamic namespace receives the JSON job");
    // While `tool_json` awaits `call_json`, the namespace must not be evictable as idle.
    assert!(close_idle(&mut open, None, Served::is_live).is_none());

    job.answer_json(b"{}".to_vec());
    let reply = tokio::time::timeout(Duration::from_secs(5), response)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.status(), StatusCode::OK);
    // Once `tool_json` finishes, the namespace becomes idle again.
    assert!(close_idle(&mut open, None, Served::is_live).is_some());
}
