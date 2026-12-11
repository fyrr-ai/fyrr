use super::*;
use crate::embedding::EmbeddingError;
use axum::{
    Json, Router,
    extract::{ConnectInfo, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use fyrr_core::config::SpendConfig;
#[cfg(feature = "writer-support")]
use std::borrow::Cow;
use std::sync::Mutex;

struct Fake {
    case: AtomicU64,
    no_catalog: std::sync::atomic::AtomicBool,
    posts: Mutex<Vec<serde_json::Value>>,
    probes: AtomicU64,
    retry_after: Mutex<Option<String>>,
    attempts: Mutex<Vec<std::time::Instant>>,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
    /// The client addresses that sent requests: one per TCP connection.
    peers: Mutex<std::collections::BTreeSet<std::net::SocketAddr>>,
    /// Statuses the embedding and the model catalog answer with instead, if any.
    status: std::sync::atomic::AtomicU16,
    fail_once_status: std::sync::atomic::AtomicU16,
    catalog_status: std::sync::atomic::AtomicU16,
    amber_status: std::sync::atomic::AtomicU16,
}
impl Default for Fake {
    fn default() -> Self {
        Self {
            case: AtomicU64::new(0),
            no_catalog: false.into(),
            posts: Mutex::default(),
            probes: AtomicU64::new(0),
            retry_after: Mutex::new(None),
            attempts: Mutex::new(Vec::new()),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            peers: Mutex::default(),
            status: 0.into(),
            fail_once_status: 0.into(),
            catalog_status: 0.into(),
            amber_status: 0.into(),
        }
    }
}
struct Server {
    fake: Arc<Fake>,
    task: tokio::task::JoinHandle<()>,
    endpoint: String,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn server() -> Server {
    async fn embeddings(
        State(fake): State<Arc<Fake>>,
        Json(body): Json<serde_json::Value>,
    ) -> (StatusCode, Json<serde_json::Value>) {
        fake.posts.lock().unwrap().push(body.clone());
        fake.attempts
            .lock()
            .unwrap()
            .push(std::time::Instant::now());
        let status = fake.status.load(Ordering::Relaxed);
        if status != 0 {
            let status = StatusCode::from_u16(status).unwrap();
            return (
                status,
                Json(serde_json::json!({"error":"private provider body"})),
            );
        }
        let case = fake.case.load(Ordering::Relaxed);
        if case == 10 {
            fake.entered.notify_one();
            let permit = fake.release.acquire().await.unwrap();
            permit.forget();
        }
        let refusal = fake.amber_status.load(Ordering::Relaxed);
        if refusal != 0 {
            fake.entered.notify_one();
            if body["input"]
                .as_array()
                .unwrap()
                .iter()
                .any(|text| text == "Q: amber")
            {
                fake.release.acquire().await.unwrap().forget();
                return (
                    StatusCode::from_u16(refusal).unwrap(),
                    Json(serde_json::json!({})),
                );
            }
        }
        if case == 8 {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({"error":"private provider body"})),
            );
        }
        let count = body["input"].as_array().unwrap().len();
        let mut data = (0..count)
            .map(|index| {
                let dimension = if case == 3 { 511 } else { 512 };
                let value = match case {
                    4 => 0.,
                    5 => f32::MAX,
                    14 => 1e-8,
                    _ => (index + 1) as f32 * 0.125,
                };
                serde_json::json!({"index":if case == 1 {0} else {index},
                 "embedding":vec![value;dimension]})
            })
            .collect::<Vec<_>>();
        data.reverse();
        if case == 9 {
            data[0]["embedding"][0] = serde_json::Value::Null;
        }
        if case == 11 {
            data[0]["index"] = serde_json::json!(count);
        }
        if case == 2 {
            data.pop();
        }
        let mut response = serde_json::json!({
            "model": if case == 7 {"wrong/model"} else {"test/embed"}, "data": data
        });
        if case == 13 {
            response.as_object_mut().unwrap().remove("model");
        }
        (StatusCode::OK, Json(response))
    }

    async fn models(
        State(fake): State<Arc<Fake>>,
        ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    ) -> (StatusCode, Json<serde_json::Value>) {
        fake.peers.lock().unwrap().insert(peer);
        fake.probes.fetch_add(1, Ordering::Relaxed);
        let status = fake.catalog_status.load(Ordering::Relaxed);
        if status != 0 {
            let status = StatusCode::from_u16(status).unwrap();
            return (
                status,
                Json(serde_json::json!({"error":"private provider body"})),
            );
        }
        if fake.no_catalog.load(Ordering::Relaxed) {
            return (StatusCode::NOT_FOUND, Json(serde_json::json!({})));
        }
        let model = if fake.case.load(Ordering::Relaxed) == 12 {
            "foreign/embed"
        } else {
            "test/embed"
        };
        (
            StatusCode::OK,
            Json(serde_json::json!({"data":[{"id":model}]})),
        )
    }

    async fn with_retry_after(
        State(fake): State<Arc<Fake>>,
        ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
        Json(body): Json<serde_json::Value>,
    ) -> axum::response::Response {
        use futures::StreamExt;

        fake.peers.lock().unwrap().insert(peer);
        let fail_once = fake.fail_once_status.swap(0, Ordering::Relaxed);
        if fail_once != 0 {
            let status = StatusCode::from_u16(fail_once).unwrap();
            let detail = "x".repeat(32 * 1024);
            return (status, Json(serde_json::json!({"error": detail}))).into_response();
        }
        if fake.case.load(Ordering::Relaxed) == 15 {
            let stream =
                futures::stream::once(async { Ok::<_, std::io::Error>(b"{\"data\":[".to_vec()) })
                    .chain(futures::stream::pending());
            return (
                StatusCode::OK,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                axum::body::Body::from_stream(stream),
            )
                .into_response();
        }
        if fake
            .case
            .compare_exchange(16, 0, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            let stream =
                futures::stream::once(async { Ok::<_, std::io::Error>(b"{\"error\":\"".to_vec()) })
                    .chain(futures::stream::pending());
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                axum::body::Body::from_stream(stream),
            )
                .into_response();
        }
        if fake.case.load(Ordering::Relaxed) == 17 {
            let oversized = format!(
                "{{\"model\":\"test/embed\",\"data\":[{{\"index\":0,\"embedding\":[{}]}}]}}",
                vec!["0"; 32_768].join(",")
            );
            return (
                StatusCode::OK,
                [(axum::http::header::CONTENT_TYPE, "application/json")],
                oversized,
            )
                .into_response();
        }
        let (status, body) = embeddings(State(fake.clone()), Json(body)).await;
        let retry = fake.retry_after.lock().unwrap().take();
        match retry {
            Some(header) => (
                StatusCode::TOO_MANY_REQUESTS,
                [(axum::http::header::RETRY_AFTER, header)],
                body,
            )
                .into_response(),
            None => (status, body).into_response(),
        }
    }

    async fn rerank(
        State(fake): State<Arc<Fake>>,
        ConnectInfo(peer): ConnectInfo<std::net::SocketAddr>,
    ) -> (StatusCode, Json<serde_json::Value>) {
        fake.peers.lock().unwrap().insert(peer);
        if fake.case.load(Ordering::Relaxed) == 10 {
            fake.entered.notify_one();
            fake.release.acquire().await.unwrap().forget();
        }
        (
            StatusCode::OK,
            Json(serde_json::json!({"data":[{"index":0,"relevance_score":0.9}]})),
        )
    }

    let fake = Arc::new(Fake::default());

    let router = Router::new()
        .route("/embeddings/models", get(models))
        .route("/models", get(models))
        .route("/embeddings", post(with_retry_after))
        .route("/rerank", post(rerank))
        .with_state(fake.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let service = router.into_make_service_with_connect_info::<std::net::SocketAddr>();
        axum::serve(listener, service).await.unwrap();
    });
    Server {
        fake,
        task,
        endpoint,
    }
}
fn config(server: &Server) -> EmbeddingConfig {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='fake'\n[storage]\nuri='s3://fake'\n[embedding]\n\
            endpoint='https://fake.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    config.endpoint = server.endpoint.clone();
    config.model = "test/embed".into();
    config.dimensions = 512;
    config.send_dimensions = true;
    config.reader_live = true;
    config.roles.query.prefix = Some("Q: ".into());
    config.roles.query.input_type = Some("query".into());
    config.roles.document.prefix = Some("D: ".into());
    config.roles.document.input_type = Some("document".into());
    config.spend = Some(SpendConfig {
        limit_microusd: 1000,
        max_call_microusd: 1,
    });
    config
}

#[cfg(feature = "writer-support")]
#[tokio::test]
async fn live_no_catalog_probe_checks_optional_model_vectors_and_spend() {
    let server = server().await;
    server.fake.no_catalog.store(true, Ordering::Relaxed);
    let mut config = config(&server);
    for (case, error) in [
        (7, EmbeddingError::EmbeddingModelMismatch),
        (3, EmbeddingError::EmbeddingInvalid),
        (4, EmbeddingError::EmbeddingInvalid),
        (5, EmbeddingError::EmbeddingInvalid),
        (9, EmbeddingError::EmbeddingResponseInvalid),
    ] {
        server.fake.case.store(case, Ordering::Relaxed);
        let client = EmbeddingClient::new(&config, None).unwrap();
        let mut stats = ProviderStats::default();
        assert_eq!(client.verify_model(&mut stats).await.unwrap_err(), error);
        assert_eq!(
            (stats.calls, stats.embedding_calls, stats.reserved_microusd),
            (3, 1, 3)
        );
    }
    server.fake.case.store(13, Ordering::Relaxed);
    let client = EmbeddingClient::new(&config, None).unwrap();
    assert_eq!(
        client
            .embed(
                &["query without response model"],
                Role::Query,
                &mut ProviderStats::default()
            )
            .await
            .unwrap(),
        [vec![0.125; 512]]
    );
    config.spend.as_mut().unwrap().limit_microusd = 2;
    let before = server.fake.posts.lock().unwrap().len();
    let mut stats = ProviderStats::default();
    assert_eq!(
        EmbeddingClient::new(&config, None)
            .unwrap()
            .verify_model(&mut stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingSpendLimitExceeded
    );
    assert_eq!(
        (stats.calls, stats.embedding_calls, stats.reserved_microusd),
        (2, 0, 2)
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), before);
}

#[cfg(feature = "writer-support")]
#[tokio::test]
async fn live_provider_roles_order_validation_and_no_uncapped_calls() {
    let server = server().await;
    let config = config(&server);
    let client = EmbeddingClient::new(&config, None).unwrap();
    let mut stats = ProviderStats::default();
    let vectors = client
        .embed(&["first", "second"], Role::Query, &mut stats)
        .await
        .unwrap();
    assert_eq!(vectors, [vec![0.125; 512], vec![0.25; 512]]);
    let body = server.fake.posts.lock().unwrap()[0].clone();
    assert_eq!(body["input"], serde_json::json!(["Q: first", "Q: second"]));
    assert_eq!(body["input_type"], "query");
    assert_eq!(body["dimensions"], 512);
    // The first query of the client is one call: no model catalog, no probe.
    assert_eq!(stats.calls, 1);
    assert_eq!(stats.embedding_calls, 1);
    assert_eq!(server.fake.probes.load(Ordering::Relaxed), 0);
    // The first query of another client is still refused for a model it does
    // not name or for vectors of other dimensions.
    for (case, error) in [
        (7, EmbeddingError::EmbeddingModelMismatch),
        (3, EmbeddingError::EmbeddingInvalid),
    ] {
        server.fake.case.store(case, Ordering::Relaxed);
        assert_eq!(
            EmbeddingClient::new(&config, None)
                .unwrap()
                .embed(&["first"], Role::Query, &mut ProviderStats::default())
                .await
                .unwrap_err(),
            error,
            "case {case}"
        );
    }
    server.fake.case.store(0, Ordering::Relaxed);
    // A vector that is zero once rounded to 16 bits is the namespace's to refuse
    // (`validate`), not the client's.
    for case in [1, 2, 3, 4, 5, 7, 9, 11] {
        server.fake.case.store(case, Ordering::Relaxed);
        assert!(
            client
                .embed(&["first", "second"], Role::Query, &mut stats)
                .await
                .is_err(),
            "case {case}"
        );
    }
    let before = server.fake.posts.lock().unwrap().len();
    let mut uncapped = config.clone();
    uncapped.spend = None;
    assert_eq!(
        EmbeddingClient::new(&uncapped, None)
            .unwrap()
            .embed(&["first"], Role::Query, &mut stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingSpendLimitRequired
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), before);
    assert_eq!(server.fake.probes.load(Ordering::Relaxed), 0);
    for (limit_microusd, max_call_microusd) in [(0, 1), (2, 0), (1, 2)] {
        let mut invalid = config.clone();
        invalid.spend = Some(SpendConfig {
            limit_microusd,
            max_call_microusd,
        });
        assert_eq!(
            EmbeddingClient::new(&invalid, None).unwrap_err(),
            EmbeddingError::EmbeddingSpendConfigurationInvalid
        );
    }
    server.fake.case.store(12, Ordering::Relaxed);
    assert_eq!(
        EmbeddingClient::new(&config, None)
            .unwrap()
            .verify_model(&mut stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingModelMismatch
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), before);
    // A document embedding checks the model first: the write API verifies
    // nothing else before its first one.
    assert_eq!(
        EmbeddingClient::new(&config, None)
            .unwrap()
            .embed(&["document"], Role::Document, &mut stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingModelMismatch
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), before);
    server.fake.case.store(0, Ordering::Relaxed);
    client
        .embed(&["document"], Role::Document, &mut stats)
        .await
        .unwrap();
    let body = server.fake.posts.lock().unwrap().last().unwrap().clone();
    assert_eq!(body["input"], serde_json::json!(["D: document"]));
    assert_eq!(body["input_type"], "document");
    let mut optional = config.clone();
    optional.send_dimensions = false;
    optional.roles = Default::default();
    assert!(matches!(
        crate::embedding::transform(&optional, "unprefixed", Role::Query),
        Cow::Borrowed("unprefixed")
    ));
    EmbeddingClient::new(&optional, None)
        .unwrap()
        .embed(&["unprefixed"], Role::Query, &mut stats)
        .await
        .unwrap();
    let body = server.fake.posts.lock().unwrap().last().unwrap().clone();
    assert_eq!(body["input"], serde_json::json!(["unprefixed"]));
    assert!(body.get("input_type").is_none());
    assert!(body.get("dimensions").is_none());
}

#[tokio::test]
async fn live_spend_reserves_every_retry_and_refuses_the_next_call() {
    let server = server().await;
    let mut config = config(&server);
    config.spend.as_mut().unwrap().limit_microusd = 4;
    let client = EmbeddingClient::new(&config, None).unwrap();
    server.fake.case.store(8, Ordering::Relaxed);
    let mut stats = ProviderStats::default();
    assert_eq!(
        client
            .embed(&["retry"], Role::Query, &mut stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingProviderUnavailable
    );
    assert_eq!(stats.calls, 4);
    assert_eq!(stats.embedding_calls, 4);
    assert_eq!(stats.reserved_microusd, 4);
    assert_eq!(client.retried(), u64::from(MAX_RETRIES));
    let before = server.fake.posts.lock().unwrap().len();
    assert_eq!(
        client
            .embed(&["over cap"], Role::Query, &mut stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingSpendLimitExceeded
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), before);
}

#[cfg(feature = "writer-support")]
#[tokio::test]
async fn live_concurrent_calls_share_one_monotone_spend_limit() {
    let server = server().await;
    let mut config = config(&server);
    config.spend.as_mut().unwrap().limit_microusd = 3;
    let client = Arc::new(EmbeddingClient::new(&config, None).unwrap());
    client
        .verify_model(&mut ProviderStats::default())
        .await
        .unwrap();
    let calls = (0..4).map(|_| {
        let client = client.clone();
        async move {
            client
                .embed(&["concurrent"], Role::Query, &mut ProviderStats::default())
                .await
        }
    });
    let results = futures::future::join_all(calls).await;
    assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 2);
    assert_eq!(
        results
            .iter()
            .filter(|result| matches!(result, Err(EmbeddingError::EmbeddingSpendLimitExceeded)))
            .count(),
        2
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), 2);
    assert_eq!(server.fake.probes.load(Ordering::Relaxed), 1);
    assert_eq!(client.reserved_microusd(), 3);
}

#[cfg(feature = "writer-support")]
#[tokio::test]
async fn live_deadline_retains_reservation_and_never_returns_provider_errors() {
    let server = server().await;
    let mut config = config(&server);
    config.timeout = serde_json::from_value(serde_json::json!("1s")).unwrap();
    let client = Arc::new(EmbeddingClient::new(&config, None).unwrap());
    client
        .verify_model(&mut ProviderStats::default())
        .await
        .unwrap();
    server.fake.case.store(10, Ordering::Relaxed);
    let mut pending = tokio::spawn({
        let client = client.clone();
        async move {
            let mut stats = ProviderStats::default();
            let result = client.embed(&["deadline"], Role::Query, &mut stats).await;
            (result, stats)
        }
    });
    tokio::select! {
        () = server.fake.entered.notified() => {},
        completed = &mut pending => panic!("provider never reached its gate: {completed:?}"),
    }
    let (result, stats) = pending.await.unwrap();
    assert_eq!(result.unwrap_err(), EmbeddingError::EmbeddingTimeout);
    assert_eq!(stats.embedding_calls, 1);
    assert_eq!(stats.reserved_microusd, 1);
    assert_eq!(client.reserved_microusd(), 2);
    assert_eq!(client.retried(), 0);
    server.fake.release.add_permits(1);

    // A 200 OK whose response body stalls past the HTTP timeout maps to
    // `EmbeddingTimeout` (`BodyError::Timeout`), not `EmbeddingProviderUnavailable`.
    server.fake.case.store(15, Ordering::Relaxed);
    let mut stalled_config = config.clone();
    stalled_config.timeout = serde_json::from_value(serde_json::json!("5s")).unwrap();
    let stalled_client = EmbeddingClient::with_http(&stalled_config, None, |_| {
        crate::provider::RuntimeHttp::new_embedding(Duration::from_millis(80)).map(Arc::new)
    })
    .unwrap();
    let mut stalled_stats = ProviderStats::default();
    assert_eq!(
        stalled_client
            .embed(&["stalled body"], Role::Query, &mut stalled_stats)
            .await
            .unwrap_err(),
        EmbeddingError::EmbeddingTimeout
    );
    assert_eq!(stalled_client.retried(), u64::from(MAX_RETRIES));
}

#[cfg(feature = "writer-support")]
#[allow(clippy::print_stdout)] // Emit paid-attempt counts for before/after evidence.
#[tokio::test]
async fn live_retry_after_exceeding_budget_never_admits_another_paid_attempt() {
    let mut observations = Vec::new();
    let date = (fyrr_core::clock::now() + chrono::TimeDelta::seconds(5))
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();
    for header in ["5".to_owned(), date] {
        let server = server().await;
        let mut config = config(&server);
        config.timeout = serde_json::from_value(serde_json::json!("1s")).unwrap();
        let client = EmbeddingClient::new(&config, None).unwrap();
        client
            .verify_model(&mut ProviderStats::default())
            .await
            .unwrap();
        *server.fake.retry_after.lock().unwrap() = Some(header);
        let mut stats = ProviderStats::default();
        let result = client
            .embed(&["rate limited"], Role::Query, &mut stats)
            .await;
        observations.push((
            result.map(|_| ()),
            stats.embedding_calls,
            stats.reserved_microusd,
            client.retried(),
        ));
    }
    println!("retry-after budget: {observations:?}");
    assert!(
        observations
            .iter()
            .all(|(result, calls, reserved, retried)| *result
                == Err(EmbeddingError::EmbeddingTimeout)
                && *calls == 1
                && *reserved == 1
                && *retried == 0)
    );
}

#[cfg(feature = "writer-support")]
#[tokio::test]
async fn live_retry_after_waits_before_a_successful_paid_retry() {
    let server = server().await;
    let mut config = config(&server);
    config.timeout = serde_json::from_value(serde_json::json!("5s")).unwrap();
    let client = Arc::new(EmbeddingClient::new(&config, None).unwrap());
    client
        .verify_model(&mut ProviderStats::default())
        .await
        .unwrap();
    *server.fake.retry_after.lock().unwrap() = Some("2".into());
    let task = tokio::spawn({
        let client = client.clone();
        async move {
            let mut stats = ProviderStats::default();
            client
                .embed(&["retry once"], Role::Query, &mut stats)
                .await
                .unwrap();
            stats
        }
    });
    // `retried()` increments immediately before sleeping on `Retry-After` (2 s)
    // so concurrent writer batch throttling reacts without waiting for backoff.
    crate::test_support::wait_until_async(
        "retried increments during Retry-After sleep",
        Duration::from_millis(1200),
        Duration::from_millis(10),
        || async {
            let retried = client.retried();
            (retried == 1).then_some(()).ok_or(retried)
        },
    )
    .await;
    assert_eq!(server.fake.attempts.lock().unwrap().len(), 1);
    let stats = task.await.unwrap();
    {
        let attempts = server.fake.attempts.lock().unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts[1].duration_since(attempts[0]) >= std::time::Duration::from_secs(2));
    }
    assert_eq!(stats.embedding_calls, 2);
    assert_eq!(stats.reserved_microusd, 2);
    assert_eq!(client.retried(), 1);
    assert_eq!(server.fake.peers.lock().unwrap().len(), 1);

    // Draining a small non-200 error body keeps the HTTP/1.1 connection alive
    // across a 503 followed by a 200 retry.
    server.fake.peers.lock().unwrap().clear();
    server.fake.fail_once_status.store(503, Ordering::Relaxed);
    let reuse_client = EmbeddingClient::new(&config, None).unwrap();
    let mut reuse_stats = ProviderStats::default();
    reuse_client
        .embed(&["reuse after 503"], Role::Query, &mut reuse_stats)
        .await
        .unwrap();
    assert_eq!(reuse_stats.embedding_calls, 2);
    assert_eq!(reuse_client.retried(), 1);
    assert_eq!(
        server.fake.peers.lock().unwrap().len(),
        1,
        "keep-alive connection reused across 503 + 200 retry"
    );

    // A stalled 503 error body must hit the short drain grace limit and still
    // leave time for the retry to succeed well before the request deadline.
    server.fake.case.store(16, Ordering::Relaxed);
    let stalled_503_client = EmbeddingClient::new(&config, None).unwrap();
    let mut stalled_503_stats = ProviderStats::default();
    stalled_503_client
        .embed(&["stalled 503"], Role::Query, &mut stalled_503_stats)
        .await
        .unwrap();
    assert_eq!(stalled_503_stats.embedding_calls, 2);
    assert_eq!(stalled_503_client.retried(), 1);
}

#[test]
fn retry_after_accepts_http_date_forms_and_saturates_numeric_overflow() {
    assert_eq!(retry_after_delay("0"), Some(Duration::ZERO));
    assert_eq!(retry_after_delay(" 5 "), Some(Duration::from_secs(5)));
    assert_eq!(
        retry_after_delay("999999999999999999999999999999"),
        Some(Duration::from_secs(u64::MAX))
    );
    assert_eq!(retry_after_delay("-1"), None);
    assert_eq!(retry_after_delay("untrusted invalid header"), None);
    for date in [
        "Sun, 06 Nov 1994 08:49:37 GMT",
        "Sunday, 06-Nov-94 08:49:37 GMT",
        "Sun Nov  6 08:49:37 1994",
    ] {
        assert_eq!(retry_after_delay(date), Some(Duration::ZERO));
    }
}

#[tokio::test]
async fn overlapping_query_embeddings_share_the_provider_and_keep_each_deadline() {
    use crate::ReaderError;
    let server = server().await;
    server.fake.case.store(10, Ordering::Relaxed);
    let config = config(&server);
    let cache =
        crate::embedding::QueryEmbeddings::new(&config, Arc::new(Semaphore::new(1 << 16))).unwrap();
    let run = async |texts: &[&str], timeout, element| {
        let mut work = cache.prepare(texts).unwrap();
        cache
            .complete(
                &mut work,
                texts,
                true,
                std::time::Instant::now() + timeout,
                element,
            )
            .await;
        work.vectors
    };
    let short = run(
        &["shared", "sibling"],
        Duration::from_millis(250),
        DenseElement::F32,
    );
    tokio::pin!(short);
    tokio::select! {
        () = server.fake.entered.notified() => {}
        _ = &mut short => panic!("provider must be in flight"),
    }
    let long = run(&["shared"], Duration::from_secs(5), DenseElement::F32);
    tokio::pin!(long);
    tokio::select! {
        result = &mut short => assert_eq!(result, vec![Err(ReaderError::EmbeddingTimeout); 2]),
        _ = &mut long => panic!("provider is still held"),
    }
    server.fake.release.add_permits(2);
    assert!(long.await[0].is_ok());
    assert!(run(&["shared"], Duration::from_secs(1), DenseElement::F32).await[0].is_ok());
    assert_eq!(server.fake.posts.lock().unwrap().len(), 1);

    server.fake.case.store(14, Ordering::Relaxed);
    let texts = &["rounds to zero", "rounds to zero"];
    assert_eq!(
        run(texts, Duration::from_secs(5), DenseElement::F16).await,
        vec![Err(ReaderError::EmbeddingInvalid); texts.len()]
    );
    assert!(
        cache
            .prepare(texts)
            .unwrap()
            .vectors
            .iter()
            .all(std::result::Result::is_err)
    );
}

#[tokio::test]
async fn a_refused_batch_does_not_discard_an_overlapping_callers_vectors() {
    for (status, error) in [
        (422, crate::ReaderError::EmbeddingProviderRefused),
        (413, crate::ReaderError::EmbeddingBatchInvalid),
    ] {
        check_overlapping_refusal(status, error).await;
    }
}

async fn check_overlapping_refusal(status: u16, expected: crate::ReaderError) {
    let server = server().await;
    server.fake.amber_status.store(status, Ordering::Relaxed);
    let cache =
        crate::embedding::QueryEmbeddings::new(&config(&server), Arc::new(Semaphore::new(1 << 16)))
            .unwrap();
    let run = async |texts: &[&str]| {
        let mut work = cache.prepare(texts).unwrap();
        cache
            .complete(
                &mut work,
                texts,
                true,
                std::time::Instant::now() + Duration::from_secs(10),
                DenseElement::F32,
            )
            .await;
        work.vectors
    };
    let rejected = run(&["amber", "jade"]);
    tokio::pin!(rejected);
    tokio::select! {
        () = server.fake.entered.notified() => {}
        _ = &mut rejected => panic!("the provider must hold the rejected batch"),
    }
    let identical = run(&["jade", "amber", "jade"]);
    let follower = run(&["jade"]);
    tokio::pin!(identical, follower);
    assert!(futures::poll!(&mut identical).is_pending());
    assert!(futures::poll!(&mut follower).is_pending());
    let healthy = run(&["jade", "indigo", "jade"]);
    tokio::pin!(healthy);
    tokio::select! {
        () = server.fake.entered.notified() => {}
        _ = &mut healthy => panic!("jade is still in flight"),
    }
    server.fake.release.add_permits(1);
    let (rejected, identical, follower, healthy) =
        tokio::join!(rejected, identical, follower, healthy);
    assert_eq!(rejected, vec![Err(expected); 2]);
    assert_eq!(identical, vec![Err(expected); 3]);
    assert_eq!(follower, [healthy[0].clone()]);
    assert!(healthy.iter().all(|answer| answer.is_ok()), "{healthy:?}");
    assert_eq!(run(&["jade", "indigo", "jade"]).await, healthy);
    {
        let posts = server.fake.posts.lock().unwrap();
        assert_eq!(posts.len(), 3);
        assert_eq!(posts[1]["input"], serde_json::json!(["Q: indigo"]));
        assert_eq!(posts[2]["input"], serde_json::json!(["Q: jade"]));
    }
    // A cached vector also survives failure of the request's own missing text.
    server.fake.release.add_permits(1);
    let partial = run(&["amber", "indigo"]).await;
    assert_eq!(partial, [Err(expected), healthy[1].clone()]);
    assert_eq!(server.fake.posts.lock().unwrap().len(), 4);
}

/// The namespaces of a process share one HTTP client to the provider, where each
/// opened its own connections (#922, R4-07). No query reads the model catalog.
#[tokio::test]
async fn the_namespaces_of_a_process_share_one_http_client() {
    use crate::embedding::QueryEmbeddings;
    let server = server().await;
    let config = config(&server);
    let memory = Arc::new(Semaphore::new(1 << 16));
    let query = async |embeddings: &QueryEmbeddings, text: &str| {
        let mut work = embeddings.prepare(&[text]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        embeddings
            .complete(&mut work, &[text], true, deadline, DenseElement::F32)
            .await;
        work.vectors.remove(0)
    };
    let connections = || server.fake.peers.lock().unwrap().len();
    // As each namespace opened them before: a client each.
    let separate: Vec<_> = (0..3)
        .map(|_| QueryEmbeddings::charging(&config, memory.clone(), Arc::default()).unwrap())
        .collect();
    let mut answers = Vec::new();
    for (n, embeddings) in separate.iter().enumerate() {
        answers.push(query(embeddings, &format!("query {n}")).await);
    }
    assert!(answers.iter().all(|answer| answer.is_ok()));
    assert_eq!(connections(), 3);
    server.fake.peers.lock().unwrap().clear();
    let spent = crate::provider::Spent::default();
    let shared: Vec<_> = (0..3)
        .map(|_| spent.query_embeddings(&config, memory.clone()).unwrap())
        .collect();
    for (n, embeddings) in shared.iter().enumerate() {
        assert_eq!(query(embeddings, &format!("query {n}")).await, answers[n]);
    }
    assert_eq!(connections(), 1, "one connection");
    // Another timeout builds another HTTP client.
    let mut slower = config.clone();
    slower.timeout = fyrr_core::units::ConfigDuration::from_secs(61);
    let other = spent.query_embeddings(&slower, memory.clone()).unwrap();
    assert!(query(&other, "query 0").await.is_ok());
    assert_eq!(connections(), 2);
    assert_eq!(server.fake.probes.load(Ordering::Relaxed), 0);
}

/// A query cache is refused, with the reader's code, for a configuration no
/// call could honor: a batch of no texts, a spend limit of nothing and a
/// profile of no dimensions.
#[tokio::test]
async fn a_query_cache_refuses_a_configuration_no_call_could_honor() {
    use crate::ReaderError;
    let server = server().await;
    let spent = crate::provider::Spent::default();
    let refused = |config: &EmbeddingConfig| {
        spent
            .query_embeddings(config, Arc::new(Semaphore::new(1 << 16)))
            .unwrap_err()
    };
    let mut batch = config(&server);
    batch.batch_size = 0;
    assert_eq!(refused(&batch), ReaderError::EmbeddingConfigurationInvalid);
    let mut spend = config(&server);
    spend.spend = Some(SpendConfig {
        limit_microusd: 0,
        max_call_microusd: 1,
    });
    assert_eq!(
        refused(&spend),
        ReaderError::EmbeddingSpendConfigurationInvalid
    );
    let mut profile = config(&server);
    profile.dimensions = 0;
    assert_eq!(refused(&profile), ReaderError::EmbeddingProfileInvalid);
    assert_eq!(server.fake.probes.load(Ordering::Relaxed), 0);
}

/// A live query embedding that fails answers every query of its call without
/// a vector, each with the reader's code of the failure.
#[tokio::test]
async fn a_failed_query_embedding_answers_its_queries_with_the_reader_code() {
    use crate::ReaderError;
    let server = server().await;
    let config = config(&server);
    let spent = crate::provider::Spent::default();
    let embedded = async |config: &EmbeddingConfig, memory: u32, queries: &[&str]| {
        let embeddings = spent
            .query_embeddings(config, Arc::new(Semaphore::new(memory as usize)))
            .unwrap();
        let mut work = embeddings.prepare(queries).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        embeddings
            .complete(&mut work, queries, true, deadline, DenseElement::F32)
            .await;
        work.vectors
    };
    // More distinct queries than one call embeds.
    let many: Vec<String> = (0..17).map(|n| format!("query {n}")).collect();
    let many: Vec<&str> = many.iter().map(String::as_str).collect();
    assert_eq!(
        embedded(&config, 1 << 16, &many).await,
        vec![Err(ReaderError::EmbeddingBatchInvalid); 17]
    );
    // A key whose variable is not set.
    let mut keyed = config.clone();
    keyed.api_key = Some(fyrr_core::config::SecretRef {
        env: "FYRR_TEST_UNSET_EMBEDDING_KEY".into(),
    });
    assert_eq!(
        embedded(&keyed, 1 << 16, &["query"]).await,
        [Err(ReaderError::EmbeddingCredentialsUnavailable)]
    );
    // Memory for the query's copies, but not for its response.
    assert_eq!(
        embedded(&config, 16, &["query"]).await,
        [Err(ReaderError::EmbeddingMemoryBudgetExhausted)]
    );
    assert_eq!(server.fake.probes.load(Ordering::Relaxed), 0);
    // A response with one vector fewer than the queries it answers.
    server.fake.case.store(2, Ordering::Relaxed);
    assert_eq!(
        embedded(&config, 1 << 16, &["first", "second"]).await,
        vec![Err(ReaderError::EmbeddingResponseInvalid); 2]
    );
    assert_eq!(server.fake.posts.lock().unwrap().len(), 1);
    // Tighter response scratch claim (no Value DOM, bounded deserialization)
    // fits in 96 pages (vs 161 on main), and an oversized vector inside the
    // byte limit fails during bounded deserialization with `EmbeddingInvalid`.
    server.fake.case.store(0, Ordering::Relaxed);
    assert!(embedded(&config, 96, &["query"]).await[0].is_ok());
    server.fake.case.store(17, Ordering::Relaxed);
    assert_eq!(
        embedded(&config, 96, &["query"]).await,
        [Err(ReaderError::EmbeddingInvalid)]
    );
    // Direct decoder checks prove bounded early-stopping (cannot pass on an
    // unbounded decoder, which would hit the trailing non-float and return
    // `EmbeddingResponseInvalid`, nor on a truncating decoder, which would
    // accept the valid non-zero prefix) and that an extra item fails before
    // deserializing its embedding.
    assert_eq!(
        deserialize_response(
            br#"{"model":"test/model","data":[{"index":0,"embedding":[1.0,0.0,0.0,"not-a-float"]}]}"#,
            "test/model",
            1,
            2,
        )
        .err(),
        Some(EmbeddingError::EmbeddingInvalid)
    );
    assert_eq!(
        deserialize_response(
            br#"{"model":"test/model","data":[{"index":0,"embedding":[1.0,0.0]},{"index":1,"embedding":[1.0,0.0,0.0,0.0]}]}"#,
            "test/model",
            1,
            2,
        )
        .err(),
        Some(EmbeddingError::EmbeddingResponseInvalid)
    );
    #[cfg(feature = "writer-support")]
    {
        assert!(
            catalog_has_model(
                br#"{"\u0078":"ignored","data":[{"extra":1,"id":"other"},{"id":"test/model"}]}"#,
                "test/model",
            )
            .unwrap()
        );
        assert!(catalog_has_model(br#"{"data":[["test/model"]]}"#, "test/model").unwrap());
        // Unexpected strings in object/sequence/numeric slots must fail with a
        // constant-size message rather than Debug-formatting the input string.
        let err = catalog_has_model(br#""sentinel_never_echoed""#, "test/model").unwrap_err();
        assert!(!err.to_string().contains("sentinel_never_echoed"));
    }
    assert_eq!(
        deserialize_response(
            br#"{"data":[{"index":"sentinel_never_echoed","embedding":[1.0,0.0]}]}"#,
            "test/model",
            1,
            2,
        )
        .err(),
        Some(EmbeddingError::EmbeddingResponseInvalid)
    );
    // `BoundedF32` preserves exact `serde_json` `f32` rounding (including
    // `float_roundtrip` when enabled in the dependency graph).
    let rounded = deserialize_response(
        br#"{"data":[{"index":0,"embedding":[1.0000000596046448,0.0]}]}"#,
        "test/model",
        1,
        2,
    )
    .unwrap();
    assert_eq!(
        rounded.data[0].embedding[0].to_bits(),
        serde_json::from_str::<f32>("1.0000000596046448")
            .unwrap()
            .to_bits()
    );
}

/// Shutting down one namespace scheduler's Tokio runtime after a keep-alive
/// provider call must not break another runtime's embedding or rerank call
/// sharing the same `Spent` state.
#[test]
fn shutting_down_one_runtime_does_not_break_another_runtimes_provider_calls() {
    let runtime = || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap()
    };
    let rt_server = runtime();
    let server = rt_server.block_on(server());
    let mut cfg = config(&server);
    // Exact budget for 3 embedding calls (A, B in-flight, B after shutdown):
    // any retry from a dead pooled connection exhausts spend or posts extra.
    cfg.spend = Some(SpendConfig {
        limit_microusd: 3,
        max_call_microusd: 1,
    });
    let rerank_cfg: fyrr_core::config::RerankConfig = serde_json::from_value(serde_json::json!({
        "endpoint": format!("{}/rerank", server.endpoint),
        "model": "test/rerank",
        "candidates": 1,
        "weight": 1.0,
        "deadline": "10s",
        "spend_limit_microusd": 3,
        "max_call_cost_microusd": 1,
    }))
    .unwrap();
    let spent = crate::provider::Spent::default();
    let memory = Arc::new(Semaphore::new(1 << 16));
    // Construct both namespaces' handles outside their scheduler runtimes, as
    // `PreparedReader::open` and `PreparedReader::open_in` do on the HTTP runtime.
    let qe_a = spent.query_embeddings(&cfg, memory.clone()).unwrap();
    let qe_b = spent.query_embeddings(&cfg, memory).unwrap();
    let rr_a = spent.reranker().unwrap();
    let rr_b = spent.reranker().unwrap();
    assert!(Arc::ptr_eq(&rr_a, &rr_b));

    let embed_once = |qe: Arc<crate::embedding::QueryEmbeddings>, text: &'static str| async move {
        let mut work = qe.prepare(&[text]).unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        qe.complete(&mut work, &[text], true, deadline, DenseElement::F32)
            .await;
        work.vectors.remove(0)
    };
    let rerank_once = |rr: Arc<crate::rerank::Reranker>, cfg: fyrr_core::config::RerankConfig| async move {
        let deadline = Instant::now() + Duration::from_secs(10);
        rr.scores(&cfg, "q", vec!["doc".into()], deadline, async { Ok(()) })
            .await
    };

    let rt_a = runtime();
    let rt_b = runtime();

    // Runtime A warms keep-alive connections for both embedding and reranking.
    assert!(rt_a.block_on(embed_once(qe_a, "from-a")).is_ok());
    assert_eq!(
        rt_a.block_on(rerank_once(rr_a, rerank_cfg.clone()))
            .unwrap(),
        [0.9]
    );

    // Hold Runtime B's requests in flight on the server while Runtime A shuts down.
    server.fake.case.store(10, Ordering::Relaxed);
    let b_embed = {
        let entered = server.fake.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let handle = rt_b.spawn(embed_once(qe_b.clone(), "from-b-inflight"));
        rt_server.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), entered)
                .await
                .expect("Runtime B embedding reaches the server");
        });
        handle
    };
    let b_rerank = {
        let entered = server.fake.entered.notified();
        tokio::pin!(entered);
        entered.as_mut().enable();
        let handle = rt_b.spawn(rerank_once(rr_b.clone(), rerank_cfg.clone()));
        rt_server.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), entered)
                .await
                .expect("Runtime B rerank reaches the server");
        });
        handle
    };

    // Evicting Namespace A drops its scheduler runtime while Runtime B is active.
    drop(rt_a);
    server.fake.release.add_permits(2);

    assert!(
        rt_b.block_on(b_embed).unwrap().is_ok(),
        "Runtime B embedding must survive Runtime A shutdown without retrying"
    );
    assert_eq!(
        rt_b.block_on(b_rerank).unwrap().unwrap(),
        [0.9],
        "Runtime B rerank must survive Runtime A shutdown"
    );

    // Follow-up calls on Runtime B after Runtime A is gone also succeed cleanly.
    server.fake.case.store(0, Ordering::Relaxed);
    assert!(rt_b.block_on(embed_once(qe_b, "from-b-after")).is_ok());
    assert_eq!(rt_b.block_on(rerank_once(rr_b, rerank_cfg)).unwrap(), [0.9]);
    assert_eq!(server.fake.posts.lock().unwrap().len(), 3);
}

/// Every publication and namespace of a process reranks with one client, where
/// each publication built its own (#922, R4-07).
#[test]
fn the_publications_of_a_process_share_one_reranker() {
    let spent = crate::provider::Spent::default();
    let first = spent.reranker().unwrap();
    assert!(Arc::ptr_eq(&first, &spent.reranker().unwrap()));
    assert!(Arc::ptr_eq(&first, &spent.clone().reranker().unwrap()));
    let gone = Arc::downgrade(&first);
    drop(first);
    assert!(gone.upgrade().is_none());
    assert!(spent.reranker().is_ok());
}

/// A refusal of the provider (400, 401, 403, 404, 422) is a code of its own, final
/// at its first answer, in the model check and in the embedding; 429 and 5xx stay
/// `embedding_provider_unavailable`, after the retries.
#[tokio::test]
async fn a_refusal_of_the_provider_is_final_and_named() {
    use EmbeddingError::{EmbeddingProviderRefused as Refused, EmbeddingProviderUnavailable};
    let server = server().await;
    let config = config(&server);
    let posts = || server.fake.posts.lock().unwrap().len();
    for (status, error, attempts) in [
        (400, Refused, 1),
        (401, Refused, 1),
        (403, Refused, 1),
        (404, Refused, 1),
        (422, Refused, 1),
        (429, EmbeddingProviderUnavailable, 4),
        (500, EmbeddingProviderUnavailable, 4),
        (503, EmbeddingProviderUnavailable, 4),
    ] {
        // The embedding answers `status`.
        server.fake.status.store(status, Ordering::Relaxed);
        let client = EmbeddingClient::new(&config, None).unwrap();
        let before = posts();
        let embedded = client
            .embed(&["query"], Role::Query, &mut ProviderStats::default())
            .await;
        assert_eq!(embedded.unwrap_err(), error, "{status}");
        assert_eq!(posts() - before, attempts, "{status}");
        assert_eq!(
            client.retried(),
            if attempts > 1 {
                u64::from(MAX_RETRIES)
            } else {
                0
            },
            "{status}"
        );
        server.fake.status.store(0, Ordering::Relaxed);
        // The catalog answers `status`; a 404 there means there is none.
        #[cfg(feature = "writer-support")]
        {
            if status == 404 {
                continue;
            }
            server.fake.catalog_status.store(status, Ordering::Relaxed);
            let client = EmbeddingClient::new(&config, None).unwrap();
            let checked = client.verify_model(&mut ProviderStats::default()).await;
            assert_eq!(checked.unwrap_err(), error, "catalog {status}");
            server.fake.catalog_status.store(0, Ordering::Relaxed);
        }
    }
}
