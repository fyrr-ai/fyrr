use super::*;
use std::sync::atomic::Ordering;

#[test]
fn both_envelopes_require_exact_finite_index_coverage() {
    for envelope in ["data", "results"] {
        let valid = serde_json::json!({envelope:[{"index":1,
            "relevance_score":0.9},
            {"index":0,
            "relevance_score":0.1}],
            "usage":{"tokens":42}});
        assert_eq!(
            parse_scores(&serde_json::to_vec(&valid).unwrap(), 2).unwrap(),
            [0.1, 0.9]
        );
        for rows in [
            serde_json::json!([]),
            serde_json::json!([{"index":0,"relevance_score":1}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":0,"relevance_score":2}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":2,"relevance_score":2}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":-1,"relevance_score":2}]),
            serde_json::json!([{"index":0,"relevance_score":1},{"index":1,"relevance_score":null}]),
            serde_json::json!([{"index":0,
                "relevance_score":1},
                {"index":1,
                "relevance_score":"NaN"}]),
        ] {
            assert_eq!(
                parse_scores(
                    &serde_json::to_vec(&serde_json::json!({envelope:rows})).unwrap(),
                    2
                ),
                Err(ReaderError::RerankResponseInvalid)
            );
        }
    }
    for bytes in [
        b"[]".as_slice(),
        b"{}",
        b"{\"data\":[],\"results\":[]}",
        b"{\"items\":[]}",
        b"{\"data\":[{\"index\":0,\"relevance_score\":1e999}]}",
    ] {
        assert_eq!(
            parse_scores(bytes, 1),
            Err(ReaderError::RerankResponseInvalid)
        );
    }
}

#[test]
fn concurrent_reservations_are_capped_and_never_overflow() {
    let config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"1s",
        "spend_limit_microusd":100,
        "max_call_cost_microusd":10}))
        .unwrap();
    let reranker = Reranker::new().unwrap();
    let admitted = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..32 {
            scope.spawn(|| {
                if reranker.reserve(&config).is_ok() {
                    admitted.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    });
    assert_eq!(admitted.load(Ordering::Relaxed), 10);
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 100);
    reranker.spent.store(u64::MAX - 1, Ordering::Relaxed);
    assert_eq!(
        reranker.reserve(&config),
        Err(ReaderError::RerankSpendExhausted)
    );
}

#[tokio::test]
async fn payload_and_deadline_skip_before_spend_or_http() {
    let config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1:9/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"1s",
        "spend_limit_microusd":10,
        "max_call_cost_microusd":10}))
        .unwrap();
    let reranker = Reranker::new().unwrap();
    assert_eq!(
        reranker
            .scores(
                &config,
                "q",
                vec!["x".repeat(MAX_TEXT_BYTES)],
                Instant::now() + std::time::Duration::from_secs(1),
                std::future::ready(Ok(())),
            )
            .await,
        Err(ReaderError::RerankPayloadLimit)
    );
    assert_eq!(
        reranker
            .scores(
                &config,
                "q",
                vec!["text".into()],
                Instant::now() - std::time::Duration::from_secs(1),
                std::future::ready(Ok(())),
            )
            .await,
        Err(ReaderError::RerankDeadline)
    );
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 0);
}

/// A provider that cannot be reached fails the call, charged as sent; a key
/// whose variable is not set fails it before it is charged.
#[tokio::test]
async fn an_unreachable_provider_or_an_unset_key_fails_the_call() {
    let mut config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1:9/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"5s",
        "spend_limit_microusd":100,
        "max_call_cost_microusd":10}))
        .unwrap();
    let reranker = Reranker::new().unwrap();
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    let text = || vec!["text".to_owned()];
    let ready = || std::future::ready(Ok(()));
    assert_eq!(
        reranker
            .scores(&config, "q", text(), deadline, ready())
            .await,
        Err(ReaderError::RerankProviderFailed)
    );
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 10);
    config.api_key = Some(fyrr_core::config::SecretRef {
        env: "FYRR_TEST_UNSET_RERANK_KEY".into(),
    });
    assert_eq!(
        reranker
            .scores(&config, "q", text(), deadline, ready())
            .await,
        Err(ReaderError::RerankProviderFailed)
    );
    assert_eq!(reranker.spent.load(Ordering::Relaxed), 10);
}

#[test]
fn clients_that_share_a_counter_share_the_limit() {
    let config: RerankConfig =
        serde_json::from_value(serde_json::json!({"endpoint":"http://127.0.0.1/rerank",
        "model":"test",
        "candidates":1,
        "weight":1.0,
        "deadline":"1s",
        "spend_limit_microusd":30,
        "max_call_cost_microusd":10}))
        .unwrap();
    let spent = Arc::new(AtomicU64::new(0));
    let (first, second) = (
        Reranker::charging(spent.clone()).unwrap(),
        Reranker::charging(spent).unwrap(),
    );
    assert!(first.reserve(&config).is_ok());
    assert!(second.reserve(&config).is_ok());
    assert!(first.reserve(&config).is_ok());
    assert_eq!(
        second.reserve(&config),
        Err(ReaderError::RerankSpendExhausted)
    );
}
