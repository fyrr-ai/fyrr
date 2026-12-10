use super::*;
use crate::ReaderError;

fn metric_value(text: &str, series: &str) -> i64 {
    text.lines()
        .find_map(|line| {
            line.strip_prefix(series)
                .and_then(|rest| rest.strip_prefix(' '))
                .and_then(|value| value.parse().ok())
        })
        .unwrap_or(0)
}

#[test]
fn process_query_keys_include_the_profile_and_exact_utf8() {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='query-key'\n[storage]\nuri='s3://query-key'\n[embedding]\n\
            endpoint='https://fake.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    // Only a live reader keys its queries: without live calls the cache is empty.
    config.reader_live = true;
    config.spend = Some(fyrr_core::config::SpendConfig {
        limit_microusd: 1000,
        max_call_microusd: 10,
    });
    let pool = Arc::new(Semaphore::new(128));
    let cache = QueryEmbeddings::new(&config, pool.clone()).unwrap();
    let baseline = cache.prepare(&["é", "e\u{301}"]).unwrap();
    let raw: Key = Sha256::digest("é".as_bytes()).into();
    assert_ne!(baseline.keys[0], baseline.keys[1]);
    assert_ne!(baseline.keys[0], raw);
    // Length-prefixed framing prevents collisions across profile/query boundaries.
    assert_ne!(query_key("ab", "cd"), query_key("abc", "d"));
    assert_ne!(query_key("abquery", "cd"), query_key("ab", "querycd"));
    config.roles.query.prefix = Some("query:".into());
    let prefixed = QueryEmbeddings::new(&config, pool).unwrap();
    let changed = prefixed.prepare(&["é"]).unwrap();
    assert_ne!(baseline.keys[0], changed.keys[0]);
}

/// Without live calls nothing fills the cache: a query computes no key, takes
/// no lock and no scratch of the generation pool for a copy, and is answered
/// without its vector, as before (#922, R4-18).
#[test]
fn a_reader_without_live_calls_keys_no_query() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='no-live'\n[storage]\nuri='s3://no-live'\n[embedding]\n\
            endpoint='https://fake.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    assert!(!config.reader_live);
    let pool = Arc::new(Semaphore::new(0));
    let cache = QueryEmbeddings::new(&config, pool.clone()).unwrap();
    for queries in [&["a", "b", "a"][..], &["cache-only query"]] {
        let work = cache.prepare(queries).unwrap();
        assert!(work.keys.is_empty());
        assert!(work._copies.is_none());
        assert_eq!(pool.available_permits(), 0);
        assert_eq!(
            work.vectors,
            vec![Err(ReaderError::EmbeddingUnavailable); queries.len()]
        );
    }
}

#[test]
fn query_cache_charges_memory_and_capacity_and_evicts_without_leaks() {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='query-cache'\n[storage]\nuri='s3://query-cache'\n[embedding]\n\
            endpoint='https://fake.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    config.dimensions = 512;
    config.reader_live = true;
    config.spend = Some(fyrr_core::config::SpendConfig {
        limit_microusd: 1000,
        max_call_microusd: 10,
    });
    // A vector of 512 numbers takes one page of 4 KiB: 4096 of them fill 16 MiB.
    let pool = Arc::new(Semaphore::new(4224));
    let cache = QueryEmbeddings::new(&config, pool.clone()).unwrap();
    let vector: Vector = Arc::from(vec![0.125; 512]);
    for entry in 0..4096 {
        cache.remember(cache.key(&entry.to_string()), Arc::clone(&vector));
    }
    // Re-reading entry "0" promotes it to MRU and shares the cached Arc<[f32]>.
    let first = cache.prepare(&["0"]).unwrap();
    let second = cache.prepare(&["0"]).unwrap();
    let first_vec = first.vectors[0].as_ref().unwrap();
    let second_vec = second.vectors[0].as_ref().unwrap();
    assert!(Arc::ptr_eq(first_vec, second_vec));
    drop((first, second));
    // Inserting one more entry evicts the cold LRU entry ("1"), keeping hot "0".
    cache.remember(cache.key("4096"), Arc::clone(&vector));
    assert_eq!(pool.available_permits(), 128);
    assert_eq!(cache.capacity.available_permits(), 0);
    {
        let state = cache.cache.lock().unwrap();
        assert_eq!(state.entries.len(), 4096);
        assert!(state.entries.contains_key(&cache.key("0")));
        assert!(!state.entries.contains_key(&cache.key("1")));
        assert!(state.entries.contains_key(&cache.key("2")));
        assert!(state.entries.contains_key(&cache.key("4096")));
    }
    drop(cache);
    assert_eq!(pool.available_permits(), 4224);
    let cache = QueryEmbeddings::new(&config, pool.clone()).unwrap();
    let work = cache.prepare(&["one", "two"]).unwrap();
    assert_eq!(
        pool.available_permits(),
        4219,
        "request copies are charged separately"
    );
    drop(work);
    assert_eq!(pool.available_permits(), 4224);
    let exhausted = QueryEmbeddings::new(&config, Arc::new(Semaphore::new(0))).unwrap();
    assert!(matches!(
        exhausted.prepare(&["busy"]),
        Err(ReaderError::Busy)
    ));
}

#[tokio::test]
async fn transient_memory_contention_does_not_wipe_query_cache() {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='query-contention'\n[storage]\nuri='s3://query-contention'\n\
         [embedding]\nendpoint='https://fake.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    config.dimensions = 512;
    config.reader_live = true;
    config.spend = Some(fyrr_core::config::SpendConfig {
        limit_microusd: 1000,
        max_call_microusd: 10,
    });
    let pool = Arc::new(Semaphore::new(20));
    {
        let cache = QueryEmbeddings::new(&config, pool.clone()).unwrap();
        let vector: Vector = Arc::from(vec![0.125; 512]);
        for entry in 0..10 {
            cache.remember(cache.key(&entry.to_string()), Arc::clone(&vector));
        }
        // Another consumer exhausts the remaining memory and waits for more permits.
        let held = pool.clone().try_acquire_many_owned(10).unwrap();
        let waiter = pool.acquire_many(10);
        tokio::pin!(waiter);
        assert!(futures::poll!(&mut waiter).is_pending());

        cache.remember(cache.key("contended"), Arc::clone(&vector));
        {
            let state = cache.cache.lock().unwrap();
            // Eviction is capped to the single entry's pages, leaving the cache intact.
            assert_eq!(state.entries.len(), 9);
            assert!(!state.entries.contains_key(&cache.key("0")));
            assert!(state.entries.contains_key(&cache.key("1")));
            assert!(!state.entries.contains_key(&cache.key("contended")));
        }
        assert_eq!(cache.capacity.available_permits(), CACHE_PAGES as usize - 9);
        drop(held);
    }
    assert_eq!(pool.available_permits(), 20);
}

#[tokio::test]
async fn query_embedding_metrics_count_cache_hits_misses_calls_and_retries() {
    use axum::{Json, Router, http::StatusCode, routing::post};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let attempts = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&attempts);
    let app = Router::new().route(
        "/v1/embeddings",
        post(move || {
            let counter = Arc::clone(&counter);
            async move {
                if counter.fetch_add(1, Ordering::Relaxed) == 0 {
                    return (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({})));
                }
                (
                    StatusCode::OK,
                    Json(serde_json::json!({
                        "model": "BAAI/bge-m3",
                        "data": [
                            { "index": 0, "embedding": [1.0, 0.0, 0.0, 0.0] },
                            { "index": 1, "embedding": [0.0, 1.0, 0.0, 0.0] }
                        ]
                    })),
                )
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let mut config = fyrr_core::config::parse(&format!(
        "[namespace]\nname='query-metrics'\n[storage]\nuri='s3://query-metrics'\n\
         [embedding]\nendpoint='http://{address}/v1'\ndimensions=4\n"
    ))
    .unwrap()
    .config
    .embedding;
    config.reader_live = true;
    config.spend = Some(fyrr_core::config::SpendConfig {
        limit_microusd: 1000,
        max_call_microusd: 10,
    });
    let cache = QueryEmbeddings::new(&config, Arc::new(Semaphore::new(1024))).unwrap();

    let hits = || {
        metric_value(
            &crate::metrics::render(),
            "fyrr_reader_query_embedding_cache_total{outcome=\"hit\"}",
        )
    };
    let misses = || {
        metric_value(
            &crate::metrics::render(),
            "fyrr_reader_query_embedding_cache_total{outcome=\"miss\"}",
        )
    };
    let calls = || {
        metric_value(
            &crate::metrics::render(),
            "fyrr_reader_query_embedding_calls_total",
        )
    };
    let retries = || {
        metric_value(
            &crate::metrics::render(),
            "fyrr_reader_query_embedding_retries_total",
        )
    };

    let (m0, c0, r0) = (misses(), calls(), retries());
    let mut work = cache.prepare(&["alpha", "beta"]).unwrap();
    assert!(misses() - m0 >= 2);

    cache
        .complete(
            &mut work,
            &["alpha", "beta"],
            true,
            std::time::Instant::now() + std::time::Duration::from_secs(5),
            DenseElement::F32,
        )
        .await;
    assert!(work.vectors.iter().all(Result::is_ok));
    assert_eq!(attempts.load(Ordering::Relaxed), 2);
    assert!(calls() - c0 >= 2);
    assert!(retries() - r0 >= 1);

    let h1 = hits();
    let cached = cache.prepare(&["alpha", "beta"]).unwrap();
    assert!(cached.vectors.iter().all(Result::is_ok));
    assert!(Arc::ptr_eq(
        work.vectors[0].as_ref().unwrap(),
        cached.vectors[0].as_ref().unwrap()
    ));
    assert!(hits() - h1 >= 2);
    assert_eq!(attempts.load(Ordering::Relaxed), 2);

    server.abort();
}
