use super::*;
use crate::ReaderError;
use crate::embedding::digest;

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
    assert_ne!(baseline.keys[0], baseline.keys[1]);
    assert_ne!(baseline.keys[0], digest("é".as_bytes()));
    config.roles.query.prefix = Some("query:".into());
    let prefixed = QueryEmbeddings::new(&config, pool).unwrap();
    let changed = prefixed.prepare(&["é"]).unwrap();
    assert_ne!(baseline.keys[0], changed.keys[0]);
}

/// Without live calls nothing fills the cache: a query computes no key and takes
/// no lock, and is answered without its vector, as before (#922, R4-18).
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
    let cache = QueryEmbeddings::new(&config, Arc::new(Semaphore::new(0))).unwrap();
    let work = cache.prepare(&["a", "b", "a"]).unwrap();
    assert!(work.keys.is_empty());
    assert_eq!(
        work.vectors,
        vec![Err(ReaderError::EmbeddingUnavailable); 3]
    );
}

#[test]
fn cache_only_query_copies_use_existing_generation_scratch() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='cache-only-budget'\n[storage]\nuri='s3://cache-only-budget'\n\
            [embedding]\nendpoint='https://fake.invalid'\n",
    )
    .unwrap()
    .config
    .embedding;
    let pool = Arc::new(Semaphore::new(0));
    let cache = QueryEmbeddings::new(&config, pool.clone()).unwrap();
    let work = cache.prepare(&["cache-only query"]).unwrap();
    assert!(work._copies.is_none());
    assert_eq!(pool.available_permits(), 0);
    assert_eq!(work.vectors, [Err(ReaderError::EmbeddingUnavailable)]);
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
    let vector = vec![0.125; 512];
    for entry in 0..=4096 {
        cache.remember(&entry.to_string(), &vector);
    }
    assert_eq!(pool.available_permits(), 128);
    assert_eq!(cache.capacity.available_permits(), 0);
    {
        let state = cache.cache.lock().unwrap();
        assert_eq!(state.entries.len(), 4096);
        assert!(!state.entries.contains_key("0"));
        assert!(state.entries.contains_key("1"));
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
