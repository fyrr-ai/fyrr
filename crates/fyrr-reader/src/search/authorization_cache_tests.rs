use super::*;
use crate::serve::{ToolCall, cache_test_enqueue};
use std::sync::atomic::Ordering;

pub(super) fn key(subject: &str) -> AuthorizationCacheKey {
    AuthorizationCacheKey {
        namespace: "budget".into(),
        incarnation: "incarnation".into(),
        subject: subject.into(),
        identity: "identity".into(),
        identity_generation: 1,
        policy: "policy".into(),
        policy_generation: 1,
        content: 1,
    }
}
#[test]
fn authorization_cache_budget_exact_boundary_and_held_claim() {
    let mut cache = AuthorizationCache::default();
    let claim = cache
        .reserve(&key("one"), AUTHORIZATION_CACHE_MAX_BYTES)
        .unwrap();
    assert_eq!(claim.num_permits(), AUTHORIZATION_CACHE_MAX_BYTES);
    assert_eq!(cache.budget.available_permits(), 0);
    let held = claim.clone();
    drop(claim);
    assert!(cache.reserve(&key("two"), 1).is_none());
    drop(held);
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES
    );
    assert!(
        cache
            .reserve(&key("two"), AUTHORIZATION_CACHE_MAX_BYTES)
            .is_some()
    );
}
#[test]
fn authorization_cache_budget_oversized_leaves_allowance() {
    let mut cache = AuthorizationCache::default();
    assert!(
        cache
            .reserve(&key("one"), AUTHORIZATION_CACHE_MAX_BYTES + 1)
            .is_none()
    );
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES
    );
    let claim = cache.reserve(&key("one"), 4096).unwrap();
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES - 4096
    );
    drop(claim);
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES
    );

    // Non-wiping reserve: pinned entries whose permits cannot be reclaimed
    // prevent an oversized newcomer from evicting existing entries.
    let mut small = AuthorizationCache::with_max_bytes(100);
    let pinned_claim = small.reserve(&key("pinned"), 60).unwrap();
    small.insert(
        key("pinned"),
        CachedAdmission {
            _cache_claim: pinned_claim,
            admission: Arc::new(Admission::nothing()),
        },
    );
    let _held = small.get(&key("pinned")).unwrap();
    let free_claim = small.reserve(&key("free"), 30).unwrap();
    small.insert(
        key("free"),
        CachedAdmission {
            _cache_claim: free_claim,
            admission: Arc::new(Admission::nothing()),
        },
    );
    let before_estimated = small.total_estimated_bytes();
    // 10 available + 30 reclaimable = 40 < 50: must fail without wiping `free` or `pinned`.
    assert!(small.reserve(&key("too-big"), 50).is_none());
    assert_eq!(small.subjects(), vec!["pinned", "free"]);
    assert_eq!(small.total_estimated_bytes(), before_estimated);
    // Replacing an existing key with an unsatisfiable size keeps the old entry intact.
    assert!(small.reserve(&key("free"), 50).is_none());
    assert_eq!(small.subjects(), vec!["pinned", "free"]);
    // When evicting the unpinned entry DOES suffice, only `free` is evicted and `pinned` stays.
    let fits = small.reserve(&key("fits"), 40).unwrap();
    assert_eq!(small.subjects(), vec!["pinned"]);
    drop(fits);
    drop(_held);
}
/// A late binding has the maps of the worker that walked meanwhile.
#[test]
fn an_entry_without_maps_does_not_replace_one_with_them() {
    let mut cache = AuthorizationCache::default();
    let admission = |maps: Option<Vec<PartitionMap>>| {
        Arc::new(Admission {
            maps: maps.map(Vec::into_boxed_slice),
            ..Admission::nothing()
        })
    };
    let (rows, routed) = (admission(None), admission(Some(Vec::new())));
    let kept = |cache: &mut AuthorizationCache| cache.get(&key("one")).unwrap().admission.clone();
    assert!(Arc::ptr_eq(&cache.keep(key("one"), rows.clone()), &rows));
    assert!(Arc::ptr_eq(
        &cache.keep(key("one"), routed.clone()),
        &routed
    ));
    assert!(Arc::ptr_eq(&kept(&mut cache), &routed));
    assert!(Arc::ptr_eq(&cache.keep(key("one"), rows.clone()), &routed));
    assert!(Arc::ptr_eq(&kept(&mut cache), &routed));
    // The later walk of two stays, and another subject has its own entry.
    let later = admission(Some(Vec::new()));
    assert!(Arc::ptr_eq(&cache.keep(key("one"), later.clone()), &later));
    assert!(Arc::ptr_eq(&kept(&mut cache), &later));
    assert!(Arc::ptr_eq(&cache.keep(key("two"), rows.clone()), &rows));
    assert_eq!(cache.subjects(), vec!["one", "two"]);
    let recomputed = |cache: &AuthorizationCache| -> usize {
        cache
            .iter()
            .into_iter()
            .map(|(k, e)| k.memory_bound() + e.estimated_private_bytes())
            .sum()
    };
    assert_eq!(cache.total_estimated_bytes(), recomputed(&cache));

    // O(1) LRU order and running `total_estimated_bytes` across touch, replace,
    // subject invalidation, and `retain_content`.
    let mut k3 = key("three");
    k3.content = 2;
    let routed_with_map = admission(Some(vec![PartitionMap {
        total: Default::default(),
        segment: "seg".into(),
        admitted: vec![1, 2, 3].into_boxed_slice(),
        indexed_rows: 6,
        foreign: false,
    }]));
    cache.keep(k3.clone(), routed_with_map);
    assert_eq!(cache.subjects(), vec!["one", "two", "three"]);
    assert_eq!(cache.total_estimated_bytes(), recomputed(&cache));
    // Touching LRU `one` moves it to MRU without changing estimated bytes.
    assert!(cache.get(&key("one")).is_some());
    assert_eq!(cache.subjects(), vec!["two", "three", "one"]);
    assert_eq!(cache.total_estimated_bytes(), recomputed(&cache));
    // Replacing `two` with a routed entry moves it to MRU and updates the running total.
    cache.keep(
        key("two"),
        admission(Some(vec![PartitionMap {
            total: Default::default(),
            segment: "seg-two".into(),
            admitted: vec![4, 5].into_boxed_slice(),
            indexed_rows: 9,
            foreign: false,
        }])),
    );
    assert_eq!(cache.subjects(), vec!["three", "one", "two"]);
    assert_eq!(cache.total_estimated_bytes(), recomputed(&cache));
    // A delayed refresh cannot evict a newer mask or one built after recreation.
    assert!(
        cache
            .retire_subject_through("one", "incarnation", 0)
            .is_empty()
    );
    assert!(cache.retire_subject_through("one", "other", 1).is_empty());
    assert_eq!(
        cache.retire_subject_through("one", "incarnation", 1).len(),
        1
    );
    assert_eq!(cache.subjects(), vec!["three", "two"]);
    assert_eq!(cache.total_estimated_bytes(), recomputed(&cache));
    // A replacement can reuse the same version. Both the admission and
    // the content count of the previous namespace must release their space.
    k3.incarnation = "previous".into();
    cache.keep(k3, rows);
    let previous = cache.content_rows("previous", 2);
    cache.retain_content(|_, version| version == 2);
    assert_eq!(cache.subjects(), vec!["three", "three"]);
    assert_eq!(Arc::strong_count(&previous), 2);
    cache.retain_content(|of, _| of == "incarnation");
    assert_eq!(cache.subjects(), vec!["three"]);
    assert_eq!(cache.iter()[0].0.incarnation, "incarnation");
    assert_eq!(Arc::strong_count(&previous), 1);
    assert_eq!(cache.total_estimated_bytes(), recomputed(&cache));
    cache.retain_content(|_, _| false);
    assert!(cache.is_empty());
    assert_eq!(cache.total_estimated_bytes(), 0);
    assert_eq!(cache.backing_capacity(), 0);
}

#[tokio::test]
async fn single_flight_coalesces_survives_leader_cancel_and_retries_errors() {
    use super::authorization_cache::RouteResult;
    use futures::FutureExt;
    use std::sync::atomic::AtomicUsize;

    let cache = Arc::new(std::sync::Mutex::new(AuthorizationCache::default()));
    let k = key("flight");

    // 1. N concurrent cold callers for the same admission key run only 1 build.
    let builds = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let (gate_tx, gate_rx) = tokio::sync::watch::channel(false);
    let start_admission = |fail: bool| {
        let (builds, entered, mut gate) = (builds.clone(), entered.clone(), gate_rx.clone());
        cache
            .lock()
            .unwrap()
            .admission_flights
            .join_or_start(k.clone(), &cache, move |guard| {
                async move {
                    builds.fetch_add(1, Ordering::SeqCst);
                    entered.notify_one();
                    let _ = gate.wait_for(|open| *open).await;
                    if fail {
                        return Err(StorageUnavailable);
                    }
                    guard.keep(Arc::new(Admission::nothing()))
                }
                .boxed()
            })
    };

    drop(start_admission(false));
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));

    let (f0, f1, f2, f3) = (
        start_admission(false),
        start_admission(false),
        start_admission(false),
        start_admission(false),
    );
    let j0 = tokio::spawn(f0);
    entered.notified().await;
    let (j1, j2, j3) = (tokio::spawn(f1), tokio::spawn(f2), tokio::spawn(f3));
    gate_tx.send_replace(true);
    let results = [
        j0.await.unwrap().unwrap(),
        j1.await.unwrap().unwrap(),
        j2.await.unwrap().unwrap(),
        j3.await.unwrap().unwrap(),
    ];
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    assert!(results.iter().all(|a| Arc::ptr_eq(a, &results[0])));
    assert!(Arc::ptr_eq(
        &cache.lock().unwrap().get(&k).unwrap().admission,
        &results[0]
    ));
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));

    // 2. Cancelling the leader leaves sibling waiter completing; cancelling the
    //    sole waiter removes the in-flight entry immediately.
    gate_tx.send_replace(false);
    builds.store(0, Ordering::SeqCst);
    let mut leader = Box::pin(start_admission(false));
    let sibling = start_admission(false);
    tokio::select! {
        () = entered.notified() => {},
        _ = &mut leader => panic!("leader finished before release"),
    }
    drop(leader);
    gate_tx.send_replace(true);
    assert!(sibling.await.is_ok());
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));

    gate_tx.send_replace(false);
    let mut sole = Box::pin(start_admission(false));
    tokio::select! {
        () = entered.notified() => {},
        _ = &mut sole => panic!("sole finished before release"),
    }
    drop(sole);
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));

    // 3. Errors are NOT cached: concurrent callers see the error, then retry succeeds.
    gate_tx.send_replace(false);
    builds.store(0, Ordering::SeqCst);
    let e0 = tokio::spawn(start_admission(true));
    entered.notified().await;
    let e1 = tokio::spawn(start_admission(true));
    gate_tx.send_replace(true);
    assert_eq!(e0.await.unwrap().unwrap_err(), StorageUnavailable);
    assert_eq!(e1.await.unwrap().unwrap_err(), StorageUnavailable);
    assert_eq!(builds.load(Ordering::SeqCst), 1);
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));
    gate_tx.send_replace(false);
    let retry = tokio::spawn(start_admission(false));
    entered.notified().await;
    gate_tx.send_replace(true);
    assert!(retry.await.unwrap().is_ok());
    assert_eq!(builds.load(Ordering::SeqCst), 2);

    // 4. Route single-flight: coalesces, survives leader cancel, and retries errors.
    let walks = Arc::new(AtomicUsize::new(0));
    let start_route = |fail: bool| {
        let (walks, entered, mut gate) = (walks.clone(), entered.clone(), gate_rx.clone());
        cache
            .lock()
            .unwrap()
            .route_flights
            .join_or_start(k.clone(), &cache, move |guard| {
                async move {
                    walks.fetch_add(1, Ordering::SeqCst);
                    entered.notify_one();
                    let _ = gate.wait_for(|open| *open).await;
                    if fail {
                        return RouteResult {
                            outcome: Err(PartitionMapUnavailable),
                            fallback_probes: 16,
                        };
                    }
                    let routed = Arc::new(Admission {
                        maps: Some(Box::default()),
                        fallback_probes: 32,
                        ..Admission::nothing()
                    });
                    RouteResult {
                        outcome: guard.keep(routed).map(Some),
                        fallback_probes: 32,
                    }
                }
                .boxed()
            })
    };
    gate_tx.send_replace(false);
    let mut r_leader = Box::pin(start_route(false));
    let r_sibling = start_route(false);
    tokio::select! {
        () = entered.notified() => {},
        _ = &mut r_leader => panic!("route leader finished before release"),
    }
    drop(r_leader);
    gate_tx.send_replace(true);
    let res = r_sibling.await;
    assert_eq!(res.fallback_probes, 32);
    assert!(res.outcome.unwrap().is_some());
    assert_eq!(walks.load(Ordering::SeqCst), 1);
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));

    gate_tx.send_replace(false);
    let r_err = tokio::spawn(start_route(true));
    entered.notified().await;
    gate_tx.send_replace(true);
    let failed = r_err.await.unwrap();
    assert_eq!(failed.outcome.unwrap_err(), PartitionMapUnavailable);
    assert_eq!(failed.fallback_probes, 16);
    assert_eq!(cache.lock().unwrap().in_flight_counts(), (0, 0));
    gate_tx.send_replace(false);
    let r_ok = tokio::spawn(start_route(false));
    entered.notified().await;
    gate_tx.send_replace(true);
    assert!(r_ok.await.unwrap().outcome.unwrap().is_some());
    assert_eq!(walks.load(Ordering::SeqCst), 3);
}

/// Binds `count` subjects in turn, each charged `bytes` more than its smallest
/// entry, and returns the subjects the cache holds and the bytes it accounts.
fn fill(count: usize, bytes: usize) -> (usize, usize) {
    let mut cache = AuthorizationCache::default();
    for n in 0..count {
        let key = key(&format!("{n:064}"));
        let admission = Arc::new(Admission::nothing());
        let incoming = key.memory_bound() + admission.memory_bound() + bytes;
        let claim = cache.reserve(&key, incoming).unwrap();
        cache.insert(
            key,
            CachedAdmission {
                _cache_claim: claim,
                admission,
            },
        );
    }
    let accounted = AUTHORIZATION_CACHE_MAX_BYTES - cache.budget.available_permits();
    (cache.len(), accounted)
}
#[test]
fn authorization_cache_holds_1024_subjects_inside_the_byte_budget() {
    // Small admissions: the subjects are the limit, at about 2 MiB.
    let (subjects, accounted) = fill(1100, 0);
    assert_eq!(subjects, 1024);
    assert!(accounted < 2 * 1024 * 1024, "{accounted}");
    // Large ones: the bytes are, long before 1024 subjects.
    let (subjects, accounted) = fill(1100, 1024 * 1024);
    assert_eq!(subjects, 127);
    assert!(accounted <= AUTHORIZATION_CACHE_MAX_BYTES, "{accounted}");
}

fn writer(config: &std::path::Path, args: &[&str]) {
    let output = std::process::Command::new(std::env::var_os("FYRR_TEST_CACHE_WRITER").unwrap())
        .arg("--config")
        .arg(config)
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "writer failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
async fn request(
    service: &crate::serve::McpService,
    subject: &crate::auth::AuthenticatedSubject,
    args: &QueryRequest,
) -> serde_json::Value {
    let reply = cache_test_enqueue(
        service,
        ToolCall::Search(Box::new(args.clone())),
        subject.clone(),
    )
    .await
    .await
    .unwrap();
    assert_ne!(reply.is_error, Some(true), "{:?}", reply.structured_content);
    reply.structured_content.unwrap()
}
async fn held_boundary(
    gate: &crate::serve::TestGate,
    reply: &mut tokio::sync::oneshot::Receiver<rmcp::model::CallToolResult>,
) {
    tokio::select! {
        () = gate.entered.notified() => {},
        result = reply => {
            let result = result.unwrap();
            let code = result.structured_content.as_ref()
                .and_then(|value| value.get("code"))
                .and_then(serde_json::Value::as_str).unwrap_or("none");
            panic!("request completed before held boundary: {code}");
        }
    }
}
async fn filters(
    service: &crate::serve::McpService,
    subject: &crate::auth::AuthenticatedSubject,
) -> serde_json::Value {
    let reply = cache_test_enqueue(
        service,
        ToolCall::ListFilters(fyrr_core::mcp::ListFiltersInput {
            include_sources: None,
            deadline_ms: None,
        }),
        subject.clone(),
    )
    .await
    .await
    .unwrap();
    assert_ne!(reply.is_error, Some(true), "{:?}", reply.structured_content);
    let mut result = reply.structured_content.unwrap();
    result.as_object_mut().unwrap().remove("metadata");
    result
}
fn cache_subjects(
    config: &fyrr_core::config::Config,
    identity: &fyrr_core::publication::GenerationPointer,
) -> Vec<crate::auth::AuthenticatedSubject> {
    (0..3)
        .map(|i| crate::auth::AuthenticatedSubject {
            read_storage: false,
            key: hash_principal(config, "key", &format!("cache-subject-{i}")).unwrap(),
            identity: Some(identity.clone()),
            admitted: None,
            api_key: None,
            expires: fyrr_core::clock::now().timestamp() + 3600,
        })
        .collect()
}

fn cached(
    cache: &std::sync::Mutex<AuthorizationCache>,
    subject: &crate::auth::AuthenticatedSubject,
) -> Arc<Admission> {
    let cache = cache.lock().unwrap();
    let entries = cache.iter();
    let entry = entries
        .into_iter()
        .find(|(key, _)| key.subject == subject.key);
    entry.unwrap().1.admission.clone()
}

/// The series of `/metrics` whose name starts with `prefix`, with their values.
fn series(prefix: &str) -> BTreeMap<String, String> {
    crate::metrics::render()
        .lines()
        .filter(|line| line.starts_with(prefix))
        .filter_map(|line| line.rsplit_once(' '))
        .map(|(series, value)| (series.to_owned(), value.to_owned()))
        .collect()
}

/// A fetch counts the rows of its grant only: one of a document the grant
/// does not cover changes the rows of no metric, whether the document exists
/// or not, and both change the timing histogram alike. The fixture's sources
/// share their files, so every document of `denied` has an `allowed` twin of
/// the same root and URI: the grant here is `reader`'s less both rows of
/// `0.txt`.
async fn fetch_counts_admitted_rows_only(reader: &mut PreparedReader) {
    let root = |root: &str| -> FetchInput {
        serde_json::from_value(serde_json::json!({"source_id": "allowed", "root_id": root}))
            .unwrap()
    };
    let mut scan = reader.dataset.scan();
    scan.project::<&str>(&[]).unwrap();
    scan.filter("root_id = '0.txt'").unwrap().with_row_id();
    let batch = scan.try_into_batch().await.unwrap();
    let located: RowAddrTreeMap = ids(&batch).unwrap().values().iter().copied().collect();
    assert_eq!(batch.num_rows(), 2, "0.txt of both sources");
    let granted = reader.rows.for_request();
    let rest = granted.eligible().allow_list().unwrap().clone() - &located;
    reader.rows = RowSelection::Complete {
        admission: Arc::new(Admission {
            eligible: Arc::new(RowAddrMask::from_allowed(rest)),
            ..Admission::nothing()
        }),
        maps_enabled: false,
    };
    let rows = || series("fyrr_reader_filter_mask_rows_total");
    let fetches = || series("fyrr_reader_filter_mask_seconds_count");
    let count = |series: &BTreeMap<String, String>, key: &str| -> u64 {
        series.get(key).map_or(0, |value| value.parse().unwrap())
    };
    let timed = r#"fyrr_reader_filter_mask_seconds_count{kind="fetch"}"#;
    for document in ["0.txt", "missing.txt"] {
        let (before, fetched) = (rows(), fetches());
        let answer = reader.fetch(&root(document)).await.unwrap();
        assert!(answer.documents.is_empty(), "{document}");
        assert_eq!(rows(), before, "{document}");
        assert_eq!(
            count(&fetches(), timed),
            count(&fetched, timed) + 1,
            "{document}"
        );
    }
    reader.rows = granted;
    let before = rows();
    let answer = reader.fetch(&root("0.txt")).await.unwrap();
    assert_eq!(answer.documents.len(), 1);
    let counted = r#"fyrr_reader_filter_mask_rows_total{kind="fetch"}"#;
    assert_eq!(
        count(&rows(), counted),
        count(&before, counted) + 1,
        "the one admitted row of 0.txt is counted"
    );
}

/// A subject only needs partition maps when its search can probe the index.
async fn maps_come_with_the_first_dense_search(
    reader: &PreparedReader,
    subject: &crate::auth::AuthenticatedSubject,
) {
    let cache = &reader.namespace.admission_cache;
    // The fixture's first document.
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let search =
        |body: serde_json::Value| -> QueryRequest { serde_json::from_value(body).unwrap() };
    let dense = search(serde_json::json!({"vector": vector, "limit": 10}));
    let stores = || reader.dataset.session().store_registry().stats().misses;
    let built = stores();
    let (mut first, mut second) = (reader.request(), reader.request());
    // Workers read through the generation's Lance store: none builds one.
    assert_eq!(stores(), built);
    first.bind_subject(subject, true).await.unwrap();
    let fetched = first
        .fetch(
            &serde_json::from_value(
                serde_json::json!({"source_id": "allowed", "root_id": "0.txt"}),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fetched.documents.len(), 1);
    fetch_counts_admitted_rows_only(&mut first).await;
    let exact = search(serde_json::json!({"vector": vector, "limit": 10, "exact": true}));
    first.search(&exact).await.unwrap();
    // Two workers binding one subject share the cache's allocation: a hit
    // copies nothing, and nothing a worker does can change another's mask.
    second.bind_subject(subject, true).await.unwrap();
    let rows = first.admission().clone();
    assert!(Arc::ptr_eq(&rows, second.admission()));
    assert!(Arc::ptr_eq(&rows, &cached(cache, subject)));
    assert!(rows.maps.is_none() && !first.rows.maps_enabled());

    // These workers get a generation cell nobody has walked, settled with room
    // for the partition table (the fixture's index is small enough that its
    // roots take what the claim holds beyond them, so the reader itself has
    // none): the first walk reads the table and every later grant counts its
    // maps from it without a read.
    let table_of = |generation: &Generation| {
        generation
            .roots()
            .unwrap()
            .table
            .get()
            .cloned()
            .flatten()
            .unwrap()
    };
    let fresh = Generation::new(
        reader.generation.publication.clone(),
        reader.generation.reservation.settled_for_test(true),
    );
    first.generation = fresh.clone();
    second.generation = fresh.clone();

    // The filter leaves too few rows for the index to beat an exact scan.
    let narrow = search(serde_json::json!({
        "vector": vector,
        "filter": {"field": "root_id", "op": "eq", "value": "0.txt"}
    }));
    *first.test_hooks.takes.lock().unwrap() = Some(Vec::new());
    let hits = first.search(&narrow).await.unwrap().hits;
    let takes = first.test_hooks.takes.lock().unwrap().take().unwrap();
    let vector_rows: Vec<_> = takes
        .iter()
        .filter(|(columns, _)| columns.iter().any(|name| name == "vector"))
        .map(|(_, rows)| *rows)
        .collect();
    assert_eq!(vector_rows, [1], "take only the authorized vector");
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].root_id, "0.txt");
    assert!(
        fresh
            .roots()
            .is_none_or(|roots| roots.table.get().is_none())
    );
    assert!(first.admission().maps.is_none());

    // A walk dropped after its first partition leaves no maps, no table and
    // the rows of the binding.
    let walk = &reader.test_hooks.partition_walk;
    walk.enabled.store(true, Ordering::SeqCst);
    tokio::select! {
        () = walk.entered.notified() => {},
        result = first.search(&dense) => panic!("searched without a walk: {result:?}"),
    }
    assert!(Arc::ptr_eq(&rows, first.admission()) && !first.rows.maps_enabled());
    assert!(Arc::ptr_eq(&rows, &cached(cache, subject)));
    assert!(fresh.roots().unwrap().table.get().is_none());

    // The next dense search walks, and shares what it found with a worker that
    // was bound before it.
    let after_fetch = first.search(&dense).await.unwrap();
    assert!(first.rows.maps_enabled() && first.admission().maps.is_some());
    // The walk and the mask build are on `/metrics`.
    let text = crate::metrics::render();
    for series in [
        r#"fyrr_reader_partition_walk_seconds_count{phase="table"}"#,
        r#"fyrr_reader_partition_walk_seconds_count{phase="count"}"#,
        r#"fyrr_reader_partition_walk_seconds_count{phase="roots"}"#,
        "fyrr_reader_partition_walk_partitions_total ",
        "fyrr_reader_partition_walk_rows_total ",
        r#"fyrr_reader_admission_build_seconds_count{retired="0"}"#,
        r#"fyrr_reader_admission_rows_total{retired="0"}"#,
        r#"fyrr_reader_filter_mask_seconds_count{kind="fetch"}"#,
        r#"fyrr_reader_filter_mask_rows_total{kind="fetch"}"#,
    ] {
        assert!(text.contains(series), "{series}\n{text}");
    }
    assert_eq!(first.admission().eligible, rows.eligible);
    assert_eq!(first.admission().unindexed, rows.unindexed);
    assert!(Arc::ptr_eq(first.admission(), &cached(cache, subject)));
    assert!(rows.maps.is_none(), "a bound admission never changes");
    second.search(&dense).await.unwrap();
    assert!(second.rows.maps_enabled() && Arc::ptr_eq(first.admission(), second.admission()));
    // The walk read the partition table, which the other worker counted from.
    let walked = table_of(&fresh);
    assert_eq!(
        cached(cache, subject).memory_bound(),
        rows.memory_bound()
            + first.admission().partition_bytes()
            + first.admission().maps.as_ref().unwrap().len() * 128,
        "the cache is charged for the maps"
    );

    // Without the fetch, and with the sub-query and recall lanes, the search
    // is the routed one: it rescores more rows than Lance's own search reads.
    let (routed, by_index) = {
        let mut telemetry = Telemetry::default();
        let (rows, by_index) = first
            .dense_traced(&vector, DENSE_CANDIDATES, false, None, &mut telemetry)
            .await
            .unwrap();
        let rows = rows.keys().unwrap();
        assert!(telemetry.stage_us.contains_key("dense_sparse_read"));
        assert_eq!(rows[0].root, "0.txt");
        // This subject sees one record per root, all from "allowed". Ranking
        // by roots alone must preserve the entire pre-fusion recall window.
        let (roots, _) = first
            .dense_traced(
                &vector,
                DENSE_CANDIDATES,
                false,
                Some(dense::DensePage {
                    key_source: Some("allowed"),
                    rescore: dense::Rescore::Window,
                    defer_standalone: None,
                }),
                &mut Telemetry::default(),
            )
            .await
            .unwrap();
        let roots = roots.keys().unwrap();
        assert_eq!(roots.len(), rows.len());
        for (root, row) in roots.iter().zip(&rows) {
            assert_eq!((root.row_id, root.score), (row.row_id, row.score));
            assert_eq!((&root.source, &root.root), (&row.source, &row.root));
            assert!(root.record.is_none() && row.record.is_some());
        }
        (telemetry.dense_candidates_fetched, by_index)
    };
    assert!(by_index && routed >= (DENSE_CANDIDATES * RESCORE_INITIAL) as u64);
    assert_eq!(
        after_fetch.metadata.telemetry.dense_candidates_fetched,
        routed
    );
    // Two workers can share an index while using different search settings.
    let namespace = Arc::make_mut(&mut second.namespace);
    let config = Arc::make_mut(&mut namespace.config);
    config.reader.vector_search.insert(
        config.namespace.name.clone(),
        fyrr_core::config::VectorSearch {
            rescore_candidates: Some(96),
            ..Default::default()
        },
    );
    let tuned = second.search(&dense).await.unwrap();
    assert_eq!(tuned.metadata.telemetry.dense_candidates_fetched, 96);
    assert_eq!(tuned.hits[0].root_id, after_fetch.hits[0].root_id);
    let mut sub_queries = search(serde_json::json!({}));
    sub_queries.members.sub_queries = Some(vec![
        serde_json::from_value(serde_json::json!({"vector": vector, "limit": 10})).unwrap(),
    ]);
    for lane in [&dense, &sub_queries] {
        cache.lock().unwrap().clear();
        let mut worker = reader.request();
        worker.generation = fresh.clone();
        worker.bind_subject(subject, true).await.unwrap();
        assert!(!worker.rows.maps_enabled());
        let answer = worker.search(lane).await.unwrap();
        assert!(worker.rows.maps_enabled());
        assert_eq!(answer.metadata.telemetry.dense_candidates_fetched, routed);
        assert!(
            Arc::ptr_eq(&table_of(&worker.generation), &walked),
            "one table for every grant"
        );
        let found = |hits: &[fyrr_core::mcp::SearchHit]| -> Vec<(String, f64)> {
            hits.iter()
                .map(|hit| (hit.root_id.clone(), hit.score))
                .collect()
        };
        assert_eq!(found(&answer.hits), found(&after_fetch.hits));
    }
    // A generation whose settlement kept no room for the partition table has
    // none: every grant walks by row, as on main, with the same maps and hits.
    cache.lock().unwrap().clear();
    let mut walker = reader.request();
    walker.generation = Generation::new(
        reader.generation.publication.clone(),
        reader.generation.reservation.settled_for_test(false),
    );
    walker.bind_subject(subject, true).await.unwrap();
    let by_row = r#"fyrr_reader_partition_walk_seconds_count{phase="partitions"}"#;
    let walks = || series(by_row).get(by_row).cloned();
    let before = walks();
    let answer = walker.search(&dense).await.unwrap();
    assert!(walker.rows.maps_enabled());
    assert!(
        walker
            .generation
            .roots()
            .unwrap()
            .table
            .get()
            .unwrap()
            .is_none()
    );
    assert_ne!(walks(), before, "the grant walked by row");
    let maps = |admission: &Admission| -> Vec<(String, Vec<u32>, u64, bool)> {
        let maps = admission.maps.as_deref().unwrap();
        maps.iter()
            .map(|m| {
                (
                    m.segment.to_string(),
                    m.admitted.to_vec(),
                    m.indexed_rows,
                    m.foreign,
                )
            })
            .collect()
    };
    assert_eq!(
        maps(walker.admission()),
        maps(first.admission()),
        "the table's maps"
    );
    let found: Vec<_> = answer
        .hits
        .iter()
        .map(|hit| (&hit.root_id, hit.score))
        .collect();
    let expected: Vec<_> = after_fetch
        .hits
        .iter()
        .map(|hit| (&hit.root_id, hit.score))
        .collect();
    assert_eq!(found, expected);
    // A mask build counts the rows it admits, not those its scan returned: with
    // the subject's source retired, the scan returns its rows and none counts.
    cache.lock().unwrap().clear();
    let mut retiring = reader.request();
    let mut policy = (*retiring.policy).clone();
    policy.retired_sources.insert(
        "allowed".into(),
        fyrr_core::publication::RetiredSource {
            retired_at: fyrr_core::clock::now(),
            purged_at: None,
        },
    );
    retiring.policy = Arc::new(policy);
    let value = |key: &str| -> f64 {
        series(key)
            .get(key)
            .map_or(0.0, |value| value.parse().unwrap())
    };
    let (admitted, built) = (
        r#"fyrr_reader_admission_rows_total{retired="1"}"#,
        r#"fyrr_reader_admission_build_seconds_count{retired="1"}"#,
    );
    let before = (value(admitted), value(built));
    retiring.bind_subject(subject, true).await.unwrap();
    assert_eq!(retiring.admission().admitted, 0);
    assert_eq!((value(admitted), value(built)), (before.0, before.1 + 1.0));
    cache.lock().unwrap().clear();
    // Concurrent cold bindings for one key coalesce into a single scan, and
    // cancelling the leader leaves its sibling waiter completing cleanly.
    let (mut slow, mut quick) = (reader.request(), reader.request());
    let built_key = r#"fyrr_reader_admission_build_seconds_count{retired="0"}"#;
    let scan = &reader.test_hooks.admission_scan;
    let builds_before = value(built_key);
    scan.enabled.store(true, Ordering::SeqCst);
    let mut slow_build = Box::pin(slow.bind_subject(subject, true));
    tokio::select! {
        () = scan.entered.notified() => {},
        result = &mut slow_build => panic!("bound before it was held: {result:?}"),
    }
    let mut quick_build = Box::pin(quick.bind_subject(subject, true));
    tokio::select! {
        biased;
        result = &mut quick_build => panic!("sibling did not coalesce: {result:?}"),
        () = tokio::task::yield_now() => {},
    }
    scan.release.add_permits(1);
    let (slow_res, quick_res) = tokio::join!(slow_build, quick_build);
    slow_res.unwrap();
    quick_res.unwrap();
    assert_eq!(
        value(built_key),
        builds_before + 1.0,
        "one scan for two cold bindings"
    );
    assert!(Arc::ptr_eq(slow.admission(), quick.admission()));
    assert!(Arc::ptr_eq(quick.admission(), &cached(cache, subject)));
    // A template learns probes only from requests of its own generation: a
    // request that finishes after a switch searched the index before.
    let mut template = reader.request();
    let probes = template.fallback_probes;
    let mut older = reader.request();
    template.upgrade_generation().unwrap();
    older.fallback_probes = probes + 4096;
    template.learn(older);
    assert_eq!(template.fallback_probes, probes);
    let mut own = template.request();
    own.fallback_probes = probes + 1;
    template.learn(own);
    assert_eq!(template.fallback_probes, probes + 1);
    // A same-head request without maps never downgrades a template that already
    // holds certified maps.
    let mut without_maps = template.request();
    without_maps.rows.disable_maps();
    let had_maps = template.rows.maps_enabled();
    template.learn(without_maps);
    assert_eq!(template.rows.maps_enabled(), had_maps);
    // A listing's page stays with its request: the template keeps the
    // admission it held (this stdio subject's mask), so no page outlives its
    // request beside the mask the next request binds.
    let kept = template.admission().clone();
    let mut listing = template.request();
    listing.bind_subject(subject, false).await.unwrap();
    let page = search(serde_json::json!({"order": "updated_at"}));
    assert!(!listing.search(&page).await.unwrap().hits.is_empty());
    assert!(matches!(listing.rows, RowSelection::Page(_)));
    assert_eq!(
        listing.request().rows.eligible().max_len(),
        Some(0),
        "a new request cannot inherit a listing page"
    );
    template.learn(listing);
    assert!(Arc::ptr_eq(template.admission(), &kept));

    // Leader cancel during cold admission build and cold route walk still
    // completes for the sibling, starts only one flight each, performs real
    // storage I/O after the leader resets, and never credits the cancelled
    // worker's next request.
    let mut cold_cfg = over_http(&reader.namespace.config);
    cold_cfg.reader.mirror_max_bytes = 0;
    cold_cfg.reader.mirror_path = cold_cfg
        .reader
        .mirror_path
        .map(|path| format!("{path}-flight-cancel"));
    let cold_reader = PreparedReader::open(&cold_cfg).await.unwrap();
    let cold_cache = &cold_reader.namespace.admission_cache;
    let cold_scan = &cold_reader.test_hooks.admission_scan;
    let cold_walk = &cold_reader.test_hooks.partition_walk;
    let (mut cold_slow, mut cold_quick) = (cold_reader.request(), cold_reader.request());
    let builds_before = value(built_key);
    let ((adm_starts_before, adm_joins_before), _) = cold_cache.lock().unwrap().flight_metrics();
    cold_scan.enabled.store(true, Ordering::SeqCst);
    let mut leader = Box::pin(cold_slow.bind_subject(subject, true));
    tokio::select! {
        () = cold_scan.entered.notified() => {},
        result = &mut leader => panic!("leader bound before it was held: {result:?}"),
    }
    let mut waiter = Box::pin(cold_quick.bind_subject(subject, true));
    while cold_cache.lock().unwrap().flight_metrics().0.1 == adm_joins_before {
        tokio::select! {
            biased;
            result = &mut waiter => panic!("waiter did not join flight: {result:?}"),
            () = tokio::task::yield_now() => {},
        }
    }
    drop(leader);
    // Simulate `cold_slow` moving on to serve another request after cancellation.
    cold_slow.mirror.start_request(false);
    let adm_totals_before = cold_slow.mirror.totals();
    cold_scan.release.add_permits(1);
    waiter.await.unwrap();
    let adm_totals_after = cold_slow.mirror.totals();
    assert!(
        adm_totals_after.requests > adm_totals_before.requests,
        "detached admission flight must read storage after leader reset ({adm_totals_before:?} -> {adm_totals_after:?})"
    );
    assert_eq!(
        cold_slow.mirror.counters(),
        Default::default(),
        "detached flight I/O must not credit the cancelled worker's next request"
    );
    assert_eq!(value(built_key), builds_before + 1.0);
    assert_eq!(
        cold_cache.lock().unwrap().flight_metrics().0.0,
        adm_starts_before + 1,
        "cancelling leader after waiter joins must not start a second admission flight"
    );
    assert!(Arc::ptr_eq(
        cold_quick.admission(),
        &cached(cold_cache, subject)
    ));

    // Concurrent cold dense searches for one key coalesce into one partition walk,
    // and cancelling the leader does not cancel the sibling's walk or credit the
    // leader's next request with the remaining partition reads.
    let route = Arc::new(Generation {
        public_rows: Default::default(),
        public_route: Default::default(),
        roots: cold_reader.generation.roots.clone(),
        publication: cold_reader.generation.publication.clone(),
        reservation: cold_reader.generation.reservation.settled_for_test(true),
    });
    for worker in [&mut cold_slow, &mut cold_quick] {
        worker.generation = route.clone();
        worker.bind_subject(subject, true).await.unwrap();
        assert!(!worker.rows.maps_enabled());
    }
    let walk_counts_key = r#"fyrr_reader_partition_walk_seconds_count{phase="count"}"#;
    let walks_before = value(walk_counts_key);
    let (_, (route_starts_before, route_joins_before)) =
        cold_cache.lock().unwrap().flight_metrics();
    cold_walk.enabled.store(true, Ordering::SeqCst);
    let mut route_leader = Box::pin(cold_slow.search(&dense));
    tokio::select! {
        () = cold_walk.entered.notified() => {},
        result = &mut route_leader => panic!("routed before held walk: {result:?}"),
    }
    let mut route_waiter = Box::pin(cold_quick.search(&dense));
    while cold_cache.lock().unwrap().flight_metrics().1.1 == route_joins_before {
        tokio::select! {
            biased;
            result = &mut route_waiter => panic!("sibling did not coalesce route: {result:?}"),
            () = tokio::task::yield_now() => {},
        }
    }
    drop(route_leader);
    cold_slow.mirror.start_request(false);
    let route_totals_before = cold_slow.mirror.totals();
    cold_walk.release.add_permits(1);
    route_waiter.await.unwrap();
    let route_totals_after = cold_slow.mirror.totals();
    assert!(
        route_totals_after.requests > route_totals_before.requests,
        "detached route flight must read storage after leader reset ({route_totals_before:?} -> {route_totals_after:?})"
    );
    assert_eq!(
        cold_slow.mirror.counters(),
        Default::default(),
        "detached route flight I/O must not credit the cancelled worker's next request"
    );
    assert_eq!(
        value(walk_counts_key),
        walks_before + 1.0,
        "one walk after leader cancel"
    );
    assert_eq!(
        cold_cache.lock().unwrap().flight_metrics().1.0,
        route_starts_before + 1,
        "cancelling leader after waiter joins must not start a second route flight"
    );
    assert!(
        cold_quick.rows.maps_enabled()
            && Arc::ptr_eq(cold_quick.admission(), &cached(cold_cache, subject))
    );
    // Worker B's uncached partition reads inside `search_partitions` on shared
    // `vector_roots` credit worker B alone (never worker A, which settled
    // `vector_roots`), never double-count `mirror.totals()`, and a subsequent
    // warm Lance `index_cache` hit on worker C attributes 0 reads.
    let mut attrib_cfg = over_http(&reader.namespace.config);
    attrib_cfg.reader.mirror_max_bytes = 0;
    attrib_cfg.reader.mirror_path = attrib_cfg
        .reader
        .mirror_path
        .map(|path| format!("{path}-vector-roots-io"));
    let attrib_reader = PreparedReader::open(&attrib_cfg).await.unwrap();
    let (mut worker_a, mut worker_b, mut worker_c) = (
        attrib_reader.request(),
        attrib_reader.request(),
        attrib_reader.request(),
    );
    worker_a.bind_subject(subject, true).await.unwrap();
    worker_a.route().await.unwrap();
    worker_b.bind_subject(subject, true).await.unwrap();
    worker_b.route().await.unwrap();
    worker_c.bind_subject(subject, true).await.unwrap();
    worker_c.route().await.unwrap();
    assert!(worker_b.rows.maps_enabled() && worker_c.rows.maps_enabled());
    let a_before = worker_a.mirror.counters();
    let totals_before_b = attrib_reader.mirror.totals();
    worker_b.mirror.start_request(false);
    let plan = super::dense::ProbePlan::unfiltered(16, dense::Rescore::Fixed);
    let query_vec = vec![1.0_f32; worker_b.published().embedding().dimensions as usize];
    let (_, _, found, _) = worker_b.candidates(&query_vec, 4, &plan).await.unwrap();
    assert!(found, "dense candidates should find rows");
    let b_counters = worker_b.mirror.counters();
    let totals_after_b = attrib_reader.mirror.totals();
    let totals_delta_b = totals_after_b.saturating_sub(totals_before_b);
    assert!(
        b_counters.requests > 0,
        "worker B should record its own uncached search_partitions reads ({b_counters:?})"
    );
    assert_eq!(
        totals_delta_b, b_counters,
        "mirror.totals() must match worker B's credited delta without double-counting"
    );
    assert_eq!(
        worker_a.mirror.counters(),
        a_before,
        "worker B's dense partition reads must never credit the worker that opened vector_roots"
    );
    // Warm Lance `index_cache` hit on worker C attributes 0 reads and adds 0 to totals.
    worker_c.mirror.start_request(false);
    let (_, _, found_c, _) = worker_c.candidates(&query_vec, 4, &plan).await.unwrap();
    assert!(found_c, "warm dense candidates should find rows");
    assert_eq!(
        worker_c.mirror.counters(),
        Default::default(),
        "warm Lance index_cache hit on worker C must attribute 0 reads"
    );
    assert_eq!(
        attrib_reader.mirror.totals(),
        totals_after_b,
        "warm Lance index_cache hit must not read storage"
    );
    // An entry does not lower the probes of the fallback search.
    cold_quick.fallback_probes = 4096;
    cold_quick.bind_subject(subject, true).await.unwrap();
    assert_eq!(cold_quick.fallback_probes, 4096);

    cache.lock().unwrap().clear();
    let mut worker = reader.request();
    worker.bind_subject(subject, true).await.unwrap();
    let recall = serde_json::from_value(serde_json::json!({"count": 1})).unwrap();
    assert!(worker.recall(&recall, None).await.unwrap().approximate);
    assert!(worker.rows.maps_enabled());
}

/// Publishes the namespace's identity again under the next generation, with
/// the same principals, and points the head at it: an identity publication
/// alone.
pub(crate) async fn publish_identity_only(
    config: &fyrr_core::config::Config,
    head: &mut ServingHead,
) {
    use object_store::ObjectStoreExt;
    let (store, storage_root) = namespace_store(config).unwrap();
    let path = |object: &str| object_store::path::Path::from(format!("{storage_root}/{object}"));
    let stored = store.get(&path(&head.identity.object)).await.unwrap();
    let mut identity: serde_json::Value =
        serde_json::from_slice(&stored.bytes().await.unwrap()).unwrap();
    let generation = head.identity.generation + 1;
    identity["generation"] = generation.into();
    let bytes = serde_json::to_vec(&identity).unwrap();
    let digest = crate::embedding::digest(&bytes);
    head.identity = fyrr_core::publication::GenerationPointer {
        generation,
        object: format!("identity/{generation}-{}.json", &digest[7..]),
        digest,
    };
    store
        .put(&path(&head.identity.object), bytes.into())
        .await
        .unwrap();
    store
        .put(&path("head.json"), fyrr_core::write_contract(&*head).into())
        .await
        .unwrap();
}

fn over_http(config: &fyrr_core::config::Config) -> fyrr_core::config::Config {
    let mut config = config.clone();
    config.reader.http = Some(
        serde_json::from_value(serde_json::json!({
            "listen": "127.0.0.1:0", "public_url": "http://127.0.0.1:1/mcp"
        }))
        .unwrap(),
    );
    config
}
/// A request whose deadline passes after the walk counted its first partition,
/// with others still to count, answers `deadline_exceeded` and leaves the
/// cache with the rows of the binding only; the next request walks again.
async fn a_walk_past_its_deadline_publishes_no_maps(
    config: &fyrr_core::config::Config,
    subject: &crate::auth::AuthenticatedSubject,
) {
    let reader = PreparedReader::open(&over_http(config)).await.unwrap();
    let (cache, hooks) = (
        reader.namespace.admission_cache.clone(),
        reader.test_hooks.clone(),
    );
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let dense: QueryRequest =
        serde_json::from_value(serde_json::json!({"vector": vector, "limit": 10})).unwrap();
    let service = crate::serve::start(reader).await.unwrap();
    let call = || ToolCall::Search(Box::new(dense.clone()));
    hooks.partition_walk.enabled.store(true, Ordering::SeqCst);
    // The binding, the roots and the first partition come first; a short
    // deadline would expire before the gate on a loaded host.
    let within = std::time::Duration::from_secs(20);
    let mut expired =
        crate::serve::cache_test_enqueue_for(&service, call(), subject.clone(), within).await;
    held_boundary(&hooks.partition_walk, &mut expired).await;
    let reply = expired.await.unwrap();
    assert_eq!(reply.is_error, Some(true));
    assert_eq!(
        reply.structured_content.unwrap()["code"],
        "deadline_exceeded"
    );
    assert!(
        cached(&cache, subject).maps.is_none(),
        "a partial walk published maps"
    );
    let reply = cache_test_enqueue(&service, call(), subject.clone()).await;
    let answer = reply.await.unwrap().structured_content.unwrap();
    assert_eq!(answer["hits"].as_array().unwrap().len(), 10, "{answer}");
    assert_eq!(answer["hits"][0]["root_id"], "0.txt");
    let walked = cached(&cache, subject);
    let maps = walked.maps.as_deref().unwrap();
    assert!(
        maps.iter().map(|map| map.admitted.len()).sum::<usize>() > 1,
        "the walk has more than the partition it was held after"
    );
}

/// A hybrid sub-query whose walk of the partition maps stalls while its
/// lexical lane fails answers the lexical error at once, as when the lexical
/// lane ran before the walk, and does not wait out the stalled walk (#920).
/// The data files are gone from storage after the binding, and the reader
/// keeps nothing in a mirror, so the lexical lane fails when it reads the keys
/// of its rows.
async fn a_lexical_failure_answers_before_a_stalled_walk(
    config: &fyrr_core::config::Config,
    subject: &crate::auth::AuthenticatedSubject,
) {
    let mut config = over_http(config);
    config.reader.mirror_max_bytes = 0;
    config.reader.mirror_path = (config.reader.mirror_path).map(|path| format!("{path}-lexical"));
    let reader = PreparedReader::open(&config).await.unwrap();
    let mut worker = reader.request();
    worker.bind_subject(subject, true).await.unwrap();
    assert!(!worker.rows.maps_enabled(), "the request walks");
    let data = std::path::Path::new(config.storage.uri.strip_prefix("file://").unwrap())
        .join("namespaces")
        .join(&config.namespace.name)
        .join("dataset.lance/data");
    let hidden = data.with_extension("hidden");
    std::fs::rename(&data, &hidden).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let mut args: QueryRequest = serde_json::from_value(serde_json::json!({})).unwrap();
    args.members.sub_queries = Some(vec![
        serde_json::from_value(
            serde_json::json!({"query": "fixture query", "vector": vector, "limit": 5}),
        )
        .unwrap(),
    ]);
    let walk = &reader.test_hooks.partition_walk;
    walk.enabled.store(true, Ordering::SeqCst);
    let answer =
        tokio::time::timeout(std::time::Duration::from_secs(20), worker.search(&args)).await;
    // A walk that never reached the gate leaves it for nobody else.
    walk.enabled.store(false, Ordering::SeqCst);
    std::fs::rename(&hidden, &data).unwrap();
    assert!(
        matches!(answer, Ok(Err(StorageUnavailable))),
        "{:?}",
        answer.map(|answer| answer.map(|output| output.hits.len()))
    );
}

/// The storage counts of a `sub_queries` answer charge the reads of its
/// concurrent lanes once, to `retrieval_concurrent`, as a batch does: no dense
/// stage, which overlaps the lexical lane and nests in another, and no more
/// requests over the stages than the request made (#920).
async fn sub_query_stages_count_each_request_once(
    config: &fyrr_core::config::Config,
    subject: &crate::auth::AuthenticatedSubject,
) {
    let mut config = over_http(config);
    config.reader.mirror_max_bytes = 0;
    config.reader.mirror_path = (config.reader.mirror_path).map(|path| format!("{path}-stages"));
    let reader = PreparedReader::open(&config).await.unwrap();
    let mut worker = reader.request();
    worker.bind_subject(subject, true).await.unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let mut args: QueryRequest = serde_json::from_value(serde_json::json!({})).unwrap();
    let sub = serde_json::json!({"query": "fixture query", "vector": vector, "limit": 5});
    args.members.sub_queries = Some(vec![serde_json::from_value(sub).unwrap(); 2]);
    let answer = worker.search(&args).await.unwrap();
    let telemetry = &answer.metadata.telemetry;
    let stages = &telemetry.stage_s3_requests;
    assert!(!answer.hits.is_empty());
    assert!(
        (stages.keys().chain(telemetry.stage_s3_bytes.keys()))
            .all(|name| !name.starts_with("dense_") && name != "float16_rescore"),
        "{stages:?}"
    );
    assert!(
        stages.get("retrieval_concurrent").is_some_and(|n| *n > 0),
        "{stages:?}"
    );
    assert!(
        stages.values().sum::<u64>() <= telemetry.s3_requests,
        "{stages:?} over {} requests",
        telemetry.s3_requests
    );
    assert!(
        telemetry.stage_s3_bytes.values().sum::<u64>() <= telemetry.s3_bytes,
        "{:?}",
        telemetry.stage_s3_bytes
    );
}

fn served_memory(reader: &PreparedReader) -> (Arc<PreparationReservation>, MemoryPool) {
    (
        reader.generation.reservation.clone(),
        reader.namespace.budget.clone(),
    )
}

/// Gives `reader` a claim larger by 4 MiB of vector index files, which settling
/// returns, as it does for an index whose files outweigh its roots. The roots of
/// this fixture's 1,024-dimension index outgrow its files by their per-thread
/// buffers, so its own claim returns nothing (#336).
fn with_returning_claim(reader: &mut PreparedReader) {
    let mut manifest = reader.manifest.as_ref().clone();
    let uuid = manifest
        .indexes
        .iter()
        .find(|index| index.name == "vector_idx")
        .unwrap()
        .uuid
        .clone();
    manifest.files.push(fyrr_core::envelope::FileRef {
        path: format!("_indices/{uuid}/returned"),
        size_bytes: 4 << 20,
        digest: fyrr_core::pages::digest(b""),
    });
    let rows = (reader.dataset.manifest().fragments.iter())
        .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
        .sum();
    Arc::get_mut(&mut reader.generation).unwrap().reservation = PreparationReservation::acquire(
        &reader.namespace.config,
        &manifest,
        rows,
        reader.namespace.budget.permits.clone(),
    )
    .unwrap();
}

async fn wait_for_request(hooks: &crate::serve::TestHooks) {
    tokio::time::timeout(
        std::time::Duration::from_secs(8),
        hooks.request_finished.notified(),
    )
    .await
    .unwrap();
}

/// What the claim for opening the vector index holds beyond the opened roots
/// goes back to the pool when the index files are warm, and before a request
/// that probes the index claims memory: both find the room that they found
/// when a binding walked the index.
async fn no_claim_waits_for_a_dense_search(
    config: &fyrr_core::config::Config,
    subject: &crate::auth::AuthenticatedSubject,
) {
    let mut config = over_http(config);
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let dense: QueryRequest =
        serde_json::from_value(serde_json::json!({"vector": vector, "limit": 10})).unwrap();
    // Eight sub-queries by vector, or by text without a live embedding.
    let batch = |text: bool| {
        let sub = if text {
            serde_json::json!({"query": "fixture", "limit": 1})
        } else {
            serde_json::json!({"vector": vector, "limit": 1})
        };
        let mut batch: QueryRequest = serde_json::from_value(serde_json::json!({})).unwrap();
        batch.members.sub_queries = Some(vec![serde_json::from_value(sub).unwrap(); 8]);
        batch
    };
    let indices = std::path::Path::new(config.storage.uri.strip_prefix("file://").unwrap())
        .join("namespaces")
        .join(&config.namespace.name)
        .join("dataset.lance/_indices");
    // What a generation holds after a dense search, and what the batch claims.
    let (mut measured, mut files, mut manifest) = (Vec::new(), Vec::new(), None);
    for text in [false, true] {
        config.embedding.reader_live = !text;
        let mut reader = PreparedReader::open(&config).await.unwrap();
        with_returning_claim(&mut reader);
        let mut worker = reader.request();
        worker.bind_subject(subject, true).await.unwrap();
        worker.search(&dense).await.unwrap();
        // The search opened the roots and settled the claim, which stays warm.
        assert!(reader.generation.reservation.warm() && !reader.generation.reservation.unsettled());
        let settled = reader.generation.reservation.bytes();
        worker.search(&batch(text)).await.unwrap();
        let claimed = worker.current.response_claim.take().unwrap().num_permits();
        assert!(settled < reader.generation.reservation.warm_bytes());
        measured.push((settled, claimed, reader.generation.reservation.warm_bytes()));
        files = PreparationReservation::vector_index_files(&reader.manifest)
            .map(|file| indices.join(file.path.split('/').nth(1).unwrap()))
            .collect();
        files.dedup();
        manifest = Some(reader.manifest.clone());
    }
    let manifest = manifest.unwrap();
    let pages = |bytes: u64| usize::try_from(bytes / crate::generation::PAGE_BYTES).unwrap();
    let vector_bytes: u64 = PreparationReservation::vector_index_files(&manifest)
        .map(|file| file.size_bytes)
        .sum();

    // The first request of a reader is a batch and the pool has its claim left:
    // it is answered, whether the batch probes the index or is text alone,
    // while the warming waits, after an outage it failed in, and with a mirror
    // that has no room for the index files or has none at all.
    let room = config.reader.mirror_max_bytes;
    for (case, (mirror, warming, outage, text)) in [
        (room, false, false, false),
        (room, false, true, false),
        (room, false, false, true),
        (room, true, true, true),
        (0, true, false, true),
        (vector_bytes + 1, true, false, true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut config = config.clone();
        config.reader.mirror_path = config
            .reader
            .mirror_path
            .map(|path| format!("{path}-cold-{case}"));
        config.reader.mirror_max_bytes = mirror;
        config.embedding.reader_live = !text;
        let hide = |back: bool| {
            for path in &files {
                let hidden = path.with_extension("hidden");
                let (from, to) = if back {
                    (&hidden, path)
                } else {
                    (path, &hidden)
                };
                std::fs::rename(from, to).unwrap();
            }
        };
        if outage {
            hide(false);
        }
        let mut reader = PreparedReader::open(&config).await.unwrap();
        with_returning_claim(&mut reader);
        // The files of a full mirror are those that opening read.
        if warming {
            let expected = if outage {
                StorageUnavailable
            } else {
                MirrorCapacityExhausted
            };
            assert_eq!(reader.prewarm_files().await, Err(expected), "case {case}");
        }
        let hooks = reader.test_hooks.clone();
        hooks.cache_warming.enabled.store(true, Ordering::SeqCst);
        let (reservation, pool) = served_memory(&reader);
        let service = crate::serve::start(reader).await;
        if outage {
            hide(true);
        }
        let service = service.unwrap();
        let (settled, claimed, _) = measured[usize::from(text)];
        let unsettled = pages(reservation.bytes() - settled);
        assert_ne!(unsettled, 0, "case {case}");
        let held = pool.permits.available_permits() + unsettled - claimed;
        let held = pool
            .permits
            .clone()
            .try_acquire_many_owned(u32::try_from(held).unwrap())
            .unwrap();
        for _ in 0..3 {
            let call = ToolCall::Search(Box::new(batch(text)));
            let reply = cache_test_enqueue(&service, call, subject.clone()).await;
            let reply = reply.await.unwrap();
            assert_ne!(
                reply.is_error,
                Some(true),
                "case {case}: {:?}; reservation {} of {settled} settled, {} pages free, {claimed} claimed",
                reply.structured_content,
                reservation.bytes(),
                pool.permits.available_permits(),
            );
            // The pool fits one batch. The reply can arrive before the job
            // releases its response claim, so wait for it to finish.
            wait_for_request(&hooks).await;
        }
        assert_eq!(reservation.bytes(), settled);
        drop((held, service));
    }

    config.embedding.reader_live = true;
    let (settled, _, _) = measured[0];
    let native = PreparationReservation::cache_bytes(&manifest);
    // Without room in the mirror a fetch settles, with no need for the memory.
    let fetch = serde_json::json!({"source_id": "allowed", "root_id": "0.txt"});
    for mirror in [0, vector_bytes + 1] {
        let mut config = config.clone();
        config.reader.mirror_path = config
            .reader
            .mirror_path
            .map(|path| format!("{path}-no-room-{mirror}"));
        config.reader.mirror_max_bytes = mirror;
        let mut reader = PreparedReader::open(&config).await.unwrap();
        with_returning_claim(&mut reader);
        let hooks = reader.test_hooks.clone();
        hooks.cache_warming.enabled.store(true, Ordering::SeqCst);
        let (reservation, _) = served_memory(&reader);
        let service = crate::serve::start(reader).await.unwrap();
        assert_ne!(reservation.bytes(), settled);
        let call = ToolCall::Fetch(serde_json::from_value(fetch.clone()).unwrap());
        let reply = cache_test_enqueue(&service, call, subject.clone()).await;
        assert_ne!(reply.await.unwrap().is_error, Some(true));
        assert!(!reservation.unsettled(), "mirror of {mirror} bytes");
        assert_eq!(reservation.bytes(), settled, "mirror of {mirror} bytes");
    }
    // One namespace answered a fetch and has warmed, a second is idle: a third
    // is funded in full where the first alone has settled, and only then.
    let mut reader = PreparedReader::open(&config).await.unwrap();
    with_returning_claim(&mut reader);
    let (first, pool) = served_memory(&reader);
    let claimed = first.bytes();
    let directory = PreparedReader::mirror_dataset_directory(&config).unwrap();
    let service = crate::serve::start(reader).await.unwrap();
    let call = ToolCall::Fetch(serde_json::from_value(fetch).unwrap());
    let reply = cache_test_enqueue(&service, call, subject.clone()).await;
    assert_ne!(reply.await.unwrap().is_error, Some(true));
    let deadline = Instant::now() + std::time::Duration::from_secs(60);
    while first.unsettled() {
        assert!(Instant::now() < deadline, "warming settled nothing");
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    assert_eq!(first.bytes(), settled);
    let returned = pages(claimed - first.bytes());
    assert_ne!(returned, 0);
    let shared = Arc::new(config);
    let open = || async {
        PreparedReader::open_in(
            shared.clone(),
            pool.clone(),
            1024 * 1024,
            Some(directory.clone()),
        )
        .await
        .unwrap()
    };
    let second = open().await;
    // The readers this closure opens claim as the second does, without the
    // returning claim of the first.
    let warm = second.generation.reservation.warm_bytes();
    let warming = second.test_hooks.clone();
    warming.cache_warming.enabled.store(true, Ordering::SeqCst);
    let _second = crate::serve::start(second).await.unwrap();
    let third = pages(PreparationReservation::minimum_bytes(0, warm, native));
    let _held = pool
        .permits
        .clone()
        .try_acquire_many_owned(u32::try_from(pool.permits.available_permits() - third).unwrap())
        .unwrap();
    // Without the pages the first namespace's settlement returned, the third
    // cannot fund its native caches.
    let unreturned = pool
        .permits
        .clone()
        .try_acquire_many_owned(u32::try_from(returned).unwrap())
        .unwrap();
    assert!(open().await.readiness_state().cache_degraded);
    drop(unreturned);
    let state = open().await.readiness_state();
    assert_ne!(state.state, GenerationState::Cold);
    assert!(!state.cache_degraded);
}

struct CachePressure {
    budget: Arc<tokio::sync::Semaphore>,
    pressure: tokio::sync::OwnedSemaphorePermit,
    held: Vec<Arc<CachedAdmission>>,
    remainder: tokio::sync::OwnedSemaphorePermit,
}
async fn hold_cache_budget(
    service: &crate::serve::McpService,
    subjects: &[crate::auth::AuthenticatedSubject],
    args: &QueryRequest,
    cache: &Arc<std::sync::Mutex<AuthorizationCache>>,
    exact: &[serde_json::Value],
    exact_filters: &[serde_json::Value],
) -> CachePressure {
    let (budget, largest) = {
        let mut cache = cache.lock().unwrap();
        let largest = cache
            .iter()
            .into_iter()
            .map(|(_, entry)| entry._cache_claim.num_permits())
            .max()
            .unwrap();
        cache.clear();
        (cache.budget.clone(), largest)
    };
    assert_eq!(budget.available_permits(), AUTHORIZATION_CACHE_MAX_BYTES);
    // Other paid cache entries model a dense corpus without allocating fake rows.
    // Exactly two real subject copies fit; a third must evict the LRU first.
    let pressure = budget
        .clone()
        .try_acquire_many_owned(u32::try_from(AUTHORIZATION_CACHE_MAX_BYTES - 2 * largest).unwrap())
        .unwrap();
    for i in [0, 1, 0, 2] {
        assert_eq!(request(service, &subjects[i], args).await["hits"], exact[i]);
    }
    let held = {
        let cache = cache.lock().unwrap();
        assert_eq!(cache.len(), 2);
        assert_eq!(
            cache.subjects(),
            vec![subjects[0].key.clone(), subjects[2].key.clone()]
        );
        cache
            .iter()
            .into_iter()
            .map(|(_, entry)| entry.clone())
            .collect::<Vec<_>>()
    };
    let remainder = budget
        .clone()
        .try_acquire_many_owned(u32::try_from(budget.available_permits()).unwrap())
        .unwrap();
    assert_eq!(request(service, &subjects[1], args).await["hits"], exact[1]);
    assert_eq!(filters(service, &subjects[1]).await, exact_filters[1]);
    assert_eq!(
        cache.lock().unwrap().subjects(),
        vec![subjects[0].key.clone(), subjects[2].key.clone()],
        "held entries cannot pay for another copy, and failed reserve must not wipe them"
    );
    assert_eq!(budget.available_permits(), 0);
    assert_eq!(
        held.iter()
            .map(|entry| entry._cache_claim.num_permits())
            .sum::<usize>()
            + pressure.num_permits()
            + remainder.num_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES,
    );

    CachePressure {
        budget,
        pressure,
        held,
        remainder,
    }
}

#[tokio::test]
#[ignore = "real writer publication supplied by the dense_path cache fixture"]
async fn authorization_cache_budget_on_storage() {
    let config_path = std::path::PathBuf::from(std::env::var_os("FYRR_TEST_CACHE_CONFIG").unwrap());
    let config = fyrr_core::config::load(&config_path).unwrap().config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    // Requests clone the generation's opened version: creating one reads
    // nothing, and a read on the empty mirror counts for its request alone.
    // Opening counts the content rows (#780), which reads the data files, so
    // this reader keeps nothing in its mirror and every read is a cold one.
    {
        let mut unmirrored = config.clone();
        unmirrored.reader.mirror_max_bytes = 0;
        unmirrored.reader.mirror_path =
            (unmirrored.reader.mirror_path).map(|path| format!("{path}-unmirrored"));
        let reader = PreparedReader::open(&unmirrored).await.unwrap();
        // The stdio subject's maps are ready before any request, in the opened
        // reader and in its requests.
        assert!(reader.rows.maps_enabled() && reader.admission().maps.is_some());
        assert!(reader.request().rows.maps_enabled());
        let before = reader.mirror.totals();
        let (first, second) = (reader.request(), reader.request());
        assert!(first.rows.maps_enabled());
        assert!(Arc::ptr_eq(reader.admission(), first.admission()));
        assert_eq!(reader.mirror.totals(), before, "a request opens no version");
        assert_eq!(first.mirror.counters(), Default::default());
        let mut scan = first.dataset.scan();
        scan.project(&["root_id"]).unwrap();
        assert!(scan.try_into_batch().await.unwrap().num_rows() > 0);
        assert!(first.mirror.counters().requests > 0, "a cold read");
        assert_eq!(second.mirror.counters(), Default::default());
    }
    reader.prewarm().await.unwrap();
    let cache = reader.namespace.admission_cache.clone();
    let hooks = reader.test_hooks.clone();
    hooks.cache_warming.enabled.store(true, Ordering::SeqCst);
    let mut head = reader.head.as_ref().clone();
    let mut manifest = reader.manifest.as_ref().clone();
    let old_publication = manifest.publication_id.clone();
    let mut subjects = cache_subjects(&config, &head.identity);
    let args: QueryRequest = serde_json::from_value(serde_json::json!({
        "query":"fixture query", "sources":["allowed", "denied"], "limit":10,
        "exclude":[{"source_id":"allowed", "root_id":"cache-next.txt"}],
    }))
    .unwrap();
    no_claim_waits_for_a_dense_search(&config, &subjects[0]).await;
    maps_come_with_the_first_dense_search(&reader, &subjects[0]).await;
    a_walk_past_its_deadline_publishes_no_maps(&config, &subjects[0]).await;
    a_lexical_failure_answers_before_a_stalled_walk(&config, &subjects[0]).await;
    sub_query_stages_count_each_request_once(&config, &subjects[0]).await;
    cache.lock().unwrap().clear();
    let service = crate::serve::start(reader).await.unwrap();
    filters(&service, &subjects[0]).await;
    assert!(
        cache
            .lock()
            .unwrap()
            .iter()
            .into_iter()
            .all(|(key, _)| key.subject != subjects[0].key),
        "a count builds no row mask"
    );
    let mut exact = Vec::new();
    let mut exact_filters = Vec::new();
    for (i, subject) in subjects.iter().enumerate() {
        let result = request(&service, subject, &args).await;
        let hits = result["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 10);
        assert!(
            hits.iter()
                .all(|hit| hit["source_id"] == if i == 1 { "denied" } else { "allowed" })
        );
        exact.push(result["hits"].clone());
        exact_filters.push(filters(&service, subject).await);
    }
    let CachePressure {
        budget,
        pressure,
        held,
        remainder,
    } = hold_cache_budget(&service, &subjects, &args, &cache, &exact, &exact_filters).await;
    // Two actual subjects execute together while all cache permits are held.
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let mut first = cache_test_enqueue(
        &service,
        ToolCall::Search(Box::new(args.clone())),
        subjects[0].clone(),
    )
    .await;
    held_boundary(&hooks.completion, &mut first).await;
    let mut second = cache_test_enqueue(
        &service,
        ToolCall::Search(Box::new(args.clone())),
        subjects[1].clone(),
    )
    .await;
    held_boundary(&hooks.completion, &mut second).await;
    assert_eq!(budget.available_permits(), 0);
    assert_eq!(
        cache.lock().unwrap().subjects(),
        vec![subjects[2].key.clone(), subjects[0].key.clone()]
    );

    // Publish an actual native increment while old requests and cache entries remain held.
    let root = config_path.parent().unwrap();
    std::fs::write(root.join("sources/cache-next.txt"), "fixture document 0").unwrap();
    writer(&config_path, &["writer", "sync", "allowed"]);
    writer(&config_path, &["writer", "commit"]);
    service.refresh().await.unwrap();
    let (store, storage_root) = namespace_store(&config).unwrap();
    head = read_contract(store.as_ref(), &storage_root.clone().join("head.json"))
        .await
        .unwrap();
    assert_ne!(
        head.content.as_ref().unwrap().lance_version,
        manifest.lance_version
    );
    manifest = read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!(
            "{storage_root}/{}",
            head.content.as_ref().unwrap().manifest
        )),
    )
    .await
    .unwrap();
    assert_eq!(
        service.publication().await["publication_id"],
        manifest.publication_id
    );
    assert_eq!(budget.available_permits(), 0);
    for subject in &mut subjects {
        subject.identity = Some(head.identity.clone());
    }
    hooks.completion.enabled.store(false, Ordering::SeqCst);
    hooks.completion.release.add_permits(2);
    for (reply, expected) in [(first, &exact[0]), (second, &exact[1])] {
        let reply = reply.await.unwrap();
        assert_ne!(reply.is_error, Some(true));
        let result = reply.structured_content.unwrap();
        assert_eq!(&result["hits"], expected);
        assert_eq!(result["metadata"]["publication_id"], old_publication);
    }
    let current = request(&service, &subjects[2], &args).await;
    assert_eq!(current["hits"], exact[2]);
    assert_eq!(
        current["metadata"]["publication_id"],
        manifest.publication_id
    );
    assert!(cache.lock().unwrap().is_empty());
    drop(remainder);
    drop(held);
    drop(pressure);
    assert_eq!(budget.available_permits(), AUTHORIZATION_CACHE_MAX_BYTES);
    assert_eq!(
        request(&service, &subjects[0], &args).await["hits"],
        exact[0]
    );
    assert!(
        cache
            .lock()
            .unwrap()
            .iter()
            .into_iter()
            .any(|(key, _)| key.subject == subjects[0].key
                && key.content == manifest.lance_version)
    );

    // An identity change alone needs one new mask, even if requests overlap.
    publish_identity_only(&config, &mut head).await;
    service.refresh().await.unwrap();
    for subject in &mut subjects {
        subject.identity = Some(head.identity.clone());
    }
    let builds = || {
        series("fyrr_reader_admission_build_seconds_count")
            .values()
            .map(|count| count.parse::<u64>().unwrap())
            .sum::<u64>()
    };
    let built = builds();
    // Hold the first reply so both requests start from the old template.
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let call = ToolCall::Search(Box::new(args.clone()));
    let mut first = cache_test_enqueue(&service, call, subjects[0].clone()).await;
    held_boundary(&hooks.completion, &mut first).await;
    hooks.completion.enabled.store(false, Ordering::SeqCst);
    assert_eq!(
        request(&service, &subjects[0], &args).await["hits"],
        exact[0]
    );
    hooks.completion.release.add_permits(1);
    assert_eq!(
        first.await.unwrap().structured_content.unwrap()["hits"],
        exact[0]
    );
    assert_eq!(builds() - built, 1, "one mask for two overlapping requests");

    let _ = futures::FutureExt::now_or_never(hooks.request_finished.notified());
    for _ in 0..18 {
        assert_eq!(
            request(&service, &subjects[0], &args).await["hits"],
            exact[0]
        );
        wait_for_request(&hooks).await;
    }
    assert_eq!(builds() - built, 1, "one mask for twenty requests");

    // A check can learn of new rights after retrieval and encoding. Both
    // the search and the fetch must then refuse the already built answer.
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let mut pending = Vec::new();
    for call in [
        ToolCall::Search(Box::new(args.clone())),
        ToolCall::Fetch(
            serde_json::from_value(serde_json::json!({
                "source_id": "allowed", "root_id": "0.txt"
            }))
            .unwrap(),
        ),
    ] {
        let mut reply = cache_test_enqueue(&service, call, subjects[0].clone()).await;
        held_boundary(&hooks.completion, &mut reply).await;
        pending.push(reply);
    }
    publish_identity_only(&config, &mut head).await;
    service.refresh().await.unwrap();
    hooks.completion.enabled.store(false, Ordering::SeqCst);
    hooks.completion.release.add_permits(pending.len());
    for reply in pending {
        let answer = reply.await.unwrap();
        assert_eq!(
            answer.is_error,
            Some(true),
            "an earlier grant escaped at completion"
        );
        let body = answer.structured_content.unwrap();
        assert_eq!(body["code"], "authorization_unavailable");
        assert!(body.get("hits").is_none() && body.get("content").is_none());
    }

    // A stdio reader whose subject's mask the cache cannot hold. After an
    // identity publication alone its generation keeps the mask the first
    // search certified with the new head, as a worker kept it, also when a
    // listing, which builds no mask, read the new head first: the searches
    // after it build none.
    {
        let mut template = PreparedReader::open(&config).await.unwrap();
        *template.namespace.admission_cache.lock().unwrap() = AuthorizationCache::with_max_bytes(1);
        assert!(
            template.rows.complete().is_some() && template.namespace.config.reader.http.is_none()
        );
        // A lost or aged observation is a storage failure, distinct from a
        // change of grant. The completion check must not read through it.
        template.check_answer(true).unwrap();
        template
            .namespace
            .head_cache
            .age_wall_clock(chrono::TimeDelta::minutes(2));
        assert_eq!(template.check_answer(true), Err(StorageUnavailable));
        publish_identity_only(&config, &mut head).await;
        template.fresh_head().await.unwrap();
        let built = builds();
        let listing = serde_json::from_value(serde_json::json!({"order": "updated_at"})).unwrap();
        let mut copy = template.request();
        copy.search(&listing).await.unwrap();
        template.learn(copy);
        assert_eq!(template.head.identity, head.identity);
        let mut answers = Vec::new();
        for _ in 0..5 {
            let mut copy = template.request();
            answers.push(copy.search(&args).await.unwrap().hits.len());
            template.learn(copy);
        }
        assert!(
            answers.iter().all(|hits| *hits == answers[0]),
            "{answers:?}"
        );
        assert_eq!(builds() - built, 1, "one stdio mask for five searches");
        assert!(template.rows.complete().is_some());

        // A request whose refresh takes a newer head and then fails its
        // authorization check (here: content the head no longer names) keeps
        // the mask of the older head. The template takes the newer head
        // without that mask.
        publish_identity_only(&config, &mut head).await;
        template.fresh_head().await.unwrap();
        let mut failed = template.request();
        let mut manifest = (*failed.manifest).clone();
        manifest.publication_id = "another publication".into();
        manifest.sequence += 1;
        failed.manifest = Arc::new(manifest);
        assert!(failed.refresh_authorization().await.is_err());
        assert_eq!(failed.head.identity, head.identity);
        assert!(
            failed.rows.complete().is_some(),
            "the failed refresh kept the older mask"
        );
        template.learn(failed);
        assert_eq!(template.head.identity, head.identity);
        assert!(
            template.rows.complete().is_none(),
            "a mask taken for a head it was not certified with"
        );
    }
    service.refresh().await.unwrap();
    for subject in &mut subjects {
        subject.identity = Some(head.identity.clone());
    }

    // Hold after real retrieval, and a listing between its scan and the take of
    // its page; publish a revoke, then permit the final live recheck.
    hooks
        .authorization_output
        .enabled
        .store(true, Ordering::SeqCst);
    cache.lock().unwrap().clear();
    let mut revoked = cache_test_enqueue(
        &service,
        ToolCall::Search(Box::new(args)),
        subjects[0].clone(),
    )
    .await;
    held_boundary(&hooks.authorization_output, &mut revoked).await;
    assert!(
        cached(&cache, &subjects[0]).maps.is_some(),
        "the request held at its output walked the vector index"
    );
    hooks.hydration.enabled.store(true, Ordering::SeqCst);
    let listing = serde_json::from_value(serde_json::json!({"order":"updated_at"})).unwrap();
    let mut listed = cache_test_enqueue(
        &service,
        ToolCall::Search(Box::new(listing)),
        subjects[0].clone(),
    )
    .await;
    held_boundary(&hooks.hydration, &mut listed).await;
    writer(
        &root.join("directory-snapshot.toml"),
        &["writer", "sync", "--directory"],
    );
    hooks.authorization_output.release.add_permits(1);
    hooks.hydration.release.add_permits(1);
    for reply in [revoked, listed] {
        let reply = reply.await.unwrap();
        assert_eq!(reply.is_error, Some(true));
        assert_eq!(
            reply.structured_content.unwrap()["code"],
            "authorization_unavailable"
        );
    }
    assert!(cache.lock().unwrap().is_empty());
    assert_eq!(budget.available_permits(), AUTHORIZATION_CACHE_MAX_BYTES);
    hooks.cache_warming.enabled.store(false, Ordering::SeqCst);
    hooks.cache_warming.release.add_permits(1);
}

/// A mask build of a deleted namespace that ends after the reader opened the one
/// created in its place, at the same Lance version and under equal identity and
/// policy generations, does not admit that namespace's rows.
/// Then a request of the older generation of that namespace, finished after a
/// newer one opened, leaves the newer one its own mask.
#[tokio::test]
#[ignore = "real writer publication supplied by the dense_path mask fixture"]
async fn a_mask_of_a_replaced_namespace_admits_no_row_on_storage() {
    let path = std::path::PathBuf::from(std::env::var_os("FYRR_TEST_CACHE_CONFIG").unwrap());
    let mut config = fyrr_core::config::load(&path).unwrap().config;
    // Over HTTP no mask is built before a subject is bound.
    config.reader.http = Some(
        serde_json::from_value(serde_json::json!({
            "listen": "127.0.0.1:0", "public_url": "http://127.0.0.1:1/mcp"
        }))
        .unwrap(),
    );
    // The subject reads every row of `allowed` and none of `denied`, whose
    // rows take the same row IDs in the second namespace.
    let publish = |source: &str| {
        writer(&path, &["writer", "namespace", "create"]);
        writer(&path, &["writer", "sync", source]);
        writer(&path, &["writer", "commit"]);
    };
    publish("allowed");
    let mut old = PreparedReader::open(&config).await.unwrap();
    old.prewarm().await.unwrap();
    let hooks = old.test_hooks.clone();
    let secret = std::env::var("FYRR_TEST_MASK_KEY").unwrap();
    let subject = crate::auth::AuthenticatedSubject {
        read_storage: false,
        key: fyrr_storage::api_key_subject_in(&config, &config.namespace.name, &secret).unwrap(),
        identity: Some(old.head.identity.clone()),
        admitted: None,
        api_key: None,
        expires: fyrr_core::clock::now().timestamp() + 3600,
    };
    let mut worker = old.request();
    hooks.admission_scan.enabled.store(true, Ordering::SeqCst);
    let mut build = Box::pin(worker.bind_subject(&subject, true));
    tokio::select! {
        () = hooks.admission_scan.entered.notified() => {},
        result = &mut build => panic!("the mask was built before it was held: {result:?}"),
    }
    writer(
        &path.with_file_name("quick-lease.toml"),
        &[
            "writer",
            "namespace",
            "delete",
            "--delete-data",
            &config.namespace.name,
        ],
    );
    publish("denied");

    let head = old.fresh_head().await.unwrap();
    let new = PreparedReader::reopen(
        old.namespace.clone(),
        head,
        Arc::downgrade(&old.generation.publication.native_session),
        old.providers().clone(),
    )
    .await
    .unwrap();
    // The profile is unchanged. Reuse its query cache, never its admission.
    assert!(Arc::ptr_eq(
        new.providers().query_embeddings.as_ref().unwrap(),
        old.providers().query_embeddings.as_ref().unwrap()
    ));
    // The new generation reads its head through the backend it was given.
    assert!(Arc::ptr_eq(
        &new.namespace.control_backend,
        &old.namespace.control_backend
    ));
    assert_ne!(new.manifest.incarnation, old.manifest.incarnation);
    assert_eq!(new.manifest.lance_version, old.manifest.lance_version);
    assert_eq!(new.head.identity, old.head.identity);
    assert_eq!(new.head.policy, old.head.policy);

    hooks.admission_scan.release.add_permits(1);
    build.await.unwrap();
    assert!(
        old.namespace
            .admission_cache
            .lock()
            .unwrap()
            .iter()
            .into_iter()
            .any(|(key, _)| key.subject == subject.key),
        "the held build cached its mask"
    );
    let mut worker = new.request();
    worker.bind_subject(&subject, true).await.unwrap();
    let args = serde_json::from_value(serde_json::json!({
        "query": "fixture document", "limit": 10, "output": "metadata"
    }))
    .unwrap();
    let hits = worker.search(&args).await.unwrap().hits;
    assert!(hits.is_empty(), "{hits:?}");

    // A finished request of an older generation teaches a newer one of the
    // same namespace nothing. A stdio request binds no subject: a mask the
    // newer generation kept from it would serve the newer version's requests
    // under equal identity and policy, and admit none of the rows published
    // since. The stdio readers read `allowed` and none of `denied`.
    drop((worker, new, old));
    let stdio = fyrr_core::config::load(&path).unwrap().config;
    let older = PreparedReader::open(&stdio).await.unwrap();
    let mut finished = older.request();
    let hits = finished.search(&args).await.unwrap().hits;
    assert!(hits.is_empty(), "{hits:?}");
    assert!(
        finished.rows.complete().is_some(),
        "the request built its mask"
    );
    writer(&path, &["writer", "sync", "allowed"]);
    writer(&path, &["writer", "commit"]);
    let head = older.fresh_head().await.unwrap();
    let mut newer = PreparedReader::reopen(
        older.namespace.clone(),
        head,
        Arc::downgrade(&older.generation.publication.native_session),
        older.providers().clone(),
    )
    .await
    .unwrap();
    assert_eq!(newer.manifest.incarnation, older.manifest.incarnation);
    assert_ne!(newer.manifest.lance_version, older.manifest.lance_version);
    assert_eq!(newer.head.identity, older.head.identity);
    assert_eq!(newer.head.policy, older.head.policy);
    newer.learn(finished);
    let hits = newer.request().search(&args).await.unwrap().hits;
    assert!(!hits.is_empty(), "the newer version kept the older mask");
}
