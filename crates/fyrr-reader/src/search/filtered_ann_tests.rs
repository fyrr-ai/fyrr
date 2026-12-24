use super::*;

/// Dense candidates under a request filter on `sources` ([`UNFILTERED`] is
/// none), as `search` runs them with `k` candidates and `nprobes`, but with
/// the whole rescore pool: how far a smaller one goes depends on the distance
/// estimates, which differ with each index build.
async fn filtered_dense(
    reader: &mut PreparedReader,
    sources: &[&str],
    k: usize,
    nprobes: usize,
) -> (Vec<Candidate>, Telemetry) {
    dense_query(reader, sources, k, nprobes, 1).await
}

/// [`filtered_dense`] for the vector of the fixture's document `seed - 1`.
async fn dense_query(
    reader: &mut PreparedReader,
    sources: &[&str],
    k: usize,
    nprobes: usize,
    seed: usize,
) -> (Vec<Candidate>, Telemetry) {
    Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config)
        .reader
        .nprobes = Some(nprobes);
    let mut args = serde_json::json!({"query":"routing-only query", "limit":10});
    if !sources.is_empty() {
        args["sources"] = serde_json::json!(sources);
    }
    let args: QueryRequest = serde_json::from_value(args).unwrap();
    let (_, _, mut telemetry, _pin) = reader.request_prologue(true).await.unwrap();
    reader
        .apply_filters(
            args.search.filter_tree().as_ref().map(ComposedFilter::tree),
            None,
        )
        .await
        .unwrap();
    reader.route().await.unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((seed * (d + 7)) as f32).sin()).collect();
    if sources.is_empty() {
        assert!(reader.current.filter.is_none());
    }
    let page = dense::DensePage {
        key_source: None,
        rescore: dense::Rescore::Fixed,
        defer_standalone: None,
    };
    let (rows, by_index) = reader
        .dense_traced(&vector, k, false, Some(page), &mut telemetry)
        .await
        .unwrap();
    let rows = rows.keys().unwrap();
    // The index found the rows exactly when the search of the index ran: a
    // recall run reports an exact scan as `approximate: false`.
    assert_eq!(
        by_index,
        !rows.is_empty() && searched_index(&telemetry),
        "{telemetry:?}"
    );
    for row in &rows {
        // Nothing outside the authorization and the filter is returned.
        assert!(reader.selected_rows().selected(row.row_id));
        assert!(sources.is_empty() || sources.contains(&row.source.as_str()));
    }
    (rows, telemetry)
}

/// Only a search of the index reads the stored vectors of its candidates; the
/// exact scan has no such stage.
fn searched_index(telemetry: &Telemetry) -> bool {
    telemetry.stage_us.contains_key("dense_sparse_read")
}

const ALL: &[&str] = &["allowed", "denied"];
const UNFILTERED: &[&str] = &[];

#[tokio::test]
#[ignore = "real publication supplied by the dense_path routing fixture"]
async fn filtered_ann_on_storage() {
    let path = std::env::var_os("FYRR_TEST_ROUTING_CONFIG").expect("routing fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    // Each segment has 8 partitions. A filter takes the index when probing
    // reads fewer bytes than the exact scan of its selection: a 1-bit RaBitQ
    // code (144 B) per probed row plus 4 * k stored vectors
    // (2 KiB) against one stored vector per selected row. Every selection
    // below holds at least 400 rows at k <= 10, so each one takes the index,
    // except (f), whose larger k makes the exact scan cheaper.
    match reader.rows.eligible().max_len() {
        // Every grant: 2000 allowed, 2000 denied, 401 correlated rows.
        Some(4401) => {
            // A filter that matches every row ranks as the unfiltered request
            // does: both probe the same partitions of the same index. Equal
            // masks do not change the admission and do not leave a filter
            // selection behind.
            let all_sources: Vec<_> = config.sources.iter().map(|source| &source.id).collect();
            let query = |sources: serde_json::Value| -> QueryRequest {
                let mut input = serde_json::json!({"query":"routing-only query","limit":10});
                if !sources.is_null() {
                    input["sources"] = sources;
                }
                serde_json::from_value(input).unwrap()
            };
            let unfiltered = reader
                .search_input(&query(serde_json::Value::Null), None)
                .await
                .unwrap();
            let selected = reader
                .search_input(&query(serde_json::json!(all_sources)), None)
                .await
                .unwrap();
            assert_eq!(selected.hits, unfiltered.hits);
            assert_eq!(reader.rows.eligible().max_len(), Some(4401));
            assert!(reader.current.filter.is_none());
            // (a) 2000 selected rows use the index at any nprobes and return
            // only filtered, authorized rows.
            for nprobes in [1, 65536] {
                let (rows, t) = filtered_dense(&mut reader, &["allowed"], 10, nprobes).await;
                assert!(searched_index(&t), "{t:?}");
                assert_eq!(rows.len(), 10);
            }
            // With the same grant, two equally large selections must never
            // share vectors. Reuse a selection across different query vectors.
            reader.prewarm_files().await.unwrap();
            // Returning to a selection must reuse its original input too.
            let mut cold = BTreeMap::new();
            for source in ["allowed", "denied", "allowed"] {
                filtered_dense(&mut reader, &[source], 10, 1).await;
                for seed in [1, 2, 1] {
                    let vector: Vec<_> =
                        (0..1024).map(|d| ((seed * (d + 7)) as f32).sin()).collect();
                    let before = reader.mirror.counters();
                    let (rows, index) = reader
                        .dense_traced(&vector, 10, true, None, &mut Telemetry::default())
                        .await
                        .unwrap();
                    let rows = rows.keys().unwrap();
                    assert!(!index);
                    assert_eq!(rows.len(), 10);
                    assert!(rows.iter().all(|row| row.source == source));
                    let reads = reader.mirror.counters().saturating_sub(before);
                    assert_eq!(reads.requests, 0);
                    let ranked: Vec<_> =
                        rows.iter().map(|r| (r.row_id, r.score.to_bits())).collect();
                    if let Some((expected, hits)) = cold.get(source) {
                        if seed == 1 {
                            assert_eq!(&ranked, expected);
                            assert!(reads.hits < *hits, "{} vs {hits}", reads.hits);
                        } else {
                            assert_ne!(&ranked, expected);
                        }
                    } else {
                        cold.insert(source, (ranked, reads.hits));
                    }
                }
                if source == "denied" {
                    // A residual regex between ordinary queries must leave both
                    // slots alone. Each touched fragment has one contiguous run.
                    let query: QueryRequest = serde_json::from_value(serde_json::json!({
                        "vector": (0..1024).map(|d| ((11 * (d + 7)) as f32).sin()).collect::<Vec<_>>(),
                        "exact": true, "limit": 10, "output": "metadata", "fields": {"scores": true},
                        "filter": {"field":"root_id", "op":"matches", "value":"^1[0-8]"}
                    })).unwrap();
                    let store = reader.dataset.object_store(None).await.unwrap();
                    let before = store.io_stats_snapshot();
                    let first = reader.search(&query).await.unwrap();
                    let bytes = store.io_stats_snapshot().read_bytes - before.read_bytes;
                    assert_eq!(first.hits.len(), 10);
                    assert_eq!(first.hits, reader.search(&query).await.unwrap().hits);
                    // Equal distances in the two sources force a second scan.
                    // Reading 2,097 vectors twice costs 8 MiB, all 4,401 over 17.
                    assert!(bytes > 0 && bytes < 12 << 20, "{bytes} bytes");
                    // It takes memory of the pool, so it is no early search.
                    reader.current.early = true;
                    assert!(reader.search(&query).await.is_err());
                    reader.current.early = false;
                }
            }
            // A filter and an exact search each read their rows in turn.
            let scans = reader.namespace.scans.clone();
            let turns = u32::try_from(scans.available_permits()).unwrap();
            let vector = vec![1.0; 1024];
            for exact in [false, true] {
                let taken = scans.clone().acquire_many_owned(turns).await.unwrap();
                let mut telemetry = Telemetry::default();
                let mut waiting = Box::pin(async {
                    if exact {
                        let lane = reader.dense_traced(&vector, 10, true, None, &mut telemetry);
                        lane.await.map(drop)
                    } else {
                        let rows = reader.scan_filter("source_id = 'allowed'");
                        rows.await.map(drop)
                    }
                });
                let wait = std::time::Duration::from_millis(200);
                let early = tokio::time::timeout(wait, &mut waiting).await;
                assert!(early.is_err(), "exact {exact}");
                drop(taken);
                waiting.await.unwrap();
            }
            // Even while a query holds the active selection, a new subject
            // can reclaim the idle selection before any admission is evicted.
            {
                let mut cache = reader.namespace.admission_cache.lock().unwrap();
                let _active = cache.vectors.clone().try_read_owned().unwrap();
                let subjects = cache.len();
                let incoming = cache.budget.available_permits() + 1;
                let key = authorization_cache_tests::key("incoming");
                assert!(cache.reserve(&key, incoming).is_some());
                assert_eq!(cache.len(), subjects);
            }
            // The rescore pool grows with the square root of the rows the
            // probes inspect, from 4 to 16 rows per candidate: 8 to 32 at two.
            // The root of 4401 rows is 66, that of one probe's rows below 32.
            // Without a filter: flat distances (#313) deepen only a filtered pool.
            let before = partitions_searched();
            let (rows, t) = filtered_dense(&mut reader, UNFILTERED, 2, 65536).await;
            let all_partitions = partitions_searched() - before;
            assert_eq!(rows.len(), 2);
            assert_eq!(t.dense_candidates_fetched, 32, "{t:?}");
            let (rows, t) = filtered_dense(&mut reader, UNFILTERED, 2, 1).await;
            assert_eq!(rows.len(), 2);
            assert!((8..32).contains(&t.dense_candidates_fetched), "{t:?}");
            // (b) The second commit added only a correlated row. Even when
            // probing every partition, ALL must skip that entire segment.
            let before = partitions_searched();
            let (rows, t) = filtered_dense(&mut reader, ALL, 10, 65536).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 10);
            assert!(partitions_searched() - before < all_partitions);
            let (rows, t) = filtered_dense(&mut reader, ALL, 1, 1).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 1);
            // (c) 400 correlated rows sit in one partition. With 6 of 8
            // partitions probed a row comes back. Which one is not asserted:
            // the quantizer's rotation is random per index build and a
            // one-row request rescores only four candidates.
            let (rows, t) = filtered_dense(&mut reader, &["correlated"], 1, 6).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 1);
            // (f) The same 401 rows at k=75 with every partition probed: the
            // codes of all 4401 rows plus 300 stored vectors (~1.25 MB) cost
            // more than the 401 stored vectors (~0.82 MB), so the planner
            // must take the exact scan.
            let (rows, t) = filtered_dense(&mut reader, &["correlated"], 75, 65536).await;
            assert!(!searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 75);
            assert!(rows.iter().all(|row| row.source == "correlated"));
        }
        // (d) A subject who reads only the allowed source: a filter on both
        // sources returns the intersection.
        Some(2000) => {
            let (rows, t) = filtered_dense(&mut reader, ALL, 10, 65536).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 10);
            assert!(rows.iter().all(|row| row.source == "allowed"));
            let (rows, t) = filtered_dense(&mut reader, ALL, 1, 65536).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 1);
            assert!(rows.iter().all(|row| row.source == "allowed"));
            let (rows, _) = filtered_dense(&mut reader, &["denied"], 1, 65536).await;
            assert!(rows.is_empty());
        }
        // (e) A subject who reads only the correlated source.
        Some(401) => {
            let (rows, _) = filtered_dense(&mut reader, ALL, 10, 65536).await;
            assert!(rows.is_empty());
            // One admitted partition per segment is always probed.
            let (rows, t) = filtered_dense(&mut reader, &["correlated"], 10, 1).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 10);
            let (rows, t) = filtered_dense(&mut reader, &["correlated"], 1, 1).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 1);
        }
        other => panic!("unexpected fixture grant {other:?}"),
    }
}

/// Partitions that searches by partition map searched in this process.
fn partitions_searched() -> u64 {
    crate::metrics::render()
        .lines()
        .find_map(|line| line.strip_prefix("fyrr_reader_dense_partitions_searched_total "))
        .map_or(0, |value| value.parse().unwrap())
}

/// One query's ranked rows, the partitions it searched and the rows it
/// rescored.
type Answer = (Vec<(u64, u64)>, u64, u64);

/// Each query's [`Answer`] at `widening`.
async fn widened_dense(
    reader: &mut PreparedReader,
    sources: &[&str],
    widening: f64,
) -> Vec<Answer> {
    Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config)
        .reader
        .probe_widening = widening;
    let mut answers = Vec::new();
    for seed in 1..=12 {
        let before = partitions_searched();
        let (rows, t) = dense_query(reader, sources, 10, 2, seed).await;
        assert!(searched_index(&t), "{t:?}");
        assert_eq!(rows.len(), 10);
        let ranked = rows.iter().map(|r| (r.row_id, r.score.to_bits())).collect();
        answers.push((
            ranked,
            partitions_searched() - before,
            t.dense_candidates_fetched,
        ));
    }
    answers
}

/// No query searches more partitions or rescores more rows under the earlier
/// stop than under the rule of `1`. This holds for every trained index.
fn searches_no_more(widened: &[Answer], restored: &[Answer]) {
    for (widened, restored) in widened.iter().zip(restored) {
        assert!(
            widened.1 >= 2 && widened.1 <= restored.1 && widened.2 <= restored.2,
            "{widened:?} {restored:?}"
        );
    }
}

fn partitions(answers: &[Answer]) -> u64 {
    answers.iter().map(|a| a.1).sum()
}

#[tokio::test]
#[ignore = "real publication supplied by the dense_path probe-widening fixture"]
async fn probe_widening_on_storage() {
    let path = std::env::var_os("FYRR_TEST_ROUTING_CONFIG").expect("probe-widening fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let default = config.reader.probe_widening;
    assert_eq!(default, 0.35);
    let mut reader = PreparedReader::open(&config).await.unwrap();
    // About 52 partitions of 32 rows; the searches probe at least 2 of them
    // and rescore 40 rows. `allowed` and `denied` hold the same 768 documents,
    // `tenth` every fifth.
    match reader.rows.eligible().max_len() {
        // A caller who may read a tenth of the rows, spread over the index,
        // about 3 per partition. The earlier stop needs 5 partitions and 40
        // of its rows, about 13 partitions; the rule of `1` needs 65 of its
        // rows. The two stops coincide only if the 5 nearest partitions hold
        // 65 of its rows or the partition that brings it past 40 holds 26. A
        // total over 12 queries that is not lower would need that for every
        // query.
        Some(154) => {
            let widened = widened_dense(&mut reader, UNFILTERED, default).await;
            let restored = widened_dense(&mut reader, UNFILTERED, 1.0).await;
            searches_no_more(&widened, &restored);
            assert!(
                partitions(&widened) < partitions(&restored),
                "{widened:?} {restored:?}"
            );
        }
        // A caller who may read `allowed` and `tenth`, 55 % of the rows. The
        // earlier stop needs 3 partitions and 40 of its rows, the rule of `1`
        // 65, about 18 per partition on average: when the 3 nearest
        // partitions hold 65, both stop there. Whether any walk is cut
        // depends on the trained index, so the case asserts only the
        // per-query comparison with `1`. A walk that the earlier stop cuts
        // is `a_walk_the_earlier_stop_cuts_short_takes_one_pass`; a partition
        // limit that alone ends a walk is in the `routing` unit tests. A
        // request filter keeps the walk of the rule of `1`.
        Some(922) => {
            let widened = widened_dense(&mut reader, UNFILTERED, default).await;
            searches_no_more(&widened, &widened_dense(&mut reader, UNFILTERED, 1.0).await);
            let widened = widened_dense(&mut reader, &["allowed"], default).await;
            let restored = widened_dense(&mut reader, &["allowed"], 1.0).await;
            assert_eq!(widened, restored);
        }
        // A caller who may read every row searches and answers the same.
        Some(1690) => {
            let widened = widened_dense(&mut reader, UNFILTERED, default).await;
            assert_eq!(widened, widened_dense(&mut reader, UNFILTERED, 1.0).await);
        }
        other => panic!("unexpected fixture grant {other:?}"),
    }
}
