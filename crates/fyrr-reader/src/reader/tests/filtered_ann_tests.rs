use super::*;

/// Dense candidates under a request filter on `sources`, as `search` runs
/// them with `k` candidates and `nprobes`.
async fn filtered_dense(
    reader: &mut PreparedReader,
    sources: &[&str],
    k: usize,
    nprobes: usize,
) -> (Vec<Candidate>, Telemetry) {
    reader.config.reader.nprobes = nprobes;
    let args: SearchInput = serde_json::from_value(serde_json::json!({
        "query":"routing-only query", "sources":sources, "limit":10
    }))
    .unwrap();
    let (_, _, mut telemetry, _pin) = reader.request_prologue().await.unwrap();
    reader
        .apply_filters(args.filter_tree().as_ref(), None)
        .await
        .unwrap();
    // The fixture's query vector is its first document's vector.
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let (rows, by_index) = reader
        .dense_traced(&vector, k, false, &mut telemetry)
        .await
        .unwrap();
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
        assert!(sources.contains(&row.source.as_str()));
    }
    (rows, telemetry)
}

/// Only a search of the index reads the stored vectors of its candidates; the
/// exact scan has no such stage.
fn searched_index(telemetry: &Telemetry) -> bool {
    telemetry.stage_us.contains_key("dense_sparse_read")
}

const ALL: &[&str] = &["allowed", "denied"];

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
    match reader.admission.eligible.max_len() {
        // Every grant: 2000 allowed, 2000 denied, 401 correlated rows.
        Some(4401) => {
            // A filter that matches every row ranks as the unfiltered request
            // does: both probe the same partitions of the same index. Equal
            // masks do not change the admission and do not leave a filter
            // selection behind.
            let all_sources: Vec<_> = config.sources.iter().map(|source| &source.id).collect();
            let query = |sources: serde_json::Value| -> SearchInput {
                let mut input = serde_json::json!({"query":"routing-only query","limit":10});
                if !sources.is_null() {
                    input["sources"] = sources;
                }
                serde_json::from_value(input).unwrap()
            };
            let unfiltered = reader
                .search_input(&query(serde_json::Value::Null), None, None)
                .await
                .unwrap();
            let selected = reader
                .search_input(&query(serde_json::json!(all_sources)), None, None)
                .await
                .unwrap();
            assert_eq!(selected.hits, unfiltered.hits);
            assert_eq!(reader.admission.eligible.max_len(), Some(4401));
            assert!(reader.filter_selection.is_none());
            // (a) 2000 selected rows use the index at any nprobes and return
            // only filtered, authorized rows.
            for nprobes in [1, 65536] {
                let (rows, t) = filtered_dense(&mut reader, &["allowed"], 10, nprobes).await;
                assert!(searched_index(&t), "{t:?}");
                assert_eq!(rows.len(), 10);
            }
            // The rescore pool grows with the square root of the rows the
            // probes inspect, from 4 to 16 rows per candidate: 8 to 32 at two.
            // The root of 4401 rows is 66, that of one probe's rows below 32.
            let (rows, t) = filtered_dense(&mut reader, ALL, 2, 65536).await;
            assert_eq!(rows.len(), 2);
            assert_eq!(t.dense_candidates_fetched, 32, "{t:?}");
            let (rows, t) = filtered_dense(&mut reader, ALL, 2, 1).await;
            assert_eq!(rows.len(), 2);
            assert!((8..32).contains(&t.dense_candidates_fetched), "{t:?}");
            // (b) 4000 selected rows likewise.
            let (rows, t) = filtered_dense(&mut reader, ALL, 10, 65536).await;
            assert!(searched_index(&t), "{t:?}");
            assert_eq!(rows.len(), 10);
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

/// The native search of a named attribute rescores as many rows as the search
/// of the built-in vector's partition maps does.
#[tokio::test]
#[ignore = "real publication supplied by the dense_path rescore pool case"]
async fn native_pool_on_storage() {
    let path = std::env::var_os("FYRR_TEST_ROUTING_CONFIG").expect("rescore pool fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    let (_, _, mut telemetry, _pin) = reader.request_prologue().await.unwrap();
    // 1,000 rows of the subject and one it may not read.
    assert_eq!(reader.selected_rows().max_len(), Some(1000));
    assert!(reader.preparation_reservation.warm());
    let named = fyrr_core::attributes::vector_index_name("image");
    let partitions = reader
        .manifest
        .indexes
        .iter()
        .find(|index| index.name == named)
        .and_then(|index| index.partitions)
        .unwrap() as usize;
    assert_eq!(partitions, 8);

    // The square root of the inspected rows, from 4 to 16 rows per candidate:
    // of all 1,000 rows, then of the 125 rows in one partition of 8.
    for column in ["image", "vector"] {
        assert_eq!(reader.rescore_pool(column, 2, 65536), 31, "{column}");
        assert_eq!(reader.rescore_pool(column, 2, 1), 11, "{column}");
        assert_eq!(reader.rescore_pool(column, 1, 65536), 16, "{column}");
        assert_eq!(reader.rescore_pool(column, 75, 65536), 300, "{column}");
    }
    reader.config.namespace.settings.dense_rq_bits = 2;
    assert_eq!(reader.rescore_pool("image", 2, 65536), 8);
    reader.config.namespace.settings.dense_rq_bits = 1;

    // Lance takes exactly `k * refine` rows from the index, and k without one.
    let vector = |n: usize, dimensions: usize| -> Vec<f32> {
        (0..dimensions)
            .map(|d| (((n + 3000) * (d + 5)) as f32).sin())
            .collect()
    };
    let query = Float32Array::from(vector(5000, 256));
    for (refine, taken) in [(None, 4), (Some(2), 8), (Some(8), 32)] {
        let mut scan = reader.dataset.scan();
        scan.nearest("image", &query, 4).unwrap().nprobes(65536);
        if let Some(factor) = refine {
            scan.refine(factor);
        }
        let plan = scan.explain_plan(true).await.unwrap();
        assert!(plan.contains(&format!(", k={taken}, deltas=")), "{plan}");
    }

    // 24 rows lie so close together that their one-bit codes do not order them:
    // a pool of 8 misses the nearest ones, one of 32 holds them all.
    let keys =
        |rows: &[Candidate]| -> Vec<String> { rows.iter().map(|row| row.root.clone()).collect() };
    for n in 0..24 {
        let planted: Vec<f32> = vector(5000, 256)
            .into_iter()
            .zip(vector(n, 256))
            .map(|(base, noise)| base + 0.05 * noise)
            .collect();
        let query = Float32Array::from(planted);
        let mut search = async |index: bool| {
            reader
                .native_dense_rows("image", &query, 2, 2, index, 65536, &mut telemetry)
                .await
                .unwrap()
        };
        let (exact, _) = search(false).await;
        let (found, by_index) = search(true).await;
        assert!(by_index);
        assert_eq!(keys(&found), keys(&exact), "{n}");
    }

    let query = vector(5000, 256);
    let exact = reader
        .dense_attribute(Some("image"), &query, true, &mut telemetry)
        .await
        .unwrap();
    assert_eq!(exact.len(), 75);
    // A multi-vector attribute keeps the first pool, and answers.
    if reader.is_multi(Some("tokens")) {
        assert_eq!(reader.rescore_pool("tokens", 2, 65536), 8);
        let rows = reader
            .dense_attribute(Some("tokens"), &vector(7, 16), false, &mut telemetry)
            .await
            .unwrap();
        assert_eq!(rows.len(), 75);
        assert_eq!(rows[0].root, "r7");
    }
    // A reader that has no partition maps searches the built-in vector natively.
    reader.maps_enabled = false;
    let (rows, by_index) = reader
        .dense_traced(&vector(9, 16), 2, false, &mut telemetry)
        .await
        .unwrap();
    assert!(by_index);
    assert_eq!(rows.len(), 2);
    reader.maps_enabled = true;

    // A sub-query claims the room of the vectors it rescores at most: 1,200 of
    // its attribute's dimensions, 8 bytes a number.
    let mut claim = async |sub: serde_json::Value| {
        let mut args: SearchInput = serde_json::from_str("{}").unwrap();
        args.members.sub_queries = Some(vec![serde_json::from_value(sub).unwrap()]);
        let output = reader.search_input(&args, None, None).await.unwrap();
        assert_eq!(output.hits.len(), 2);
        reader.response_claim.as_ref().unwrap().num_permits()
    };
    let built_in = claim(serde_json::json!({"vector": vector(9, 16), "limit": 2})).await;
    let wide =
        claim(serde_json::json!({"vector": query, "vector_attribute": "image", "limit": 2})).await;
    // Each claim is rounded up to pages of 4 KiB.
    assert_eq!((wide - built_in) * 4096 / (1200 * 8), 256 - 16);

    // A filter that admits few rows scans them, and its pool does not grow.
    let args: SearchInput = serde_json::from_value(serde_json::json!({
        "query": "routing-only query",
        "filter": {"field": "root_id", "op": "in", "value": ["r3", "r4", "r900", "hidden"]},
    }))
    .unwrap();
    reader
        .apply_filters(args.filter_tree().as_ref(), None)
        .await
        .unwrap();
    assert_eq!(reader.rescore_pool("image", 2, 65536), 8);
    let mut rows = keys(
        &reader
            .dense_attribute(Some("image"), &query, false, &mut telemetry)
            .await
            .unwrap(),
    );
    rows.sort();
    assert_eq!(rows, ["r3", "r4", "r900"]);
    reader.filter_selection = None;

    // A cold reader uses no index: it answers as the exact search does.
    let cold = PreparationReservation::cold_bytes(&config, 1001);
    reader.preparation_reservation = PreparationReservation::acquire(
        &config,
        &reader.manifest,
        1001,
        Arc::new(tokio::sync::Semaphore::new(
            usize::try_from(cold.div_ceil(crate::generation::PAGE_BYTES)).unwrap(),
        )),
    )
    .unwrap();
    assert!(!reader.preparation_reservation.warm());
    let rows = reader
        .dense_attribute(Some("image"), &query, false, &mut telemetry)
        .await
        .unwrap();
    assert_eq!(keys(&rows), keys(&exact));
    let (_, by_index) = reader
        .dense_traced(&vector(9, 16), 2, false, &mut telemetry)
        .await
        .unwrap();
    assert!(!by_index);
}
