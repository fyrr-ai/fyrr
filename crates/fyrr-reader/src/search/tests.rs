use super::*;

struct LexicalFixture {
    dataset: Dataset,
    schema: Arc<arrow_schema::Schema>,
    root: crate::test_support::TempDir,
}
async fn lexical_mask_fixture() -> LexicalFixture {
    use arrow_array::RecordBatchIterator;
    use arrow_schema::{Field, Schema};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::InvertedIndexParams;
    let schema = Arc::new(Schema::new(
        ["source_id", "root_id", "record_id", "searchable_text"]
            .into_iter()
            .map(|name| Field::new(name, arrow_schema::DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["source"; 64])),
            Arc::new(StringArray::from(
                (0..64).map(|i| format!("root-{i:02}")).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["record"; 64])),
            Arc::new(StringArray::from(
                (0..64)
                    .map(|i| {
                        if i < 60 {
                            "needle"
                        } else {
                            "needle filler filler filler"
                        }
                    })
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let root = crate::test_support::TempDir::lance_pin("lexical-mask");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema.clone()),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["searchable_text"],
            IndexType::Inverted,
            Some("fts_idx".into()),
            &InvertedIndexParams::default().with_position(false),
            false,
        )
        .await
        .unwrap();
    LexicalFixture {
        dataset,
        schema,
        root,
    }
}

/// A fragment that an index the query reads does not cover is scored flat, with
/// statistics from before the caller's mask: the SQL prefilter stays whatever
/// the other indexes cover.
#[tokio::test]
async fn the_sql_prefilter_stays_unless_every_index_the_query_reads_covers_every_fragment() {
    let LexicalFixture {
        dataset,
        root: _root,
        ..
    } = lexical_mask_fixture().await;
    let indexes = dataset.load_indices().await.unwrap();
    let reads = |attributes: &[&str]| TextMatch {
        all_terms: false,
        fuzzy: None,
        attributes: attributes
            .iter()
            .map(|name| ((*name).into(), 1.0))
            .collect(),
    };
    let prefilter = |attributes: &[&str]| {
        PreparedReader::fts_requires_sql_prefilter(&dataset, &indexes, &reads(attributes))
    };
    // `fts_idx` of `searchable_text` covers the only fragment; no `title` index exists.
    assert!(!prefilter(&[]));
    assert!(!prefilter(&["searchable_text"]));
    assert!(prefilter(&["title"]));
    assert!(prefilter(&["searchable_text", "title"]));
    assert!(prefilter(&["title", "searchable_text"]));

    // Disjoint-segment detection for candidate merge.
    let base = indexes[0].clone();
    let mut disjoint = base.clone();
    if let Some(bm) = disjoint.fragment_bitmap.as_mut() {
        bm.clear();
        bm.insert(99);
    }
    let mut missing = base.clone();
    missing.fragment_bitmap = None;
    let segments = [base.clone(), disjoint, base, missing];
    assert!(dense::segments_disjoint(false, &segments, &[0]));
    assert!(dense::segments_disjoint(false, &segments, &[0, 1]));
    assert!(!dense::segments_disjoint(true, &segments, &[0, 1]));
    assert!(!dense::segments_disjoint(false, &segments, &[0, 2]));
    assert!(!dense::segments_disjoint(false, &segments, &[0, 3]));
}

/// The text lane over attributes whose full-text index does not cover the last
/// fragment: that fragment is scored flat, and a row the caller may not read is
/// no candidate, with the SQL admission and without it. For an array indexed per
/// element and for several attributes the admission also keeps such a row out of
/// the statistics: without it the score of a readable row changes. For one string
/// attribute Lance counts every live row of the tail either way.
#[tokio::test]
async fn an_unindexed_tail_is_scored_flat_and_never_returns_a_row_the_caller_may_not_read() {
    use arrow_array::{ListArray, RecordBatchIterator};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::{InvertedIndexParams, inverted::DocumentGranularity};
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let text = |name: &str| Field::new(name, DataType::Utf8, false);
    let schema = Arc::new(Schema::new(vec![
        text("source_id"),
        text("root_id"),
        text("record_id"),
        Field::new("tags", DataType::List(item.clone()), false),
        text("note"),
        text("title"),
    ]));
    // A row: root, elements of the array, note and title.
    let batch = |rows: &[(&str, &[&str], &str)]| {
        let strings = |values: Vec<&str>| Arc::new(StringArray::from(values));
        let elements: Vec<&str> = rows.iter().flat_map(|row| row.1.iter().copied()).collect();
        RecordBatch::try_new(
            schema.clone(),
            vec![
                strings(vec!["source"; rows.len()]),
                strings(rows.iter().map(|row| row.0).collect()),
                strings(vec!["record"; rows.len()]),
                Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::from_lengths(rows.iter().map(|row| row.1.len())),
                    strings(elements),
                    None,
                )),
                strings(rows.iter().map(|row| row.2).collect()),
                strings(rows.iter().map(|row| row.2).collect()),
            ],
        )
        .unwrap()
    };
    let root = crate::test_support::TempDir::lance_pin("lexical-tail");
    let write = async |mode: WriteMode, rows: &[(&str, &[&str], &str)]| {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch(rows))], schema.clone()),
            root.to_str().unwrap(),
            Some(WriteParams {
                mode,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    };
    let mut dataset = write(
        WriteMode::Create,
        &[
            ("ok-0", &["alpha one"], "alpha one"),
            ("ok-1", &["beta"], "beta"),
        ],
    )
    .await;
    let index = async |dataset: &mut Dataset, column: &str, params: InvertedIndexParams| {
        dataset
            .create_index(
                &[column],
                IndexType::Inverted,
                Some(format!("attrfts_{column}_idx")),
                &params,
                false,
            )
            .await
            .unwrap();
    };
    let params = InvertedIndexParams::default().with_position(false);
    index(
        &mut dataset,
        "tags",
        params
            .clone()
            .document_granularity(DocumentGranularity::ListElement),
    )
    .await;
    index(&mut dataset, "note", params.clone()).await;
    // The tail: a row the caller may not read, which matches best, and one it may.
    let mut dataset = write(
        WriteMode::Append,
        &[
            ("hidden", &["alpha alpha", "alpha"], "alpha alpha"),
            ("ok-tail", &["alpha"], "alpha"),
        ],
    )
    .await;
    // `title` is indexed after the tail was written: it covers every fragment.
    index(&mut dataset, "title", params).await;
    let indexes = dataset.load_indices().await.unwrap();
    let tail = dataset.manifest().fragments.last().unwrap().id << 32;
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([0, 1, tail | 1]));
    let reads = |attributes: &[(&str, f32)]| TextMatch {
        all_terms: false,
        fuzzy: None,
        attributes: attributes
            .iter()
            .map(|(name, weight)| ((*name).into(), *weight))
            .collect(),
    };
    assert!(!PreparedReader::fts_requires_sql_prefilter(
        &dataset,
        &indexes,
        &reads(&[("title", 1.0)])
    ));
    for (attributes, admission_counts) in [
        // An array of which the tail is unindexed.
        (reads(&[("tags", 1.0)]), true),
        // Two attributes, of which `note` does not cover the tail.
        (reads(&[("title", 3.0), ("note", 1.0)]), true),
        // One string attribute that does not cover the tail.
        (reads(&[("note", 1.0)]), false),
    ] {
        assert!(PreparedReader::fts_requires_sql_prefilter(
            &dataset,
            &indexes,
            &attributes
        ));
        let scored = async |predicate| {
            let (found, ..) = PreparedReader::lexical(
                &dataset,
                &eligible,
                predicate,
                "alpha",
                &attributes,
                None,
                LexicalTarget::Candidates(5),
            )
            .await
            .unwrap();
            let mut scored: Vec<_> = found.into_iter().map(|row| (row.root, row.score)).collect();
            scored.sort_by(|a, b| a.0.cmp(&b.0));
            let roots: Vec<_> = scored.iter().map(|(root, _)| root.as_str()).collect();
            assert_eq!(roots, ["ok-0", "ok-tail"], "{attributes:?} {predicate:?}");
            scored
        };
        assert_eq!(
            scored(Some("root_id <> 'hidden'")).await != scored(None).await,
            admission_counts,
            "{attributes:?}"
        );
    }
}

/// The tie rule may search several times; the key columns are read once, for the
/// rows at or above the cutoff, and the answer is that of one search of the
/// whole bound whose rows all carry their keys.
#[tokio::test]
async fn a_lexical_tie_is_resolved_before_the_keys_are_read_once() {
    use arrow_array::RecordBatchIterator;
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::InvertedIndexParams;
    const LIMIT: usize = 5;
    // 5 * 1024 / 50, rounded up: what the last search of a lane may fetch.
    const BOUND: usize = 103;
    let columns = ["source_id", "root_id", "record_id"];
    let mut fields: Vec<Field> = columns
        .into_iter()
        .chain(["searchable_text", "metadata_json"])
        .map(|name| Field::new(name, DataType::Utf8, false))
        .collect();
    fields.extend([
        Field::new("title", DataType::Utf8, true),
        Field::new("team", DataType::Utf8, true),
        Field::new("status", DataType::Utf8, true),
        Field::new(
            "labels",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        Field::new(
            "created_at",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
    ]);
    let schema = Arc::new(Schema::new(fields));
    let text = |row: usize| match row {
        // `beacon`: three rows above 40 that tie at the cutoff, and weaker ones.
        0..3 => "beacon beacon",
        3..43 => "beacon pad",
        43..150 => "beacon pad pad pad",
        // `flood`: more ties than the bound.
        150..350 => "flood pad",
        // `gamma`: no tie at the cutoff.
        350..354 => "gamma gamma",
        354 => "gamma pad",
        355..360 => "gamma pad pad",
        _ => "pad",
    };
    let rows = 400;
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["source"; rows])),
            // The keys run against the row ids, so ties need them.
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|row| format!("žluťoučký-{:03}", rows - row))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["record"; rows])),
            Arc::new(StringArray::from((0..rows).map(text).collect::<Vec<_>>())),
            Arc::new(StringArray::from(
                (0..rows)
                    .map(|row| {
                        let root = format!("žluťoučký-{:03}", rows - row);
                        let body = text(row);
                        let rev = record_revision("source", &root, "record", body);
                        serde_json::json!({
                            "_fyrr_record_revision": rev,
                            "_fyrr_text_utf8_bytes": body.len(),
                            "source_uri": format!("api://{root}"),
                            "source_type": "api",
                        })
                        .to_string()
                    })
                    .collect::<Vec<_>>(),
            )),
            arrow_array::new_null_array(&DataType::Utf8, rows),
            arrow_array::new_null_array(&DataType::Utf8, rows),
            arrow_array::new_null_array(&DataType::Utf8, rows),
            arrow_array::new_null_array(
                &DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                rows,
            ),
            arrow_array::new_null_array(
                &DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
                rows,
            ),
        ],
    )
    .unwrap();
    let root = crate::test_support::TempDir::lance_pin("lexical-keys");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.to_str().unwrap(),
        // Several files, as a published namespace has.
        Some(lance::dataset::WriteParams {
            max_rows_per_file: 50,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["searchable_text"],
            IndexType::Inverted,
            Some(Layout::FTS_INDEX.into()),
            &InvertedIndexParams::default().with_position(false),
            false,
        )
        .await
        .unwrap();
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..rows as u64).map(|row| ((row / 50) << 32) | (row % 50)),
    ));
    let store = dataset.object_store(None).await.unwrap();
    let indexes = dataset.load_indices().await.unwrap();
    for (query, ties, fetched, bound_hits, matches) in [
        // 6, 24 and 96 rows: the first fetch that goes past the 43 best.
        ("beacon", 43, 6 + 24 + 96, 0, 150),
        ("flood", BOUND, 6 + 24 + 96 + BOUND as u64, 1, 200),
        ("gamma", 5, 6, 0, 10),
        ("absent", 0, 0, 0, 0),
    ] {
        let text = TextMatch::default();
        let lexical = async || {
            PreparedReader::lexical(
                &dataset,
                &eligible,
                None,
                query,
                &text,
                None,
                LexicalTarget::Candidates(LIMIT),
            )
            .await
            .unwrap()
        };
        // The first call reads the index; the second has it in memory.
        lexical().await;
        store.io_stats_incremental();
        let (found, searched, bound, _) = lexical().await;
        let read = store.io_stats_incremental();

        // One search of the bound with the keys, as a lane without the loop.
        let mut scan = dataset.scan();
        scan.project(&columns).unwrap().with_row_id();
        scan.prefilter(true)
            .with_row_id_prefilter(eligible.clone())
            .full_text_search(
                lance_index::scalar::FullTextSearchQuery::new(query.into())
                    .with_column("searchable_text".into())
                    .unwrap()
                    .limit(Some(BOUND as i64)),
            )
            .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        let mut whole = PreparedReader::lane_rows(&batch, "_score", false, &eligible).unwrap();
        whole.truncate(LIMIT);
        let observed = |rows: &[Candidate]| {
            rows.iter()
                .map(|row| (row.row_id, row.root.clone(), row.score))
                .collect::<Vec<_>>()
        };
        assert_eq!(observed(&found), observed(&whole), "{query}");

        // What a read of the keys of the tied rows alone takes.
        let mut best: Vec<_> = batch["_score"]
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap()
            .values()
            .iter()
            .copied()
            .zip(ids(&batch).unwrap().values().iter().copied())
            .collect();
        best.sort_by(|a, b| b.0.total_cmp(&a.0));
        let mut kept: Vec<_> = best.iter().take(ties).map(|row| row.1).collect();
        kept.sort_unstable();
        store.io_stats_incremental();
        if !kept.is_empty() {
            let projection = dataset.schema().project(&columns).unwrap();
            dataset.take_rows(&kept, projection).await.unwrap();
        }
        let once = store.io_stats_incremental();
        assert_eq!(
            (read.read_iops, read.read_bytes),
            (once.read_iops, once.read_bytes),
            "{query}: the keys of {ties} rows, once"
        );
        assert_eq!(read.read_iops == 0, query == "absent");
        assert_eq!((searched, bound), (fetched, bound_hits), "{query}");

        // All matches fit in a hybrid window, even the 200-way tie.
        // Its scores and row IDs are sufficient until fusion.
        assert!(PreparedReader::lexical_mask(&eligible, true, &[]).is_none());
        assert!(PreparedReader::lexical_mask(&eligible, false, &[]).is_some());
        let retry = PreparedReader::lexical_mask(&eligible, true, &[(0, 1.0)]).unwrap();
        assert!(!retry.selected(0) && retry.selected(1));
        let lane = PreparedReader::lexical_lane(
            &dataset,
            (&eligible, true),
            None,
            query,
            &text,
            None,
            LexicalTarget::Deferred("source", LEXICAL_CANDIDATES, None),
        )
        .await
        .unwrap();
        assert_eq!(store.io_stats_incremental().read_iops, 0, "{query}");
        let super::query::LexicalLane::Hybrid(_, (scores, ..)) = lane else {
            panic!("expected deferred keys");
        };
        assert_eq!(scores.len(), matches, "{query}");

        if matches!(query, "beacon" | "gamma") {
            // Tied and untied pages in a batch share the same payload read.
            let search = async |weight| {
                PreparedReader::lexical(
                    &dataset,
                    &eligible,
                    None,
                    query,
                    &text,
                    None,
                    LexicalTarget::Page {
                        source: "source",
                        limit: LIMIT,
                        probe: true,
                        warm_indexes: None,
                        weight,
                        defer_keys: false,
                    },
                )
                .await
                .unwrap()
            };
            let (page, ..) = search(Some(1.0)).await;
            let page_reads = store.io_stats_incremental();
            assert_eq!(page.len(), found.len());
            for (hit, expected) in page.iter().zip(&found) {
                assert_eq!(hit.row_id, expected.row_id);
                assert_eq!(hit.root, expected.root);
                assert_eq!(hit.lexical, Some(expected.score));
                assert!(hit.record.is_none(), "read the record with its payload");
            }
            // Lance can coalesce all three columns into one read on small files.
            assert!(page_reads.read_iops <= once.read_iops);
            assert!(page_reads.read_bytes <= once.read_bytes);
            let (raw, fetched, bound, widened) = search(None).await;
            assert_eq!(observed(&raw), observed(&whole));
            let tie = query == "beacon";
            assert_eq!(
                (fetched, bound, widened),
                (if tie { 6 + 150 } else { 6 }, 0, tie)
            );
            // Warm pages with no tie across the cutoff skip pre-hydration key reads;
            // cutoff ties still read keys to resolve the boundary.
            store.io_stats_incremental();
            let deferred = PreparedReader::lexical_lane(
                &dataset,
                (&eligible, true),
                None,
                query,
                &text,
                None,
                LexicalTarget::Page {
                    source: "source",
                    limit: LIMIT,
                    probe: true,
                    warm_indexes: Some(&indexes),
                    weight: None,
                    defer_keys: true,
                },
            )
            .await
            .unwrap();
            let deferred_io = store.io_stats_incremental();
            if query == "gamma" {
                assert_eq!(deferred_io.read_iops, 0, "gamma defers root_id reads");
                let super::query::LexicalLane::DeferredPage(src, (rows, ..)) = deferred else {
                    panic!("expected DeferredPage for gamma");
                };
                assert_eq!(src, "source");
                assert_eq!(rows.len(), raw.len());
                let mut got_ids: Vec<_> = rows.iter().map(|r| r.row_id).collect();
                let mut exp_ids: Vec<_> = raw.iter().map(|r| r.row_id).collect();
                got_ids.sort_unstable();
                exp_ids.sort_unstable();
                assert_eq!(got_ids, exp_ids);
            } else {
                assert!(
                    matches!(deferred, super::query::LexicalLane::Keys(..)),
                    "beacon cutoff tie must resolve keys"
                );
            }
        }
    }

    let first = async |query: &str, mask: &RowAddrMask| {
        PreparedReader::warm_matches(
            &dataset,
            &indexes,
            mask,
            true,
            query,
            lance_index::scalar::inverted::query::Operator::Or,
            LEXICAL_CANDIDATES + 1,
        )
        .await
    };
    // A plain page uses the prepared query even when the term has
    // fewer postings than its first window.
    let short = PreparedReader::warm_matches(
        &dataset,
        &indexes,
        &eligible,
        true,
        "gamma",
        lance_index::scalar::inverted::query::Operator::Or,
        11,
    )
    .await
    .unwrap()
    .expect("plain BM25 page without a score floor");
    assert_eq!(short.len(), 10);
    let denied = eligible
        .clone()
        .also_block([3_u64 << 32].into_iter().collect());
    // Every hit returned by `warm_matches` is validated against `eligible`,
    // including rows discarded by a short 3+ term floor attempt.
    let three_terms = "flood pad žluťoučký";
    assert!(matches!(
        first(three_terms, &denied).await,
        Err(AuthorizationUnavailable)
    ));
    // With `unrestricted = false` (restricted OR or AND), the denied row is
    // filtered before scoring instead of failing validation, and the
    // corpus-wide floor estimate is skipped.
    let restricted = PreparedReader::warm_matches(
        &dataset,
        &indexes,
        &denied,
        false,
        three_terms,
        lance_index::scalar::inverted::query::Operator::Or,
        201,
    )
    .await
    .unwrap()
    .expect("restricted warm BM25");
    assert!(
        restricted
            .iter()
            .all(|(row_id, _)| *row_id != (3_u64 << 32))
    );
    let and_empty = PreparedReader::warm_matches(
        &dataset,
        &indexes,
        &denied,
        false,
        three_terms,
        lance_index::scalar::inverted::query::Operator::And,
        201,
    )
    .await
    .unwrap()
    .expect("restricted warm AND BM25");
    assert!(and_empty.is_empty());
    for query in ["pad", "flood pad", "beacon flood pad pad"] {
        // Compare the first window itself. A tie can throw all its rows
        // away before the lane asks the scanner for a larger window.
        let mut actual = first(query, &eligible).await.unwrap().unwrap();
        let mut scan = dataset.scan();
        scan.project::<&str>(&[])
            .unwrap()
            .with_row_id()
            .prefilter(true);
        scan.full_text_search(
            lance_index::scalar::FullTextSearchQuery::new(query.into())
                .with_column("searchable_text".into())
                .unwrap()
                .limit(Some(201)),
        )
        .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        let scores = column::<Float32Array>(&batch, "_score", SearchResultInvalid).unwrap();
        let mut expected = ids(&batch)
            .unwrap()
            .values()
            .iter()
            .copied()
            .zip(scores.values().iter().copied())
            .collect::<Vec<_>>();
        expected.sort_unstable_by_key(|r| r.0);
        actual.sort_unstable_by_key(|r| r.0);
        assert_eq!(actual, expected, "{query}");
    }
    // A strict boundary can defer keys. Compare every retained score
    // and address from the short first pass plus its refill.
    let search = async |warm: bool| {
        let lane = PreparedReader::lexical_lane(
            &dataset,
            (&eligible, true),
            None,
            "flood pad",
            &TextMatch::default(),
            None,
            LexicalTarget::Deferred(
                "source",
                LEXICAL_CANDIDATES,
                warm.then_some(indexes.as_slice()),
            ),
        )
        .await
        .unwrap();
        let super::query::LexicalLane::Hybrid(_, (mut hits, fetched, bound, widened)) = lane else {
            panic!("expected deferred keys");
        };
        assert_eq!((hits.len(), fetched, bound, widened), (200, 201, 0, false));
        hits.sort_unstable_by_key(|r| r.0);
        hits
    };
    assert_eq!(search(true).await, search(false).await);
    // WarmCandidates reuses the speculative WAND floor for unrestricted
    // candidate scans and returns the exact same keyed rows as Candidates.
    let warm_51 = PreparedReader::warm_matches(
        &dataset,
        &indexes,
        &eligible,
        true,
        "beacon flood pad pad",
        lance_index::scalar::inverted::query::Operator::Or,
        51,
    )
    .await
    .unwrap()
    .expect("warm floor path taken at window 51");
    assert_eq!(warm_51.len(), 51);
    let (warm_cand, warm_fetched, _, warm_widened) = PreparedReader::lexical_lane(
        &dataset,
        (&eligible, true),
        None,
        "beacon flood pad pad",
        &TextMatch::default(),
        None,
        LexicalTarget::WarmCandidates(50, indexes.as_slice()),
    )
    .await
    .unwrap()
    .keys()
    .unwrap();
    // Window 51 runs via `warm_matches`, then widens to 204 across the 200-way tie.
    assert_eq!(
        (warm_cand.len(), warm_fetched, warm_widened),
        (50, 255, true)
    );
    let cold_cand = PreparedReader::lexical_lane(
        &dataset,
        (&eligible, true),
        None,
        "beacon flood pad pad",
        &TextMatch::default(),
        None,
        LexicalTarget::Candidates(50),
    )
    .await
    .unwrap()
    .keys()
    .unwrap()
    .0;
    assert_eq!(
        warm_cand
            .iter()
            .map(|c| (c.row_id, &c.root, c.score))
            .collect::<Vec<_>>(),
        cold_cand
            .iter()
            .map(|c| (c.row_id, &c.root, c.score))
            .collect::<Vec<_>>(),
    );

    // Three neighbors tie. Row 0 also matches the text and a lexical-only
    // hit beats the other two. Their roots run against their row IDs.
    let mut manifest: fyrr_core::publication::ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.settings.namespace.attributes.clear();
    let mut reader = synthetic_reader(
        &root,
        Arc::new(dataset),
        Arc::default(),
        manifest,
        rows as u64,
    )
    .await;
    reader.admit_synthetic_rows(eligible);
    let id = |i: u64| ((i / 50) << 32) | (i % 50);
    let page = Some(dense::DensePage {
        key_source: Some("source"),
        rescore: dense::Rescore::Hybrid,
        defer_standalone: None,
    });
    let mut distances: Vec<_> = (0..75)
        .rev()
        .map(|i| (id(i), if i < 3 { 1.0 } else { i as f32 }))
        .collect();
    // Without a tie across `limit = 2`, hybrid defers root_id reads into hydration.
    *reader.test_hooks.takes.lock().unwrap() = Some(Vec::new());
    let lane = reader
        .dense_lane(distances.clone(), 75, page)
        .await
        .unwrap();
    let l2_retrieval = fyrr_core::config::RetrievalConfig {
        fusion: fyrr_core::config::HybridFusion::L2,
        ..fyrr_core::config::RetrievalConfig::default()
    };
    let deferred_hybrid = reader
        .hybrid_page_ranked(
            lane,
            vec![(id(0), 5.0), (id(200), 5.0)],
            "source",
            &l2_retrieval,
            2,
            true,
        )
        .await
        .unwrap();
    assert!(
        matches!(deferred_hybrid, super::query::RankedQuery::Deferred(_, ref w) if w.len() == 2)
    );
    assert!(
        reader
            .test_hooks
            .takes
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .is_empty()
    );
    // RRF without internal or cutoff ties defers root_id reads with zero takes.
    // Here id(0) is rank 1 in dense (dist 1.0) and rank 2 in lexical (5.0),
    // while id(200) is rank 1 in lexical (6.0), strictly ahead of id(1) at rank 2 dense.
    let rrf_retrieval = fyrr_core::config::RetrievalConfig {
        fusion: fyrr_core::config::HybridFusion::Rrf,
        rrf_rank_constant: 60,
        ..fyrr_core::config::RetrievalConfig::default()
    };
    let distinct_distances: Vec<_> = (0..50).rev().map(|i| (id(i), (i + 1) as f32)).collect();
    *reader.test_hooks.takes.lock().unwrap() = Some(Vec::new());
    let lane = reader
        .dense_lane(distinct_distances.clone(), 50, page)
        .await
        .unwrap();
    let deferred_rrf = reader
        .hybrid_page_ranked(
            lane,
            vec![(id(200), 6.0), (id(0), 5.0)],
            "source",
            &rrf_retrieval,
            2,
            true,
        )
        .await
        .unwrap();
    assert!(matches!(deferred_rrf, super::query::RankedQuery::Deferred(_, ref w) if w.len() == 2));
    assert!(
        reader
            .test_hooks
            .takes
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .is_empty()
    );
    // A cross-lane final-score tie at `limit = 2` (dense rank 2 == lexical rank 2)
    // must resolve roots rather than deferring.
    let lane = reader
        .dense_lane(distinct_distances.clone(), 50, page)
        .await
        .unwrap();
    let cutoff_tie_rrf = reader
        .hybrid_page_ranked(
            lane,
            vec![(id(0), 6.0), (id(200), 5.0)],
            "source",
            &rrf_retrieval,
            2,
            true,
        )
        .await
        .unwrap();
    assert!(matches!(cutoff_tie_rrf, super::query::RankedQuery::Keys(ref w) if w.len() == 2));
    // Dense-only internal score tie (lexical untied) must still fall back to
    // keyed `compose` so rank order is deterministic by root_id.
    let lane = reader
        .dense_lane(distances.clone(), 75, page)
        .await
        .unwrap();
    let dense_only_tie = reader
        .hybrid_page_ranked(
            lane,
            vec![(id(200), 6.0), (id(0), 5.0)],
            "source",
            &rrf_retrieval,
            3,
            true,
        )
        .await
        .unwrap();
    assert!(matches!(dense_only_tie, super::query::RankedQuery::Keys(ref w) if w.len() == 3));
    // Lexical-only internal score tie (dense untied) must also fall back to
    // keyed `compose`.
    let lane = reader
        .dense_lane(distinct_distances, 50, page)
        .await
        .unwrap();
    let lexical_only_tie = reader
        .hybrid_page_ranked(
            lane,
            vec![(id(200), 5.0), (id(0), 5.0)],
            "source",
            &rrf_retrieval,
            3,
            true,
        )
        .await
        .unwrap();
    assert!(matches!(lexical_only_tie, super::query::RankedQuery::Keys(ref w) if w.len() == 3));

    // `effective_retrieval` inherits namespace `rrf_rank_constant` when omitted
    // on a single-query `fusion: { method: "rrf" }`, honors an explicit
    // `rank_constant`, and switches back to `l2` on an RRF namespace.
    reader.configure_publication(|config| {
        config.namespace.settings.retrieval.fusion = fyrr_core::config::HybridFusion::Rrf;
        config.namespace.settings.retrieval.rrf_rank_constant = 20;
    });
    let mut req: fyrr_core::http_api::QueryRequest =
        serde_json::from_value(serde_json::json!({"query": "alpha"})).unwrap();
    let inherited_default = reader.effective_retrieval(&req);
    assert_eq!(
        (
            inherited_default.fusion,
            inherited_default.rrf_rank_constant
        ),
        (fyrr_core::config::HybridFusion::Rrf, 20)
    );
    req.members.fusion = Some(fyrr_core::mcp::Fusion {
        method: fyrr_core::mcp::FusionMethod::Rrf,
        rank_constant: None,
        weights: None,
    });
    let inherited_explicit = reader.effective_retrieval(&req);
    assert_eq!(
        (
            inherited_explicit.fusion,
            inherited_explicit.rrf_rank_constant
        ),
        (fyrr_core::config::HybridFusion::Rrf, 20)
    );
    req.members.fusion = Some(fyrr_core::mcp::Fusion {
        method: fyrr_core::mcp::FusionMethod::Rrf,
        rank_constant: Some(10),
        weights: None,
    });
    let overridden = reader.effective_retrieval(&req);
    assert_eq!(
        (overridden.fusion, overridden.rrf_rank_constant),
        (fyrr_core::config::HybridFusion::Rrf, 10)
    );
    req.members.fusion = Some(fyrr_core::mcp::Fusion {
        method: fyrr_core::mcp::FusionMethod::L2,
        rank_constant: None,
        weights: None,
    });
    let switched_l2 = reader.effective_retrieval(&req);
    assert_eq!(switched_l2.fusion, fyrr_core::config::HybridFusion::L2);
    reader.configure_publication(|config| {
        config.namespace.settings.retrieval = fyrr_core::config::RetrievalConfig::default();
    });
    // RRF with an internal score tie resolves roots first so rank order
    // matches keyed `compose` deterministically.
    let lane = reader
        .dense_lane(distances.clone(), 75, page)
        .await
        .unwrap();
    let tied_rrf = reader
        .hybrid_page_ranked(
            lane,
            vec![(id(0), 5.0), (id(200), 5.0)],
            "source",
            &rrf_retrieval,
            3,
            true,
        )
        .await
        .unwrap();
    let super::query::RankedQuery::Keys(tied_rrf_hits) = tied_rrf else {
        panic!("expected keyed fallback on internal RRF lane tie");
    };
    let keyed_dense = reader
        .dense_keys(distances.clone(), 75, Some("source"))
        .await
        .unwrap();
    let keyed_lex = reader
        .lexical_keys(vec![(id(0), 5.0), (id(200), 5.0)], "source")
        .await
        .unwrap();
    let expected_rrf = crate::retrieval::compose(
        keyed_dense,
        keyed_lex,
        3,
        &rrf_retrieval,
        &Default::default(),
        &Default::default(),
    )
    .unwrap();
    assert_eq!(
        tied_rrf_hits
            .iter()
            .map(|r| (r.row_id, r.score))
            .collect::<Vec<_>>(),
        expected_rrf
            .iter()
            .map(|r| (r.row_id, r.score))
            .collect::<Vec<_>>()
    );

    // With a cutoff tie at `limit = 3`, hybrid falls back to reading the 4 candidate roots.
    *reader.test_hooks.takes.lock().unwrap() = Some(Vec::new());
    let lane = reader
        .dense_lane(distances.clone(), 75, page)
        .await
        .unwrap();
    let hits = reader
        .hybrid_page(lane, vec![(id(0), 5.0), (id(200), 5.0)], "source", 3)
        .await
        .unwrap();
    assert_eq!(
        hits.iter().map(|r| r.row_id).collect::<Vec<_>>(),
        [id(0), id(200), id(2)]
    );
    assert_eq!((hits[0].distance, hits[0].lexical), (Some(1.0), Some(5.0)));
    assert_eq!(hits[2].root, "žluťoučký-398");
    assert_eq!(
        reader.test_hooks.takes.lock().unwrap().take().unwrap(),
        [(vec!["root_id".to_owned(), "_rowid".to_owned()], 4)]
    );

    // Standalone dense defers when no tie crosses `limit`, and falls back when a tie crosses it.
    let standalone_page = Some(dense::DensePage {
        key_source: Some("source"),
        rescore: dense::Rescore::TopTen,
        defer_standalone: Some(3),
    });
    *reader.test_hooks.takes.lock().unwrap() = Some(Vec::new());
    let standalone_ok = reader
        .dense_lane(distances.clone(), 75, standalone_page)
        .await
        .unwrap();
    assert!(matches!(standalone_ok, dense::DenseLane::Deferred(..)));
    assert!(
        reader
            .test_hooks
            .takes
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .is_empty()
    );
    let mut standalone_tied = distances.clone();
    standalone_tied.iter_mut().find(|r| r.0 == id(3)).unwrap().1 = 1.0;
    let standalone_fallback = reader
        .dense_lane(standalone_tied, 75, standalone_page)
        .await
        .unwrap();
    assert!(matches!(standalone_fallback, dense::DenseLane::Keys(..)));

    // Deferred hydration populates `root_id` in one take and orders internal score ties
    // by `(score DESC, source ASC, root ASC)` even when inputs arrive in reverse root order.
    let tied_selected: Vec<_> = (350..354)
        .map(|row| SelectedHit {
            candidate: Candidate {
                row_id: id(row),
                source: "source".into(),
                root: String::new(),
                record: None,
                score: 2.0,
                lexical: Some(2.0),
                distance: None,
            },
            defer_root: true,
            identifier: None,
            query: "gamma",
            query_index: None,
            output: OutputMode::Metadata,
            excerpt_chars: 100,
        })
        .collect();
    *reader.test_hooks.takes.lock().unwrap() = Some(Vec::new());
    let hydrated = reader
        .hydrate_selected(
            tied_selected,
            Vec::new(),
            Telemetry::default(),
            None,
            None,
            &[],
        )
        .await
        .unwrap();
    assert_eq!(
        hydrated
            .hits
            .iter()
            .map(|h| h.root_id.as_str())
            .collect::<Vec<_>>(),
        [
            "žluťoučký-047",
            "žluťoučký-048",
            "žluťoučký-049",
            "žluťoučký-050"
        ]
    );
    assert_eq!(
        reader
            .test_hooks
            .takes
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .len(),
        1
    );

    // A tie across rank 75 decides which row enters fusion even when
    // both dense contributions normalize to zero.
    distances.push((id(75), 74.0));
    let lane = reader
        .dense_lane(distances, 75, page)
        .await
        .unwrap()
        .keys()
        .unwrap();
    assert_eq!(lane.len(), 75);
    assert_eq!(lane.last().unwrap().row_id, id(75));
}

/// A refill skips the row that filled the first page, even when its matching
/// elements outnumber the largest window (41 elements for two candidates).
#[tokio::test]
async fn a_lexical_refill_skips_already_ranked_array_rows() {
    use arrow_array::{ListArray, RecordBatchIterator};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::{InvertedIndexParams, inverted::DocumentGranularity};
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let text = |name: &str| Field::new(name, DataType::Utf8, false);
    let schema = Arc::new(Schema::new(vec![
        text("source_id"),
        text("root_id"),
        text("record_id"),
        Field::new("tags", DataType::List(item.clone()), false),
    ]));
    let text_attributes = TextMatch {
        all_terms: false,
        fuzzy: None,
        attributes: vec![("tags".into(), 1.0)],
    };
    // `many` holds `elements` elements that outscore the one of `other`.
    // The first page holds three elements. If it covers both rows, stop.
    // Otherwise the refill needs only the one element from `other`.
    for (elements, expected_elements) in [(60, 4), (30, 4), (2, 3)] {
        let rows: [(&str, Vec<&str>); 2] = [
            ("many", vec!["alpha"; elements]),
            ("other", vec!["alpha beta"]),
        ];
        let strings = |values: Vec<&str>| Arc::new(StringArray::from(values));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                strings(vec!["source"; 2]),
                strings(rows.iter().map(|row| row.0).collect()),
                strings(vec!["record"; 2]),
                Arc::new(ListArray::new(
                    item.clone(),
                    OffsetBuffer::from_lengths(rows.iter().map(|row| row.1.len())),
                    strings(rows.iter().flat_map(|row| row.1.iter().copied()).collect()),
                    None,
                )),
            ],
        )
        .unwrap();
        let root = crate::test_support::TempDir::lance_pin(&format!("lexical-bound-{elements}"));
        let mut dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema.clone()),
            root.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        dataset
            .create_index(
                &["tags"],
                IndexType::Inverted,
                Some("attrfts_tags_idx".into()),
                &InvertedIndexParams::default()
                    .with_position(false)
                    .document_granularity(DocumentGranularity::ListElement),
                false,
            )
            .await
            .unwrap();
        let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([0, 1]));
        let (found, fetched, bound_hits, _) = PreparedReader::lexical(
            &dataset,
            &eligible,
            None,
            "alpha",
            &text_attributes,
            None,
            LexicalTarget::Candidates(2),
        )
        .await
        .unwrap();
        let roots: Vec<_> = found.iter().map(|row| row.root.as_str()).collect();
        assert_eq!(roots, ["many", "other"], "{elements} elements");
        assert_eq!(
            (fetched, bound_hits),
            (expected_elements, 0),
            "{elements} elements"
        );
    }
}

#[tokio::test]
async fn lexical_request_mask_precedes_topk_and_preserves_sql_scores() {
    use arrow_array::RecordBatchIterator;
    use lance::index::DatasetIndexExt;
    let LexicalFixture {
        mut dataset,
        schema,
        root,
    } = lexical_mask_fixture().await;
    let mut denied_scan = dataset.scan();
    denied_scan.project(&["root_id"]).unwrap();
    denied_scan
        .full_text_search(
            lance_index::scalar::FullTextSearchQuery::new("needle".into())
                .with_column("searchable_text".into())
                .unwrap()
                .limit(Some(2)),
        )
        .unwrap();
    let global = denied_scan.try_into_batch().await.unwrap();
    assert!(
        strings(&global, "root_id")
            .unwrap()
            .iter()
            .all(|r| r.unwrap() < "root-60"),
        "denied rows outrank every admitted row"
    );
    // The two-row mask also models a request filter narrowing four granted rows.
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([62, 63]));
    assert!(!PreparedReader::fts_requires_sql_prefilter(
        &dataset,
        &dataset.load_indices().await.unwrap(),
        &TextMatch::default(),
    ));
    let (masked, ..) = PreparedReader::lexical(
        &dataset,
        &eligible,
        None,
        "needle",
        &TextMatch::default(),
        None,
        LexicalTarget::Candidates(2),
    )
    .await
    .unwrap();
    assert_eq!(
        masked.iter().map(|r| r.root.as_str()).collect::<Vec<_>>(),
        ["root-62", "root-63"]
    );
    let mut legacy = dataset.scan();
    legacy
        .project(&["source_id", "root_id", "record_id"])
        .unwrap();
    legacy
        .filter("root_id >= 'root-62'")
        .unwrap()
        .prefilter(true)
        .with_row_id();
    legacy
        .full_text_search(
            lance_index::scalar::FullTextSearchQuery::new("needle".into())
                .with_column("searchable_text".into())
                .unwrap()
                .limit(Some(3)),
        )
        .unwrap();
    let batch = legacy.try_into_batch().await.unwrap();
    let sql = PreparedReader::lane_rows(&batch, "_score", false, &eligible).unwrap();
    let observed = |rows: &[Candidate]| {
        rows.iter()
            .map(|r| (r.row_id, r.root.clone(), r.score))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        observed(&masked),
        observed(&sql),
        "same BM25 scores and stable cutoff order"
    );
    assert!(
        PreparedReader::lexical(
            &dataset,
            &RowAddrMask::allow_nothing(),
            None,
            "needle",
            &TextMatch::default(),
            None,
            LexicalTarget::Candidates(2)
        )
        .await
        .unwrap()
        .0
        .is_empty()
    );
    // Append after indexing: one readable row and fifty denied/filter-excluded
    // matches. The denied rows are never returned and do not change which rows
    // are, but Lance counts every live row of the tail in the statistics of one
    // string attribute, whatever the SQL admission says.
    let tail = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["source"; 51])),
            Arc::new(StringArray::from(
                (0..51).map(|i| format!("tail-{i:02}")).collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["record"; 51])),
            Arc::new(StringArray::from(vec!["needle"; 51])),
        ],
    )
    .unwrap();
    dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(tail)], schema),
        root.to_str().unwrap(),
        Some(lance::dataset::WriteParams {
            mode: lance::dataset::WriteMode::Append,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert!(PreparedReader::fts_requires_sql_prefilter(
        &dataset,
        &dataset.load_indices().await.unwrap(),
        &TextMatch::default(),
    ));
    let tail_id = dataset.manifest().fragments.last().unwrap().id << 32;
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([tail_id]));
    let predicate = "root_id = 'tail-00'";
    let (masked, ..) = PreparedReader::lexical(
        &dataset,
        &eligible,
        Some(predicate),
        "needle",
        &TextMatch::default(),
        None,
        LexicalTarget::Candidates(1),
    )
    .await
    .unwrap();
    let mut legacy = dataset.scan();
    legacy
        .project(&["source_id", "root_id", "record_id"])
        .unwrap();
    legacy
        .filter(predicate)
        .unwrap()
        .prefilter(true)
        .with_row_id();
    legacy
        .full_text_search(
            lance_index::scalar::FullTextSearchQuery::new("needle".into())
                .with_column("searchable_text".into())
                .unwrap()
                .limit(Some(2)),
        )
        .unwrap();
    let sql = PreparedReader::lane_rows(
        &legacy.try_into_batch().await.unwrap(),
        "_score",
        false,
        &eligible,
    )
    .unwrap();
    assert_eq!(masked.len(), 1);
    assert_eq!(
        observed(&masked),
        observed(&sql),
        "tail scores preserve SQL admission"
    );
    let (unfiltered, ..) = PreparedReader::lexical(
        &dataset,
        &eligible,
        None,
        "needle",
        &TextMatch::default(),
        None,
        LexicalTarget::Candidates(1),
    )
    .await
    .unwrap();
    assert_eq!(
        observed(&masked),
        observed(&unfiltered),
        "the mask alone admits the same row, with the same score"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sparse_vector_scores_preserve_physical_offsets_until_a_deletion() {
    use arrow_array::{FixedSizeListArray, RecordBatchIterator, types::Float32Type};
    use lance_linalg::distance::DistanceType;
    // 256 files share 16 workers.
    // Skip a row in each file to exercise non-contiguous offsets.
    let values = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        (0..768u16).map(|id| Some([Some(f32::from(id)), Some(0.0)])),
        2,
    );
    let batch = RecordBatch::try_from_iter([
        ("vector", Arc::new(values) as arrow_array::ArrayRef),
        ("id", Arc::new(UInt32Array::from_iter_values(0..768))),
    ])
    .unwrap();
    let path = crate::test_support::TempDir::lance_pin("sparse-vector");
    let dataset = Arc::new(
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch.clone())], batch.schema()),
            path.to_str().unwrap(),
            Some(lance::dataset::WriteParams {
                max_rows_per_file: 3,
                ..Default::default()
            }),
        )
        .await
        .unwrap(),
    );
    let key: arrow_array::ArrayRef = Arc::new(Float32Array::from(vec![1.0, 0.0]));
    let expected: Vec<_> = (0..768u16)
        .filter(|id| id % 3 != 1)
        .map(|id| {
            let address = (u64::from(id / 3) << 32) | u64::from(id % 3);
            (address, (f32::from(id) - 1.0).powi(2))
        })
        .collect();
    let admitted: Vec<_> = expected.iter().map(|r| r.0).collect();
    let score =
        async |dataset: &Arc<Dataset>, threads, slot: Option<&crate::sync::ExecutionSlot>| {
            dense::score_fragments(
                dataset,
                &admitted,
                threads,
                &key,
                DistanceType::L2,
                Instant::now(),
                slot.map(|slot| (slot, 8)),
            )
            .await
            .unwrap()
        };
    assert!(score(&dataset, 15, None).await.is_none());
    let metrics = tokio::runtime::Handle::current().metrics();
    let baseline_tasks = metrics.num_alive_tasks();
    let mut peak_tasks = baseline_tasks;
    let mut scored = {
        let mut scored_fut = std::pin::pin!(score(&dataset, 16, None));
        std::future::poll_fn(|cx| {
            let poll = scored_fut.as_mut().poll(cx);
            peak_tasks = peak_tasks.max(metrics.num_alive_tasks());
            poll
        })
        .await
        .unwrap()
        .rows
    };
    assert_eq!(
        peak_tasks, baseline_tasks,
        "shared lite scheduler should not spawn per-fragment I/O loop tasks"
    );
    scored.sort_unstable_by_key(|r| r.0);
    assert_eq!(scored, expected);

    // Elastic helper borrowing respects demand cap, budget, and drops permits cleanly.
    let helper_pool = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let first = dense::borrow_sparse_helpers(&helper_pool, 1, 8, 64);
    assert_eq!(first.len(), 3);
    let second = dense::borrow_sparse_helpers(&helper_pool, 2, 8, 16);
    assert_eq!(second.len(), 2);
    assert!(dense::borrow_sparse_helpers(&helper_pool, 4, 8, 256).is_empty());
    drop(first);
    drop(second);
    assert_eq!(helper_pool.load(std::sync::atomic::Ordering::Acquire), 0);

    // Low demand on a multi-thread runtime runs sparse scoring in parallel and
    // returns every helper permit; queued demand above the cap stays single-task.
    let native = Arc::new(tokio::sync::Semaphore::new(8));
    let admitted_slots = Arc::new(tokio::sync::Semaphore::new(16));
    let slot = crate::sync::ExecutionSlot::new(
        native.clone(),
        admitted_slots.clone(),
        8,
        helper_pool.clone(),
        Arc::default(),
        native.clone().try_acquire_owned().unwrap(),
    );
    let _req_permit = admitted_slots.clone().try_acquire_owned().unwrap();
    let mut parallel_peak = metrics.num_alive_tasks();
    let mut parallel = {
        let mut fut = std::pin::pin!(score(&dataset, 16, Some(&slot)));
        std::future::poll_fn(|cx| {
            let poll = fut.as_mut().poll(cx);
            parallel_peak = parallel_peak.max(metrics.num_alive_tasks());
            poll
        })
        .await
        .unwrap()
        .rows
    };
    assert!(parallel_peak > baseline_tasks);
    assert_eq!(helper_pool.load(std::sync::atomic::Ordering::Acquire), 0);
    parallel.sort_unstable_by_key(|r| r.0);
    assert_eq!(parallel, expected);
    // Three more admitted/queued requests push demand to 4 -> single-task path.
    let _queued = admitted_slots.clone().try_acquire_many_owned(3).unwrap();
    let queued_base = metrics.num_alive_tasks();
    let mut queued_peak = queued_base;
    let _ = {
        let mut fut = std::pin::pin!(score(&dataset, 16, Some(&slot)));
        std::future::poll_fn(|cx| {
            let poll = fut.as_mut().poll(cx);
            queued_peak = queued_peak.max(metrics.num_alive_tasks());
            poll
        })
        .await
        .unwrap()
    };
    assert_eq!(queued_peak, queued_base);
    drop(_queued);
    drop(_req_permit);
    // Twenty slots lend three requests what the eight reserved copies do: one each.
    let native = Arc::new(tokio::sync::Semaphore::new(20));
    let admitted_slots = Arc::new(tokio::sync::Semaphore::new(40));
    let slot = crate::sync::ExecutionSlot::new(
        native.clone(),
        admitted_slots.clone(),
        20,
        helper_pool.clone(),
        Arc::default(),
        native.clone().try_acquire_owned().unwrap(),
    );
    let _three = admitted_slots.try_acquire_many(3).unwrap();
    let base = metrics.num_alive_tasks();
    let mut peak = base;
    {
        let mut fut = std::pin::pin!(score(&dataset, 20, Some(&slot)));
        std::future::poll_fn(|cx| {
            let poll = fut.as_mut().poll(cx);
            peak = peak.max(metrics.num_alive_tasks());
            poll
        })
        .await
        .unwrap();
    }
    assert!(peak <= base + 1, "{peak} tasks over {base}");

    let full =
        RowAddrMask::from_allowed((0..768u64).map(|id| ((id / 3) << 32) | (id % 3)).collect());
    assert!(dense::all_physical_rows_admitted(dataset.manifest(), &full));

    // 15 fragments (one below FRAGMENT_READS = 16) stays on the scan path;
    // 16 fragments (exact boundary) uses score_fragments and matches brute force.
    let below_path = crate::test_support::TempDir::lance_pin("sparse-vector-15");
    let below_batch = batch.slice(0, 45);
    let below_dataset = Arc::new(
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(below_batch.clone())], below_batch.schema()),
            below_path.to_str().unwrap(),
            Some(lance::dataset::WriteParams {
                max_rows_per_file: 3,
                ..Default::default()
            }),
        )
        .await
        .unwrap(),
    );
    let below_admitted: Vec<_> = expected.iter().take(30).map(|r| r.0).collect();
    assert!(
        dense::score_fragments(
            &below_dataset,
            &below_admitted,
            16,
            &key,
            DistanceType::L2,
            Instant::now(),
            None,
        )
        .await
        .unwrap()
        .is_none(),
        "15-fragment table must remain below FRAGMENT_READS"
    );

    let boundary_path = crate::test_support::TempDir::lance_pin("sparse-vector-16");
    let boundary_batch = batch.slice(0, 48);
    let boundary_dataset = Arc::new(
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(boundary_batch.clone())], boundary_batch.schema()),
            boundary_path.to_str().unwrap(),
            Some(lance::dataset::WriteParams {
                max_rows_per_file: 3,
                ..Default::default()
            }),
        )
        .await
        .unwrap(),
    );
    let boundary_expected: Vec<_> = expected.iter().copied().take(32).collect();
    let boundary_admitted: Vec<_> = boundary_expected.iter().map(|r| r.0).collect();
    let mut boundary_scored = dense::score_fragments(
        &boundary_dataset,
        &boundary_admitted,
        16,
        &key,
        DistanceType::L2,
        Instant::now(),
        None,
    )
    .await
    .unwrap()
    .expect("16-fragment table must be eligible for score_fragments")
    .rows;
    boundary_scored.sort_unstable_by_key(|r| r.0);
    assert_eq!(boundary_scored, boundary_expected);
    let mut dataset = Arc::try_unwrap(dataset).unwrap();
    dataset.delete("id = 1").await.unwrap();
    assert!(!dense::all_physical_rows_admitted(
        dataset.manifest(),
        &full
    ));
    assert!(score(&Arc::new(dataset), 16, None).await.is_none());

    // In-place min-distance deduplication for overlapping segments.
    let mut rows = vec![
        (3, 0.5_f32),
        (1, 0.8),
        (3, 0.2),
        (2, f32::NAN),
        (2, 0.4),
        (1, 0.9),
    ];
    dense::dedup_min_distance(&mut rows);
    assert_eq!(rows, vec![(1, 0.8), (2, 0.4), (3, 0.2)]);
}

#[tokio::test]
async fn recall_at_10_accepts_authorized_boundary_ties_in_opposite_lane_order() {
    use arrow_array::{BooleanArray, FixedSizeListArray, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    let vectors = FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, false)),
        1024,
        Arc::new(Float32Array::from(vec![0.125; 40 * 1024])),
        None,
    );
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(vectors),
        Arc::new(BooleanArray::from(
            (0..40).map(|i| i < 20).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(vec!["allowed"; 40])),
        Arc::new(StringArray::from(
            (0..40)
                .map(|i| format!("{:02}", 39 - i))
                .collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from(vec!["record"; 40])),
    ];
    let schema = Arc::new(Schema::new(
        ["vector", "authorized", "source_id", "root_id", "record_id"]
            .into_iter()
            .zip(&arrays)
            .map(|(name, a)| Field::new(name, a.data_type().clone(), false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(schema.clone(), arrays).unwrap();
    let path = crate::test_support::TempDir::lance_pin("recall-ties");
    let dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        path.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    let query = FixedSizeListArray::new(
        Arc::new(Field::new("item", DataType::Float32, false)),
        1024,
        Arc::new(Float32Array::from(vec![0.125; 1024])),
        None,
    );
    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(0..20));
    let mut scan = dataset.scan();
    scan.filter("authorized = true")
        .unwrap()
        .prefilter(true)
        .with_row_id_prefilter(eligible.clone());
    scan.nearest("vector", &query, 75)
        .unwrap()
        .use_index(false)
        .distance_metric(lance_linalg::distance::DistanceType::Cosine)
        .with_row_id();
    scan.project(&["source_id", "root_id", "record_id", "_rowid", "_distance"])
        .unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    let reference = ids(&batch).unwrap();
    assert_eq!(reference.values().as_ref(), &(0..20).collect::<Vec<u64>>());
    let lane = PreparedReader::lane_rows(&batch, "_distance", true, &eligible).unwrap();
    let rows = lane.iter().map(|row| row.row_id).collect::<Vec<_>>();
    assert_eq!(rows, (0..20).rev().collect::<Vec<u64>>());
    let distances = batch
        .column_by_name("_distance")
        .unwrap()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    assert!(distances.values().iter().all(|d| *d == distances.value(0)));
    assert_eq!(
        recall_at_k(
            &rows,
            &[f64::from(distances.value(0)); 10],
            reference,
            distances,
            10
        ),
        1.0
    );
}

#[test]
fn equally_distant_neighbors_fill_only_the_tied_places_at_ten() {
    let ids = UInt64Array::from_iter_values(0..75);
    let distances =
        Float32Array::from_iter_values((0..75).map(|id| if id < 3 { 0.0 } else { 1.0 }));
    let outside = (75..85).collect::<Vec<_>>();
    assert_eq!(recall_at_k(&outside, &[1.0; 10], &ids, &distances, 10), 0.7);
    assert_eq!(recall_at_k(&outside, &[2.0; 10], &ids, &distances, 10), 0.0);
    assert_eq!(recall_at_k(&outside, &[1.0; 10], &ids, &distances, 75), 0.0);
}

#[test]
fn pruning_old_admissions_releases_only_unheld_reservations() {
    let config = fyrr_core::config::parse(
        "[namespace]\nname='budget'\n[storage]\nuri='s3://budget'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let manifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let capacity = 128 * 1024;
    let pool = Arc::new(tokio::sync::Semaphore::new(capacity));
    let budget = crate::generation::MemoryPool::new(pool.clone(), 0);
    let held = PreparationReservation::acquire(&config, &manifest, 1, pool.clone()).unwrap();
    let remaining = pool.available_permits();
    assert!(remaining < capacity);
    let mut cache = AuthorizationCache::default();
    let key = AuthorizationCacheKey {
        namespace: "budget".into(),
        incarnation: "incarnation".into(),
        subject: "subject".into(),
        identity: "identity".into(),
        identity_generation: 1,
        policy: "policy".into(),
        policy_generation: 1,
        content: 1,
    };
    let session = NativeSession::acquire(budget, (0, 0), 0, None, "").unwrap();
    let claim = cache.reserve(&key, 4096).unwrap();
    cache.insert(
        key.clone(),
        CachedAdmission {
            _cache_claim: claim,
            admission: Arc::new(Admission::nothing()),
        },
    );
    let cached = cache.get(&key).unwrap();
    // An entry owns no generation memory: the old generation's reservation
    // and native session are free as soon as its readers go, even while the
    // entry is cached and held.
    drop(held);
    drop(session);
    assert_eq!(pool.available_permits(), capacity);
    cache.retain_content(|_, version| version == 2);
    assert_eq!(cache.backing_capacity(), 0);
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES - 4096
    );
    drop(cached);
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES
    );
}

fn cache_key(subject: &str) -> AuthorizationCacheKey {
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
fn cache_hits_share_one_immutable_admission() {
    let mut cache = AuthorizationCache::default();
    let key = cache_key("subject");
    let mut rows = RowAddrTreeMap::new();
    rows.insert(7);
    let admission = Arc::new(Admission {
        eligible: Arc::new(RowAddrMask::from_allowed(rows)),
        ..Admission::nothing()
    });
    let claim = cache
        .reserve(&key, key.memory_bound() + admission.memory_bound())
        .unwrap();
    cache.insert(
        key.clone(),
        CachedAdmission {
            _cache_claim: claim,
            admission: admission.clone(),
        },
    );
    let first = cache.get(&key).unwrap().admission.clone();
    let second = cache.get(&key).unwrap().admission.clone();
    assert!(Arc::ptr_eq(&first, &second));
    assert!(Arc::ptr_eq(&first, &admission));
    assert!(first.eligible.selected(7) && !first.eligible.selected(8));
}

#[test]
fn broad_admission_beyond_the_old_row_floor_is_charged_by_size_and_cached() {
    let mut cache = AuthorizationCache::default();
    let key = cache_key("broad");
    // 5 M allowed rows, built as one run: the old 32 B per row floor charged
    // 160 MB and never cached it. The real size is a few bytes.
    let mut rows = RowAddrTreeMap::new();
    rows.insert_range(0..5_000_000);
    rows.optimize();
    let admission = Arc::new(Admission {
        eligible: Arc::new(RowAddrMask::from_allowed(rows)),
        ..Admission::nothing()
    });
    let allowed = usize::try_from(admission.eligible.max_len().unwrap()).unwrap();
    assert!(allowed * 32 > AUTHORIZATION_CACHE_MAX_BYTES);
    let incoming = key.memory_bound() + admission.memory_bound();
    assert!(incoming < 64 * 1024, "{incoming}");
    let claim = cache.reserve(&key, incoming).unwrap();
    cache.insert(
        key.clone(),
        CachedAdmission {
            _cache_claim: claim,
            admission,
        },
    );
    let hit = cache.get(&key).unwrap();
    assert_eq!(hit.admission.eligible.max_len(), Some(allowed as u64));
    assert_eq!(
        cache.budget.available_permits(),
        AUTHORIZATION_CACHE_MAX_BYTES - incoming
    );
}

#[test]
fn sparse_admission_is_charged_for_every_container() {
    // One row per 65,536-row chunk: the serialized size is a few bytes per
    // container, the resident size is dominated by the containers themselves.
    let mut rows = RowAddrTreeMap::new();
    for chunk in 0..4_000u64 {
        rows.insert(chunk << 16);
    }
    rows.optimize();
    let admission = Admission {
        unindexed: rows.clone(),
        eligible: Arc::new(RowAddrMask::from_allowed(rows)),
        ..Admission::nothing()
    };
    assert_eq!(admission.bitmap_containers(), 8_000);
    assert!(
        admission.memory_bound() >= 8_000 * Admission::CONTAINER_OVERHEAD_BYTES,
        "{}",
        admission.memory_bound()
    );
}

#[test]
fn compacted_mask_selects_exactly_the_scanned_rows() {
    // Scattered rows plus a long run in one fragment, and a second fragment.
    let ids: Vec<u64> = (0..70_000u64)
        .filter(|row| row % 7 != 3)
        .chain((1u64 << 32) + 5..(1u64 << 32) + 50_000)
        .collect();
    let mut plain = RowAddrTreeMap::new();
    for id in &ids {
        plain.insert(*id);
    }
    let mut compact = plain.clone();
    compact.optimize();
    assert!(compact.serialized_size() < plain.serialized_size());
    let (plain, compact) = (
        RowAddrMask::from_allowed(plain),
        RowAddrMask::from_allowed(compact),
    );
    assert_eq!(plain.max_len(), compact.max_len());
    assert!(
        plain
            .iter_addrs()
            .unwrap()
            .eq(compact.iter_addrs().unwrap())
    );
    for probe in (0..80_000u64).chain((1u64 << 32)..(1u64 << 32) + 60_000) {
        assert_eq!(plain.selected(probe), compact.selected(probe));
    }
}

/// The reader's former construction: every eligible row filtered by coverage.
fn unindexed_by_row(eligible: &RowAddrMask, covered: &BTreeSet<u32>) -> BTreeSet<u64> {
    eligible
        .iter_addrs()
        .unwrap()
        .map(u64::from)
        .filter(|id| !covered.contains(&((id >> 32) as u32)))
        .collect()
}

#[test]
fn unindexed_fragment_bitmap_equals_the_per_row_tail() {
    // Deterministic pseudo-random fixtures: fragments 0..12 with uneven sizes,
    // deleted offsets (absent from the scan), and several coverage sets that
    // include uncovered fragments, an empty coverage and full coverage.
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for round in 0..40 {
        let mut eligible = RowAddrTreeMap::new();
        for fragment in 0..12u64 {
            if next() % 4 == 0 {
                continue; // fragment without eligible rows
            }
            let size = next() % 150_000;
            let density = 1 + next() % 9;
            for offset in 0..size {
                let deleted = next() % 11 == 0;
                if !deleted && next() % 10 < density {
                    eligible.insert((fragment << 32) | offset);
                }
            }
        }
        if round % 2 == 0 {
            eligible.optimize();
        }
        let covered: BTreeSet<u32> = match round % 5 {
            0 => BTreeSet::new(),
            1 => (0..12).collect(),
            _ => (0..12).filter(|_| next() % 2 == 0).collect(),
        };
        let mask = RowAddrMask::from_allowed(eligible.clone());
        let tail = PreparedReader::unindexed_rows(&eligible, |f| covered.contains(&f)).unwrap();
        let expected = unindexed_by_row(&mask, &covered);
        let actual: BTreeSet<u64> = tail
            .row_addrs()
            .into_iter()
            .flatten()
            .map(u64::from)
            .collect();
        assert_eq!(actual, expected, "round {round}");
        // The same order as the old BTreeSet iteration.
        assert!(
            tail.row_addrs()
                .into_iter()
                .flatten()
                .map(u64::from)
                .eq(expected.iter().copied())
        );
    }
}

#[test]
fn pinned_publication_serves_only_its_own_namespace_incarnation() {
    let fixture: fyrr_core::publication::ServingHead = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/serving-head/head.json"
    ))
    .unwrap();
    let head = |incarnation: &str, content: Option<(&str, u64)>| {
        let mut head = fixture.clone();
        head.incarnation = incarnation.to_owned();
        head.content = content.map(|(id, sequence)| fyrr_core::publication::ContentPointer {
            publication_id: id.into(),
            sequence,
            ..fixture.content.clone().unwrap()
        });
        head
    };
    let mut pin: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    pin.incarnation = "one".into();
    pin.publication_id = "pub-a".into();
    pin.sequence = 5;
    let pinned = |head: &ServingHead| PreparedReader::same_lineage(head, &pin);
    // The pinned publication and later ones of the same incarnation.
    assert!(pinned(&head("one", Some(("pub-a", 5)))));
    assert!(pinned(&head("one", Some(("pub-b", 6)))));
    // An earlier publication of the same incarnation is not the pin's lineage.
    assert!(!pinned(&head("one", Some(("pub-b", 4)))));
    // Another incarnation, even at a higher sequence or the same publication ID.
    assert!(!pinned(&head("two", Some(("pub-b", 6)))));
    assert!(!pinned(&head("two", Some(("pub-a", 5)))));
    // Before a recreated namespace's first commit.
    assert!(!pinned(&head("two", None)));
}

#[test]
fn the_earlier_stop_scales_nprobes_by_the_share_of_rows_a_subject_reads() {
    let map = |admitted: u32| PartitionMap {
        total: Default::default(),
        segment: Box::default(),
        admitted: vec![admitted; 100].into_boxed_slice(),
        indexed_rows: 100 * 500,
        foreign: false,
    };
    // A tenth of the rows: 256 x 10^0.35 = 573.1 partitions holding the pool.
    assert_eq!(map(50).widened(256, 40, 0.35), Some((574, 40)));
    assert_eq!(map(50).widened(256, 40, 0.0), Some((256, 40)));
    assert_eq!(map(50).widened(256, 40, 0.999), Some((2_555, 40)));
    // Fewer rows than the pool: all of them.
    assert_eq!(map(1).widened(256, 400, 0.35), Some((2_254, 100)));
    // Every row, no row, or a widening of 1: no earlier stop.
    for widening in [0.0, 0.35, 1.0] {
        assert_eq!(map(500).widened(256, 40, widening), None);
        assert_eq!(map(0).widened(256, 40, widening), None);
    }
    assert_eq!(map(50).widened(256, 40, 1.0), None);
}

/// A walk that the earlier stop cuts short costs no more than the walk without
/// it. The two nearest of four partitions hold 300 rows the caller may read,
/// all at the same distance; the third holds 212 nearer ones; the fourth 1,536
/// the caller may not read. Without the stop the walk takes three partitions
/// and rescores 300 rows once. The stop takes two, whose 300 rows tie at the
/// cutoff of 75: the pool must not grow into a second pass of three
/// partitions and 512 rows.
#[tokio::test]
async fn a_walk_the_earlier_stop_cuts_short_takes_one_pass() {
    use arrow_array::{FixedSizeListArray, RecordBatchIterator, types::Float32Type};
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::vector::VectorIndexParams;
    use lance_index::vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams};
    use lance_linalg::distance::DistanceType;

    const DIM: usize = 8;
    let axis = |d: usize, length: f32, tail: Option<usize>| {
        let mut v = [0.0f32; DIM];
        v[d] = length;
        if let Some(t) = tail {
            v[t] = 0.1;
        }
        v
    };
    let list = |rows: &[[f32; DIM]]| {
        FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
            rows.iter()
                .map(|v| Some(v.iter().copied().map(Some).collect::<Vec<_>>())),
            i32::try_from(DIM).unwrap(),
        )
    };
    // Squared distances from the query near the origin: 1, 1, 0.25 and 25.
    let rows: Vec<_> = [
        (150, axis(0, 1.0, None)),
        (150, axis(1, 1.0, None)),
        (212, axis(2, 0.5, None)),
        (1_536, axis(3, 5.0, None)),
    ]
    .into_iter()
    .flat_map(|(n, v)| std::iter::repeat_n(v, n))
    .collect();
    // Each row is nearest its own partition's center; the centers rank 0 to 3.
    let centers = list(&[
        axis(0, 0.9, Some(4)),
        axis(1, 0.95, Some(5)),
        axis(2, 1.0, Some(6)),
        axis(3, 5.0, Some(7)),
    ]);
    let vectors = list(&rows);
    let n = rows.len();
    let text = |prefix: &str| {
        Arc::new(StringArray::from(
            (0..n)
                .map(|i| format!("{prefix}{i:04}"))
                .collect::<Vec<_>>(),
        ))
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("vector", vectors.data_type().clone(), false),
        Field::new("source_id", DataType::Utf8, false),
        Field::new("root_id", DataType::Utf8, false),
        Field::new("record_id", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(vectors),
            Arc::new(StringArray::from(vec!["s"; n])),
            text("root-"),
            text("record-"),
        ],
    )
    .unwrap();
    let scratch = crate::test_support::TempDir::lance_pin("cut-short-walk");
    let dataset_path = scratch.join("dataset.lance");
    let dataset_uri = format!("file-object-store://{}", dataset_path.display());
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &dataset_uri,
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some(Layout::VECTOR_INDEX.into()),
            &VectorIndexParams::with_ivf_rq_params(
                DistanceType::L2,
                IvfBuildParams::try_with_centroids(4, Arc::new(centers)).unwrap(),
                RQBuildParams::new(1),
            ),
            false,
        )
        .await
        .unwrap();
    let indexes = Arc::new(dataset.load_indices().await.unwrap().as_ref().clone());
    let vector_uuid = indexes
        .iter()
        .find(|i| i.name == Layout::VECTOR_INDEX)
        .unwrap()
        .uuid
        .to_string();
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.indexes = vec![fyrr_core::publication::IndexIdentity {
        name: Layout::VECTOR_INDEX.into(),
        uuid: vector_uuid.clone(),
        partitions: None,
    }];
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dataset_path.join("_indices").join(&vector_uuid)).unwrap() {
        let entry = entry.unwrap();
        let bytes = std::fs::read(entry.path()).unwrap();
        files.push(fyrr_core::envelope::FileRef {
            path: format!(
                "_indices/{vector_uuid}/{}",
                entry.file_name().to_str().unwrap()
            ),
            size_bytes: bytes.len() as u64,
            digest: fyrr_core::pages::digest(&bytes),
        });
    }
    manifest.files = files;
    let manifest = Arc::new(manifest);
    let mut reader = synthetic_reader_in(
        &scratch,
        (Arc::new(dataset), &dataset_uri),
        indexes,
        (manifest.clone(), manifest.as_ref()),
        n as u64,
        1024 * 1024,
        Arc::new(tokio::sync::Semaphore::new(128 * 1024)),
    )
    .await;
    reader.configure_publication(|config| {
        config.embedding.dimensions = 8;
        config.namespace.settings.dense_metric = fyrr_core::config::DenseMetric::SquaredL2;
        config.namespace.settings.dense_element = fyrr_core::config::DenseElement::F32;
        config.namespace.settings.dense_rq_bits = 1;
    });
    reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(0..512)));
    // A retired fragment in the bitmap needs Lance's deletion check. Only
    // the partial grant needs a query mask as well.
    let mut coverage = reader.generation.publication.indexes.as_ref().clone();
    let full = Arc::new(RowAddrMask::from_allowed((0..n as u64).collect()));
    assert!(dense::vector_prefilter(&reader.dataset, &coverage, &full, true).is_empty());
    coverage[0].fragment_bitmap.as_mut().unwrap().insert(7);
    for (selected, all) in [(&full, true), (reader.selected_rows(), false)] {
        let filter = dense::vector_prefilter(&reader.dataset, &coverage, selected, all);
        assert!(!filter.is_empty());
        assert_eq!(filter.deletions_only(), all);
        filter.wait_for_ready().await.unwrap();
        let mask = filter.mask();
        assert!(mask.selected(0));
        assert_eq!(mask.selected(512), all);
        assert!(!mask.selected(7 << 32));
    }
    reader.rows = RowSelection::Complete {
        admission: Arc::new(Admission {
            eligible: reader.rows.eligible().clone(),
            admitted: 512,
            maps: Some(
                vec![PartitionMap {
                    total: Default::default(),
                    segment: vector_uuid.into_boxed_str(),
                    admitted: vec![150, 150, 212, 0].into_boxed_slice(),
                    indexed_rows: 2_048,
                    foreign: false,
                }]
                .into_boxed_slice(),
            ),
            ..Admission::nothing()
        }),
        maps_enabled: true,
    };
    assert!(reader.settle_roots().await.unwrap());
    // The counter is process-wide: exact only while no other test searches at
    // the same time, as under `RUST_TEST_THREADS=1` in `scripts/ci`.
    let searched = || {
        crate::metrics::render()
            .lines()
            .find_map(|line| line.strip_prefix("fyrr_reader_dense_partitions_searched_total "))
            .map_or(0, |value| value.parse::<u64>().unwrap())
    };
    let query = axis(7, 0.01, None);
    let mut search = Vec::new();
    for widening in [1.0, 0.35] {
        let config = Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config);
        config.reader.nprobes = Some(1);
        config.reader.probe_widening = widening;
        let mut telemetry = Telemetry::default();
        let before = searched();
        let (rows, by_index) = reader
            .dense_traced(
                &query,
                75,
                false,
                Some(dense::DensePage {
                    key_source: Some("s"),
                    rescore: dense::Rescore::Window,
                    defer_standalone: None,
                }),
                &mut telemetry,
            )
            .await
            .unwrap();
        let rows = rows.keys().unwrap();
        assert!(by_index);
        assert_eq!(rows.len(), 75);
        let ids: BTreeSet<u64> = rows.iter().map(|row| row.row_id).collect();
        search.push((ids, searched() - before, telemetry));
    }
    let [
        (restored, restored_partitions, restored_t),
        (widened, widened_partitions, widened_t),
    ] = <[_; 2]>::try_from(search).unwrap();
    // Without the stop: three partitions, 300 rows rescored once, the 75 of
    // the nearest rows.
    assert_eq!(restored_partitions, 3);
    assert_eq!(restored_t.dense_candidates_fetched, 300, "{restored_t:?}");
    assert_eq!(restored_t.dense_tie_bound_hits, 0);
    assert!(restored.iter().all(|id| (300..512).contains(id)));
    // With it: two partitions and as many rows (300), other ones, in one
    // pass; the tie it leaves is reported, not widened.
    assert_eq!(widened_partitions, 2);
    assert_eq!(widened_t.dense_candidates_fetched, 300, "{widened_t:?}");
    assert_eq!(widened_t.dense_tie_bound_hits, 1);
    assert!(widened.iter().all(|id| *id < 300));

    // With fixed probes and no early stop, all 512 rows tie at squared
    // distance 1.5625. The first 300 must trigger a second pass.
    Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config)
        .reader
        .nprobes = Some(256);
    let tied = axis(2, -0.75, None);
    let page = Some(dense::DensePage {
        key_source: Some("s"),
        rescore: dense::Rescore::Hybrid,
        defer_standalone: None,
    });
    let mut telemetry = Telemetry::default();
    let (lane, indexed) = reader
        .dense_traced(&tied, 75, false, page, &mut telemetry)
        .await
        .unwrap();
    assert!(indexed);
    let expected = lane.keys().unwrap();
    assert_eq!(expected.len(), 75);
    assert_eq!(telemetry.dense_candidates_fetched, 300 + 512);
    assert_eq!(telemetry.dense_tie_bound_hits, 0);
    // Automatic routing must resolve the tie by logical key on a busy
    // slot, with no free cache bytes, on the first fill and on replay.
    Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config)
        .reader
        .nprobes = None;
    let (vectors, budget) = {
        let cache = reader.namespace.admission_cache.lock().unwrap();
        (cache.vectors.clone(), cache.budget.clone())
    };
    // Neither a partially warm mirror nor a grant that can never fit
    // should start a scan. Temporary pressure below must not change routes.
    for cold in [true, false] {
        let mut probe = reader.request();
        if cold {
            probe.generation_state = GenerationState::Serving;
        } else {
            // The vectors, IDs and two batches fit, but the masks do not.
            Arc::make_mut(&mut probe.namespace).vector_capacity = 512 * (8 * 4 + 8) + 2 * 1024;
        }
        let (_, indexed) = probe
            .dense_traced(&tied, 75, false, page, &mut Telemetry::default())
            .await
            .unwrap();
        assert!(indexed, "cold {cold}");
        assert!(vectors.try_read().unwrap().is_none());
    }
    let before = searched();
    for pass in 0..4 {
        let _busy = (pass == 0).then(|| vectors.try_write().unwrap());
        let _full = (pass == 1).then(|| {
            budget
                .try_acquire_many(budget.available_permits().try_into().unwrap())
                .unwrap()
        });
        let mut telemetry = Telemetry::default();
        let (lane, indexed) = reader
            .dense_traced(&tied, 75, false, page, &mut telemetry)
            .await
            .unwrap();
        assert!(!indexed, "pass {pass}");
        assert_eq!(telemetry.dense_candidates_fetched, 512);
        if pass != 0 {
            assert_eq!(vectors.try_read().unwrap().is_some(), pass >= 2);
        }
        let hit = |r: &Candidate| (r.row_id, r.score.to_bits());
        assert!(
            lane.keys()
                .unwrap()
                .iter()
                .map(hit)
                .eq(expected.iter().map(hit))
        );
    }
    assert_eq!(searched(), before);

    // Pause the first read after a batch. Joining must not expose that
    // batch before the complete mask is checked, or start a second scan.
    for cancel in [true, false] {
        *vectors.try_write().unwrap() = None;
        let (mut owner, _) = reader.grant_vectors(512).await.unwrap();
        let first = owner.try_next().await.unwrap().unwrap();
        let mut joined = Box::pin(reader.grant_vectors(512));
        assert!(futures::poll!(&mut joined).is_pending());
        let mut abandoned = Box::pin(reader.grant_vectors(512));
        assert!(futures::poll!(&mut abandoned).is_pending());
        drop(abandoned);
        // A new publication or a new grant must proceed even while this
        // caller keeps the original scan paused. Equal row values are not
        // evidence of the same grant.
        let mut other = reader.request();
        if cancel {
            other.manifest = Arc::new((*reader.manifest).clone());
        } else {
            other.admit_synthetic_rows((**reader.selected_rows()).clone());
        }
        let (independent, _) =
            tokio::time::timeout(std::time::Duration::from_secs(5), other.grant_vectors(512))
                .await
                .unwrap()
                .unwrap();
        drop(independent);
        if !cancel {
            while owner.try_next().await.unwrap().is_some() {}
        }
        drop(owner);
        let (batches, _) = joined.await.unwrap();
        let batches: Vec<_> = batches.try_collect().await.unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            512
        );
        assert_eq!(Arc::ptr_eq(first.column(0), batches[0].column(0)), !cancel);
    }

    // Cancelling a fill leaves the active slot empty. Its successor must
    // remain joinable and must not displace the other cached grant.
    let saved = vectors.try_read().unwrap().as_ref().unwrap().batches[0].clone();
    let mut other = reader.request();
    other.admit_synthetic_rows(RowAddrMask::from_allowed((512..1024).collect()));
    let (owner, _) = other.grant_vectors(512).await.unwrap();
    let mut retry = Box::pin(other.grant_vectors(512));
    assert!(futures::poll!(&mut retry).is_pending());
    drop(owner);
    let (mut filling, _) = retry.await.unwrap();
    let mut late = Box::pin(other.grant_vectors(512));
    assert!(futures::poll!(&mut late).is_pending());
    while filling.try_next().await.unwrap().is_some() {}
    drop(late.await.unwrap());
    let (mut original, _) = reader.grant_vectors(512).await.unwrap();
    let replay = original.try_next().await.unwrap().unwrap();
    assert!(Arc::ptr_eq(saved.column(0), replay.column(0)));
    drop(original);

    // With a smaller window the tie exceeds the key budget. Keep the
    // bounded index walk and its unresolved-tie signal.
    let mut telemetry = Telemetry::default();
    let (lane, indexed) = reader
        .dense_traced(&tied, 10, false, page, &mut telemetry)
        .await
        .unwrap();
    assert!(indexed);
    assert_eq!(lane.keys().unwrap().len(), 10);
    assert_eq!(telemetry.dense_tie_bound_hits, 1);

    // A long unindexed tail is read in turn: the only one is taken.
    let RowSelection::Complete { admission, .. } = &mut reader.rows else {
        unreachable!("the fixture admits rows")
    };
    Arc::get_mut(admission).unwrap().unindexed = RowAddrTreeMap::from_iter(0..512);
    let turn = reader.scan_turn().await.unwrap();
    let mut scan = Telemetry::default();
    let mut waiting = Box::pin(reader.dense_traced(&tied, 10, false, page, &mut scan));
    let wait = std::time::Duration::from_millis(200);
    assert!(tokio::time::timeout(wait, &mut waiting).await.is_err());
    drop(turn);
    waiting.await.unwrap();
    assert_eq!(scan.unindexed_rows_scanned, 512);
}

#[tokio::test]
async fn float16_dense_query_caches_widened_centroids_reclaimably() {
    use arrow_array::{FixedSizeListArray, RecordBatchIterator, types::Float16Type};
    use arrow_schema::{DataType, Field, Schema};
    use half::f16;
    use lance::index::vector::VectorIndexParams;
    use lance_index::vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams};
    use lance_linalg::distance::DistanceType;

    const DIM: usize = 64;
    let unit = |d: usize| {
        let mut v = vec![Some(f16::ZERO); DIM];
        v[d % 4] = Some(f16::ONE);
        Some(v)
    };
    let n = 2_048usize;
    let dim_i32 = i32::try_from(DIM).unwrap();
    let vectors =
        FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>((0..n).map(unit), dim_i32);
    let centers =
        FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>((0..4).map(unit), dim_i32);
    let text = |prefix: &str| {
        Arc::new(StringArray::from(
            (0..n)
                .map(|i| format!("{prefix}{i:04}"))
                .collect::<Vec<_>>(),
        ))
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("vector", vectors.data_type().clone(), false),
        Field::new("source_id", DataType::Utf8, false),
        Field::new("root_id", DataType::Utf8, false),
        Field::new("record_id", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(vectors),
            Arc::new(StringArray::from(vec!["s"; n])),
            text("root-"),
            text("record-"),
        ],
    )
    .unwrap();
    let scratch = crate::test_support::TempDir::lance_pin("f16-centroid-reclaim");
    let dataset_path = scratch.join("dataset.lance");
    let dataset_uri = format!("file-object-store://{}", dataset_path.display());
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &dataset_uri,
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some(Layout::VECTOR_INDEX.into()),
            &VectorIndexParams::with_ivf_rq_params(
                DistanceType::Cosine,
                IvfBuildParams::try_with_centroids(4, Arc::new(centers)).unwrap(),
                RQBuildParams::new(1),
            ),
            false,
        )
        .await
        .unwrap();
    let indexes = Arc::new(dataset.load_indices().await.unwrap().as_ref().clone());
    let vector_uuid = indexes
        .iter()
        .find(|i| i.name == Layout::VECTOR_INDEX)
        .unwrap()
        .uuid
        .to_string();
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.indexes = vec![fyrr_core::publication::IndexIdentity {
        name: Layout::VECTOR_INDEX.into(),
        uuid: vector_uuid.clone(),
        partitions: None,
    }];
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dataset_path.join("_indices").join(&vector_uuid)).unwrap() {
        let entry = entry.unwrap();
        let bytes = std::fs::read(entry.path()).unwrap();
        files.push(fyrr_core::envelope::FileRef {
            path: format!(
                "_indices/{vector_uuid}/{}",
                entry.file_name().to_str().unwrap()
            ),
            size_bytes: bytes.len() as u64,
            digest: fyrr_core::pages::digest(&bytes),
        });
    }
    manifest.files = files;
    let manifest = Arc::new(manifest);
    let mut reader = synthetic_reader_in(
        &scratch,
        (Arc::new(dataset), &dataset_uri),
        indexes,
        (manifest.clone(), manifest.as_ref()),
        n as u64,
        1024 * 1024,
        Arc::new(tokio::sync::Semaphore::new(128 * 1024)),
    )
    .await;
    reader.configure_publication(|config| {
        config.embedding.dimensions = u32::try_from(DIM).unwrap();
        config.namespace.settings.dense_metric = fyrr_core::config::DenseMetric::Cosine;
        config.namespace.settings.dense_element = fyrr_core::config::DenseElement::F16;
        config.namespace.settings.dense_rq_bits = 1;
    });
    Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config)
        .reader
        .nprobes = Some(1);
    reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        0..n as u64,
    )));
    reader.rows = RowSelection::Complete {
        admission: Arc::new(Admission {
            eligible: reader.rows.eligible().clone(),
            admitted: n as u64,
            maps: Some(
                vec![PartitionMap {
                    total: Default::default(),
                    segment: vector_uuid.into_boxed_str(),
                    admitted: vec![512, 512, 512, 512].into_boxed_slice(),
                    indexed_rows: n as u64,
                    foreign: false,
                }]
                .into_boxed_slice(),
            ),
            ..Admission::nothing()
        }),
        maps_enabled: true,
    };
    assert!(reader.settle_roots().await.unwrap());
    let centroids = {
        let roots = reader
            .generation
            .roots
            .get()
            .and_then(Option::as_ref)
            .expect("settled warm roots");
        let _ = roots.centroid_budget.set(0);
        roots.centroids.clone()
    };
    assert!(!centroids.has_values());
    let permits_before = reader.namespace.budget.permits.available_permits();
    let mut query = vec![0.0f32; DIM];
    query[0] = 1.0;
    let mut telemetry = Telemetry::default();
    let (rows, by_index) = reader
        .dense_traced(&query, 10, false, None, &mut telemetry)
        .await
        .unwrap();
    assert!(by_index);
    assert_eq!(rows.keys().unwrap().len(), 10);
    assert!(
        centroids.has_values(),
        "dense query must cache widened f16 centroids from the shared pool"
    );
    assert!(reader.namespace.budget.permits.available_permits() < permits_before);
    let claimed_all = reader
        .namespace
        .budget
        .try_claim_pages(u32::try_from(permits_before).unwrap())
        .expect("shared pool must reclaim cached centroids before refusing a claim");
    assert!(!centroids.has_values());
    drop(claimed_all);
    assert_eq!(
        reader.namespace.budget.permits.available_permits(),
        permits_before
    );
}

#[test]
fn filtered_index_search_reads_fewer_bytes_than_the_exact_scan() {
    use super::dense::ProbePlan;
    let map = |admitted: u32| PartitionMap {
        total: Default::default(),
        segment: Box::default(),
        admitted: vec![admitted; 182].into_boxed_slice(),
        indexed_rows: 182 * 550,
        foreign: false,
    };
    let plan = |maps: &[PartitionMap], selected| {
        ProbePlan::filtered(
            maps,
            selected,
            16,
            300,
            1024,
            fyrr_core::config::DenseElement::F16,
            1,
        )
    };
    let full = [map(550)];
    // 16 probes of 550 rows see 8,800 rows. A filter of 1,000 rows would
    // need the whole index (14 MB of codes) against 2 MB of stored vectors.
    assert!(plan(&full, 1_000).is_none());
    // 9,000 rows: probing ~98,000 rows of codes beats 18 MB of vectors.
    let nine = plan(&full, 9_000).unwrap();
    assert_eq!(nine.scale, (100_100, 9_000));
    assert_eq!(nine.target(&full[0], 16), 8_800 * 100_100 / 9_000);
    assert!(plan(&full, 50_000).is_some());
    // A subject with ten rows per partition, filter selecting all of them:
    // the walk would read every partition, the exact scan 1,820 vectors.
    assert!(plan(&[map(10)], 1_820).is_none());
    // More bits per dimension make codes dearer: 9,000 rows go exact.
    assert!(
        ProbePlan::filtered(
            &full,
            9_000,
            16,
            300,
            1024,
            fyrr_core::config::DenseElement::F16,
            5
        )
        .is_none()
    );
    // No admitted row or no selection never takes the index path.
    assert!(plan(&[map(0)], 9_000).is_none());
    assert!(plan(&full, 0).is_none());
    // Without a filter the targets are unscaled.
    assert_eq!(plan(&full, 100_100).unwrap().target(&full[0], 16), 8_800);
}

/// The shortlist contains the same rows as a prefix of a full sort in
/// `(distance, id)` order, whatever the order the rows come in: also with
/// tied distances, a negative zero, a NaN, fewer rows than either pool, and
/// exactly one row more than [`super::dense::flat`] reads (#919).
#[test]
fn a_shortlist_is_the_prefix_of_a_full_sort() {
    let full = |mut rows: Vec<(u64, f32)>, k: usize, shortlist: usize, deepest: usize| {
        rows.sort_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
        let pool = if super::dense::flat(&rows, k) {
            deepest
        } else {
            shortlist
        };
        rows.truncate(pool);
        (rows, pool)
    };
    let mut state = 11u64;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 33
    };
    let mut cases = 0;
    for k in [1usize, 2, 75] {
        let pool = k * RESCORE_INITIAL;
        for count in [
            0,
            1,
            k,
            pool - 1,
            pool,
            pool + 1,
            pool + 2,
            16 * k,
            16 * k + 1,
            5_000,
        ] {
            for (shortlist, deepest) in [
                (pool, pool),
                (pool, 16 * k),
                (pool + 3, 16 * k),
                (16 * k, 16 * k),
            ] {
                for spread in [3u64, 1_000_000] {
                    let mut ids = std::collections::BTreeSet::new();
                    while ids.len() < count {
                        ids.insert(((next() % 40) << 32) | (next() % 100_000));
                    }
                    let mut rows: Vec<(u64, f32)> = ids
                        .into_iter()
                        .map(|id| (id, (next() % spread) as f32 / 7.0 - 0.1))
                        .collect();
                    if let Some(first) = rows.first_mut() {
                        first.1 = -0.0;
                    }
                    if count > 2 {
                        rows[count / 2].1 = f32::NAN;
                    }
                    // Any order of arrival, as a hash map gives it.
                    for row in (1..rows.len()).rev() {
                        rows.swap(row, usize::try_from(next()).unwrap() % (row + 1));
                    }
                    let (mut got, got_pool) =
                        super::dense::shortlisted(rows.clone(), k, shortlist, deepest);
                    got.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
                    let (want, want_pool) = full(rows, k, shortlist, deepest);
                    assert_eq!(
                        got_pool, want_pool,
                        "k={k} count={count} {shortlist} {deepest}"
                    );
                    let bits = |rows: &[(u64, f32)]| -> Vec<(u64, u32)> {
                        rows.iter().map(|(id, d)| (*id, d.to_bits())).collect()
                    };
                    assert_eq!(
                        bits(&got),
                        bits(&want),
                        "k={k} count={count} {shortlist} {deepest}"
                    );
                    cases += 1;
                }
            }
        }
    }
    assert_eq!(cases, 3 * 10 * 4 * 2);

    // At 1024 dimensions keep the whole relative margin, including ties,
    // and never split the tie at the minimum four windows.
    let prefix = |distances: &[f32], dimensions| {
        let rows: Vec<_> = distances
            .iter()
            .copied()
            .enumerate()
            .rev()
            .map(|(i, d)| (i as u64, d))
            .collect();
        // An unfiltered search can receive an unordered pool from the segment merge.
        let n = rows.len();
        let (mut rows, _) = super::dense::shortlisted(rows, 1, n, n);
        super::dense::rescore_prefix(&mut rows, 1, dimensions, dense::Rescore::Window)
    };
    let spread = [2.0, 2.0, 2.1, 2.2, 2.25, 2.25, 2.4];
    assert_eq!(prefix(&spread, 1024), 6);
    assert_eq!(prefix(&spread, 256), 7);
    let mut pairs = [0.1, 1., 1., 1., 1., 1., 1., 1.02, 1.04, 1.05].map(|distance| (0, distance));
    assert_eq!(
        super::dense::rescore_prefix(&mut pairs, 2, 8192, dense::Rescore::Window),
        9
    );
    assert_eq!(prefix(&[1., 2., 3., 4., 4., 5.], 1024), 5);
    assert_eq!(prefix(&[0., 1., 2., 3., 4.], 1024), 5);
    assert_eq!(prefix(&[1., 2., 3., 4., f32::NAN], 1024), 5);

    // Keep ties at the page margin and at the lookahead row. Never widen
    // the fusion window, even for flat estimates or a zero tenth distance.
    let page = |rows: &mut [(u64, f32)]| {
        rows.reverse();
        dense::rescore_prefix(rows, 75, 1024, dense::Rescore::TopTen)
    };
    let mut rows = [(0, 2.0); 700];
    rows[..10].fill((0, 1.0));
    rows[10..90].fill((0, 1.125));
    rows[90..300].fill((0, 1.14));
    assert_eq!(page(&mut rows), 90);
    rows[10..77].fill((0, 1.25));
    rows[77..300].fill((0, 1.5));
    assert_eq!(page(&mut rows[..300]), 77);
    rows[..10].fill((0, 0.0));
    assert_eq!(page(&mut rows), 300);
    rows.fill((0, 1.0));
    assert_eq!(page(&mut rows), 700);

    // Only the standalone page caps a broad margin. Include every tie at the cap.
    rows[599..602].fill((0, 1.05));
    rows[602..].fill((0, 1.1));
    assert_eq!(page(&mut rows), 602);
    // A standalone page uses the same probe and rescore policy before
    // warmup. Only a warm reader defers identity columns or narrows hybrid.
    for state in [GenerationState::Serving, GenerationState::WarmReady] {
        let warm = state == GenerationState::WarmReady;
        let plan = dense::DensePage::new("s", state, 10, false, false, true);
        assert_eq!(plan.rescore, dense::Rescore::TopTen, "{state:?}");
        assert_eq!(plan.key_source.is_some(), warm);
        assert_eq!(plan.defer_standalone, warm.then_some(10));
        assert_eq!(
            dense::DensePage::new("s", state, 10, false, false, false).defer_standalone,
            None
        );
        assert_eq!(
            dense::DensePage::new("s", state, 11, false, false, true).rescore,
            dense::Rescore::Window
        );
        assert_eq!(
            dense::DensePage::new("s", state, 10, false, true, true).rescore,
            dense::Rescore::Window
        );
        let hybrid = dense::DensePage::new("s", state, 10, true, false, true);
        assert_eq!(
            hybrid.rescore,
            if warm {
                dense::Rescore::Hybrid
            } else {
                dense::Rescore::Window
            }
        );
        assert_eq!(hybrid.key_source.is_some(), warm);
        assert_eq!(hybrid.defer_standalone, None);
    }
    // A standalone page can read just the ten winning keys. It still needs
    // the whole margin on a difficult query and every tie at its floor.
    let auto = |rows: &mut [(u64, f32)]| {
        rows.reverse();
        dense::rescore_prefix(rows, 10, 1024, dense::Rescore::TopTen)
    };
    assert_eq!(auto(&mut rows), 602);
    assert_eq!(
        dense::rescore_prefix(&mut rows, 75, 1024, dense::Rescore::Window),
        700
    );
    let mut hybrid: Vec<_> = (0..1200)
        .rev()
        .map(|i| (i, 1.0 + i as f32 / 100_000.0))
        .collect();
    assert_eq!(
        dense::rescore_prefix(&mut hybrid, 75, 1024, dense::Rescore::Hybrid),
        300
    );
    hybrid[299..302].fill((0, 1.003));
    assert_eq!(
        dense::rescore_prefix(&mut hybrid, 75, 1024, dense::Rescore::Hybrid),
        302
    );
    rows[..10].fill((0, 0.5));
    rows[10..41].fill((0, 0.75));
    assert_eq!(auto(&mut rows), 41);
    assert_eq!(page(&mut rows), 599);
    // Identical neighbors can have slightly different distance estimates.
    // Keep a lookahead beyond the margin, including ties on that row.
    rows[10..40].fill((0, 0.51));
    rows[40..42].fill((0, 0.75));
    assert_eq!(auto(&mut rows), 42);
}

/// The unindexed rows a request selects, counted from the bitmaps, are those a
/// count row by row finds, for allow and block lists with rows and whole
/// fragments, and none when the tail itself holds a whole fragment (#919).
#[test]
fn selected_unindexed_rows_are_counted_as_row_by_row() {
    let by_row = |unindexed: &RowAddrTreeMap, selected: &RowAddrMask| {
        (unindexed.row_addrs().into_iter().flatten())
            .filter(|addr| selected.selected(u64::from(*addr)))
            .count() as u64
    };
    let rows = |fragment: u64, range: std::ops::Range<u64>, step: usize| {
        range
            .step_by(step)
            .map(|offset| (fragment << 32) | offset)
            .collect::<RowAddrTreeMap>()
    };
    let mut tail = rows(7, 0..5_000, 1);
    tail |= rows(8, 100..90_000, 3);
    let mut whole = tail.clone();
    whole.insert_fragment(9);
    let mut listed = rows(7, 1_000..3_000, 2);
    listed |= rows(8, 0..200_000, 5);
    listed |= rows(3, 0..10, 1);
    let mut with_fragment = listed.clone();
    with_fragment.insert_fragment(7);
    let masks = [
        RowAddrMask::from_allowed(listed.clone()),
        RowAddrMask::from_allowed(with_fragment.clone()),
        RowAddrMask::from_allowed(RowAddrTreeMap::new()),
        RowAddrMask::from_block(listed),
        RowAddrMask::from_block(with_fragment),
        RowAddrMask::all_rows(),
    ];
    for unindexed in [&tail, &whole, &RowAddrTreeMap::new()] {
        for mask in &masks {
            assert_eq!(
                super::dense::selected_unindexed(unindexed, mask),
                by_row(unindexed, mask),
                "{mask:?}"
            );
        }
    }
    assert_eq!(
        super::dense::selected_unindexed(&whole, &RowAddrMask::all_rows()),
        0
    );
    assert!(super::dense::selected_unindexed(&tail, &masks[0]) > 0);
}

#[test]
fn a_rescore_pool_is_flat_from_halfway_to_its_last_row() {
    let flat = |count: usize, distance: fn(f32) -> f32| {
        let ranked: Vec<_> = (0..count as u64).map(|n| (n, distance(n as f32))).collect();
        super::dense::flat(&ranked, 75)
    };
    // Distances that rise evenly have the 75th a quarter of the way.
    assert!(!flat(1200, |n| n));
    // 250 near rows, then the rest far away; 60 of them are too few.
    assert!(!flat(1200, |n| if n < 250.0 { 0.3 } else { 1.4 } + n * 0.001));
    assert!(flat(1200, |n| if n < 60.0 { 0.3 } else { 1.4 } + n * 0.001));
    // Halfway is flat, also where distances are negative, and one distance is.
    assert!(flat(1200, |n| n.min(148.0) - 300.0));
    assert!(!flat(1200, |n| n.min(149.0) - 300.0));
    assert!(flat(1200, |_| 1.0));
    // The first pool holds every row there is.
    assert!(flat(301, |_| 1.0));
    assert!(!flat(300, |_| 1.0));
    // A distance that is no number is not flat.
    assert!(!flat(1200, |n| if n < 74.0 { 1.0 } else { f32::NAN }));
}

#[test]
fn an_exact_scan_stops_one_row_past_its_bound() {
    use super::dense::exact_scan_bound;
    use fyrr_core::limits::mcp::MAX_EXACT_ROWS;
    assert_eq!(exact_scan_bound(MAX_EXACT_ROWS), Ok(()));
    assert_eq!(exact_scan_bound(MAX_EXACT_ROWS + 1), Err(InvalidArgument));
}

/// A grant is checked without building its predicate: the check refuses
/// exactly the principals whose predicate cannot be built, and accepts the
/// others, under fixed grants and in a namespace written open.
#[test]
fn a_principal_check_refuses_what_the_predicate_refuses() {
    let mut config = fyrr_core::config::parse(
        "[namespace]\nname='acme'\n[storage]\nuri='s3://acme'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    config.identity.max_tokens_per_user = 3;
    let mut policy: PolicyArtifact = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    let mut identity: fyrr_core::identity::IdentityArtifact = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/identity-artifact/artifact.json"
    ))
    .unwrap();
    let tokens = u32::try_from(identity.tokens.len()).unwrap();
    let key = identity.principals[0].key.clone();
    let both = |identity: &fyrr_core::identity::IdentityArtifact,
                policy: &PolicyArtifact,
                key: Option<&str>| {
        let identity = IndexedIdentity::from(identity.clone());
        (
            PreparedReader::principal_tokens(&config, &identity, policy, false, key).map(|_| ()),
            PreparedReader::predicate(&config, &identity, policy, false, key).map(|_| ()),
        )
    };
    for open in [false, true] {
        policy.settings.namespace.write_api.as_mut().unwrap().open = open;
        for fixed in [false, true] {
            policy.fixed_grants.clear();
            if fixed {
                policy
                    .fixed_grants
                    .insert("fixed".into(), vec![identity.tokens[0].clone()]);
            }
            for held in [vec![0], vec![], vec![0, 0, 0, 0], vec![0, tokens]] {
                identity.principals[0].tokens = held.clone();
                let (checked, built) = both(&identity, &policy, Some(&key));
                assert_eq!(checked, built, "open {open} fixed {fixed} tokens {held:?}");
                // Only the open API alone skips the checks of the tokens.
                assert_eq!(
                    checked.is_ok(),
                    (open && (!fixed || held.is_empty())) || held == [0]
                );
            }
            // Exactly as many tokens as a user may hold.
            for held in [vec![0, 0, 0], vec![0, 1, 2]] {
                identity.principals[0].tokens = held.clone();
                assert_eq!(
                    both(&identity, &policy, Some(&key)),
                    (Ok(()), Ok(())),
                    "open {open} fixed {fixed} tokens {held:?}"
                );
            }
            let (checked, built) = both(&identity, &policy, Some("key:unknown"));
            assert_eq!(
                (checked, built),
                (Err(AuthorizationUnavailable), Err(AuthorizationUnavailable))
            );
            // No principal and no stdio user to hash.
            let (checked, built) = both(&identity, &policy, None);
            assert_eq!(
                (checked, built),
                (Err(AuthorizationUnavailable), Err(AuthorizationUnavailable))
            );
        }
    }
    // Mixed-case/whitespace `stdio_user` hashes via `stdio_principal` to match
    // normalized writer/directory keys, and falls back to the raw legacy key on
    // pre-upgrade non-directory artifacts until the writer republishes.
    config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
    config.identity.stdio_user = Some("  Alice@Example.TEST ".into());
    policy.settings.namespace.write_api.as_mut().unwrap().open = false;
    identity.principals[0].tokens = vec![0];
    identity.principals[0].key =
        fyrr_storage::hash_principal(&config, "key", "alice@example.test").unwrap();
    let indexed = IndexedIdentity::from(identity.clone());
    assert!(PreparedReader::principal_tokens(&config, &indexed, &policy, false, None).is_ok());
    assert!(PreparedReader::predicate(&config, &indexed, &policy, false, None).is_ok());

    let mut legacy = identity.clone();
    let legacy_key = fyrr_storage::hash_principal(&config, "key", "  Alice@Example.TEST ").unwrap();
    let normalized_key =
        fyrr_storage::hash_principal(&config, "key", "alice@example.test").unwrap();
    // Pre-upgrade artifact with both a legacy raw stdio principal (holding
    // `stdio_readers`, token 1) and a connector-created normalized principal
    // (token 0): reader keeps using the legacy stdio principal until the writer
    // republishes, even when `directory = true` (e.g. a closed recovery gate).
    legacy.principals = vec![
        fyrr_core::identity::Principal {
            accounts: Default::default(),
            key: normalized_key,
            tokens: vec![0],
            groups: Vec::new(),
        },
        fyrr_core::identity::Principal {
            accounts: Default::default(),
            key: legacy_key,
            tokens: vec![1],
            groups: Vec::new(),
        },
    ];
    for directory in [false, true] {
        legacy.directory = directory;
        let legacy_indexed = IndexedIdentity::from(legacy.clone());
        assert_eq!(
            PreparedReader::principal_tokens(&config, &legacy_indexed, &policy, false, None),
            Ok(Some(&[1][..])),
            "directory={directory}"
        );
        assert!(PreparedReader::predicate(&config, &legacy_indexed, &policy, false, None).is_ok());
    }
}

/// The rows a principal holding the tokens `held` may read, by the rule
/// written apart from the predicate: in a namespace written open, the rows of
/// the API's source; else a row of a source with fixed grants when the source
/// grants one of the tokens, and any other row when it names one as a reader.
fn readable(
    rows: &[(String, Vec<String>)],
    held: &BTreeSet<String>,
    fixed: &BTreeMap<String, Vec<String>>,
    withheld: &BTreeSet<String>,
    open: bool,
) -> BTreeSet<usize> {
    let any = |readers: &[String]| readers.iter().any(|token| held.contains(token));
    (0..rows.len())
        .filter(|row| {
            let (source, readers) = &rows[*row];
            if open && source == fyrr_core::connector::API_SOURCE_ID {
                return true;
            }
            fixed.get(source).map_or_else(
                || !withheld.contains(source) && any(readers),
                |granted| any(granted),
            )
        })
        .collect()
}

/// Generated rows, readers, fixed grants and principals: the permission
/// predicate selects, in a real Lance scan, exactly the rows a token of the
/// principal reads. The order of its tokens changes nothing, a token more
/// never hides a row, a principal with no token reads nothing, and a grant
/// of a token the principal does not hold shows it no row. While a recovery
/// gate is closed, no reader of a withheld source's row admits it; a fixed
/// grant still does, and an accepted gate withholds nothing.
#[tokio::test]
async fn a_principal_reads_exactly_the_rows_one_of_its_tokens_reads() {
    use arrow_array::RecordBatchIterator;
    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_schema::{DataType, Field, Schema};
    use fyrr_core::identity::{IdentityArtifact, Principal, Recovery};
    let mut rng = fyrr_test_support::testgen::Rng::new(4711);
    let pool: Vec<String> = (0..8u8)
        .map(|n| format!("tok:{}", hex::encode([n; 32])))
        .collect();
    let sources = ["s0", "s1", "s2", fyrr_core::connector::API_SOURCE_ID];
    let rows: Vec<(String, Vec<String>)> = (0..80)
        .map(|_| {
            let readers = pool.iter().filter(|_| rng.chance(0.2)).cloned().collect();
            ((*rng.pick(&sources)).to_owned(), readers)
        })
        .collect();
    let item = Field::new("item", DataType::Utf8, true);
    let schema = Arc::new(Schema::new(vec![
        Field::new("source_id", DataType::Utf8, false),
        Field::new("root_id", DataType::Utf8, false),
        Field::new("readers", DataType::List(Arc::new(item)), false),
    ]));
    let mut readers = ListBuilder::new(StringBuilder::new());
    for (_, tokens) in &rows {
        for token in tokens {
            readers.values().append_value(token);
        }
        readers.append(true);
    }
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(
                rows.iter()
                    .map(|(source, _)| source.as_str())
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(
                (0..rows.len())
                    .map(|row| format!("{row}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(readers.finish()),
        ],
    )
    .unwrap();
    let uri = format!("memory://principal-rows-{}", std::process::id());
    let dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &uri,
        None,
    )
    .await
    .unwrap();
    let config = fyrr_core::config::parse(
        "[namespace]\nname='acme'\n[storage]\nuri='s3://acme'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let fixture: PolicyArtifact = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap();
    let artifact: IdentityArtifact = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/identity-artifact/artifact.json"
    ))
    .unwrap();
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.chains = sources.map(|id| (id.into(), BTreeMap::new())).into();
    // The rows the principal holding `held`, as indexes of the identity's
    // tokens, selects; `None` when its predicate is refused.
    let selected = async |tokens: &[String],
                          held: &[u32],
                          policy: &PolicyArtifact,
                          recovery: &Option<Recovery>| {
        let identity = IndexedIdentity::from(IdentityArtifact {
            tokens: tokens.to_vec(),
            principals: vec![Principal {
                accounts: Default::default(),
                key: "key:reader".into(),
                tokens: held.to_vec(),
                groups: Vec::new(),
            }],
            recovery: recovery.clone(),
            ..artifact.clone()
        });
        let predicate = PreparedReader::predicate(
            &config,
            &identity,
            policy,
            manifest.has_connector_sources(),
            Some("key:reader"),
        )
        .ok()?;
        let mut scan = dataset.scan();
        scan.project(&["root_id"]).unwrap();
        scan.filter(&predicate).unwrap();
        let batch = scan
            .try_into_batch()
            .await
            .unwrap_or_else(|error| panic!("{predicate}: {error}"));
        Some(
            crate::search::strings(&batch, "root_id")
                .unwrap()
                .iter()
                .map(|row| row.unwrap().parse::<usize>().unwrap())
                .collect::<BTreeSet<_>>(),
        )
    };
    let mut read_some = 0;
    for case in 0..150 {
        let mut policy = fixture.clone();
        let open = rng.chance(0.15);
        policy.settings.namespace.write_api.as_mut().unwrap().open = open;
        policy.fixed_grants.clear();
        for source in &sources[..3] {
            if rng.chance(0.4) {
                let granted = pool.iter().filter(|_| rng.chance(0.3)).cloned().collect();
                policy.fixed_grants.insert((*source).to_owned(), granted);
            }
        }
        // The identity's tokens in any order, and the principal's among them.
        let mut tokens = pool.clone();
        rng.shuffle(&mut tokens);
        let mut held: Vec<u32> = (0..8).filter(|_| rng.chance(0.3)).collect();
        if held.is_empty() {
            held.push(u32::try_from(rng.index(8)).unwrap());
        }
        let names: BTreeSet<String> = held.iter().map(|at| tokens[*at as usize].clone()).collect();
        // A closed gate withholding some sources, carried or required.
        let withheld: BTreeSet<String> = sources[..3]
            .iter()
            .filter(|_| rng.chance(0.3))
            .map(|source| (*source).to_owned())
            .collect();
        let recovery = (!withheld.is_empty() || rng.chance(0.2)).then(|| {
            let mut recovery = Recovery {
                rights_as_of: chrono::DateTime::UNIX_EPOCH,
                copied_at: chrono::DateTime::UNIX_EPOCH,
                carried: Some(Vec::new()),
                required: BTreeSet::new(),
                cleared: BTreeSet::new(),
                drop: BTreeSet::new(),
                accepted_at: None,
            };
            for source in &withheld {
                if rng.chance(0.5) {
                    recovery.drop.insert(source.clone());
                } else {
                    recovery.required.insert(format!("{source}:permissions"));
                    recovery.cleared.insert(format!("{source}:reconcile"));
                }
            }
            recovery
        });
        let context = format!(
            "case {case}: open {open}, fixed {:?}, withheld {withheld:?}, held {names:?}",
            policy.fixed_grants
        );
        let rows_read = selected(&tokens, &held, &policy, &recovery)
            .await
            .unwrap_or_else(|| panic!("{context}: refused"));
        let mut shuffled = held.clone();
        rng.shuffle(&mut shuffled);
        assert_eq!(
            selected(&tokens, &shuffled, &policy, &recovery).await,
            Some(rows_read.clone()),
            "{context}: tokens in the order {shuffled:?}"
        );
        // An accepted gate withholds nothing.
        let accepted = recovery.clone().map(|recovery| Recovery {
            accepted_at: Some(chrono::DateTime::UNIX_EPOCH),
            ..recovery
        });
        assert_eq!(
            selected(&tokens, &held, &policy, &accepted).await,
            Some(readable(
                &rows,
                &names,
                &policy.fixed_grants,
                &BTreeSet::new(),
                open
            )),
            "{context}: accepted"
        );
        if let Some(more) = (0..8).find(|at| !held.contains(at)) {
            let wider = selected(
                &tokens,
                &[held.as_slice(), &[more]].concat(),
                &policy,
                &recovery,
            )
            .await
            .unwrap();
            assert!(
                wider.is_superset(&rows_read),
                "{context}: with {} it reads {wider:?}, without {rows_read:?}",
                tokens[more as usize]
            );
            // A source that grants only that token shows the principal no row.
            let mut granted = policy.clone();
            for granted in granted.fixed_grants.values_mut() {
                granted.push(tokens[more as usize].clone());
            }
            assert_eq!(
                selected(&tokens, &held, &granted, &recovery).await,
                Some(rows_read.clone()),
                "{context}: granted {}",
                tokens[more as usize]
            );
        }
        if !open {
            // No token is refused, but behind a closed gate, which may have
            // withheld every reader a principal named, it reads nothing.
            let closed = recovery.as_ref().is_some_and(|r| r.accepted_at.is_none());
            assert_eq!(
                selected(&tokens, &[], &policy, &recovery).await,
                closed.then(BTreeSet::new),
                "{context}: no token"
            );
            assert_eq!(
                selected(&tokens, &[], &policy, &accepted).await,
                None,
                "{context}: no token, accepted"
            );
        }
        assert_eq!(
            rows_read,
            readable(&rows, &names, &policy.fixed_grants, &withheld, open),
            "{context}"
        );
        read_some += usize::from(!rows_read.is_empty() && rows_read.len() < rows.len());
    }
    assert!(read_some > 100, "{read_some} cases read some rows");
}

/// A `contains` of an array attribute matches once per element: two rows of
/// 300 matching elements give 600 matches. The scan claims for the matches it
/// may hold, not for the two rows, and still selects both rows.
#[tokio::test]
async fn a_contains_of_many_matching_elements_claims_for_each_match() {
    use arrow_array::{ListArray, RecordBatchIterator};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::{
        InvertedIndexParams,
        inverted::DocumentGranularity,
        inverted::query::{FtsQuery, MatchQuery, Operator},
    };
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "tags",
        DataType::List(item.clone()),
        false,
    )]));
    let elements = [vec!["alpha"; 300], vec!["alpha beta"; 300]];
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths(elements.iter().map(Vec::len)),
            Arc::new(StringArray::from(elements.concat())),
            None,
        ))],
    )
    .unwrap();
    let root = crate::test_support::TempDir::lance_pin("contains-elements");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["tags"],
            IndexType::Inverted,
            Some("attrfts_tags_idx".into()),
            &InvertedIndexParams::default()
                .with_position(false)
                .document_granularity(DocumentGranularity::ListElement),
            false,
        )
        .await
        .unwrap();
    let query = FtsQuery::Match(
        MatchQuery::new("alpha".into())
            .with_column(Some("tags".into()))
            .with_operator(Operator::And),
    );
    let selected = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([0, 1]));
    // A scan claims 16 MiB and 170 bytes per match it may hold (one term).
    // Room for the 600 matches: bounds of 3, 12, 48, 192 and 768.
    let (scan, per_match) = (16 * 1024 * 1024, 170);
    let found = PreparedReader::contains_rows(
        &dataset,
        contains_scan(&dataset, query.clone(), true, 1).await,
        &selected,
        &contains_pool(scan + per_match * 768),
    )
    .await
    .unwrap();
    assert_eq!(found.max_len(), Some(2));
    // Room for 192 matches, which the rows alone would have claimed many times over.
    assert_eq!(
        PreparedReader::contains_rows(
            &dataset,
            contains_scan(&dataset, query, true, 1).await,
            &selected,
            &contains_pool(scan + per_match * 192),
        )
        .await,
        Err(Busy)
    );
}

/// A memory pool of `bytes`, whole pages.
fn contains_pool(bytes: u64) -> crate::generation::MemoryPool {
    let pages = bytes.div_ceil(4096);
    crate::generation::MemoryPool::new(
        Arc::new(tokio::sync::Semaphore::new(usize::try_from(pages).unwrap())),
        0,
    )
}

/// The scan of `query` on the index `attrfts_tags_idx` of `dataset`.
async fn contains_scan(
    dataset: &Dataset,
    query: lance_index::scalar::inverted::query::FtsQuery,
    array: bool,
    terms: u64,
) -> crate::tools::ContainsScan {
    let (segments, unindexed) = PreparedReader::index_segments(
        dataset,
        &dataset.load_indices().await.unwrap(),
        "attrfts_tags_idx",
        "tags",
    )
    .await
    .unwrap();
    crate::tools::ContainsScan {
        query,
        segments,
        unindexed,
        array,
        terms,
        positions: 0,
    }
}

/// Lance keeps up to the limit in each segment of an index, and no more than
/// a segment's documents: twelve segments of 64 rows of 1,024 matching
/// elements each. The claim of each limit covers the heap measured for it.
#[tokio::test]
async fn a_contains_claims_for_each_segment_of_its_index() {
    use arrow_array::{ListArray, RecordBatchIterator};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::optimize::OptimizeOptions;
    use lance_index::scalar::{
        InvertedIndexParams,
        inverted::DocumentGranularity,
        inverted::query::{FtsQuery, MatchQuery, Operator},
    };
    let (segments, rows, elements) = (12u64, 64usize, 1024usize);
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "tags",
        DataType::List(item.clone()),
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths(vec![elements; rows]),
            Arc::new(StringArray::from(vec!["alpha"; rows * elements])),
            None,
        ))],
    )
    .unwrap();
    let root = crate::test_support::TempDir::lance_pin("contains-segments");
    let write = async |mode: WriteMode| {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()),
            root.to_str().unwrap(),
            Some(WriteParams {
                mode,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    };
    let mut dataset = write(WriteMode::Create).await;
    dataset
        .create_index(
            &["tags"],
            IndexType::Inverted,
            Some("attrfts_tags_idx".into()),
            &InvertedIndexParams::default()
                .with_position(false)
                .document_granularity(DocumentGranularity::ListElement),
            false,
        )
        .await
        .unwrap();
    for _ in 1..segments {
        dataset = write(WriteMode::Append).await;
        dataset
            .optimize_indices(&OptimizeOptions::append())
            .await
            .unwrap();
    }
    let query = FtsQuery::Match(
        MatchQuery::new("alpha".into())
            .with_column(Some("tags".into()))
            .with_operator(Operator::And),
    );
    let scan = contains_scan(&dataset, query, true, 1).await;
    assert_eq!(
        scan.segments,
        vec![(1, (rows * elements) as u64); usize::try_from(segments).unwrap()]
    );
    // Heap of the scan at each limit, measured with a counting allocator (#336).
    for (limit, held) in [
        (769, 1_342_948),
        (12_304, 22_474_991),
        (49_216, 75_564_712),
        (200_000, 90_994_981),
    ] {
        assert!(scan.claim(limit) >= held, "limit {limit}");
    }
    let selected = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..segments).flat_map(|f| (0..rows as u64).map(move |r| (f << 32) + r)),
    ));
    // The 786,432 matches complete at a limit of 769 x 4^5, which twelve
    // segments of 65,536 documents cap.
    let found = PreparedReader::contains_rows(
        &dataset,
        scan,
        &selected,
        &contains_pool(16 * 1024 * 1024 + 170 * 786_432),
    )
    .await
    .unwrap();
    assert_eq!(found.max_len(), Some(segments * rows as u64));
}

/// 300,000 rows of an array attribute in 64 segments: a `contains` of every
/// row claims for the documents the segments hold, which a pool of 512 MiB
/// grants, not for 64 times the limit.
#[tokio::test]
async fn a_contains_of_many_segments_claims_their_documents() {
    use arrow_array::{ListArray, RecordBatchIterator};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};
    use lance::index::DatasetIndexExt;
    use lance_index::optimize::OptimizeOptions;
    use lance_index::scalar::{
        InvertedIndexParams,
        inverted::DocumentGranularity,
        inverted::query::{FtsQuery, MatchQuery, Operator},
    };
    let (segments, rows) = (64u64, 4_688usize);
    let item = Arc::new(Field::new("item", DataType::Utf8, false));
    let schema = Arc::new(Schema::new(vec![Field::new(
        "tags",
        DataType::List(item.clone()),
        false,
    )]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(ListArray::new(
            item,
            OffsetBuffer::from_lengths(vec![1; rows]),
            Arc::new(StringArray::from(vec!["alpha"; rows])),
            None,
        ))],
    )
    .unwrap();
    let root = crate::test_support::TempDir::lance_pin("contains-many-segments");
    let write = async |mode: WriteMode| {
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()),
            root.to_str().unwrap(),
            Some(WriteParams {
                mode,
                ..Default::default()
            }),
        )
        .await
        .unwrap()
    };
    let mut dataset = write(WriteMode::Create).await;
    dataset
        .create_index(
            &["tags"],
            IndexType::Inverted,
            Some("attrfts_tags_idx".into()),
            &InvertedIndexParams::default()
                .with_position(false)
                .document_granularity(DocumentGranularity::ListElement),
            false,
        )
        .await
        .unwrap();
    for _ in 1..segments {
        dataset = write(WriteMode::Append).await;
        dataset
            .optimize_indices(&OptimizeOptions::append())
            .await
            .unwrap();
    }
    let query = FtsQuery::Match(
        MatchQuery::new("alpha".into())
            .with_column(Some("tags".into()))
            .with_operator(Operator::And),
    );
    let scan = contains_scan(&dataset, query, true, 1).await;
    assert_eq!(scan.segments.len(), 64);
    let all = segments * rows as u64;
    let selected = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..segments).flat_map(|f| (0..rows as u64).map(move |r| (f << 32) + r)),
    ));
    // 300,032 documents: 16 MiB and 170 bytes each.
    assert_eq!(scan.claim(all + 1), 16 * 1024 * 1024 + 170 * all);
    let found = PreparedReader::contains_rows(&dataset, scan, &selected, &contains_pool(512 << 20))
        .await
        .unwrap();
    assert_eq!(found.max_len(), Some(all));
}

/// Lance keeps a frequency of each term of the query for each match: 128 terms
/// claim 1,440 bytes per match, where one term claims 170.
#[tokio::test]
async fn a_contains_claims_for_each_term_of_its_query() {
    use arrow_array::RecordBatchIterator;
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::{
        InvertedIndexParams,
        inverted::query::{FtsQuery, MatchQuery, Operator},
    };
    let rows = 32_768u64;
    let text = (0..128)
        .map(|i| format!("token{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    let tokenizer = crate::excerpt::Tokenizers::default()
        .get(&Default::default())
        .unwrap();
    let terms = crate::excerpt::search_tokens(&*tokenizer, &text).unwrap();
    assert_eq!(terms, 128);
    let schema = Arc::new(Schema::new(vec![Field::new("tags", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![
            text.as_str();
            usize::try_from(rows)
                .unwrap()
        ]))],
    )
    .unwrap();
    let root = crate::test_support::TempDir::lance_pin("contains-terms");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["tags"],
            IndexType::Inverted,
            Some("attrfts_tags_idx".into()),
            &InvertedIndexParams::default().with_position(false),
            false,
        )
        .await
        .unwrap();
    let query = FtsQuery::Match(
        MatchQuery::new(text.clone())
            .with_column(Some("tags".into()))
            .with_operator(Operator::And),
    );
    let selected = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(0..rows));
    let fixed = 16 * 1024 * 1024;
    // Room for one term per match, not for 128.
    let refused = PreparedReader::contains_rows(
        &dataset,
        contains_scan(&dataset, query.clone(), false, terms).await,
        &selected,
        &contains_pool(fixed + 170 * (rows + 1)),
    )
    .await;
    assert_eq!(refused, Err(Busy));
    let found = PreparedReader::contains_rows(
        &dataset,
        contains_scan(&dataset, query, false, terms).await,
        &selected,
        &contains_pool(fixed + 1_440 * (rows + 1)),
    )
    .await
    .unwrap();
    assert_eq!(found.max_len(), Some(rows));
}

/// The frequency vector of a match has the capacity of the next power of two
/// of the terms, and a phrase decodes the positions of each of its terms in
/// the row being matched. The claims cover the heap measured for both (#336).
#[test]
fn a_contains_claims_the_frequency_capacity_and_phrase_positions() {
    use lance_index::scalar::inverted::query::{FtsQuery, MatchQuery, PhraseQuery};
    let scan = |query, terms, positions| crate::tools::ContainsScan {
        query,
        segments: vec![(1, 98_304)],
        unindexed: 0,
        array: false,
        terms,
        positions,
    };
    let any = FtsQuery::Match(MatchQuery::new("t".into()));
    // 98,304 rows, each matching every one of 65 terms: 115,151,279 bytes.
    assert!(scan(any.clone(), 65, 0).claim(98_305) >= 115_151_279);
    // 33 and 64 terms hold the same: 64,798,169 bytes.
    assert_eq!(
        scan(any.clone(), 33, 0).claim(98_305),
        scan(any, 64, 0).claim(98_305)
    );
    // One row of 8,192 "a", a phrase of 1,024 "a": 36,703,161 bytes.
    let phrase = FtsQuery::Phrase(PhraseQuery::new("a".into()));
    let mut one_row = scan(phrase, 1_024, 8_192);
    one_row.segments = vec![(1, 1)];
    assert!(one_row.claim(2) >= 36_703_161);
}

/// A namespace of one-row fragments: each admission keeps a roaring bitmap per
/// fragment in both of its masks, far above its bytes per row. The workers'
/// row-state allowance covers what eight of them hold, built as a binding
/// builds them (#336).
#[test]
fn admissions_of_a_fragmented_namespace_stay_within_the_row_state_allowance() {
    use lance::dataset::scanner::RowAddrTreeMap;
    let fragments = 131_072u64;
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.files = (0..fragments)
        .map(|f| fyrr_core::envelope::FileRef {
            path: format!("data/{f}.lance"),
            size_bytes: 1,
            digest: fyrr_core::pages::digest(b""),
        })
        .collect();
    let config = fyrr_core::config::parse(
        "[namespace]\nname='sizing'\n[storage]\nuri='s3://sizing'\n[embedding]\n\
            endpoint='https://cache.invalid'\n",
    )
    .unwrap()
    .config;
    let workers = PreparationReservation::worker_count(&config) as u64;
    let before = PreparationReservation::rss().unwrap();
    let held = (0..workers)
        .map(|_| {
            let mut eligible = RowAddrTreeMap::new();
            for fragment in 0..fragments {
                eligible.insert(fragment << 32);
            }
            eligible.optimize();
            let unindexed = PreparedReader::unindexed_rows(&eligible, |_| false).unwrap();
            (eligible, unindexed)
        })
        .collect::<Vec<_>>();
    let resident = PreparationReservation::rss()
        .unwrap()
        .saturating_sub(before);
    let allowance =
        PreparationReservation::cold_bytes(&config, &manifest, fragments) - 32 * 1024 * 1024;
    assert!(
        resident <= allowance,
        "{workers} admissions hold {resident} bytes; the allowance is {allowance}"
    );
    drop(std::hint::black_box(held));
}

/// The segments searched at once share the scoring tasks, at least one each, and
/// codes of more than one bit score on one task (#1055).
#[test]
fn a_dense_search_scores_on_its_share_of_the_tasks_and_multi_bit_codes_on_one() {
    use super::dense::{scoring_tasks, segment_width};
    let copies = Arc::new(tokio::sync::Semaphore::new(4));
    let claim = copies.clone().try_acquire_owned().unwrap();
    let width = |threads, segments, warm| segment_width(threads, segments, warm, Some(&claim), 4);
    assert_eq!(width(16, 8, true), 8);
    assert_eq!(width(15, 8, true), 4);
    assert_eq!(width(16, 8, false), 4);
    assert_eq!(width(16, 9, true), 4);
    assert_eq!(width(3, 5, true), 3);
    let sibling = copies.clone().try_acquire_owned().unwrap();
    assert_eq!(width(16, 8, true), 4);
    drop(sibling);
    assert_eq!(width(10, 5, true), 5);

    let segment = |rows, partitions| PartitionMap {
        total: Default::default(),
        segment: Box::default(),
        admitted: vec![1; partitions].into_boxed_slice(),
        indexed_rows: rows,
        foreign: false,
    };
    let mut covered = segment(100, 100);
    assert!(covered.all_codes_admitted(100));
    assert_eq!(covered.total.get(), Some(&100));
    assert!(!covered.all_codes_admitted(101));
    covered.foreign = true;
    assert!(!covered.all_codes_admitted(100));
    let maps = [segment(1000, 100), segment(150, 10), segment(30, 10)];
    // Ten probes inspect 100, 150 and 30 rows. A full scan reverses the
    // order of the first two segments.
    for (width, count, probes, expected) in [
        (3, 2, 10, &[1, 2][..]),
        (3, 2, 100, &[2, 1]),
        (4, 3, 10, &[1, 2, 1]),
        (4, 2, 10, &[2, 2]),
    ] {
        let actual: Vec<_> = scoring_tasks(width, &maps[..count], probes, 1).collect();
        assert_eq!(actual, expected);
    }
    let maps: Vec<_> = (0..20).map(|_| segment(100, 10)).collect();
    for width in 1..=4 {
        for segments in 0..=maps.len() {
            for bits in 0..=16 {
                let tasks = scoring_tasks(width, &maps[..segments], 10, bits).collect::<Vec<_>>();
                assert_eq!(tasks.len(), segments);
                assert!(tasks.iter().all(|n| *n >= 1));
                if bits != 1 || segments >= width {
                    assert!(tasks.iter().all(|n| *n == 1));
                } else if segments > 0 {
                    let used: i32 = tasks.iter().sum();
                    assert_eq!(usize::try_from(used).unwrap(), width, "{width} {segments}");
                }
            }
        }
    }
}

#[test]
fn malformed_search_batches_return_index_rows_or_search_result_invalid() {
    use arrow_schema::{DataType, Field, Schema};
    let missing = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "root_id",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(vec!["doc-0"]))],
    )
    .unwrap();
    assert_eq!(ids(&missing).unwrap_err(), ReaderError::IndexRowsInvalid);
    assert_eq!(
        PreparedReader::lane_rows(&missing, "_score", false, &RowAddrMask::all_rows()).unwrap_err(),
        ReaderError::SearchResultInvalid
    );

    let score_without_rowid = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "_score",
            DataType::Float32,
            false,
        )])),
        vec![Arc::new(Float32Array::from(vec![1.0]))],
    )
    .unwrap();
    assert_eq!(
        PreparedReader::lane_rows(
            &score_without_rowid,
            "_score",
            false,
            &RowAddrMask::all_rows()
        )
        .unwrap_err(),
        ReaderError::IndexRowsInvalid
    );
}

#[tokio::test]
async fn connector_metadata_follows_the_source_of_each_hit() {
    use fyrr_core::attributes::CONNECTOR_COLUMNS;
    use fyrr_core::connector::API_SOURCE_ID;
    let root = crate::test_support::TempDir::lance_pin("connector-metadata");
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let metadata = serde_json::json!({
        "_fyrr_record_revision": format!("sha256:{}", "a".repeat(64)),
        "_fyrr_text_utf8_bytes": 4, "source_uri": "uri", "source_type": "test"
    })
    .to_string();
    let mut columns = vec![
        (
            "metadata_json",
            Arc::new(StringArray::from(vec![metadata; 2])) as arrow_array::ArrayRef,
        ),
        (
            "title",
            Arc::new(StringArray::from(vec!["custom", "Článek"])),
        ),
    ];
    for (name, kind) in CONNECTOR_COLUMNS {
        manifest
            .settings
            .namespace
            .attributes
            .insert(name.into(), kind);
        if name != "title" {
            columns.push((name, arrow_array::new_null_array(&kind.arrow_type(), 2)));
        }
    }
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let schema = batch.schema();
    let dataset = Dataset::write(
        arrow_array::RecordBatchIterator::new([Ok(batch)], schema),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    let settings = manifest.settings.namespace.clone();
    let mut reader = synthetic_reader(&root, Arc::new(dataset), Arc::default(), manifest, 2).await;
    reader.configure_publication(|c| c.namespace.settings = settings);
    reader.admit_synthetic_rows(RowAddrMask::all_rows());
    let hit = |row_id, source: &str| SelectedHit {
        candidate: Candidate {
            row_id,
            source: source.into(),
            root: "id".into(),
            record: Some("r".into()),
            score: 1.0,
            lexical: None,
            distance: None,
        },
        defer_root: false,
        identifier: None,
        query: "test",
        query_index: None,
        output: OutputMode::Metadata,
        excerpt_chars: 100,
    };
    let fields = serde_json::from_str(r#"{"include":["title"]}"#).unwrap();
    let result = reader
        .hydrate_selected(
            vec![hit(0, API_SOURCE_ID), hit(1, "jira-eng")],
            vec![],
            Telemetry::default(),
            None,
            Some(&fields),
            &[],
        )
        .await
        .unwrap();
    assert_eq!(result.hits[0].title, None);
    assert_eq!(
        serde_json::to_value(&result.hits[0].attributes).unwrap()["title"],
        "custom"
    );
    assert_eq!(result.hits[1].title.as_deref(), Some("Článek"));
    let manifest = Arc::make_mut(&mut reader.manifest);
    let api = manifest.settings.namespace.write_api.take().unwrap();
    assert_eq!(reader.connector_columns().len(), 5);
    let manifest = Arc::make_mut(&mut reader.manifest);
    manifest.settings.namespace.write_api = Some(api);
    manifest.chains.clear();
    assert!(reader.connector_columns().is_empty());
}

pub(crate) async fn synthetic_reader(
    scratch: &std::path::Path,
    dataset: Arc<Dataset>,
    indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
    manifest: ContentManifest,
    rows: u64,
) -> PreparedReader {
    let manifest = Arc::new(manifest);
    synthetic_reader_in(
        scratch,
        (dataset, "s3://bucket/dataset.lance"),
        indexes,
        (manifest.clone(), manifest.as_ref()),
        rows,
        1024 * 1024,
        Arc::new(tokio::sync::Semaphore::new(128 * 1024)),
    )
    .await
}

impl PreparedReader {
    pub(crate) fn fixture_publication(&mut self) -> &mut PublicationResources {
        let generation = Arc::get_mut(&mut self.generation).unwrap();
        Arc::get_mut(&mut generation.publication).unwrap()
    }

    /// Change the profile of an isolated fixture before sharing its publication.
    pub(crate) fn configure_publication(&mut self, edit: impl FnOnce(&mut Config)) {
        let publication = self.fixture_publication();
        let mut config = publication.config.clone().into();
        edit(&mut config);
        publication.config = Namespace::configured(Arc::new(config));
    }

    /// Marks `eligible` rows as admitted for an HTTP principal under the
    /// current head identity in unit tests.
    pub(crate) fn admit_synthetic_rows(&mut self, eligible: RowAddrMask) {
        let head = Arc::make_mut(&mut self.head);
        head.policy.generation = self.policy.generation;
        head.identity.generation = self.identity.generation;
        let principal = self.identity.principals[0].key.clone();
        self.scope.begin(&crate::auth::AuthenticatedSubject {
            key: principal.clone(),
            expires: i64::MAX,
            identity: Some(self.head.identity.clone()),
            api_key: None,
            read_storage: false,
        });
        self.scope.resolve(principal);
        self.scope.admitted(self.head.identity.clone());
        self.rows = RowSelection::Complete {
            admission: Arc::new(Admission {
                eligible: Arc::new(eligible),
                ..Admission::nothing()
            }),
            maps_enabled: false,
        };
    }
}

async fn synthetic_reader_in(
    scratch: &std::path::Path,
    (dataset, dataset_uri): (Arc<Dataset>, &str),
    indexes: Arc<Vec<lance_table::format::IndexMetadata>>,
    (manifest, reservation_manifest): (Arc<ContentManifest>, &ContentManifest),
    rows: u64,
    mirror_max_bytes: u64,
    pool: Arc<tokio::sync::Semaphore>,
) -> PreparedReader {
    fn parse<T: serde::de::DeserializeOwned>(json: &str) -> T {
        serde_json::from_str(json).unwrap()
    }
    let config = Arc::new(
        fyrr_core::config::parse(
            "[namespace]\nname='acme'\n[storage]\nuri='s3://bucket'\n[embedding]\n\
             endpoint='https://cache.invalid'\n",
        )
        .unwrap()
        .config,
    );
    let head: ServingHead = parse(include_str!(
        "../../../../fixtures/contracts/serving-head/head.json"
    ));
    let policy: Arc<PolicyArtifact> = Arc::new(parse(include_str!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    )));
    let identity = Arc::new(IndexedIdentity::from(parse::<
        fyrr_core::identity::IdentityArtifact,
    >(include_str!(
        "../../../../fixtures/contracts/identity-artifact/artifact.json"
    ))));
    let mirror = MirrorStore::new(scratch.join("mirror"), mirror_max_bytes).unwrap();
    mirror.bind_dataset(dataset_uri).unwrap();
    let dataset_mirror = mirror;
    let mirror = Arc::new(dataset_mirror.for_publication(&manifest));
    let mirror_pin = mirror.pin().await.unwrap();
    let preparation_budget =
        crate::generation::MemoryPool::new(pool.clone(), config.reader.dedup_max_bytes.as_u64());
    let preparation_reservation =
        PreparationReservation::acquire(&config, reservation_manifest, rows, pool.clone()).unwrap();
    let native_session =
        NativeSession::acquire(preparation_budget.clone(), (0, 0), 0, None, "").unwrap();
    let query_embeddings = embedding::QueryEmbeddings::new(&config.embedding, pool).unwrap();
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let cache = AuthorizationCache::default();
    PreparedReader {
        test_hooks: Arc::default(),
        current: RequestState::default(),
        generation: Generation::new(
            PublicationResources::new(
                Namespace::configured(config.clone()),
                Providers {
                    query_embeddings: Some(query_embeddings),
                    reranker: None,
                },
                dataset.clone(),
                indexes,
                mirror_pin,
                native_session,
            ),
            preparation_reservation,
        ),
        namespace: Arc::new(NamespaceResources {
            config: config.clone(),
            mirror: dataset_mirror,
            budget: preparation_budget,
            control_backend: store.clone(),
            control_store: store.clone(),
            control_root: Path::default(),
            listing: None,
            head_cache: HeadCache::new(&config),
            policy_cache: Default::default(),
            identity_cache: Default::default(),
            vector_slot: Arc::downgrade(&cache.vectors),
            vector_capacity: cache.max_bytes / 2,
            vector_fill: Arc::default(),
            scans: Arc::new(tokio::sync::Semaphore::new(1)),
            admission_cache: Arc::new(std::sync::Mutex::new(cache)),
        }),
        dataset,
        manifest,
        head: Arc::new(head),
        policy,
        identity,
        scope: scope::RequestScope::new(false),
        rows: RowSelection::Complete {
            admission: Arc::new(Admission::nothing()),
            maps_enabled: false,
        },
        fallback_probes: 0,
        mirror,
        generation_state: GenerationState::WarmReady,
        control_store: store,
    }
}

#[tokio::test]
async fn unavailable_partition_maps_return_partition_map_unavailable() {
    use arrow_array::{Int64Array, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use dense::{ProbePlan, Rescore};

    let scratch = crate::test_support::TempDir::lance_pin("partition-map-unavailable");
    let manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from_iter_values([0]))],
    )
    .unwrap();
    let dataset = Arc::new(
        Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            &format!("memory://partition-map-unavailable-{}", std::process::id()),
            None,
        )
        .await
        .unwrap(),
    );
    let mut reader = synthetic_reader(&scratch, dataset, Arc::default(), manifest, 1).await;
    let empty_roots = || {
        let cell = tokio::sync::OnceCell::new();
        cell.set(Some(VectorRoots {
            segments: Vec::new(),
            cache_fits: false,
            same_routing: Default::default(),
            centroid_budget: Default::default(),
            centroids: Default::default(),
            mirror: reader.mirror.worker(),
            table: tokio::sync::OnceCell::new(),
        }))
        .unwrap();
        Arc::new(cell)
    };
    let selection = |maps: Option<Vec<PartitionMap>>, maps_enabled| RowSelection::Complete {
        admission: Arc::new(Admission {
            maps: maps.map(Vec::into_boxed_slice),
            ..Admission::nothing()
        }),
        maps_enabled,
    };
    reader.rows = selection(Some(Vec::new()), false);
    Arc::get_mut(&mut reader.generation).unwrap().roots = empty_roots();
    let plan = super::dense::ProbePlan::unfiltered(40, dense::Rescore::Fixed);

    // Maps and matching roots are present, but `maps_enabled` is false.
    assert_eq!(
        reader.candidates(&[1.0; 8], 10, &plan).await.unwrap_err(),
        ReaderError::PartitionMapUnavailable
    );
    // Enabling maps with the same matching roots succeeds (control).
    reader.rows = selection(Some(Vec::new()), true);
    assert!(reader.candidates(&[1.0; 8], 10, &plan).await.is_ok());

    // `maps` is missing while `maps_enabled` and roots are ready.
    reader.rows = selection(None, true);
    assert_eq!(
        reader.candidates(&[1.0; 8], 10, &plan).await.unwrap_err(),
        ReaderError::PartitionMapUnavailable
    );

    // Vector roots opened, but segment count disagrees with maps.
    reader.rows = selection(
        Some(vec![PartitionMap {
            total: Default::default(),
            segment: "missing".into(),
            admitted: vec![1].into_boxed_slice(),
            indexed_rows: 1,
            foreign: false,
        }]),
        true,
    );
    assert_eq!(
        reader.candidates(&[1.0; 8], 10, &plan).await.unwrap_err(),
        ReaderError::PartitionMapUnavailable
    );

    // Maps present, but vector roots are not opened yet.
    reader.rows = selection(Some(Vec::new()), true);
    Arc::get_mut(&mut reader.generation).unwrap().roots = Arc::default();
    assert_eq!(
        reader.candidates(&[1.0; 8], 10, &plan).await.unwrap_err(),
        ReaderError::PartitionMapUnavailable
    );

    // Hybrid routing needs full partition maps, readable codes and the
    // default probe settings. Explicit depth bypasses adaptive refinement.
    reader.configure_publication(|config| {
        config.namespace.settings.dense_rq_bits = 1;
        config.namespace.settings.dense_metric = fyrr_core::config::DenseMetric::Cosine;
    });
    let plan_for = |reader: &PreparedReader, admitted, k, target| {
        let map = PartitionMap {
            total: Default::default(),
            segment: Box::default(),
            admitted: vec![admitted; 512].into_boxed_slice(),
            indexed_rows: 512 * 6400,
            foreign: false,
        };
        reader.partition_plan(Some(&[map]), 2_000_000, k, false, target)
    };
    let plan = |reader: &PreparedReader, admitted| plan_for(reader, admitted, 75, Rescore::Hybrid);
    let automatic = plan(&reader, 6400).unwrap();
    assert!(automatic.automatic_probes);
    assert_eq!(automatic.refinement(true), Rescore::Hybrid);
    assert_eq!(automatic.refinement(false), Rescore::Window);
    // Reduced RRF candidate window (k=50) preserves adaptive Rescore::Hybrid
    // and Rescore::Window plans.
    let rrf_hybrid = plan_for(&reader, 6400, 50, Rescore::Hybrid).unwrap();
    assert!(rrf_hybrid.automatic_probes);
    assert_eq!(rrf_hybrid.refinement(true), Rescore::Hybrid);
    let rrf_window = plan_for(&reader, 6400, 50, Rescore::Window).unwrap();
    assert!(!rrf_window.automatic_probes);
    assert_eq!(rrf_window.refinement(true), Rescore::Window);
    assert_eq!(
        plan(&reader, 6000),
        Some(ProbePlan::unfiltered(1200, Rescore::Fixed))
    );
    reader.current.filter = Some(FilterSelection::Masked {
        predicate: None,
        eligible: Arc::new(RowAddrMask::from_allowed((0..512).collect())),
    });
    let filtered = plan(&reader, 6400).unwrap();
    assert!(!filtered.automatic_probes);
    assert_eq!(filtered.refinement(true), Rescore::Fixed);
    reader.current.filter = None;
    Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config)
        .reader
        .nprobes = Some(256);
    let pinned = plan(&reader, 6400).unwrap();
    assert!(!pinned.automatic_probes);
    assert_eq!(pinned.refinement(true), Rescore::Window);
    let config = Arc::make_mut(&mut Arc::make_mut(&mut reader.namespace).config);
    config.reader.nprobes = None;
    config.reader.vector_search.insert(
        config.namespace.name.clone(),
        fyrr_core::config::VectorSearch {
            rescore_candidates: Some(96),
            ..Default::default()
        },
    );
    assert_eq!(
        plan(&reader, 6400),
        Some(ProbePlan::unfiltered(96, Rescore::Fixed))
    );
}

/// `apply_contains` validates every `contains` and `phrase` argument even when
/// no row is selected, short-circuits empty initial or intermediate masks
/// without opening FTS indexes or claiming scan memory, and reuses cached FTS
/// stats across repeated conditions and calls on one generation. It joins
/// the `all` conditions on one string attribute into one scan only when the
/// joined text cuts into their term groups.
#[tokio::test]
async fn apply_contains_validates_short_circuits_empty_masks_and_caches_stats() {
    use arrow_array::RecordBatchIterator;
    use arrow_schema::{DataType, Field, Schema};
    use fyrr_core::attributes::{AttributeType, attribute_index_name};
    use lance::index::DatasetIndexExt;
    use lance_index::scalar::InvertedIndexParams;

    let scratch = crate::test_support::TempDir::lance_pin("apply-contains-short-circuit");
    let schema = Arc::new(Schema::new(vec![
        Field::new("searchable_text", DataType::Utf8, false),
        Field::new("tags", DataType::Utf8, false),
        Field::new("other", DataType::Utf8, false),
        Field::new("plain", DataType::Utf8, false),
        Field::new("title", DataType::Utf8, false),
        Field::new("starts", DataType::Utf8, false),
        Field::new("stopped", DataType::Utf8, false),
    ]));
    let pair = || Arc::new(StringArray::from(vec!["Red shoes", "red hat"]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["alpha beta", "gamma delta"])),
            Arc::new(StringArray::from(vec!["alpha", "gamma"])),
            Arc::new(StringArray::from(vec!["alpha", "delta"])),
            Arc::new(StringArray::from(vec!["plain", "plain"])),
            pair(),
            pair(),
            pair(),
        ],
    )
    .unwrap();
    // The full grant needs two pages of match scratch. The 18 red rows
    // need one. Only the first two rows are admitted until the cache test.
    let extra = Arc::new(StringArray::from_iter_values(
        (0..28).map(|i| if i < 16 { "red" } else { "blue" }),
    ));
    let padding = RecordBatch::try_new(schema.clone(), vec![extra; schema.fields().len()]).unwrap();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch), Ok(padding)], schema),
        scratch.join("dataset.lance").to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    for (col, name, positions) in [
        ("searchable_text", Layout::FTS_INDEX.to_owned(), true),
        (
            "tags",
            attribute_index_name("tags", IndexOption::FullText),
            false,
        ),
        (
            "other",
            attribute_index_name("other", IndexOption::FullText),
            false,
        ),
    ] {
        dataset
            .create_index(
                &[col],
                IndexType::Inverted,
                Some(name),
                &InvertedIndexParams::default().with_position(positions),
                false,
            )
            .await
            .unwrap();
    }
    // The starts of a value, and an analyzer that drops "red".
    let analyzers = [
        (
            "title",
            fyrr_core::attributes::analyzer::Analyzer::default(),
        ),
        (
            "starts",
            fyrr_core::attributes::analyzer::Analyzer {
                tokenizer: fyrr_core::attributes::analyzer::Tokenizer::Ngram,
                ngram_max_length: 8,
                prefix_only: true,
                ..Default::default()
            },
        ),
        (
            "stopped",
            fyrr_core::attributes::analyzer::Analyzer {
                stop_words: Some(vec!["red".into()]),
                ..Default::default()
            },
        ),
    ];
    for (col, analyzer) in &analyzers {
        dataset
            .create_index(
                &[col],
                IndexType::Inverted,
                Some(attribute_index_name(col, IndexOption::FullText)),
                &crate::excerpt::analyzer_params(analyzer).unwrap(),
                false,
            )
            .await
            .unwrap();
    }
    let indexes = dataset.load_indices().await.unwrap();
    let dataset = Arc::new(dataset);
    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    let ns = &mut manifest.settings.namespace;
    ns.fts_positions = false;
    for (name, analyzer) in analyzers {
        ns.attributes.insert(name.into(), AttributeType::String);
        ns.attribute_indexes.insert(
            name.into(),
            AttributeIndex {
                index: fyrr_core::attributes::FilterIndex::Enabled(false),
                full_text: true,
                ngram: false,
                analyzer: Some(analyzer),
            },
        );
    }
    ns.attributes.insert(
        "list".into(),
        AttributeType::Array(fyrr_core::attributes::ElementType::String),
    );
    for name in ["tags", "other", "plain"] {
        ns.attributes.insert(name.into(), AttributeType::String);
    }
    for name in ["tags", "other"] {
        ns.attribute_indexes.insert(
            name.into(),
            AttributeIndex {
                index: fyrr_core::attributes::FilterIndex::Enabled(false),
                full_text: true,
                ngram: false,
                analyzer: None,
            },
        );
    }
    let mut reader = synthetic_reader(&scratch, dataset, indexes, manifest, 30).await;
    Arc::get_mut(&mut reader.namespace).unwrap().budget = contains_pool(0);

    let cond = |attribute: &str, all: Option<&str>| Contains {
        attribute: attribute.into(),
        all: all.map(str::to_owned),
        any: None,
    };
    let phrase = Phrase {
        text: "alpha beta".into(),
        slop: None,
    };

    // Empty admitted mask still rejects invalid `contains` and `phrase` arguments.
    assert_eq!(
        reader
            .apply_contains(Some(&[cond("plain", Some("alpha"))]), None)
            .await,
        Err(InvalidArgument)
    );
    assert_eq!(
        reader
            .apply_contains(Some(&[cond("tags", None)]), None)
            .await,
        Err(InvalidArgument)
    );
    assert_eq!(
        reader.apply_contains(None, Some(&phrase)).await,
        Err(InvalidArgument)
    );

    // Enable `fts_positions`: valid conditions short-circuit on empty admitted
    // mask without opening FTS indexes or exhausting a zero-byte budget.
    Arc::make_mut(&mut reader.manifest)
        .settings
        .namespace
        .fts_positions = true;
    reader
        .apply_contains(Some(&[cond("tags", Some("alpha"))]), Some(&phrase))
        .await
        .unwrap();
    assert_eq!(reader.generation.publication.fts_indexes.opens(), 0);
    assert_eq!(reader.selected_rows().max_len(), Some(0));
    assert!(reader.required_mask().is_some());

    // Non-empty admission with an empty filter selection also short-circuits.
    reader.rows = RowSelection::Complete {
        admission: Arc::new(Admission {
            all_physical_rows_admitted: true,
            eligible: Arc::new(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([0, 1]))),
            ..Admission::nothing()
        }),
        maps_enabled: false,
    };
    reader.current.filter = Some(FilterSelection::Sql {
        predicate: "plain = 'none'".into(),
        eligible: Arc::new(RowAddrMask::allow_nothing()),
    });
    assert!(!reader.unrestricted());
    reader
        .apply_contains(Some(&[cond("tags", Some("alpha"))]), Some(&phrase))
        .await
        .unwrap();
    assert_eq!(reader.generation.publication.fts_indexes.opens(), 0);
    assert_eq!(reader.selected_rows().max_len(), Some(0));
    assert!(matches!(&reader.current.filter,
        Some(FilterSelection::Masked { predicate: Some(sql), .. }) if sql == "plain = 'none'"));

    // When an intermediate `contains` narrows the mask to 0 rows, later
    // `contains` and `phrase` conditions short-circuit without opening their indexes.
    Arc::get_mut(&mut reader.namespace).unwrap().budget = contains_pool(32 << 20);
    reader.current.filter = None;
    reader
        .apply_contains(
            Some(&[cond("tags", Some("missing")), cond("other", Some("alpha"))]),
            Some(&phrase),
        )
        .await
        .unwrap();
    assert_eq!(reader.selected_rows().max_len(), Some(0));
    assert!(reader.required_mask().is_some());
    assert_eq!(
        reader.generation.publication.fts_indexes.opens(),
        1,
        "only `tags` opened before intermediate empty mask short-circuited"
    );

    // Repeated `contains` and `phrase` calls reuse cached stats (one open per index).
    for _ in 0..2 {
        reader.current.filter = None;
        reader
            .apply_contains(
                Some(&[cond("tags", Some("alpha")), cond("tags", Some("alpha"))]),
                Some(&phrase),
            )
            .await
            .unwrap();
        assert_eq!(reader.selected_rows().max_len(), Some(1));
        assert!(reader.selected_rows().selected(0));
    }
    assert_eq!(
        reader.generation.publication.fts_indexes.opens(),
        2,
        "`tags` reused from earlier open and `searchable_text` opened once"
    );

    // Two `all` conditions on a string share a scan. Joined, the starts of a
    // value would hold "red sh", and "red" would no longer empty the first
    // condition. Array elements may match separately. Only a single-token
    // `any` can join a conjunction.
    let any = |attribute: &str, any: &str| Contains {
        attribute: attribute.into(),
        all: None,
        any: Some(any.into()),
    };
    for (conditions, steps, rows) in [
        (
            vec![cond("title", Some("red")), cond("title", Some("SHOES"))],
            &[("title", "red SHOES")][..],
            &[0][..],
        ),
        (
            vec![cond("starts", Some("red")), cond("starts", Some("sh"))],
            &[("starts", "red"), ("starts", "sh")],
            &[],
        ),
        (
            vec![cond("stopped", Some("red")), cond("stopped", Some("shoes"))],
            &[("stopped", "red"), ("stopped", "shoes")],
            &[],
        ),
        (
            vec![cond("title", Some("red")), any("title", "hat")],
            &[("title", "red hat")],
            &[1],
        ),
        (
            vec![any("title", "SHOES!"), cond("title", Some("red"))],
            &[("title", "SHOES! red")],
            &[0],
        ),
        (
            vec![cond("title", Some("red")), any("title", "hat bag")],
            &[("title", "red"), ("title", "hat bag")],
            &[1],
        ),
        (
            vec![any("title", "RED hat"), cond("title", Some("shoes"))],
            &[("title", "shoes"), ("title", "RED hat")],
            &[0],
        ),
        (
            vec![any("title", "RED hat"), any("title", "shoes šála")],
            &[("title", "shoes šála"), ("title", "RED hat")],
            &[0],
        ),
        (
            vec![any("title", "RED hat"), cond("title", Some("red shoes"))],
            &[("title", "red shoes"), ("title", "RED hat")],
            &[0],
        ),
        (
            vec![any("title", "RED hat"), any("title", "shoes hat")],
            &[("title", "RED hat"), ("title", "shoes hat")],
            &[0, 1],
        ),
        // The previous request cached "RED hat". Narrow the remaining scans.
        (
            vec![
                any("title", "RED hat"),
                any("title", "red blue coat"),
                any("title", "hat čepice bag"),
            ],
            &[
                ("title", "RED hat"),
                ("title", "hat čepice bag"),
                ("title", "red blue coat"),
            ],
            &[1],
        ),
        (
            vec![
                any("title", "red blue šála"),
                any("title", "red coat shoes bag shirt"),
                any("title", "hat čepice bag scarf"),
            ],
            &[
                ("title", "hat čepice bag scarf"),
                ("title", "red blue šála"),
                ("title", "red coat shoes bag shirt"),
            ],
            &[1],
        ),
        (
            vec![
                any("title", "red blue bag"),
                cond("title", Some("red shoes red")),
            ],
            &[("title", "red shoes red"), ("title", "red blue bag")],
            &[0],
        ),
        // A three-term scan would need twice the original term slots.
        (
            vec![any("title", "red blue"), any("title", "shoes čepice bag")],
            &[("title", "red blue"), ("title", "shoes čepice bag")],
            &[0],
        ),
        (
            vec![any("title", "shoes bag"), cond("title", Some("red"))],
            &[("title", "shoes bag"), ("title", "red")],
            &[0],
        ),
        (
            vec![cond("list", Some("red")), cond("list", Some("shoes"))],
            &[("list", "red"), ("list", "shoes")],
            &[],
        ),
    ] {
        reader.current.filter = None;
        let mut validated: Vec<_> = conditions
            .iter()
            .map(|condition| {
                let (text, all) = condition.text().unwrap();
                (condition, text, all)
            })
            .collect();
        // Until all files are local the first match can avoid a remote
        // posting-list read for the second condition.
        for state in [GenerationState::Cold, GenerationState::Serving] {
            reader.generation_state = state;
            assert_eq!(
                reader.contains_steps(&mut validated).await.count(),
                conditions.len()
            );
            assert!(std::ptr::eq(validated[0].0, &conditions[0]));
        }
        reader.generation_state = GenerationState::WarmReady;
        let planned: Vec<_> = reader
            .contains_steps(&mut validated)
            .await
            .map(|step| (step.attribute, step.joined()))
            .collect();
        let expected: Vec<_> = steps.iter().map(|&(a, t)| (a, t.to_owned())).collect();
        assert_eq!(planned, expected);
        if conditions[0].attribute == "list" {
            continue;
        }
        reader
            .apply_contains(Some(&conditions), None)
            .await
            .unwrap();
        let selected = reader.selected_rows();
        let found: Vec<u64> = (0..2).filter(|&row| selected.selected(row)).collect();
        assert_eq!(found, rows, "{steps:?}");
    }

    // A broad selection can serve another query under the same grant.
    // Losing the grant must invalidate it even with a warm index cache.
    reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(0..30)));
    let broad = [any("title", "red shoes")];
    reader.current.filter = None;
    reader.apply_contains(Some(&broad), None).await.unwrap();
    let prior = Arc::clone(reader.selected_rows());
    assert_eq!(prior.max_len(), Some(18));
    reader.current.filter = None;
    reader.apply_contains(Some(&broad), None).await.unwrap();
    assert!(Arc::ptr_eq(&prior, reader.selected_rows()));
    // A narrow match is shared only while the same grant is scanning it.
    {
        let narrow = [cond("title", Some("shoes"))];
        let mut first = reader.request();
        let mut second = reader.request();
        let mut cancelled = reader.request();
        let gate = &reader.test_hooks.filter_scan;
        gate.enabled
            .store(true, std::sync::atomic::Ordering::SeqCst);
        {
            let mut scan = std::pin::pin!(first.apply_contains(Some(&narrow), None));
            let mut other = std::pin::pin!(second.apply_contains(Some(&narrow), None));
            {
                let mut initial = std::pin::pin!(cancelled.apply_contains(Some(&narrow), None));
                tokio::select! {
                    () = gate.entered.notified() => {}
                    result = &mut initial => panic!("scan missed gate: {result:?}"),
                }
                assert!(futures::poll!(&mut scan).is_pending());
                assert!(futures::poll!(&mut other).is_pending());
            }
            // Dropping the initializer must let one waiter finish for both.
            tokio::try_join!(scan, other).unwrap();
        }
        assert!(Arc::ptr_eq(first.selected_rows(), second.selected_rows()));
        second.current.filter = None;
        second.apply_contains(Some(&narrow), None).await.unwrap();
        assert!(!Arc::ptr_eq(first.selected_rows(), second.selected_rows()));
    }
    // Running the rare condition first would claim more than the one page left.
    reader.current.filter = None;
    Arc::get_mut(&mut reader.namespace).unwrap().budget = contains_pool((16 << 20) + 4096);
    reader
        .apply_contains(Some(&[broad[0].clone(), any("title", "hat bag")]), None)
        .await
        .unwrap();
    assert_eq!(reader.selected_rows().max_len(), Some(1));
    assert!(reader.selected_rows().selected(1));
    Arc::get_mut(&mut reader.namespace).unwrap().budget = contains_pool(32 << 20);
    reader.current.filter = None;
    reader
        .apply_contains(Some(&[cond("title", Some("red shoes"))]), None)
        .await
        .unwrap();
    assert_eq!(reader.selected_rows().max_len(), Some(1));
    assert!(reader.selected_rows().selected(0));
    reader.current.filter = None;
    reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter([1])));
    reader.apply_contains(Some(&broad), None).await.unwrap();
    assert_eq!(reader.selected_rows().max_len(), Some(1));
    assert!(reader.selected_rows().selected(1));
}

#[test]
fn dense_vector_filter_requires_every_physical_row() {
    use lance_table::format::{Fragment, Manifest};
    let mut fragments = vec![Fragment::new(0), Fragment::new(7)];
    for fragment in &mut fragments {
        fragment.physical_rows = Some(2);
    }
    let mut manifest = Manifest::new(
        Default::default(),
        Arc::new(fragments),
        Default::default(),
        Default::default(),
    );
    let second = 7u64 << 32;
    let mask = |ids: &[u64]| Arc::new(RowAddrMask::from_allowed(ids.iter().copied().collect()));
    let full = mask(&[0, 1, second, second + 1]);
    assert!(dense::all_physical_rows_admitted(&manifest, &full));
    let high = 4096_u64 << 32;
    for selected in [
        mask(&[0, 1, second]),
        mask(&[0, 1, second, second + 2]),
        mask(&[0, 1, second, second + 1, high]),
        Arc::new(RowAddrMask::from_block([1, high].into_iter().collect())),
    ] {
        assert!(!dense::all_physical_rows_admitted(&manifest, &selected));
        let contains = dense::membership(&selected);
        for id in [0, 1, 2, second, second + 1, second + 2, high, high + 1] {
            assert_eq!(contains(id), selected.selected(id));
        }
    }
    // A residual scan can restrict reads to two runs of two rows.
    // The same number of scattered rows must keep the original scan.
    assert!(filtered_vectors::clustered(&full, 4));
    assert!(!filtered_vectors::clustered(
        &mask(&[0, 2, second, second + 2]),
        2
    ));
    let mut unknown = RowAddrTreeMap::new();
    unknown.insert_fragment(7);
    assert!(!filtered_vectors::clustered(
        &RowAddrMask::from_allowed(unknown),
        2
    ));
    // A flat masked scan needs only the second fragment. Stable row IDs
    // do not identify their physical fragment.
    let sparse = mask(&[second + 1]);
    let scoped = dense::masked_fragments(&manifest, &sparse, 1).unwrap();
    assert_eq!(scoped.as_slice(), &manifest.fragments[1..]);
    assert!(dense::masked_fragments(&manifest, &full, 2).is_none());
    manifest.reader_feature_flags |= lance_table::feature_flags::FLAG_STABLE_ROW_IDS;
    assert!(!dense::all_physical_rows_admitted(&manifest, &full));
    assert!(dense::masked_fragments(&manifest, &sparse, 1).is_none());
}

#[tokio::test]
async fn over_budget_settle_roots_drops_roots_before_publishing_to_siblings() {
    use arrow_array::{FixedSizeListArray, Int64Array, RecordBatchIterator, types::Float32Type};
    use arrow_schema::{DataType, Field, Schema};
    use lance::index::vector::VectorIndexParams;
    use lance_index::vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams};
    use lance_linalg::distance::DistanceType;

    const DIM: i32 = 256;
    const ROWS: usize = 16;
    let scratch = crate::test_support::TempDir::lance_pin("over-budget-settle-roots");
    let dataset_path = scratch.join("dataset.lance");
    let dataset_uri = format!("file-object-store://{}", dataset_path.display());
    let dim = usize::try_from(DIM).unwrap();
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        (0..ROWS).map(|row| {
            Some(
                (0..dim)
                    .map(|d| Some(((row * 17 + d * 13) % 29) as f32 / 29.0 + 0.01))
                    .collect::<Vec<_>>(),
            )
        }),
        DIM,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("vector", vectors.data_type().clone(), false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(ROWS).unwrap(),
            )),
            Arc::new(vectors),
        ],
    )
    .unwrap();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        &dataset_uri,
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some(Layout::VECTOR_INDEX.into()),
            &VectorIndexParams::with_ivf_rq_params(
                DistanceType::Cosine,
                IvfBuildParams {
                    num_partitions: Some(1),
                    sample_rate: 16,
                    ..Default::default()
                },
                RQBuildParams::new(1),
            ),
            false,
        )
        .await
        .unwrap();
    let indexes = Arc::new(dataset.load_indices().await.unwrap().as_ref().clone());
    let vector_uuid = indexes
        .iter()
        .find(|i| i.name == Layout::VECTOR_INDEX)
        .unwrap()
        .uuid
        .to_string();
    let dataset = Arc::new(dataset);

    let mut manifest: ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.settings.embedding.as_mut().unwrap().dimensions = 0;
    manifest.indexes = vec![fyrr_core::publication::IndexIdentity {
        name: Layout::VECTOR_INDEX.into(),
        uuid: vector_uuid.clone(),
        partitions: None,
    }];
    let index_dir = dataset_path.join("_indices").join(&vector_uuid);
    let mut real_files = Vec::new();
    for entry in std::fs::read_dir(&index_dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            let bytes = std::fs::read(entry.path()).unwrap();
            real_files.push(fyrr_core::envelope::FileRef {
                path: format!(
                    "_indices/{vector_uuid}/{}",
                    entry.file_name().to_str().unwrap()
                ),
                size_bytes: bytes.len() as u64,
                digest: fyrr_core::pages::digest(&bytes),
            });
        }
    }
    assert!(!real_files.is_empty());
    manifest.files = real_files;
    // Underestimated manifest for the reservation: zero dimensions sets
    // scratch=0 regardless of host CPU count, and one page of index bytes gives
    // warm_pages = cold_pages + 1 so the opened root exceeds the budget and
    // releases an observable excess permit.
    let mut underestimated = manifest.clone();
    underestimated.files = vec![fyrr_core::envelope::FileRef {
        path: format!("_indices/{vector_uuid}/index.idx"),
        size_bytes: crate::generation::PAGE_BYTES,
        digest: fyrr_core::pages::digest(b""),
    }];
    let manifest = Arc::new(manifest);
    let total = 128 * 1024;
    let pool = Arc::new(tokio::sync::Semaphore::new(total));
    let mut reader = synthetic_reader_in(
        &scratch,
        (dataset, &dataset_uri),
        indexes,
        (manifest, &underestimated),
        1,
        0,
        pool.clone(),
    )
    .await;
    reader.rows = RowSelection::Complete {
        admission: reader.admission().clone(),
        maps_enabled: true,
    };
    reader.generation_state = GenerationState::Serving;
    let cold_pages = usize::try_from(
        PreparationReservation::cold_bytes(&reader.namespace.config, &underestimated, 1)
            .div_ceil(crate::generation::PAGE_BYTES),
    )
    .unwrap();
    let warm_pages =
        usize::try_from(reader.generation.reservation.bytes() / crate::generation::PAGE_BYTES)
            .unwrap();
    assert_eq!(warm_pages, cold_pages + 1);
    assert_eq!(pool.available_permits(), total - warm_pages);

    // Sibling shares the same `vector_roots` cell and reservation.
    let mut sibling = reader.request();
    assert!(sibling.rows.maps_enabled());
    assert!(Arc::ptr_eq(&reader.generation, &sibling.generation));
    assert!(Arc::ptr_eq(&reader.head, &sibling.head));

    let warm = reader.settle_roots().await.unwrap();
    assert!(!warm);
    assert!(!reader.generation.reservation.warm());
    assert_eq!(reader.generation_state, GenerationState::Cold);
    assert!(!reader.rows.maps_enabled());
    assert!(
        matches!(sibling.generation.roots.get(), Some(None)),
        "over-budget roots must not be published to sibling workers"
    );
    assert_eq!(
        pool.available_permits(),
        total - cold_pages,
        "excess warm permits return immediately while sibling still holds the shared cell"
    );
    assert!(
        sibling.observe_reservation(),
        "sibling still reports the transition to Cold for scheduler readiness"
    );
    assert_eq!(sibling.generation_state, GenerationState::Cold);
    assert!(!sibling.rows.maps_enabled());
    assert!(!sibling.observe_reservation());
}
