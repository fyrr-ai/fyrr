//! Full-text indexes of several partitions: score identity.
//!
//! The same rows are indexed as one partition and as several (a one-worker
//! build with a 1 MiB target), and every query must return the same scores
//! and candidates from both, with and without an admission mask and with a
//! delta segment appended.
use super::*;
use arrow_array::RecordBatchIterator;
use arrow_schema::{DataType, Field, Schema};
use fyrr_core::attributes::analyzer::Analyzer;
use fyrr_core::mcp::Fuzziness;
use lance::dataset::{WriteMode, WriteParams};
use lance_index::optimize::OptimizeOptions;
use lance_index::scalar::{
    InvertedIndexParams,
    inverted::{
        InvertedIndex,
        query::{FtsQuery, MatchQuery},
    },
};
use std::fmt::Write as _;

/// The tokenizer of the default analyzer.
fn default_tokenizer()
-> Arc<dyn lance_index::scalar::inverted::tokenizer::document_tokenizer::LanceTokenizer> {
    crate::excerpt::Tokenizers::default()
        .get(&Analyzer::default())
        .unwrap()
}

const ROWS: usize = 360;
/// Rows `0..BASE_ROWS` are the first write; the rest are appended as a delta.
const BASE_ROWS: usize = 300;
const LIMIT: usize = 20;
const LANE: LexicalTarget = LexicalTarget::Candidates(LIMIT);

/// Deterministic short rows. Every row carries unique tokens so that a few
/// hundred rows exceed the 1 MiB build target; rows 20..30 repeat one text so
/// that scores tie at a cut-off.
fn text(row: usize) -> String {
    let common = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
    let mut text = String::new();
    let source = if (20..30).contains(&row) { 20 } else { row };
    for k in 0..6 {
        if (source * 7 + k * 3) % 5 < 3 {
            write!(text, "{} ", common[(source + k) % common.len()]).unwrap();
        }
    }
    if source % 9 == 0 {
        text.push_str("needle ");
    }
    if (20..30).contains(&row) {
        text.push_str("tiemark ");
    }
    for k in 0..90 {
        write!(text, "u{source}x{k} ").unwrap();
    }
    text
}

fn batch(rows: std::ops::Range<usize>) -> (Arc<Schema>, RecordBatch) {
    let schema = Arc::new(Schema::new(
        ["source_id", "root_id", "record_id", "searchable_text"]
            .into_iter()
            .map(|name| Field::new(name, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["source"; rows.len()])),
            Arc::new(StringArray::from(
                rows.clone()
                    .map(|i| format!("root-{i:03}"))
                    .collect::<Vec<_>>(),
            )),
            Arc::new(StringArray::from(vec!["record"; rows.len()])),
            Arc::new(StringArray::from(rows.map(text).collect::<Vec<_>>())),
        ],
    )
    .unwrap();
    (schema, batch)
}

fn scratch(name: &str) -> crate::test_support::TempDir {
    crate::test_support::TempDir::lance_pin(&format!("fts-partitions-{name}"))
}

async fn write(path: &std::path::Path, rows: std::ops::Range<usize>, mode: WriteMode) -> Dataset {
    let (schema, batch) = batch(rows);
    Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        path.to_str().unwrap(),
        Some(WriteParams {
            mode,
            ..Default::default()
        }),
    )
    .await
    .unwrap()
}

/// `partitions` selects the layout: one worker with Lance's default target is
/// one partition; one worker with a 1 MiB target flushes several.
fn params(several: bool) -> InvertedIndexParams {
    let params = InvertedIndexParams::default()
        .with_position(false)
        .num_workers(1);
    if several {
        params.memory_limit_mb(1)
    } else {
        params
    }
}

async fn index(dataset: &mut Dataset, several: bool) {
    dataset
        .create_index(
            &["searchable_text"],
            IndexType::Inverted,
            Some(Layout::FTS_INDEX.into()),
            &params(several),
            false,
        )
        .await
        .unwrap();
}

/// Partition counts of the full-text segments.
async fn partitions(dataset: &Dataset) -> Vec<usize> {
    let indexes = dataset.load_indices().await.unwrap();
    let mut counts = Vec::new();
    for index in indexes.iter().filter(|i| i.name == Layout::FTS_INDEX) {
        let opened = dataset
            .open_generic_index("searchable_text", &index.uuid, &NoOpMetricsCollector)
            .await
            .unwrap();
        counts.push(
            opened
                .as_any()
                .downcast_ref::<InvertedIndex>()
                .unwrap()
                .partition_count(),
        );
    }
    counts
}

/// Row address of row `row`: the delta rows live in a second fragment.
fn address(row: usize, delta: bool) -> u64 {
    if delta && row >= BASE_ROWS {
        (1 << 32) | (row - BASE_ROWS) as u64
    } else {
        row as u64
    }
}

fn queries() -> Vec<String> {
    let long = (0..30)
        .map(|k| match k % 3 {
            0 => ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"][k % 6].to_owned(),
            1 => format!("u{}x{}", k * 11 % ROWS, k),
            _ => "needle".to_owned(),
        })
        .collect::<Vec<_>>()
        .join(" ");
    vec![
        "needle".into(),
        "alpha beta".into(),
        "tiemark".into(),
        "tiemark alpha".into(),
        "u42x7 u200x3 gamma".into(),
        long,
    ]
}

/// Everything one layout returns, as exact text: scores as bit patterns.
async fn report(dataset: &Dataset, delta: bool) -> String {
    let masks: [(&str, Option<Vec<usize>>); 4] = [
        ("all", Some((0..ROWS).collect())),
        ("broad", Some((0..ROWS).filter(|i| i % 5 != 0).collect())),
        ("narrow", Some((0..ROWS).filter(|i| i % 20 == 3).collect())),
        ("unmasked", None),
    ];
    let indexes = dataset.load_indices().await.unwrap();
    let exact = TextMatch::default();
    let all_terms = TextMatch {
        all_terms: true,
        ..TextMatch::default()
    };
    // The index stems "needle" to "needl". "u42x7" has more words within two edits
    // than one term expands to.
    let fuzzy = TextMatch {
        fuzzy: Some((
            Fuzziness::Edits(2),
            vec![default_tokenizer()],
            indexes.clone(),
        )),
        ..TextMatch::default()
    };
    let mut out = String::new();
    let searches = queries().into_iter().map(|query| (query, exact.clone()));
    let near = ["nedel", "alhpa btea", "u42x7 needel"]
        .into_iter()
        .map(|query| (query.to_owned(), fuzzy.clone()));
    for (query, text) in searches.chain(near) {
        for (name, rows) in &masks {
            let candidates = match rows {
                Some(rows) => {
                    let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
                        rows.iter().map(|&row| address(row, delta)),
                    ));
                    let cold = PreparedReader::lexical(
                        dataset, &eligible, None, &query, &text, None, LANE,
                    )
                    .await
                    .unwrap()
                    .0
                    .into_iter()
                    .map(|c| (c.root, c.score.to_bits()))
                    .collect::<Vec<_>>();
                    if text.fuzzy.is_none() {
                        let unrestricted = *name == "all";
                        assert!(
                            PreparedReader::warm_matches(
                                dataset,
                                &indexes,
                                &eligible,
                                unrestricted,
                                &query,
                                lance_index::scalar::inverted::query::Operator::Or,
                                LIMIT + 1,
                            )
                            .await
                            .unwrap()
                            .is_some(),
                            "warm_matches must cover {query:?} ({name}, delta={delta})"
                        );
                        let warm = PreparedReader::lexical_lane(
                            dataset,
                            (&eligible, unrestricted),
                            None,
                            &query,
                            &text,
                            None,
                            LexicalTarget::WarmCandidates(LIMIT, &indexes),
                        )
                        .await
                        .unwrap()
                        .keys()
                        .unwrap()
                        .0
                        .into_iter()
                        .map(|c| (c.root, c.score.to_bits()))
                        .collect::<Vec<_>>();
                        assert_eq!(
                            warm, cold,
                            "warm vs cold OR {query:?} ({name}, delta={delta})"
                        );
                    }
                    cold
                }
                None if text.fuzzy.is_none() => unmasked(dataset, &query).await,
                None => continue,
            };
            assert!(
                text.fuzzy.is_none() || *name == "narrow" || !candidates.is_empty(),
                "{query}"
            );
            writeln!(out, "{query:?} {name} {candidates:?}").unwrap();
        }
    }
    for query in ["alpha beta", "tiemark alpha", "alpha absentterm"] {
        for (name, rows) in &masks {
            let Some(rows) = rows else {
                continue;
            };
            let eligible = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
                rows.iter().map(|&row| address(row, delta)),
            ));
            let unrestricted = *name == "all";
            assert!(
                PreparedReader::warm_matches(
                    dataset,
                    &indexes,
                    &eligible,
                    unrestricted,
                    query,
                    lance_index::scalar::inverted::query::Operator::And,
                    LIMIT + 1,
                )
                .await
                .unwrap()
                .is_some(),
                "warm_matches must cover AND {query:?} ({name}, delta={delta})"
            );
            let cold =
                PreparedReader::lexical(dataset, &eligible, None, query, &all_terms, None, LANE)
                    .await
                    .unwrap()
                    .0
                    .into_iter()
                    .map(|c| (c.root, c.score.to_bits()))
                    .collect::<Vec<_>>();
            let warm = PreparedReader::lexical_lane(
                dataset,
                (&eligible, unrestricted),
                None,
                query,
                &all_terms,
                None,
                LexicalTarget::WarmCandidates(LIMIT, &indexes),
            )
            .await
            .unwrap()
            .keys()
            .unwrap()
            .0
            .into_iter()
            .map(|c| (c.root, c.score.to_bits()))
            .collect::<Vec<_>>();
            assert_eq!(
                warm, cold,
                "warm vs cold AND {query:?} ({name}, delta={delta})"
            );
            if query == "alpha absentterm" {
                assert!(warm.is_empty());
            }
        }
    }
    out
}

/// Lance's own top-k without any prefilter; ties at the cut-off are Lance's
/// pick, so only the rows strictly above the cut-off score are kept.
async fn unmasked(dataset: &Dataset, query: &str) -> Vec<(String, u64)> {
    let mut scan = dataset.scan();
    scan.project(&["root_id"]).unwrap();
    scan.full_text_search(
        lance_index::scalar::FullTextSearchQuery::new(query.into())
            .with_column("searchable_text".into())
            .unwrap()
            .limit(Some(LIMIT as i64)),
    )
    .unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    let scores = column::<arrow_array::Float32Array>(&batch, "_score", SearchResultInvalid)
        .unwrap()
        .values()
        .to_vec();
    let floor = scores.iter().copied().fold(f32::INFINITY, f32::min);
    let mut rows = (0..batch.num_rows())
        .filter(|&row| scores[row] > floor)
        .map(|row| {
            (
                strings(&batch, "root_id").unwrap().value(row).to_owned(),
                u64::from(scores[row].to_bits()),
            )
        })
        .collect::<Vec<_>>();
    rows.sort();
    rows
}

/// One-partition and several-partition layouts of the same rows, with and
/// without a delta segment; returns their reports and partition counts.
async fn layouts(tag: &str) -> (String, String, String, String, Vec<Vec<usize>>) {
    let mut reports = Vec::new();
    let mut counts = Vec::new();
    for delta in [false, true] {
        for several in [false, true] {
            let path = scratch(&format!("{tag}-{delta}-{several}"));
            let mut dataset = write(
                &path,
                0..if delta { BASE_ROWS } else { ROWS },
                WriteMode::Create,
            )
            .await;
            index(&mut dataset, several).await;
            if delta {
                dataset = write(&path, BASE_ROWS..ROWS, WriteMode::Append).await;
                dataset
                    .optimize_indices(&OptimizeOptions::append())
                    .await
                    .unwrap();
                assert_eq!(
                    dataset.load_indices().await.unwrap().len(),
                    2,
                    "delta segment"
                );
            }
            counts.push(partitions(&dataset).await);
            reports.push(report(&dataset, delta).await);
        }
    }
    let [one, many, one_delta, many_delta] = <[String; 4]>::try_from(reports).unwrap();
    (one, many, one_delta, many_delta, counts)
}

#[tokio::test]
async fn target_makes_several_partitions_and_scores_do_not_depend_on_them() {
    let (one, many, one_delta, many_delta, counts) = layouts("identity").await;
    // Per layout: one and several partitions, then the same with a delta.
    assert_eq!(counts[0], [1], "default target: one partition");
    assert!(counts[1][0] > 1, "1 MiB target: several partitions");
    assert_eq!(counts[2].len(), 2, "delta segment");
    assert!(counts[3][0] > 1, "the base segment keeps its partitions");
    assert!(one.contains("tiemark"));
    assert!(
        one.lines()
            .filter(|line| line.contains(" all ") || line.contains(" broad "))
            .all(|line| !line.ends_with("[]")),
        "every query matches rows"
    );
    assert_eq!(
        one, many,
        "scores and candidates, one vs several partitions"
    );
    assert_eq!(
        one_delta, many_delta,
        "scores and candidates with a delta segment"
    );
    // A tie at the cut-off is part of the fixture: ten rows share one text.
    assert!(
        one.lines().any(
            |line| line.starts_with("\"tiemark\" all") && line.matches("root-02").count() >= 10
        ),
    );
}

/// A fuzzy text lane scores each row as Lance's own fuzzy match does: the words near
/// each term of the query count for that term, a word near two terms for each, and a
/// repeated term again. On several partitions with a delta segment.
#[tokio::test]
async fn a_fuzzy_text_lane_scores_as_lances_fuzzy_match() {
    let path = scratch("fuzzy-native");
    let mut dataset = write(&path, 0..BASE_ROWS, WriteMode::Create).await;
    index(&mut dataset, true).await;
    let mut dataset = write(&path, BASE_ROWS..ROWS, WriteMode::Append).await;
    dataset
        .optimize_indices(&OptimizeOptions::append())
        .await
        .unwrap();
    let indexes = dataset.load_indices().await.unwrap();
    let fts_cache = Arc::new(FtsIndexCache::default());
    let text = TextMatch {
        fuzzy: Some((
            Fuzziness::Edits(1),
            vec![default_tokenizer()],
            indexes.clone(),
        )),
        ..TextMatch::default()
    };
    let everyone = RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..ROWS).map(|row| address(row, true)),
    ));
    for query in [
        "alpha",
        "alpha alphb",
        "beta beta",
        "zetb zetb",
        "delta delte gamma",
        "zeta zetb zetc",
    ] {
        let mut scan = dataset.scan();
        scan.project(&["root_id"]).unwrap();
        let native = MatchQuery::new(query.into())
            .with_column(Some("searchable_text".into()))
            .with_fuzziness(Some(1))
            .with_max_expansions(10_000)
            .with_prefix_length(1);
        scan.full_text_search(lance_index::scalar::FullTextSearchQuery::new_query(
            FtsQuery::Match(native),
        ))
        .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        let scores =
            column::<arrow_array::Float32Array>(&batch, "_score", SearchResultInvalid).unwrap();
        let native: BTreeMap<String, f32> = (0..batch.num_rows())
            .map(|row| {
                let root = strings(&batch, "root_id").unwrap().value(row).to_owned();
                (root, scores.value(row))
            })
            .collect();
        let mut best: Vec<f32> = native.values().copied().collect();
        best.sort_by(|a, b| b.total_cmp(a));
        let (rows, ..) =
            PreparedReader::lexical(&dataset, &everyone, None, query, &text, None, LANE)
                .await
                .unwrap();
        assert_eq!(rows.len(), LIMIT.min(native.len()), "{query}");
        for (row, want) in rows.iter().zip(&best) {
            let native = f64::from(native[&row.root]);
            assert!((row.score - native).abs() < 1e-4, "{query}: {}", row.root);
            let want = f64::from(*want);
            assert!(
                (row.score - want).abs() < 1e-4,
                "{query}: {} not {want}",
                row.score
            );
        }
    }
    // All six fuzzy queries and concurrent stats lookups share one segment open,
    // and cached stats match an uncached `index_segments` read identically.
    let (a, b) = tokio::join!(
        fts_cache.get_or_open(
            &dataset,
            &indexes,
            Layout::FTS_INDEX,
            "searchable_text",
            IncompatibleIndex,
        ),
        fts_cache.get_or_open(
            &dataset,
            &indexes,
            Layout::FTS_INDEX,
            "searchable_text",
            IncompatibleIndex,
        ),
    );
    let (a, b) = (a.unwrap(), b.unwrap());
    assert!(Arc::ptr_eq(&a, &b));
    assert_eq!(fts_cache.opens(), 1);
    let uncached =
        PreparedReader::index_segments(&dataset, &indexes, Layout::FTS_INDEX, "searchable_text")
            .await
            .unwrap();
    assert_eq!((a.stats.clone(), a.unindexed), uncached);
    // Errors are never cached: a failed open retries instead of poisoning the cell.
    let err_cache = FtsIndexCache::default();
    let mut bad_indexes = (*indexes).clone();
    bad_indexes[0].uuid = Default::default();
    for attempt in 1..=2 {
        assert_eq!(
            err_cache
                .get_or_open(
                    &dataset,
                    &bad_indexes,
                    Layout::FTS_INDEX,
                    "searchable_text",
                    StorageUnavailable,
                )
                .await
                .unwrap_err(),
            StorageUnavailable
        );
        assert_eq!(err_cache.opens(), attempt);
    }
    let recovered = err_cache
        .get_or_open(
            &dataset,
            &indexes,
            Layout::FTS_INDEX,
            "searchable_text",
            StorageUnavailable,
        )
        .await
        .unwrap();
    assert_eq!(err_cache.opens(), 3);
    assert_eq!((recovered.stats.clone(), recovered.unindexed), uncached);
}

#[tokio::test]
async fn prewarm_files_warms_all_fts_segments_and_requires_all_local() {
    use object_store::ObjectStoreExt as _;

    let path = scratch("prewarm-fts");
    let mut dataset = write(&path, 0..BASE_ROWS, WriteMode::Create).await;
    index(&mut dataset, true).await;
    let mut dataset = write(&path, BASE_ROWS..ROWS, WriteMode::Append).await;
    dataset
        .optimize_indices(&OptimizeOptions::append())
        .await
        .unwrap();
    let indexes = dataset.load_indices().await.unwrap();
    let fts_segments: Vec<_> = indexes
        .iter()
        .filter(|index| index.name == Layout::FTS_INDEX)
        .collect();
    assert_eq!(fts_segments.len(), 2, "two FTS segments");

    let store = Arc::new(object_store::memory::InMemory::new());
    let mut manifest: fyrr_core::publication::ContentManifest = serde_json::from_str(include_str!(
        "../../../../fixtures/contracts/content-manifest/manifest.json"
    ))
    .unwrap();
    manifest.files.clear();
    let mut seg0_files = Vec::new();
    for (idx, seg) in fts_segments.iter().enumerate() {
        for file in seg.files.as_ref().unwrap() {
            let rel = format!("_indices/{}/{}", seg.uuid, file.path);
            let bytes = std::fs::read(path.join(&rel)).unwrap();
            let entry = fyrr_core::envelope::FileRef {
                path: rel.clone(),
                size_bytes: bytes.len() as u64,
                digest: fyrr_core::pages::digest(&bytes),
            };
            store
                .put(
                    &object_store::path::Path::parse(format!("dataset.lance/{rel}")).unwrap(),
                    bytes.into(),
                )
                .await
                .unwrap();
            if idx == 0 {
                seg0_files.push(entry.clone());
            }
            manifest.files.push(entry);
        }
    }

    let pool = Arc::new(tokio::sync::Semaphore::new(512 * 1024));
    let budget = crate::generation::MemoryPool::new(pool.clone(), 0);
    let native_session = crate::generation::NativeSession::acquire(
        budget,
        crate::generation::PreparationReservation::cache_bytes(&manifest),
        0,
        None,
        "",
    )
    .unwrap();
    let cold_dataset = Arc::new(
        lance::dataset::builder::DatasetBuilder::from_uri(path.to_str().unwrap())
            .with_session(native_session.session.clone())
            .load()
            .await
            .unwrap(),
    );
    let mut reader = super::tests::synthetic_reader(
        &path.join("reader"),
        cold_dataset,
        indexes.clone(),
        manifest,
        ROWS as u64,
    )
    .await;
    reader.fixture_publication().native_session = native_session;
    Arc::get_mut(&mut reader.namespace).unwrap().control_backend = store.clone();
    reader.generation_state = crate::generation::GenerationState::Serving;
    reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..ROWS).map(|row| address(row, true)),
    )));

    // Neither segment is mirrored yet, and mirroring only the first segment
    // must not mark the multi-segment FTS index locally complete.
    assert!(!reader.has_local_fts_index());
    reader
        .mirror
        .prewarm(store.clone(), &seg0_files)
        .await
        .unwrap();
    assert!(!reader.has_local_fts_index());

    // Both FTS segments start cold in Lance's session index cache.
    for seg in &fts_segments {
        let opened = reader
            .dataset
            .open_generic_index("searchable_text", &seg.uuid, &NoOpMetricsCollector)
            .await
            .unwrap();
        let inverted = opened.as_any().downcast_ref::<InvertedIndex>().unwrap();
        assert!(
            !inverted
                .prewarm_residency_result(false)
                .await
                .fully_resident
        );
    }

    // `prewarm_files` mirrors the remaining segment and warms every FTS
    // segment into Lance's session index cache before advertising WarmReady.
    assert!(reader.fts_prewarm_fits());
    reader.prewarm_files().await.unwrap();
    assert!(reader.has_local_fts_index());
    assert_eq!(
        reader.generation_state,
        crate::generation::GenerationState::WarmReady
    );
    for seg in &fts_segments {
        let opened = reader
            .dataset
            .open_generic_index("searchable_text", &seg.uuid, &NoOpMetricsCollector)
            .await
            .unwrap();
        let inverted = opened.as_any().downcast_ref::<InvertedIndex>().unwrap();
        assert!(
            inverted
                .prewarm_residency_result(false)
                .await
                .fully_resident,
            "FTS segment {} must be resident after prewarm_files",
            seg.uuid
        );
    }

    // When non-FTS index bytes still fit `cache_bytes` (`fits(needed)` is true)
    // but leave no 3x headroom for FTS expansion inside the reserved index
    // cache, `prewarm_fts_index` skips FTS prewarming on a cold session so
    // vector cache pages are never evicted.
    let fts_bytes: u64 = reader.manifest.files.iter().map(|f| f.size_bytes).sum();
    let other_bytes = (64 * 1024 * 1024_u64)
        .saturating_mul(100)
        .checked_div(108)
        .unwrap()
        .saturating_sub(fts_bytes.saturating_mul(2));
    let mut tight_manifest = (*reader.manifest).clone();
    tight_manifest.files.push(fyrr_core::envelope::FileRef {
        path: "_indices/00000000-0000-0000-0000-000000000000/index.idx".into(),
        size_bytes: other_bytes,
        digest: String::new(),
    });
    let needed = crate::generation::PreparationReservation::cache_bytes(&tight_manifest);
    // Size the pool to exactly `needed` so `native_session.index_cache_bytes()`
    // equals `needed.0` (64 MiB), fitting `needed` without the 1.25x growth.
    let exact_pages = usize::try_from(needed.0.saturating_add(needed.1) / 4096).unwrap();
    let tight_session = crate::generation::NativeSession::acquire(
        crate::generation::MemoryPool::new(Arc::new(tokio::sync::Semaphore::new(exact_pages)), 0),
        needed,
        0,
        None,
        "",
    )
    .unwrap();
    assert!(tight_session.fits(needed));
    let tight_dataset = Arc::new(
        lance::dataset::builder::DatasetBuilder::from_uri(path.to_str().unwrap())
            .with_session(tight_session.session.clone())
            .load()
            .await
            .unwrap(),
    );
    let mut tight_reader = super::tests::synthetic_reader(
        &path.join("reader-tight"),
        tight_dataset,
        indexes.clone(),
        tight_manifest,
        ROWS as u64,
    )
    .await;
    tight_reader.fixture_publication().native_session = tight_session;
    tight_reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..ROWS).map(|row| address(row, true)),
    )));
    tight_reader
        .mirror
        .prewarm(store.clone(), &reader.manifest.files)
        .await
        .unwrap();
    assert!(tight_reader.has_local_fts_index());
    assert!(!tight_reader.fts_prewarm_fits());
    tight_reader.prewarm_fts_index().await.unwrap();
    for seg in &fts_segments {
        let opened = tight_reader
            .dataset
            .open_generic_index("searchable_text", &seg.uuid, &NoOpMetricsCollector)
            .await
            .unwrap();
        let inverted = opened.as_any().downcast_ref::<InvertedIndex>().unwrap();
        assert!(
            !inverted
                .prewarm_residency_result(false)
                .await
                .fully_resident,
            "FTS segment {} must stay cold when 3x headroom does not fit",
            seg.uuid
        );
    }

    // Optional FTS prewarm errors degrade cleanly and still reach WarmReady.
    let degraded_session = crate::generation::NativeSession::acquire(
        crate::generation::MemoryPool::new(Arc::new(tokio::sync::Semaphore::new(512 * 1024)), 0),
        crate::generation::PreparationReservation::cache_bytes(&reader.manifest),
        0,
        None,
        "",
    )
    .unwrap();
    let degraded_dataset = Arc::new(
        lance::dataset::builder::DatasetBuilder::from_uri(path.to_str().unwrap())
            .with_session(degraded_session.session.clone())
            .load()
            .await
            .unwrap(),
    );
    let mut degraded_reader = super::tests::synthetic_reader(
        &path.join("reader-degraded"),
        degraded_dataset,
        indexes.clone(),
        (*reader.manifest).clone(),
        ROWS as u64,
    )
    .await;
    degraded_reader.fixture_publication().native_session = degraded_session;
    Arc::get_mut(&mut degraded_reader.namespace)
        .unwrap()
        .control_backend = store;
    degraded_reader.generation_state = crate::generation::GenerationState::Serving;
    degraded_reader.admit_synthetic_rows(RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        (0..ROWS).map(|row| address(row, true)),
    )));
    let seg_dir = path.join("_indices").join(fts_segments[1].uuid.to_string());
    let hidden_dir = path.join("_indices").join("hidden-fts-segment");
    std::fs::rename(&seg_dir, &hidden_dir).unwrap();
    let result = degraded_reader.prewarm_files().await;
    std::fs::rename(&hidden_dir, &seg_dir).unwrap();
    result.unwrap();
    assert_eq!(
        degraded_reader.generation_state,
        crate::generation::GenerationState::WarmReady
    );
}

/// A term whose words one edit away take every place of the expansion gets the
/// same near words at two edits, from one search of the index: the second
/// could add none. A term with fewer words one edit away still searches at two.
#[tokio::test]
async fn a_full_first_pass_of_near_words_ends_the_search() {
    use super::lexical::{FUZZY_LOOKUPS, near_words};
    let path = scratch("fuzzy-full");
    let mut dataset = write(&path, 0..BASE_ROWS, WriteMode::Create).await;
    index(&mut dataset, false).await;
    let near = |edits: u32, term: &'static str| {
        let dataset = &dataset;
        async move {
            FUZZY_LOOKUPS.with(|count| count.set(0));
            let words = near_words(
                dataset,
                None,
                "searchable_text",
                Fuzziness::Edits(edits),
                &*default_tokenizer(),
                term,
            )
            .await
            .unwrap();
            (words, FUZZY_LOOKUPS.with(std::cell::Cell::get))
        }
    };
    // `u1x1` is one edit from `u1x0`..`u1x9`, `u0x1`..`u9x1`, `u10x1`..`u19x1`, ...
    let (one, lookups) = near(1, "u1x1").await;
    assert_eq!((one.len(), lookups), (50, 1));
    let (two, lookups) = near(2, "u1x1").await;
    assert_eq!(two, one, "the nearest words, in the same order");
    assert_eq!(
        lookups, 1,
        "no search at two edits once every place is taken"
    );
    // `needle` has no word one edit away: the search at two edits is made.
    let (_, lookups) = near(2, "needle").await;
    assert_eq!(lookups, 2);
}

/// A dataset of one row for each of `words`, its text the word, indexed.
async fn words_dataset(name: &str, words: &[String]) -> (crate::test_support::TempDir, Dataset) {
    let path = scratch(name);
    let schema = Arc::new(Schema::new(
        ["source_id", "root_id", "record_id", "searchable_text"]
            .into_iter()
            .map(|name| Field::new(name, DataType::Utf8, false))
            .collect::<Vec<_>>(),
    ));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["source"; words.len()])),
            Arc::new(StringArray::from(words.to_vec())),
            Arc::new(StringArray::from(vec!["record"; words.len()])),
            Arc::new(StringArray::from(
                words
                    .iter()
                    .map(|word| format!("{word} filler"))
                    .collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        path.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    index(&mut dataset, false).await;
    (path, dataset)
}

/// The words one edit from `term`, its first letter kept, that sort before
/// `before`, at most `most` of them.
fn one_edit(term: &str, before: &str, most: usize) -> Vec<String> {
    let mut words = Vec::new();
    for position in 1..term.chars().count() {
        for letter in 'a'..='y' {
            let mut word: Vec<char> = term.chars().collect();
            word[position] = letter;
            let word: String = word.into_iter().collect();
            if word != term && word.as_str() < before && !words.contains(&word) {
                words.push(word);
            }
        }
    }
    words.truncate(most);
    words
}

fn mask(rows: impl IntoIterator<Item = usize>) -> RowAddrMask {
    RowAddrMask::from_allowed(RowAddrTreeMap::from_iter(
        rows.into_iter().map(|row| row as u64),
    ))
}

/// The roots `term` finds at one edit among `eligible`, its full windows of near
/// words checked against `grant` (none: the grant admits every live row).
async fn fuzzy_roots(
    dataset: &Dataset,
    eligible: &RowAddrMask,
    grant: Option<(&RowAddrMask, usize)>,
    term: &str,
) -> Vec<String> {
    let indexes = dataset.load_indices().await.unwrap();
    let text = TextMatch {
        fuzzy: Some((Fuzziness::Edits(1), vec![default_tokenizer()], indexes)),
        ..TextMatch::default()
    };
    let rights = grant.map(|(rows, checks)| FuzzyRights {
        rows,
        predicate: None,
        checks: std::sync::atomic::AtomicUsize::new(checks),
    });
    let (rows, ..) =
        PreparedReader::lexical(dataset, eligible, None, term, &text, rights.as_ref(), LANE)
            .await
            .unwrap();
    rows.into_iter().map(|row| row.root).collect()
}

/// Near words that only rows the caller's grant does not admit hold give their
/// places to the next words: a caller who may read only the row of `zezra`
/// finds it at one edit from `zebra`, though sixty other words one edit away
/// sort before it. A caller whose grant admits every live row, under a request
/// filter or with deleted rows in the index, gets the fifty words before it, as
/// before, and so does one that may read a row of one of them, or whose checks
/// are spent.
#[tokio::test]
async fn near_words_of_unreadable_rows_leave_their_places_to_readable_ones() {
    use super::lexical::near_words;
    let mut words = one_edit("zebra", "zezra", 60);
    assert_eq!(words.len(), 60);
    words.push("zezra".into());
    let (_path, mut dataset) = words_dataset("fuzzy-readable", &words).await;
    let zezra = words.len() - 1;
    let only = mask([zezra]);
    let every = mask(0..words.len());

    assert_eq!(
        fuzzy_roots(&dataset, &only, Some((&only, FUZZY_CHECKS)), "zebra").await,
        ["zezra"]
    );
    // A grant of every row, narrowed by a request filter: the window is
    // checked against the grant, which holds its words, and kept.
    assert_eq!(
        fuzzy_roots(&dataset, &only, Some((&every, FUZZY_CHECKS)), "zebra").await,
        [] as [String; 0]
    );
    let found = fuzzy_roots(&dataset, &every, Some((&every, FUZZY_CHECKS)), "zebra").await;
    assert_eq!(found.len(), LIMIT);
    assert!(!found.contains(&"zezra".to_owned()));
    // A grant of one word of the window keeps it.
    let first = near_words(
        &dataset,
        None,
        "searchable_text",
        Fuzziness::Edits(1),
        &*default_tokenizer(),
        "zebra",
    )
    .await
    .unwrap();
    let row = words.iter().position(|word| *word == first[0]).unwrap();
    let partial = mask([row, zezra]);
    assert_eq!(
        fuzzy_roots(&dataset, &partial, Some((&partial, FUZZY_CHECKS)), "zebra").await,
        [first[0].clone()]
    );
    // Spent checks keep the window.
    assert_eq!(
        fuzzy_roots(&dataset, &only, Some((&only, 0)), "zebra").await,
        [] as [String; 0]
    );

    // The other sixty rows deleted, the index not rebuilt: no live row holds
    // their words, which keep their places for a grant of every live row.
    dataset.delete("root_id != 'zezra'").await.unwrap();
    assert_eq!(dataset.count_rows(None).await.unwrap(), 1);
    assert_eq!(
        fuzzy_roots(&dataset, &only, Some((&only, FUZZY_CHECKS)), "zebra").await,
        [] as [String; 0]
    );
}

/// At most three windows of near words are set aside for a term: past 150
/// words that no admitted row holds, the next fifty are kept.
#[tokio::test]
async fn at_most_three_windows_of_near_words_are_set_aside() {
    let mut words = one_edit("zebraquest", "zzbraquest", 300);
    assert!(words.len() > 200, "{}", words.len());
    words.push("zzbraquest".into());
    let (_path, dataset) = words_dataset("fuzzy-bound", &words).await;
    let only = mask([words.len() - 1]);
    let roots = fuzzy_roots(&dataset, &only, Some((&only, FUZZY_CHECKS)), "zebraquest").await;
    assert_eq!(roots, [] as [String; 0]);
}

/// Words rejected by `spelling` are remembered across window doublings so they
/// are checked once, and `window` stops at `FUZZY_MAX_WINDOW` on pathological
/// dictionaries where every near word is rejected.
#[tokio::test]
async fn near_words_skips_rejected_words_and_caps_window() {
    use super::lexical::{FUZZY_LOOKUPS, FUZZY_MAX_WINDOW, FUZZY_SPELLINGS, near_words};
    let term = "zbcdfghjklmnpqrtvwbcdfx";
    let alphabet: Vec<char> = "bcdfghjklmnpqrtvwx0123456789".chars().collect();
    let mut words = Vec::new();
    for pos in 1..term.len() - 1 {
        for &ch in &alphabet {
            let mut candidate: Vec<char> = term.chars().collect();
            if candidate[pos] != ch {
                candidate[pos] = ch;
                words.push(candidate.into_iter().collect::<String>());
            }
        }
    }
    for pos in 1..term.len() {
        for &ch in &alphabet {
            let mut candidate = String::with_capacity(term.len() + 1);
            candidate.push_str(&term[..pos]);
            candidate.push(ch);
            candidate.push_str(&term[pos..]);
            words.push(candidate);
        }
    }
    words.sort();
    words.dedup();
    words.truncate(FUZZY_MAX_WINDOW + 128);
    assert!(words.len() > FUZZY_MAX_WINDOW);
    let (_path, dataset) = words_dataset("fuzzy-rejected-cap", &words).await;

    // Reject all near words via stop words: window doubles 51->102->204->408->816->1024
    // (6 lookups) and each distinct word is spelled at most once (<= FUZZY_MAX_WINDOW).
    let reject_all = Analyzer {
        language: None,
        stop_words: Some(words.clone()),
        ..Analyzer::default()
    };
    let reject_all_tok = crate::excerpt::Tokenizers::default()
        .get(&reject_all)
        .unwrap();
    FUZZY_LOOKUPS.with(|c| c.set(0));
    FUZZY_SPELLINGS.with(|c| c.set(0));
    let found = near_words(
        &dataset,
        None,
        "searchable_text",
        Fuzziness::Edits(1),
        &*reject_all_tok,
        term,
    )
    .await
    .unwrap();
    assert!(found.is_empty());
    assert_eq!(FUZZY_LOOKUPS.with(std::cell::Cell::get), 6);
    assert_eq!(FUZZY_SPELLINGS.with(std::cell::Cell::get), FUZZY_MAX_WINDOW);

    // Reject the first 60 words only: window doubles 51->102->204 and returns the next 50
    // accepted words, checking each of the 110 words once (not 51 + 102 + 110).
    let reject_first = Analyzer {
        language: None,
        stop_words: Some(words[..60].to_vec()),
        ..Analyzer::default()
    };
    let reject_first_tok = crate::excerpt::Tokenizers::default()
        .get(&reject_first)
        .unwrap();
    FUZZY_LOOKUPS.with(|c| c.set(0));
    FUZZY_SPELLINGS.with(|c| c.set(0));
    let found = near_words(
        &dataset,
        None,
        "searchable_text",
        Fuzziness::Edits(1),
        &*reject_first_tok,
        term,
    )
    .await
    .unwrap();
    assert_eq!(found, words[60..110]);
    assert_eq!(FUZZY_LOOKUPS.with(std::cell::Cell::get), 3);
    assert_eq!(FUZZY_SPELLINGS.with(std::cell::Cell::get), 110);
}

/// The rows `term` finds at one edit among `eligible`, with their scores, and
/// the searches that checked a full window of near words.
async fn fuzzy_hits(
    dataset: &Dataset,
    eligible: &RowAddrMask,
    grant: Option<&RowAddrMask>,
    term: &str,
) -> (Vec<(String, u64)>, usize) {
    use super::lexical::FUZZY_HOLDS;
    let indexes = dataset.load_indices().await.unwrap();
    let text = TextMatch {
        fuzzy: Some((Fuzziness::Edits(1), vec![default_tokenizer()], indexes)),
        ..TextMatch::default()
    };
    let rights = grant.map(|rows| FuzzyRights {
        rows,
        predicate: None,
        checks: std::sync::atomic::AtomicUsize::new(FUZZY_CHECKS),
    });
    FUZZY_HOLDS.with(|count| count.set(0));
    let (rows, ..) =
        PreparedReader::lexical(dataset, eligible, None, term, &text, rights.as_ref(), LANE)
            .await
            .unwrap();
    let hits = rows
        .into_iter()
        .map(|row| (row.root, row.score.to_bits()))
        .collect();
    (hits, FUZZY_HOLDS.with(std::cell::Cell::get))
}

/// A caller whose grant admits every live row that holds a document is given
/// no rights to check near words against (`PreparedReader::every_content_row`): it
/// makes no check, and finds the rows and scores a check of its grant found,
/// with deleted rows and a state marker in the table and under a request filter.
#[tokio::test]
async fn a_grant_of_every_document_finds_without_checks_what_its_checks_found() {
    use arrow_array::cast::AsArray;
    use futures::TryStreamExt;

    let mut words = one_edit("zebra", "zezra", 60);
    words.push("zezra".into());
    let (_path, mut dataset) = words_dataset("fuzzy-every-document", &words).await;
    // A state marker as the writer keeps one beside a deleted document: no
    // reader, no text, a source no grant names. And two rows of a source whose
    // id `LIKE '__fyrr_state_%'` would take for one: `_` matches any character.
    let schema: Arc<Schema> = Arc::new(dataset.schema().into());
    let marker = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec![
                format!("{}marker", fyrr_core::connector::STATE_SOURCE_PREFIX),
                "abfyrr-state-x".into(),
                "abfyrr-state-x".into(),
            ])),
            Arc::new(StringArray::from(vec!["deleted", "logs-1", "logs-2"])),
            Arc::new(StringArray::from(vec!["state-deleted", "record", "record"])),
            Arc::new(StringArray::from(vec!["", "filler", "filler"])),
        ],
    )
    .unwrap();
    dataset
        .append(RecordBatchIterator::new(vec![Ok(marker)], schema), None)
        .await
        .unwrap();
    dataset
        .delete(&format!("root_id = '{}'", words[0]))
        .await
        .unwrap();
    // 61 rows of words, one deleted, the marker and the two rows of logs.
    assert_eq!(dataset.count_rows(None).await.unwrap(), 63);
    assert_eq!(super::authorization::content_rows(&dataset).await, Some(62));

    // The grant of every document as `rebuild_admission` builds it: the row ids
    // of the live rows that are no state marker.
    let mut scan = dataset.scan();
    scan.project(&[] as &[&str]).unwrap();
    scan.filter(&format!(
        "NOT starts_with(source_id, '{}')",
        fyrr_core::connector::STATE_SOURCE_PREFIX
    ))
    .unwrap()
    .with_row_id();
    let mut rows = RowAddrTreeMap::new();
    let mut admitted = 0u64;
    let mut stream = scan.try_into_stream().await.unwrap();
    while let Some(batch) = stream.try_next().await.unwrap() {
        let ids = batch["_rowid"].as_primitive::<arrow_array::types::UInt64Type>();
        for id in ids.values() {
            admitted += u64::from(rows.insert(*id));
        }
    }
    assert_eq!(
        Some(admitted),
        super::authorization::content_rows(&dataset).await
    );
    let documents = RowAddrMask::from_allowed(rows);
    let narrowed = mask(1..10);
    for eligible in [&documents, &narrowed] {
        let (checked, checks) = fuzzy_hits(&dataset, eligible, Some(&documents), "zebra").await;
        let (unchecked, none) = fuzzy_hits(&dataset, eligible, None, "zebra").await;
        assert!(checks > 0, "the grant's window was checked");
        assert_eq!(none, 0, "no check without rights");
        assert!(!checked.is_empty());
        assert_eq!(unchecked, checked);
    }
}

/// The content rows kept for a version are those of one namespace incarnation:
/// a namespace created again restarts its versions at 1.
#[test]
fn content_rows_are_kept_by_incarnation_and_version() {
    let mut cache = AuthorizationCache::default();
    let first = cache.content_rows("first", 1);
    first.set(Some(4)).unwrap();
    assert!(Arc::ptr_eq(&cache.content_rows("first", 1), &first));
    assert_eq!(cache.content_rows("first", 1).get(), Some(&Some(4)));
    cache.retain_content(|_, version| version == 2);
    assert_eq!(cache.content_rows("first", 1).get(), None);
    cache.content_rows("first", 1).set(Some(4)).unwrap();
    assert_eq!(cache.content_rows("second", 1).get(), None);
    assert_eq!(cache.content_rows("first", 2).get(), None);
}

/// On the production path, the first fuzzy query of a content version counts its
/// content rows, once for every worker, and a caller whose admission admits them
/// all makes no check of its near words. Run by
/// `dense_path::tools::tools_fuzzy_checks_follow_the_grant_on_storage` on a
/// namespace of two fixed sources: `docs`, with `zezra`, and `abfyrr-state-x`,
/// with sixty earlier words one edit from `zebra`, whose id `LIKE
/// '__fyrr_state_%'` would take for a state marker. A caller granted both makes
/// no check; one granted `docs` alone checks, and finds `zezra`.
#[tokio::test]
#[ignore = "real publication supplied by dense_path::tools"]
async fn fuzzy_checks_follow_the_grant_on_storage() {
    use super::authorization::CONTENT_COUNTS;
    use super::lexical::FUZZY_HOLDS;
    let path = std::env::var_os("FYRR_TEST_FUZZY_CONFIG").unwrap();
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let reader = PreparedReader::open(&config).await.unwrap();
    let mut args: QueryRequest = serde_json::from_value(
        serde_json::json!({"query": "zebra", "limit": 20, "output": "metadata"}),
    )
    .unwrap();
    args.members.query_fuzziness = Some(Fuzziness::Edits(1));
    // The lexical score tells a hit of the text lane from one of the vector lane.
    args.members.fields = Some(fyrr_core::mcp::ReturnFields {
        scores: true,
        ..Default::default()
    });
    let subject = |key: &str| {
        let mut subject = crate::auth::api_key(
            &config,
            &config.namespace.name,
            &std::env::var(key).unwrap(),
        )
        .unwrap();
        subject.identity = Some(reader.head.identity.clone());
        subject
    };
    let counted = || {
        let mut cache = reader.namespace.admission_cache.lock().unwrap();
        let rows = cache.content_rows(&reader.manifest.incarnation, reader.manifest.lance_version);
        rows.get().copied()
    };
    // Two workers of a full grant, bound one after the other: binding counts
    // no content rows, and their first fuzzy queries at once count them once.
    let mut workers = Vec::new();
    for _ in 0..2 {
        let mut worker = reader.request();
        worker
            .bind_subject(&subject("FYRR_TEST_FUZZY_FULL"), true)
            .await
            .unwrap();
        workers.push(worker);
    }
    assert_eq!(counted(), None, "binding counts no content rows");
    CONTENT_COUNTS.with(|count| count.set(0));
    FUZZY_HOLDS.with(|count| count.set(0));
    let [first, second] = &mut workers[..] else {
        unreachable!("two workers")
    };
    let (first, second) = tokio::join!(first.search(&args), second.search(&args));
    let roots = |output: &SearchOutput| {
        output
            .hits
            .iter()
            .map(|hit| hit.root_id.clone())
            .collect::<Vec<_>>()
    };
    assert_eq!(roots(&first.unwrap()), roots(&second.unwrap()));
    assert_eq!(CONTENT_COUNTS.with(std::cell::Cell::get), 1, "one count");
    assert_eq!(FUZZY_HOLDS.with(std::cell::Cell::get), 0);
    assert!(matches!(counted(), Some(Some(_))));
    for (key, every) in [
        ("FYRR_TEST_FUZZY_FULL", true),
        ("FYRR_TEST_FUZZY_PARTIAL", false),
    ] {
        let mut worker = reader.request();
        worker.bind_subject(&subject(key), true).await.unwrap();
        FUZZY_HOLDS.with(|count| count.set(0));
        let output = worker.search(&args).await.unwrap();
        let checks = FUZZY_HOLDS.with(std::cell::Cell::get);
        assert_eq!(worker.every_content_row().await, every, "{key}");
        let roots: Vec<&str> = output.hits.iter().map(|hit| hit.root_id.as_str()).collect();
        if every {
            assert_eq!(checks, 0, "{key}: {roots:?}");
        } else {
            assert!(checks > 0, "{key}: {roots:?}");
            assert_eq!(roots, ["zezra"], "{key}");
            assert!(output.hits[0].lexical_score.is_some(), "{key}: text lane");
        }
    }
    // The version's count served every later query.
    assert_eq!(CONTENT_COUNTS.with(std::cell::Cell::get), 1);
    // A refresh to a newer version drops the cache's cell of this one, while
    // queries pinned to this publication still run: they count no more.
    reader
        .namespace
        .admission_cache
        .lock()
        .unwrap()
        .retain_content(|_, version| version == reader.manifest.lance_version + 1);
    let mut worker = reader.request();
    worker
        .bind_subject(&subject("FYRR_TEST_FUZZY_FULL"), true)
        .await
        .unwrap();
    FUZZY_HOLDS.with(|count| count.set(0));
    worker.search(&args).await.unwrap();
    assert!(worker.every_content_row().await);
    assert_eq!(FUZZY_HOLDS.with(std::cell::Cell::get), 0);
    assert_eq!(
        CONTENT_COUNTS.with(std::cell::Cell::get),
        1,
        "counted again after the cache dropped the version"
    );
    // Fuzzy search opens via Lance's session index cache and rebinds to each
    // worker's mirror: worker B's fuzzy I/O never credits worker A's counters,
    // and FtsIndexCache pins no InvertedIndex handles outside Lance's cache.
    assert_eq!(reader.generation.publication.fts_indexes.opens(), 0);
    let mut worker_a = reader.request();
    let mut worker_b = reader.request();
    worker_a
        .bind_subject(&subject("FYRR_TEST_FUZZY_PARTIAL"), true)
        .await
        .unwrap();
    worker_b
        .bind_subject(&subject("FYRR_TEST_FUZZY_PARTIAL"), true)
        .await
        .unwrap();
    worker_a.search(&args).await.unwrap();
    worker_a.mirror.start_request(false);
    worker_b.mirror.start_request(false);
    worker_b.search(&args).await.unwrap();
    assert!(
        worker_b.mirror.counters().requests + worker_b.mirror.counters().hits > 0,
        "worker B should record its own fuzzy search reads"
    );
    assert_eq!(
        worker_a.mirror.counters(),
        Default::default(),
        "worker B's fuzzy reads must never credit worker A's mirror counters"
    );
}
