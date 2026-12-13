//! Native local Lance proofs for FTS correctness and index size.
//! Synthetic data only; real-S3 tests separately exercise storage and admission.
//! Pinned to the stable crates.io release, including its default data format.
#![deny(
    unreachable_pub,
    clippy::unwrap_used,
    clippy::cast_possible_truncation,
    clippy::manual_let_else,
    clippy::map_unwrap_or,
    clippy::semicolon_if_nothing_returned,
    clippy::ignored_unit_patterns,
    clippy::assigning_clones,
    clippy::format_push_string,
    clippy::items_after_statements
)]
#![allow(clippy::unwrap_used)] // Fixture setup failures are assertions.
#![allow(clippy::print_stdout)]
use arrow_array::{
    Array, ArrayRef, BooleanArray, FixedSizeBinaryArray, Float32Array, Float64Array, Int64Array,
    ListArray, RecordBatch, RecordBatchIterator, StringArray, TimestampMicrosecondArray,
    UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use lance::{
    Dataset,
    dataset::{
        WriteMode, WriteParams,
        scanner::{RowAddrMask, RowAddrTreeMap},
    },
    index::{DatasetIndexExt, DatasetIndexInternalExt},
};
use lance_index::{
    IndexType,
    metrics::NoOpMetricsCollector,
    optimize::OptimizeOptions,
    scalar::{
        FullTextSearchQuery, InvertedIndexParams,
        inverted::{
            DocumentGranularity, InvertedIndex, prepare_bm25_query,
            query::{
                BooleanQuery, FtsQuery, FtsSearchParams, MatchQuery, MultiMatchQuery, Occur,
                Operator, PhraseQuery, Tokens,
            },
            tokenizer::document_tokenizer::DocType,
        },
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Arc,
};

/// The repository root, read at run time: a path compiled into the test
/// executable would tie it to one checkout.
fn repo() -> PathBuf {
    let manifest = std::env::var_os("CARGO_MANIFEST_DIR")
        .expect("CARGO_MANIFEST_DIR: set by Cargo and scripts/ci-cases");
    Path::new(&manifest).join("../..").canonicalize().unwrap()
}

#[must_use]
struct TempDir(PathBuf);

impl std::ops::Deref for TempDir {
    type Target = Path;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl AsRef<std::ffi::OsStr> for TempDir {
    fn as_ref(&self) -> &std::ffi::OsStr {
        self.0.as_os_str()
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn directory(name: &str) -> TempDir {
    static SERIAL: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let parent = repo().join("target/lance-pin");
    std::fs::create_dir_all(&parent).unwrap();
    loop {
        let path = parent.join(format!(
            "{}-{name}-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap(),
            SERIAL.fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        ));
        match std::fs::create_dir(&path) {
            Ok(()) => return TempDir(path),
            Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(err) => panic!("create {}: {err}", path.display()),
        }
    }
}
async fn write(path: &Path, rows: &[(i64, String)], mode: WriteMode) -> Dataset {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("content", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
            Arc::new(StringArray::from_iter_values(
                rows.iter().map(|r| r.1.as_str()),
            )),
        ],
    )
    .unwrap();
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
async fn index(dataset: &mut Dataset, params: InvertedIndexParams, replace: bool) {
    dataset
        .create_index(
            &["content"],
            IndexType::Inverted,
            Some("fts".into()),
            &params,
            replace,
        )
        .await
        .unwrap();
}
async fn scores(
    dataset: &Dataset,
    query: FullTextSearchQuery,
    filter: Option<&str>,
) -> BTreeMap<i64, f32> {
    let mut scan = dataset.scan();
    scan.full_text_search(query).unwrap();
    if let Some(filter) = filter {
        scan.prefilter(true).filter(filter).unwrap();
    }
    let plan = scan.explain_plan(true).await.unwrap();
    assert!(
        plan.contains("MatchQuery") || plan.contains("PhraseQuery"),
        "native FTS plan required: {plan}"
    );
    let batch = scan.try_into_batch().await.unwrap();
    let ids = batch
        .column_by_name("id")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let scores = batch
        .column_by_name("_score")
        .unwrap()
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    ids.values()
        .iter()
        .copied()
        .zip(scores.values().iter().copied())
        .collect()
}
fn index_bytes(path: &Path) -> u64 {
    if path.is_file() {
        return path.metadata().unwrap().len();
    }
    std::fs::read_dir(path)
        .unwrap()
        .map(|entry| index_bytes(&entry.unwrap().path()))
        .sum()
}
fn bm25(n: f32, df: f32, total_tokens: f32) -> f32 {
    ((n - df + 0.5) / (df + 0.5) + 1.0).ln() * 2.2
        / (1.0 + 1.2 * (0.25 + 0.75 * 2.0 / (total_tokens / n)))
}

#[tokio::test]
async fn positionless_native_fts_and_saving() {
    let root = directory("positions");
    let rows = (0..1000)
        .map(|id| (id, "alpha beta gamma delta ".repeat(16)))
        .collect::<Vec<_>>();
    let mut without = write(&root.join("without.lance"), &rows, WriteMode::Create).await;
    assert_eq!(
        without.manifest().data_storage_format.version.to_string(),
        "2.2"
    );
    let mut with = write(&root.join("with.lance"), &rows, WriteMode::Create).await;
    index(
        &mut without,
        InvertedIndexParams::default().with_position(false),
        false,
    )
    .await;
    index(
        &mut with,
        InvertedIndexParams::default().with_position(true),
        false,
    )
    .await;
    let query = FullTextSearchQuery::new("alpha beta".into());
    let a = scores(&without, query.clone(), None).await;
    let b = scores(&with, query, None).await;
    assert_eq!(a.len(), 1000);
    assert_eq!(a, b);
    let phrase = FullTextSearchQuery::new_query(PhraseQuery::new("alpha beta".into()).into());
    assert_eq!(scores(&with, phrase.clone(), None).await.len(), 1000);
    let mut scan = without.scan();
    scan.full_text_search(phrase).unwrap();
    let error = scan
        .try_into_batch()
        .await
        .expect_err("positionless index must reject phrase search");
    assert!(error.to_string().to_lowercase().contains("position"));
    let no_bytes = index_bytes(&root.join("without.lance/_indices"));
    let yes_bytes = index_bytes(&root.join("with.lance/_indices"));
    assert!(no_bytes < yes_bytes);
    println!(
        "Synthetic 1000 rows: positionless={no_bytes} bytes; positional={yes_bytes} \
            bytes; saving={} bytes; 1000 identical BM25 results",
        yes_bytes - no_bytes
    );
}

/// The row ids of the rows a query finds, through a row mask as the reader
/// passes one.
async fn found_rows(
    dataset: &Dataset,
    query: FtsQuery,
    allowed: Option<&RowAddrTreeMap>,
) -> RowAddrTreeMap {
    let mut scan = dataset.scan();
    scan.prefilter(true).with_row_id();
    if let Some(allowed) = allowed {
        scan.with_row_id_prefilter(RowAddrMask::from_allowed(allowed.clone()));
    }
    scan.full_text_search(FullTextSearchQuery::new_query(query))
        .unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    batch["_rowid"]
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values()
        .iter()
        .copied()
        .collect()
}

/// Whether `text` holds `tokens` in order, each at most `slop` positions after
/// the position directly following the one before it: a brute-force reading of
/// a phrase over the stored text.
fn holds_phrase(text: &str, tokens: &[&str], slop: usize) -> bool {
    let words: Vec<&str> = text.split(' ').collect();
    let at =
        |token: &str| -> Vec<usize> { (0..words.len()).filter(|n| words[*n] == token).collect() };
    let mut ends = at(tokens[0]);
    for token in &tokens[1..] {
        ends = at(token)
            .into_iter()
            .filter(|p| ends.iter().any(|e| (e + 1..=e + 1 + slop).contains(p)))
            .collect();
    }
    !ends.is_empty()
}

/// A phrase condition: the rows a phrase query finds, as a row mask, are
/// exactly the rows whose stored text holds the tokens next to one another in
/// order (slop 0), for phrases of two and three tokens, a repeated token and
/// rows where the tokens recur out of order, on three segments and under
/// another row mask. A text ranking under that mask returns the true best ten
/// of the rows it keeps, each with the score it has without the mask. This is
/// how the reader narrows a request, for a text and a vector ranking alike.
///
/// A slop above 0 is not used: Lance finds only some of the rows that hold the
/// phrase (this test records that it does not find them all), so the reader
/// refuses it. This fails when Lance fixes it.
#[tokio::test]
async fn phrase_mask_narrows_a_ranking_to_the_true_top_10_on_three_segments_and_under_a_mask() {
    let (_root, dataset, texts) = segmented(
        "phrase",
        3000,
        &InvertedIndexParams::default().with_position(true),
    )
    .await;
    let outer = even_rows(&dataset).await;
    let ranking =
        FtsQuery::Match(MatchQuery::new("gamma delta".into()).with_column(Some("content".into())));
    let unmasked = found(&dataset, ranking.clone(), None, None).await;
    let phrase = |text: &str, slop: u32| {
        FtsQuery::Phrase(
            PhraseQuery::new(text.into())
                .with_column(Some("content".into()))
                .with_slop(slop),
        )
    };
    let ids_of = |text: &str, slop: usize, allowed: Option<&RowAddrTreeMap>| -> Vec<i64> {
        let tokens: Vec<&str> = text.split(' ').collect();
        texts
            .iter()
            .enumerate()
            .filter(|(id, row)| {
                holds_phrase(row, &tokens, slop) && (allowed.is_none() || id % 2 == 0)
            })
            .map(|(id, _)| i64::try_from(id).unwrap())
            .collect()
    };
    for text in [
        "alpha beta",
        "beta alpha",
        "alpha alpha",
        "alpha beta gamma",
        "alpha beta alpha",
        "gamma gamma gamma",
    ] {
        for allowed in [None, Some(&outer)] {
            let expected = ids_of(text, 0, allowed);
            assert!(expected.len() > 2, "the probe needs matches for {text}");
            let rows = found_rows(&dataset, phrase(text, 0), allowed).await;
            // Every row the phrase finds holds each of its tokens, so a match
            // query on the distinct tokens under the mask names the rows.
            let mut distinct: Vec<&str> = text.split(' ').collect();
            distinct.sort_unstable();
            distinct.dedup();
            let named = FtsQuery::Match(
                MatchQuery::new(distinct.join(" ")).with_column(Some("content".into())),
            );
            let named = found(&dataset, named, None, Some(&rows)).await;
            assert_eq!(
                named.keys().copied().collect::<Vec<_>>(),
                expected,
                "phrase {text}"
            );
            let every = found(&dataset, ranking.clone(), None, Some(&rows)).await;
            let top = found(&dataset, ranking.clone(), Some(10), Some(&rows)).await;
            assert!(every.keys().all(|id| expected.contains(id)));
            assert_true_top_10(&top, &every);
            for (id, score) in &every {
                assert!((unmasked[id] - score).abs() < 1e-6, "row {id}");
            }
        }
    }
    // The tokens recur out of order in some rows that the phrase does not find.
    assert!(
        texts
            .iter()
            .any(|row| row.contains("beta alpha") && !holds_phrase(row, &["alpha", "beta"], 0))
    );

    // A slop above 0 finds rows that hold the phrase and never one that does
    // not, but not all of them.
    let tokens = ["alpha", "beta", "gamma"];
    let truth = ids_of("alpha beta gamma", 1, None);
    let rows = found_rows(&dataset, phrase("alpha beta gamma", 1), None).await;
    let every = found(
        &dataset,
        FtsQuery::Match(MatchQuery::new(tokens.join(" ")).with_column(Some("content".into()))),
        None,
        Some(&rows),
    )
    .await;
    let got: Vec<i64> = every.keys().copied().collect();
    assert!(got.iter().all(|id| truth.contains(id)), "a false match");
    assert!(
        got.len() < truth.len(),
        "Lance finds all {} rows now: allow a slop",
        truth.len()
    );
}

#[tokio::test]
async fn bm25_global_statistics_deletions_merge_and_rebuild() {
    let root = directory("statistics");
    let visible = vec![
        (0, "needle filler".into()),
        (1, "filler filler".into()),
        (2, "needle filler filler filler".into()),
    ];
    let mut rows = visible.clone();
    rows.extend((3..7).map(|id| (id, "needle filler".into())));
    let path = root.join("global.lance");
    let mut global = write(&path, &rows, WriteMode::Create).await;
    index(
        &mut global,
        InvertedIndexParams::default().with_position(false),
        false,
    )
    .await;
    let extra = (7..10)
        .map(|id| (id, "needle filler".into()))
        .collect::<Vec<_>>();
    global = write(&path, &extra, WriteMode::Append).await;
    global
        .optimize_indices(&OptimizeOptions::append())
        .await
        .unwrap();
    assert_eq!(global.load_indices().await.unwrap().len(), 2);
    let q = FullTextSearchQuery::new("needle".into());
    let all = scores(&global, q.clone(), None).await;
    let filtered = scores(&global, q.clone(), Some("id < 3")).await;
    assert_eq!(filtered.len(), 2);
    assert_eq!(filtered[&0], all[&0]);
    assert_eq!(filtered[&2], all[&2]);
    assert!((filtered[&0] - bm25(10.0, 9.0, 22.0)).abs() < 1e-5);
    let mut isolated = write(&root.join("isolated.lance"), &visible, WriteMode::Create).await;
    index(
        &mut isolated,
        InvertedIndexParams::default().with_position(false),
        false,
    )
    .await;
    let isolated_scores = scores(&isolated, q.clone(), None).await;
    assert!(
        (isolated_scores[&0] - filtered[&0]).abs() > 0.01,
        "hidden rows must affect BM25"
    );
    global.delete("id = 3 OR id = 7").await.unwrap();
    let deleted = scores(&global, q.clone(), Some("id < 3")).await;
    assert_eq!(deleted, filtered, "deleted rows still count before merge");
    global
        .optimize_indices(&OptimizeOptions::merge(2))
        .await
        .unwrap();
    assert_eq!(global.load_indices().await.unwrap().len(), 1);
    let merged = scores(&global, q, Some("id < 3")).await;
    assert_eq!(
        merged, deleted,
        "ordinary segment merge retains deleted-row statistics on this pin"
    );
    let stats: serde_json::Value =
        serde_json::from_str(&global.index_statistics("fts").await.unwrap()).unwrap();
    assert_eq!(stats["segments"][0]["num_docs"], 10);
    assert_eq!(stats["num_indexed_rows"], 8);
    index(
        &mut global,
        InvertedIndexParams::default().with_position(false),
        true,
    )
    .await;
    let rebuilt = scores(
        &global,
        FullTextSearchQuery::new("needle".into()),
        Some("id < 3"),
    )
    .await;
    assert!(
        (rebuilt[&0] - bm25(8.0, 7.0, 18.0)).abs() < 1e-5,
        "full rebuild drops deleted rows from statistics"
    );
    let stats: serde_json::Value =
        serde_json::from_str(&global.index_statistics("fts").await.unwrap()).unwrap();
    assert_eq!(stats["segments"][0]["num_docs"], 8);
    println!(
        "doc 0 scores: global/prefilter={} isolated={} deleted={} merged={} rebuilt={}; \
            prefilter returned only ids 0,2; merge retained 10 statistical docs / 8 live \
            rows; rebuild counts 8",
        filtered[&0], isolated_scores[&0], deleted[&0], merged[&0], rebuilt[&0]
    );
}

/// An append and a merge cut the rows they index with the stop words the index
/// was created with: `the`, which Lance's default English list removes, is a
/// token of every row, and `needle`, the one stop word here, of none. A row of
/// `needle the hay` so has two tokens, and the score of `the` counts them.
#[tokio::test]
async fn custom_stop_words_survive_an_append_and_a_merge() {
    let root = directory("stop-words");
    let path = root.join("rows.lance");
    let row = |id| [(id, "needle the hay".to_owned())];
    let analyzer = fyrr_core::attributes::analyzer::Analyzer {
        stop_words: Some(vec!["needle".into()]),
        ..Default::default()
    };
    let mut dataset = write(&path, &row(0), WriteMode::Create).await;
    index(
        &mut dataset,
        fyrr_reader::analyzer_params(&analyzer).unwrap(),
        false,
    )
    .await;
    dataset = write(&path, &row(1), WriteMode::Append).await;
    for (options, segments) in [
        (OptimizeOptions::append(), 2),
        (OptimizeOptions::merge(usize::MAX), 1),
    ] {
        dataset.optimize_indices(&options).await.unwrap();
        assert_eq!(dataset.load_indices().await.unwrap().len(), segments);
        let found = scores(&dataset, FullTextSearchQuery::new("the".into()), None).await;
        assert_eq!(found.keys().copied().collect::<Vec<_>>(), [0, 1]);
        for score in found.values() {
            assert!((score - bm25(2.0, 2.0, 4.0)).abs() < 1e-5, "{found:?}");
        }
        let stopped = scores(&dataset, FullTextSearchQuery::new("needle".into()), None).await;
        assert!(stopped.is_empty(), "{stopped:?}");
    }
}

#[tokio::test]
async fn configurable_max_token_length_default_40_and_override_128() {
    let root = directory("token-length");
    let rows = [39, 40, 41, 127, 128, 129].map(|n| (n as i64, format!("a{}", "1".repeat(n - 1))));
    let mut dataset = write(&root.join("tokens.lance"), &rows, WriteMode::Create).await;
    index(
        &mut dataset,
        InvertedIndexParams::default().with_position(false),
        false,
    )
    .await;
    for (n, token) in &rows {
        let result = scores(&dataset, FullTextSearchQuery::new(token.clone()), None).await;
        assert_eq!(
            result.len(),
            usize::from(*n < 40),
            "default token length {n}"
        );
        if *n < 40 {
            assert!(result.contains_key(n));
        }
    }
    index(
        &mut dataset,
        InvertedIndexParams::default()
            .with_position(false)
            .max_token_length(Some(128)),
        true,
    )
    .await;
    for (n, token) in &rows {
        let result = scores(&dataset, FullTextSearchQuery::new(token.clone()), None).await;
        assert_eq!(
            result.len(),
            usize::from(*n < 128),
            "override token length {n}"
        );
        if *n < 128 {
            assert!(result.contains_key(n));
        }
    }
    println!(
        "native indexed boundary hits: default 40 => 39 only; rebuilt override 128 => \
            39,40,41,127; lengths 128,129 dropped (exclusive byte bound)"
    );
}

/// A tokenizer's probes: each query with the ids of the rows it hits.
type Hits<'a> = &'a [(&'a str, &'a [i64])];

/// How the Unicode word tokenizer (Lance's `icu`) cuts Chinese and Japanese
/// text, against the `simple` tokenizer, which takes a run of such characters
/// as one token. Stemming and stop words are off, so that only the
/// segmentation decides the hits. The tokenizer finds words by a dictionary
/// that ships with Lance: `北京` and `天安门`, `東京` are words, and `北`, `東`
/// and `京` alone are not tokens of the texts that hold them.
#[tokio::test]
async fn unicode_word_tokenizer_segments_chinese_and_japanese_by_dictionary() {
    let root = directory("unicode-tokens");
    let rows: Vec<(i64, String)> = [
        (0, "我爱北京天安门"),
        (1, "私は東京に住んでいます"),
        (2, "Hello World"),
    ]
    .map(|(id, text)| (id, text.to_owned()))
    .into();
    let mut dataset = write(&root.join("cjk.lance"), &rows, WriteMode::Create).await;
    // (tokenizer, [(query, ids of the rows that hit)])
    let probes: [(&str, Hits); 2] = [
        (
            "simple",
            &[
                ("我爱北京天安门", &[0]),
                ("北京", &[]),
                ("私は東京に住んでいます", &[1]),
                ("東京", &[]),
                ("hello", &[2]),
            ],
        ),
        (
            "icu",
            &[
                ("北京", &[0]),
                ("天安门", &[0]),
                ("北", &[]),
                ("東京", &[1]),
                ("東", &[]),
                ("京", &[]),
                ("hello", &[2]),
            ],
        ),
    ];
    for (tokenizer, queries) in probes {
        let params = InvertedIndexParams::default()
            .base_tokenizer(tokenizer.into())
            .with_position(false)
            .stem(false)
            .remove_stop_words(false);
        index(&mut dataset, params, true).await;
        for (query, hits) in queries {
            let found: Vec<i64> = scores(&dataset, FullTextSearchQuery::new((*query).into()), None)
                .await
                .into_keys()
                .collect();
            assert_eq!(found, *hits, "{tokenizer}: {query}");
        }
    }
}

/// Every language the settings offer has a stemmer and a stop-word list in the
/// pinned Lance and is listed in `docs/tuning.md`. A language that a newer Lance
/// adds is not offered until it is added here.
#[test]
fn every_language_the_settings_offer_has_a_stemmer_and_stop_words_and_is_documented() {
    use fyrr_core::attributes::analyzer::Language;
    use lance_index::scalar::inverted::tokenizer::Language as Lance;
    let _: fn(Lance) = |language| match language {
        Lance::Arabic
        | Lance::Danish
        | Lance::Dutch
        | Lance::English
        | Lance::Finnish
        | Lance::French
        | Lance::German
        | Lance::Greek
        | Lance::Hungarian
        | Lance::Italian
        | Lance::Norwegian
        | Lance::Portuguese
        | Lance::Romanian
        | Lance::Russian
        | Lance::Spanish
        | Lance::Swedish
        | Lance::Tamil
        | Lance::Turkish => {}
    };
    let docs = std::fs::read_to_string(repo().join("docs/tuning.md")).unwrap();
    for language in Language::ALL {
        let params = InvertedIndexParams::default()
            .language(language.lance_name())
            .unwrap()
            .stem(true)
            .remove_stop_words(true);
        params.build().unwrap();
        let name = serde_json::to_value(language).unwrap();
        assert!(
            docs.contains(&format!("`{}`", name.as_str().unwrap())),
            "{name} is not in docs/tuning.md"
        );
    }
}

/// The attribute types a schema offers: a scalar column and an array column of
/// each element type, with the index kind `AttributeType` names, answer the
/// filters the reader compiles (`=`, `array_has`, `array_has_any`,
/// `array_has_all` and their negations) from that index. An element type
/// that fails here must not be offered.
#[tokio::test]
async fn every_offered_attribute_type_has_an_index_that_answers_its_filters() {
    use fyrr_core::attributes::{AttributeType, ElementType};
    // A new element type is not offered until it is tested here.
    let _: fn(ElementType) = |element| match element {
        ElementType::String
        | ElementType::Int
        | ElementType::Float
        | ElementType::Bool
        | ElementType::Datetime
        | ElementType::Uint
        | ElementType::Uuid => {}
    };
    // Two values of each element type, with the SQL literal of each.
    let literals = |a: &str, b: &str| [a.to_owned(), b.to_owned()];
    let samples: Vec<(ElementType, ArrayRef, [String; 2])> = vec![
        (
            ElementType::String,
            Arc::new(StringArray::from(vec!["a", "b"])),
            literals("'a'", "'b'"),
        ),
        (
            ElementType::Int,
            Arc::new(Int64Array::from(vec![-1, 2])),
            literals("-1", "2"),
        ),
        (
            ElementType::Uint,
            Arc::new(UInt64Array::from(vec![1, u64::MAX])),
            literals(
                "CAST(1 AS BIGINT UNSIGNED)",
                &format!("CAST({} AS BIGINT UNSIGNED)", u64::MAX),
            ),
        ),
        (
            ElementType::Float,
            Arc::new(Float64Array::from(vec![0.5, 1.5])),
            literals("0.5", "1.5"),
        ),
        (
            ElementType::Bool,
            Arc::new(BooleanArray::from(vec![true, false])),
            literals("true", "false"),
        ),
        (
            ElementType::Datetime,
            Arc::new(
                // 1970-01-01T00:00:01Z and 9999-12-31T00:00:00Z, which a
                // nanosecond timestamp cannot hold.
                TimestampMicrosecondArray::from(vec![1_000_000, 253_402_214_400_000_000])
                    .with_timezone("UTC"),
            ),
            literals(
                "timestamp(6) '1970-01-01 00:00:01.000000'",
                "timestamp(6) '9999-12-31 00:00:00.000000'",
            ),
        ),
        (
            ElementType::Uuid,
            Arc::new(
                FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2; 16]].into_iter()).unwrap(),
            ),
            [
                format!("arrow_cast(X'{}', 'FixedSizeBinary(16)')", "01".repeat(16)),
                format!("arrow_cast(X'{}', 'FixedSizeBinary(16)')", "02".repeat(16)),
            ],
        ),
    ];
    let take = |values: &ArrayRef, rows: Vec<Option<u32>>| {
        arrow_select::take::take(values.as_ref(), &UInt32Array::from(rows), None).unwrap()
    };
    let (mut fields, mut columns) = (Vec::new(), Vec::new());
    for (element, pair, _) in &samples {
        let name = format!("{element:?}").to_lowercase();
        // One value per row: a, b, b, a and none.
        fields.push(Field::new(
            format!("one_{name}"),
            element.scalar().arrow_type(),
            true,
        ));
        columns.push(take(pair, vec![Some(0), Some(1), Some(1), Some(0), None]));
        // The array of each row: [a, b], [b], [a], [] and none.
        let kind = AttributeType::Array(*element);
        fields.push(Field::new(format!("many_{name}"), kind.arrow_type(), true));
        let list = ListArray::new(
            Arc::new(Field::new("item", pair.data_type().clone(), false)),
            OffsetBuffer::from_lengths([2, 1, 1, 0, 0]),
            take(pair, vec![Some(0), Some(1), Some(1), Some(0)]),
            Some(NullBuffer::from(vec![true, true, true, true, false])),
        );
        assert_eq!(list.data_type(), &kind.arrow_type());
        columns.push(Arc::new(list));
    }
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(schema.clone(), columns).unwrap();
    let root = directory("attribute-types");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.join("types.lance").to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    for (element, _, _) in &samples {
        let name = format!("{element:?}").to_lowercase();
        for (column, kind) in [
            (format!("one_{name}"), element.scalar()),
            (format!("many_{name}"), AttributeType::Array(*element)),
        ] {
            let index = match kind.index_kind(Default::default()).unwrap() {
                "bitmap" => IndexType::Bitmap,
                "label_list" => IndexType::LabelList,
                _ => IndexType::BTree,
            };
            dataset
                .create_index(
                    &[column.as_str()],
                    index,
                    Some(format!("{column}_idx")),
                    &lance_index::scalar::ScalarIndexParams::default(),
                    false,
                )
                .await
                .unwrap_or_else(|error| panic!("{column}: {error}"));
        }
    }
    // Every filter of every type runs; the failures are reported together.
    let mut failures = Vec::new();
    for (element, _, [a, b]) in &samples {
        let name = format!("{element:?}").to_lowercase();
        let (one, many) = (format!("one_{name}"), format!("many_{name}"));
        // Rows that hold `a`: 0 and 3 of the scalar; 0 and 2 of the array.
        for (filter, rows, indexed) in [
            (format!("{one} = {a}"), 2, true),
            (format!("{one} IN ({a},{b})"), 4, true),
            (format!("array_has({many},{a})"), 2, true),
            (format!("NOT array_has({many},{a})"), 2, false),
            (format!("array_has_any({many},[{a},{b}])"), 3, true),
            (format!("array_has_all({many},[{a},{b}])"), 1, true),
            (format!("NOT array_has_any({many},[{b}])"), 2, false),
        ] {
            let mut scan = dataset.scan();
            let outcome = async {
                scan.filter(&filter).map_err(|e| e.to_string())?;
                let plan = scan.explain_plan(true).await.map_err(|e| e.to_string())?;
                let found = scan.count_rows().await.map_err(|e| e.to_string())?;
                if found != rows {
                    return Err(format!("{found} rows, not {rows}"));
                }
                if indexed && !plan.contains("ScalarIndexQuery") {
                    return Err(format!("not answered by its index: {plan}"));
                }
                Ok(())
            }
            .await;
            if let Err(error) = outcome {
                failures.push(format!("{filter}: {error}"));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The string filters of `filter`: a prefix is answered from a B-tree, a
/// substring and an expression with a literal of three characters from an
/// n-gram index, and the rest, the negations and the short patterns, by a scan
/// that returns the same rows as the index would. A column that has both
/// indexes is held to its rows only: Lance may scan it.
#[tokio::test]
async fn string_filters_use_the_btree_and_the_ngram_index_where_they_can() {
    let kinds = ["alpha", "bravo", "charlie"];
    let names: Vec<Option<String>> = (0..200)
        .map(|row| Some(format!("item-{row:04}-{}", kinds[row % 3])))
        .chain([None])
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("name", DataType::Utf8, true),
        Field::new("text", DataType::Utf8, true),
        Field::new("both", DataType::Utf8, true),
    ]));
    let column = || Arc::new(StringArray::from(names.clone())) as ArrayRef;
    let batch = RecordBatch::try_new(schema.clone(), vec![column(), column(), column()]).unwrap();
    let root = directory("string-filters");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.join("strings.lance").to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    for (column, kind, index) in [
        ("name", IndexType::BTree, "name_idx"),
        ("text", IndexType::NGram, "text_idx"),
        ("both", IndexType::BTree, "both_btree_idx"),
        ("both", IndexType::NGram, "both_ngram_idx"),
    ] {
        dataset
            .create_index(
                &[column],
                kind,
                Some(index.to_owned()),
                &lance_index::scalar::ScalarIndexParams::default(),
                false,
            )
            .await
            .unwrap();
    }
    let mut failures = Vec::new();
    for (filter, rows, indexed) in [
        ("starts_with(both,'item-001')", 10, None),
        ("contains(both,'bravo')", 67, None),
        (r"regexp_like(both,'(?-m)^item-001\d-alpha$','m')", 3, None),
        ("starts_with(name,'item-00')", 100, Some(true)),
        ("starts_with(name,'item-001')", 10, Some(true)),
        ("contains(text,'bravo')", 67, Some(true)),
        (
            r"regexp_like(text,'(?-m)^item-001\d-alpha$','m')",
            3,
            Some(true),
        ),
        ("regexp_like(text,'(?-m)r.vo','m')", 67, Some(false)),
        ("contains(text,'ra')", 67, Some(false)),
        ("NOT starts_with(name,'item-00')", 100, Some(false)),
        ("NOT contains(text,'bravo')", 133, Some(false)),
        (
            r"NOT regexp_like(text,'(?-m)^item-001\d-alpha$','m')",
            197,
            Some(false),
        ),
    ] {
        let mut scan = dataset.scan();
        let outcome = async {
            scan.filter(filter).map_err(|e| e.to_string())?;
            let plan = scan.explain_plan(true).await.map_err(|e| e.to_string())?;
            let found = scan.count_rows().await.map_err(|e| e.to_string())?;
            if found != rows {
                return Err(format!("{found} rows, not {rows}"));
            }
            if indexed.is_some_and(|indexed| plan.contains("ScalarIndexQuery") != indexed) {
                return Err(format!("indexed is not {indexed:?}: {plan}"));
            }
            Ok(())
        }
        .await;
        if let Err(error) = outcome {
            failures.push(format!("{filter}: {error}"));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The `_distance` of a stored vector under each metric is the one the
/// namespace documents, on both element types the namespace may store: one
/// minus the cosine similarity, the squared Euclidean distance, and one minus
/// the dot product. The rescoring and the recall sample rank by it.
#[tokio::test]
async fn flat_distance_of_each_metric_on_both_element_types() {
    use arrow_array::{FixedSizeListArray, Float16Array, types::Float16Type, types::Float32Type};
    use lance_index::vector::flat::compute_distance;
    use lance_linalg::distance::DistanceType;
    const DIM: i32 = 8;
    let rows: Vec<Vec<f32>> = (0..4)
        .map(|r| {
            (0..DIM as usize)
                .map(|d| ((r * 3 + d * 5) % 7) as f32 - 2.5)
                .collect()
        })
        .collect();
    let query: Vec<f32> = (0..DIM as usize).map(|d| (d % 3) as f32 - 0.5).collect();
    let dot = |a: &[f32], b: &[f32]| a.iter().zip(b).map(|(x, y)| x * y).sum::<f32>();
    let expected = |metric: DistanceType, row: &[f32]| match metric {
        DistanceType::Cosine => {
            1.0 - dot(&query, row) / (dot(&query, &query) * dot(row, row)).sqrt()
        }
        DistanceType::L2 => query.iter().zip(row).map(|(q, r)| (q - r).powi(2)).sum(),
        DistanceType::Dot => 1.0 - dot(&query, row),
        _ => unreachable!(),
    };
    for half in [true, false] {
        let vectors: ArrayRef = if half {
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
                    rows.iter()
                        .map(|r| Some(r.iter().map(|v| Some(half::f16::from_f32(*v))))),
                    DIM,
                ),
            )
        } else {
            Arc::new(
                FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                    rows.iter().map(|r| Some(r.iter().map(|v| Some(*v)))),
                    DIM,
                ),
            )
        };
        let key: ArrayRef = if half {
            Arc::new(Float16Array::from_iter_values(
                query.iter().map(|v| half::f16::from_f32(*v)),
            ))
        } else {
            Arc::new(Float32Array::from(query.clone()))
        };
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vector",
            vectors.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema, vec![vectors]).unwrap();
        for metric in [DistanceType::Cosine, DistanceType::L2, DistanceType::Dot] {
            let scored = compute_distance(key.clone(), metric, "vector", batch.clone())
                .await
                .unwrap();
            let distances = scored
                .column_by_name("_distance")
                .unwrap()
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap();
            for (row, values) in rows.iter().enumerate() {
                let want = expected(metric, values);
                assert!(
                    (distances.value(row) - want).abs() < 1e-3,
                    "{metric} half={half} row {row}: {} is not {want}",
                    distances.value(row)
                );
            }
        }
    }
}

/// Rows of three to eight words of a small vocabulary, written in three parts
/// that the inverted index covers as three segments.
async fn segmented(
    name: &str,
    rows: i64,
    params: &InvertedIndexParams,
) -> (TempDir, Dataset, Vec<String>) {
    const WORDS: [&str; 8] = [
        "alpha", "beta", "gamma", "delta", "omega", "sigma", "kappa", "theta",
    ];
    let mut state = 0x2545_f491_4f6c_dd1d_u64;
    let texts: Vec<String> = (0..rows)
        .map(|n| {
            (0..3 + n % 6)
                .map(|_| {
                    state ^= state << 13;
                    state ^= state >> 7;
                    state ^= state << 17;
                    WORDS[usize::try_from(state % 8).unwrap()]
                })
                .collect::<Vec<_>>()
                .join(" ")
        })
        .collect();
    let root = directory(name);
    let path = root.join("segments.lance");
    let rows_of = |range: std::ops::Range<usize>| -> Vec<(i64, String)> {
        range
            .map(|n| (i64::try_from(n).unwrap(), texts[n].clone()))
            .collect()
    };
    let third = texts.len() / 3;
    let mut dataset = write(&path, &rows_of(0..third), WriteMode::Create).await;
    index(&mut dataset, params.clone(), false).await;
    for range in [third..2 * third, 2 * third..texts.len()] {
        dataset = write(&path, &rows_of(range), WriteMode::Append).await;
        dataset
            .optimize_indices(&OptimizeOptions::append())
            .await
            .unwrap();
    }
    assert_eq!(dataset.load_indices().await.unwrap().len(), 3);
    (root, dataset, texts)
}
/// The score of every row `query` finds, the best `limit` of them, through a
/// row mask as the reader passes one.
async fn found(
    dataset: &Dataset,
    query: FtsQuery,
    limit: Option<i64>,
    allowed: Option<&RowAddrTreeMap>,
) -> BTreeMap<i64, f32> {
    let mut scan = dataset.scan();
    scan.prefilter(true).with_row_id();
    if let Some(allowed) = allowed {
        scan.with_row_id_prefilter(RowAddrMask::from_allowed(allowed.clone()));
    }
    scan.full_text_search(FullTextSearchQuery::new_query(query).limit(limit))
        .unwrap();
    let batch = scan.try_into_batch().await.unwrap();
    let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
    let scores = batch["_score"]
        .as_any()
        .downcast_ref::<Float32Array>()
        .unwrap();
    ids.values()
        .iter()
        .copied()
        .zip(scores.values().iter().copied())
        .collect()
}
/// The row ids of the rows with an even `id`.
async fn even_rows(dataset: &Dataset) -> RowAddrTreeMap {
    let mut scan = dataset.scan();
    scan.project(&["id"]).unwrap().with_row_id();
    let batch = scan.try_into_batch().await.unwrap();
    let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
    let rows = batch["_rowid"]
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    ids.values()
        .iter()
        .zip(rows.values())
        .filter(|(id, _)| *id % 2 == 0)
        .map(|(_, row)| *row)
        .collect()
}
/// The best ten of the rows a query finds are those an unlimited search ranks
/// first: the same ten scores, and the same score for each row.
fn assert_true_top_10(top: &BTreeMap<i64, f32>, every: &BTreeMap<i64, f32>) {
    let mut ranked: Vec<f32> = every.values().copied().collect();
    ranked.sort_by(|a, b| b.total_cmp(a));
    let mut best: Vec<f32> = top.values().copied().collect();
    best.sort_by(|a, b| b.total_cmp(a));
    assert_eq!(best.len(), 10.min(every.len()));
    assert_eq!(best, ranked[..best.len()]);
    for (id, score) in top {
        assert!((every[id] - score).abs() < 1e-6, "row {id}");
    }
}

#[tokio::test]
async fn all_terms_and_prefix_queries_return_the_true_top_10_on_three_segments_and_under_a_mask() {
    let tokens = |text: &str| text.split(' ').map(str::to_owned).collect::<Vec<_>>();
    let (_root, dataset, texts) = segmented(
        "all-terms",
        900,
        &InvertedIndexParams::default().with_position(false),
    )
    .await;
    let mask = even_rows(&dataset).await;
    let terms = "alpha beta";
    let holds_all: Vec<i64> = texts
        .iter()
        .enumerate()
        .filter(|(_, text)| tokens(terms).iter().all(|term| tokens(text).contains(term)))
        .map(|(id, _)| i64::try_from(id).unwrap())
        .collect();
    assert!(holds_all.len() > 100, "the probe needs many matches");
    let all = || MatchQuery::new(terms.into()).with_column(Some("content".into()));
    // A match query that needs every term, and the boolean query of one match
    // per term that must hold: both find the rows with all terms, and their
    // best ten are the best ten of an unlimited search.
    let queries = [
        FtsQuery::Match(all().with_operator(Operator::And)),
        FtsQuery::Boolean(BooleanQuery::new(tokens(terms).into_iter().map(|term| {
            (
                Occur::Must,
                FtsQuery::Match(MatchQuery::new(term).with_column(Some("content".into()))),
            )
        }))),
    ];
    for query in &queries {
        for allowed in [None, Some(&mask)] {
            let every = found(&dataset, query.clone(), None, allowed).await;
            let expected: Vec<i64> = holds_all
                .iter()
                .copied()
                .filter(|id| allowed.is_none() || id % 2 == 0)
                .collect();
            assert_eq!(every.keys().copied().collect::<Vec<_>>(), expected);
            let top = found(&dataset, query.clone(), Some(10), allowed).await;
            assert_true_top_10(&top, &every);
        }
    }
    // The match query without the operator finds a row with any term.
    let any = found(&dataset, FtsQuery::Match(all()), None, None).await;
    assert!(any.len() > holds_all.len());

    // An AND match query on an index of n-grams needs every n-gram of the text:
    // of the starts of a value, the values that start with the text (or with its
    // first 16 characters, the longest n-gram); of every n-gram, the values
    // that hold each of them anywhere. The unindexed rows follow the same rule,
    // and a text shorter than an n-gram finds nothing.
    for prefix_only in [true, false] {
        let (root, dataset, mut texts) = segmented(
            &format!("ngram-{prefix_only}"),
            900,
            &InvertedIndexParams::default()
                .base_tokenizer("ngram".into())
                .ngram_min_length(3)
                .ngram_max_length(16)
                .ngram_prefix_only(prefix_only)
                .stem(false)
                .remove_stop_words(false)
                .ascii_folding(false)
                .with_position(false),
        )
        .await;
        drop(dataset);
        let tail: Vec<(i64, String)> = [
            "alpha beta",
            "beta alpha be",
            "alpha beta gamma delta omega",
            "alpine be",
            "Älpha beta",
        ]
        .into_iter()
        .zip(900..)
        .map(|(text, id)| (id, text.to_owned()))
        .collect();
        texts.extend(tail.iter().map(|(_, text)| text.clone()));
        let path = root.join("segments.lance");
        let dataset = write(&path, &tail, WriteMode::Append).await;
        let holds = |text: &str, query: &str| -> bool {
            let chars: Vec<char> = query.chars().collect();
            let mut grams = (0..chars.len())
                .flat_map(|at| (3..=16).map(move |length| (at, at + length)))
                .filter(|(at, end)| *end <= chars.len() && (!prefix_only || *at == 0))
                .map(|(at, end)| chars[at..end].iter().collect::<String>());
            if prefix_only {
                grams.all(|gram| text.starts_with(&gram))
            } else {
                grams.all(|gram| text.contains(&gram))
            }
        };
        for query in ["alpha be", "älpha", "alpha beta gamma delta omega", "sigma"] {
            let matching = FtsQuery::Match(
                MatchQuery::new(query.into())
                    .with_column(Some("content".into()))
                    .with_operator(Operator::And),
            );
            let every = found(&dataset, matching.clone(), None, None).await;
            let expected: Vec<i64> = texts
                .iter()
                .enumerate()
                .filter(|(_, text)| holds(&text.to_lowercase(), query))
                .map(|(id, _)| i64::try_from(id).unwrap())
                .collect();
            assert!(!expected.is_empty(), "{query}");
            assert_eq!(
                every.keys().copied().collect::<Vec<_>>(),
                expected,
                "{query} prefix_only {prefix_only}"
            );
            let top = found(&dataset, matching, Some(10), None).await;
            assert_true_top_10(&top, &every);
        }
        let short = FtsQuery::Match(
            MatchQuery::new("al".into())
                .with_column(Some("content".into()))
                .with_operator(Operator::And),
        );
        assert!(found(&dataset, short, None, None).await.is_empty());
    }
}

/// A table of `id`, a string column `title`, a string column `body` and a
/// string array column `tags`, written in three parts that each text index
/// covers as one segment.
async fn attributes(name: &str, rows: i64) -> (TempDir, Dataset, Vec<[String; 2]>) {
    const WORDS: [&str; 8] = [
        "alpha", "beta", "gamma", "delta", "omega", "sigma", "kappa", "theta",
    ];
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut text = |words: i64| -> String {
        (0..words)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                WORDS[usize::try_from(state % 8).unwrap()]
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let texts: Vec<[String; 2]> = (0..rows)
        .map(|n| [text(1 + n % 3), text(3 + n % 6)])
        .collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("title", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, false),
    ]));
    let root = directory(name);
    let path = root.join("attributes.lance");
    let part = |range: std::ops::Range<usize>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    range.clone().map(|n| i64::try_from(n).unwrap()),
                )),
                Arc::new(StringArray::from_iter_values(
                    range.clone().map(|n| texts[n][0].as_str()),
                )),
                Arc::new(StringArray::from_iter_values(
                    range.map(|n| texts[n][1].as_str()),
                )),
            ],
        )
        .unwrap()
    };
    let third = texts.len() / 3;
    let params = InvertedIndexParams::default().with_position(false);
    let mut dataset = None;
    for (n, range) in [0..third, third..2 * third, 2 * third..texts.len()]
        .into_iter()
        .enumerate()
    {
        let next = Dataset::write(
            RecordBatchIterator::new(vec![Ok(part(range))], schema.clone()),
            path.to_str().unwrap(),
            Some(WriteParams {
                mode: if n == 0 {
                    WriteMode::Create
                } else {
                    WriteMode::Append
                },
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        let mut next = next;
        if n == 0 {
            for column in ["title", "body"] {
                next.create_index(
                    &[column],
                    IndexType::Inverted,
                    Some(format!("{column}_fts")),
                    &params,
                    false,
                )
                .await
                .unwrap();
            }
        } else {
            next.optimize_indices(&OptimizeOptions::append())
                .await
                .unwrap();
        }
        dataset = Some(next);
    }
    let dataset = dataset.unwrap();
    assert_eq!(dataset.load_indices().await.unwrap().len(), 6);
    (root, dataset, texts)
}

/// The text ranking over several attributes, each with its own weight: a
/// boolean query of one match per attribute scores a row by the sum of the
/// weighted scores of its attributes, and its best ten are those of an
/// unlimited search, on three segments, under a row mask, for either operator.
#[tokio::test]
async fn weighted_attribute_query_returns_the_true_top_10_on_three_segments_and_under_a_mask() {
    let (_root, dataset, texts) = attributes("weighted", 900).await;
    let mask = even_rows(&dataset).await;
    let terms = "alpha beta";
    let one = |column: &str, boost: f32, operator: Operator| {
        FtsQuery::Match(
            MatchQuery::new(terms.into())
                .with_column(Some(column.into()))
                .with_boost(boost)
                .with_operator(operator),
        )
    };
    for operator in [Operator::Or, Operator::And] {
        let weighted = FtsQuery::Boolean(BooleanQuery::new([
            (Occur::Should, one("title", 3.0, operator)),
            (Occur::Should, one("body", 1.0, operator)),
        ]));
        for allowed in [None, Some(&mask)] {
            let every = found(&dataset, weighted.clone(), None, allowed).await;
            let title = found(&dataset, one("title", 1.0, operator), None, allowed).await;
            let body = found(&dataset, one("body", 1.0, operator), None, allowed).await;
            assert!(every.len() > 100, "the probe needs many matches");
            // A row of both attributes scores the weighted sum, and a row of
            // one attribute scores that attribute's weighted score.
            assert_eq!(
                every.keys().collect::<Vec<_>>(),
                title
                    .keys()
                    .chain(body.keys())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
            );
            for (id, score) in &every {
                let want = 3.0 * title.get(id).unwrap_or(&0.0) + body.get(id).unwrap_or(&0.0);
                assert!(
                    (want - score).abs() < 1e-4,
                    "row {id}: {score} is not {want}"
                );
                assert!(allowed.is_none() || id % 2 == 0);
            }
            let top = found(&dataset, weighted.clone(), Some(10), allowed).await;
            assert_true_top_10(&top, &every);
            // One attribute alone is a match query: its boost scales the score.
            let boosted = found(&dataset, one("title", 3.0, operator), None, allowed).await;
            assert_eq!(
                boosted.keys().collect::<Vec<_>>(),
                title.keys().collect::<Vec<_>>()
            );
            for (id, score) in &boosted {
                assert!((3.0 * title[id] - score).abs() < 1e-4, "row {id}");
            }
        }
    }
    // The probe is not vacuous: the weight moves rows.
    assert!(
        texts
            .iter()
            .any(|[title, body]| title.contains("alpha") && !body.contains("alpha"))
    );
}

/// A string array indexed with one document per element: a match never spans
/// two elements, a row with several matching elements is returned once for
/// each of them, and a row mask applies.
#[tokio::test]
async fn string_array_indexed_per_element_never_matches_across_two_elements() {
    let tags: [&[&str]; 5] = [
        &["alpha gamma", "beta delta"],
        &["alpha beta", "gamma"],
        &["alpha", "beta"],
        &["beta alpha", "alpha beta alpha"],
        &["omega"],
    ];
    let field = Arc::new(Field::new("item", DataType::Utf8, false));
    let offsets = OffsetBuffer::from_lengths(tags.iter().map(|row| row.len()));
    let values = StringArray::from(
        tags.iter()
            .flat_map(|row| row.iter().copied())
            .collect::<Vec<_>>(),
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tags", DataType::List(field.clone()), false),
        Field::new("title", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..5)),
            Arc::new(ListArray::new(field, offsets, Arc::new(values), None)),
            Arc::new(StringArray::from(vec![
                "alpha", "alpha", "beta", "beta", "omega",
            ])),
        ],
    )
    .unwrap();
    let root = directory("tags");
    let path = root.join("tags.lance");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        path.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["tags"],
            IndexType::Inverted,
            Some("tags_fts".into()),
            &InvertedIndexParams::default()
                .with_position(false)
                .document_granularity(DocumentGranularity::ListElement),
            false,
        )
        .await
        .unwrap();
    dataset
        .create_index(
            &["title"],
            IndexType::Inverted,
            Some("title_fts".into()),
            &InvertedIndexParams::default().with_position(false),
            false,
        )
        .await
        .unwrap();
    let ask = |operator: Operator| {
        FtsQuery::Match(
            MatchQuery::new("alpha beta".into())
                .with_column(Some("tags".into()))
                .with_operator(operator),
        )
    };
    let rows = async |query: FtsQuery, allowed: Option<&RowAddrTreeMap>| {
        let mut scan = dataset.scan();
        scan.prefilter(true).with_row_id();
        if let Some(allowed) = allowed {
            scan.with_row_id_prefilter(RowAddrMask::from_allowed(allowed.clone()));
        }
        scan.full_text_search(FullTextSearchQuery::new_query(query))
            .unwrap();
        let batch = scan.try_into_batch().await.unwrap();
        assert!(batch.column_by_name("_doc_index").is_some());
        let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
        let scores = batch["_score"]
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        ids.values()
            .iter()
            .copied()
            .zip(scores.values().iter().copied())
            .collect::<Vec<_>>()
    };
    let sorted_ids = |rows: Vec<(i64, f32)>| {
        let mut ids: Vec<i64> = rows.into_iter().map(|row| row.0).collect();
        ids.sort_unstable();
        ids
    };
    // Rows 1 and 3 hold both words in one element; rows 0 and 2 only across
    // two. A row is returned once for each element that matches: row 3 twice.
    let all = rows(ask(Operator::And), None).await;
    assert_eq!(sorted_ids(all.clone()), [1, 3, 3]);
    let mut any = sorted_ids(rows(ask(Operator::Or), None).await);
    any.dedup();
    assert_eq!(any, [0, 1, 2, 3]);
    // The boost of the match scales the score of each element.
    let boosted = FtsQuery::Match(
        MatchQuery::new("alpha beta".into())
            .with_column(Some("tags".into()))
            .with_operator(Operator::And)
            .with_boost(3.0),
    );
    let by_row = |mut rows: Vec<(i64, f32)>| {
        rows.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)));
        rows
    };
    let (all, boosted) = (by_row(all), by_row(rows(boosted, None).await));
    assert_eq!(boosted.len(), all.len());
    for ((id, score), (boosted_id, boosted_score)) in all.iter().zip(&boosted) {
        assert_eq!(id, boosted_id);
        assert!((3.0 * score - boosted_score).abs() < 1e-4);
    }
    let mut masked = RowAddrTreeMap::new();
    let mut scan = dataset.scan();
    scan.project(&["id"]).unwrap().with_row_id();
    let batch = scan.try_into_batch().await.unwrap();
    let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
    let row_ids = batch["_rowid"]
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap();
    for (id, row) in ids.values().iter().zip(row_ids.values()) {
        if *id != 1 {
            masked.insert(*row);
        }
    }
    let masked = rows(ask(Operator::And), Some(&masked)).await;
    assert_eq!(sorted_ids(masked), [3, 3]);

    // One query over an index of one document per element and one of one per
    // row is refused, as a boolean query and as a multi-match query: an array
    // stands alone in the text ranking.
    let leaf = |column: &str| MatchQuery::new("alpha".into()).with_column(Some(column.into()));
    let mixed = [
        FtsQuery::Boolean(BooleanQuery::new([
            (Occur::Should, FtsQuery::Match(leaf("tags"))),
            (Occur::Should, FtsQuery::Match(leaf("title"))),
        ])),
        FtsQuery::MultiMatch(MultiMatchQuery {
            match_queries: vec![leaf("tags"), leaf("title")],
        }),
    ];
    for query in mixed {
        let mut scan = dataset.scan();
        scan.prefilter(true).with_row_id();
        let refused = match scan.full_text_search(FullTextSearchQuery::new_query(query)) {
            Err(_) => true,
            Ok(_) => scan.try_into_batch().await.is_err(),
        };
        assert!(refused);
    }
}

/// A `List<FixedSizeList>` column of rows that hold a different number of
/// vectors is indexed with `IVF_RQ` under the cosine metric, and a query of
/// several vectors is one multi-vector query: Lance scores each row by the sum,
/// over the query vectors, of the best similarity to any vector of the row, and
/// returns `_distance` as the number of query vectors less that sum, from the
/// quantized codes and so not exactly. The planted rows hold the query vectors at known cosines, so the true order is
/// known; the request predicate and a row mask, as the reader passes them,
/// remove the rows they deny before the search ranks.
#[tokio::test]
async fn multivector_query_on_ivf_rq_ranks_the_true_rows_under_a_mask() {
    use arrow_array::{
        FixedSizeListArray,
        builder::{FixedSizeListBuilder, Float32Builder, ListBuilder},
        types::Float32Type,
    };
    use lance::index::vector::VectorIndexParams;
    use lance_index::vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams};
    use lance_linalg::distance::DistanceType;
    // One-bit codes estimate a cosine with an error that shrinks as one over
    // the square root of the dimension; at 16 dimensions it reached 0.9 in CI
    // and reordered the planted rows, at 256 it stays well under their gaps.
    const DIM: i32 = 256;
    const ROWS: i64 = 130;
    let axis = |pairs: &[(usize, f32)]| {
        let mut vector = vec![0.0_f32; DIM as usize];
        for (at, value) in pairs {
            vector[*at] = *value;
        }
        vector
    };
    // Rows 0 to 2 are planted with the two query vectors `e0` and `e1` at
    // cosines (1, 1), (1, 0.9) and (1, 0.5), in this order of rank. The rest
    // hold eight vectors near the axes 8 to 15, away from both.
    let planted = [
        [axis(&[(0, 1.0)]), axis(&[(1, 1.0)])],
        [axis(&[(0, 1.0)]), axis(&[(1, 0.9), (2, 0.436)])],
        [axis(&[(0, 1.0)]), axis(&[(1, 0.5), (2, 0.866)])],
    ];
    let mut lists = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), DIM));
    for id in 0..usize::try_from(ROWS).unwrap() {
        let rows: Vec<Vec<f32>> = if let Some(row) = planted.get(id) {
            row.to_vec()
        } else {
            (0..8)
                .map(|j| {
                    (0..DIM as usize)
                        .map(|d| {
                            let noise = ((id * 31 + j * 17 + d * 7) % 11) as f32 / 100.0;
                            noise + f32::from(d == 8 + (id + j) % 8)
                        })
                        .collect()
                })
                .collect()
        };
        for vector in rows {
            lists.values().values().append_slice(&vector);
            lists.values().append(true);
        }
        lists.append(true);
    }
    let vectors = lists.finish();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("vector", vectors.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
            Arc::new(vectors),
        ],
    )
    .unwrap();
    let root = directory("multivector");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some("vector_idx".into()),
            &VectorIndexParams::with_ivf_rq_params(
                DistanceType::Cosine,
                IvfBuildParams {
                    num_partitions: Some(2),
                    sample_rate: 256,
                    ..Default::default()
                },
                RQBuildParams::new(1),
            ),
            false,
        )
        .await
        .unwrap();
    let query = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        [axis(&[(0, 1.0)]), axis(&[(1, 1.0)])]
            .into_iter()
            .map(|vector| Some(vector.into_iter().map(Some))),
        DIM,
    );
    // The ids a multi-vector search returns, with its `_distance`, and whether
    // the index answered it.
    let search = |filter: Option<&'static str>, allowed: Option<RowAddrTreeMap>| {
        let (dataset, query) = (&dataset, &query);
        async move {
            let mut scan = dataset.scan();
            scan.prefilter(true).with_row_id();
            if let Some(filter) = filter {
                scan.filter(filter).unwrap();
            }
            if let Some(allowed) = allowed {
                scan.with_row_id_prefilter(RowAddrMask::from_allowed(allowed));
            }
            scan.nearest("vector", query, 10).unwrap();
            scan.nprobes(2);
            let plan = scan.explain_plan(true).await.unwrap();
            let batch = scan.try_into_batch().await.unwrap();
            let ids: Vec<i64> = batch["id"]
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .to_vec();
            let distances: Vec<f32> = batch["_distance"]
                .as_any()
                .downcast_ref::<Float32Array>()
                .unwrap()
                .values()
                .to_vec();
            (ids, distances, plan)
        }
    };
    let (ids, distances, plan) = search(None, None).await;
    assert!(plan.contains("Warp"), "{plan}");
    // The quantized codes can swap rows 0 and 1, whose cosines are close: the
    // top three are the planted rows, and 2 comes after 0 and 1.
    let mut top: Vec<_> = ids[..3].to_vec();
    top[..2].sort_unstable();
    assert_eq!(top, [0, 1, 2], "{ids:?} {distances:?}");
    // The quantized codes score the rows, so the distances are not exact.
    assert!(distances[..3].is_sorted_by(|a, b| a < b), "{distances:?}");
    // The request predicate denies row 0, and the row mask denies row 1.
    let rows = {
        let mut scan = dataset.scan();
        scan.project(&["id"]).unwrap().with_row_id();
        let batch = scan.try_into_batch().await.unwrap();
        let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
        let rows = batch["_rowid"]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        ids.values()
            .iter()
            .zip(rows.values())
            .filter(|(id, _)| **id != 1)
            .map(|(_, row)| *row)
            .collect::<RowAddrTreeMap>()
    };
    let (ids, _, plan) = search(Some("id <> 0"), Some(rows)).await;
    assert!(plan.contains("Warp"), "{plan}");
    assert_eq!(ids[0], 2, "{ids:?}");
    assert!(!ids.contains(&0) && !ids.contains(&1), "{ids:?}");
}

/// The sign of a zero decides nothing in an equality, a range and the membership
/// of one value in an array, with the attribute's index and without it, for
/// either sign of the literal. `array_has_any` and `array_has_all` tell the two
/// zeros apart, so a filter writes both of them: when a count below changes, drop
/// that from `tools/filters.rs`.
#[tokio::test]
async fn a_negative_zero_is_the_zero_a_filter_asks_for() {
    use lance_index::scalar::ScalarIndexParams;
    let values = [-0.0_f64, 0.0, -1.0, 1.0];
    let item = Arc::new(Field::new("item", DataType::Float64, false));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("reading", DataType::Float64, false),
        Field::new("ratio", DataType::List(item.clone()), false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..4)),
            Arc::new(Float64Array::from_iter_values(values)),
            Arc::new(ListArray::new(
                item,
                OffsetBuffer::from_lengths([1; 4]),
                Arc::new(Float64Array::from_iter_values(values)),
                None,
            )),
        ],
    )
    .unwrap();
    let root = directory("zero");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    for indexed in [false, true] {
        if indexed {
            for (column, kind) in [
                ("reading", IndexType::BTree),
                ("ratio", IndexType::LabelList),
            ] {
                dataset
                    .create_index(&[column], kind, None, &ScalarIndexParams::default(), false)
                    .await
                    .unwrap();
            }
        }
        for zero in ["0.0", "-0.0"] {
            for (filter, expected) in [
                (format!("reading = {zero}"), vec![0, 1]),
                (format!("reading < {zero}"), vec![2]),
                (format!("reading >= {zero}"), vec![0, 1, 3]),
                (format!("array_has(ratio,{zero})"), vec![0, 1]),
                (format!("NOT array_has(ratio,{zero})"), vec![2, 3]),
                (
                    format!("array_has_any(ratio,[{zero}])"),
                    vec![i64::from(zero == "0.0")],
                ),
                (
                    format!("array_has_all(ratio,[{zero}])"),
                    vec![i64::from(zero == "0.0")],
                ),
                ("array_has_any(ratio,[0.0,-0.0])".into(), vec![0, 1]),
            ] {
                let mut scan = dataset.scan();
                scan.filter(&filter).unwrap().prefilter(true);
                let batch = scan.try_into_batch().await.unwrap();
                let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
                let mut ids = ids.values().to_vec();
                ids.sort_unstable();
                assert_eq!(ids, expected, "{filter} indexed {indexed}");
            }
        }
    }
}

/// A process with one I/O slot (`LANCE_IO_THREADS=1`) commits, also over an
/// earlier version. Lance reads the variable once per process: a child of this
/// test does the work.
#[tokio::test]
async fn a_process_with_one_io_slot_commits() {
    const ROOT: &str = "FYRR_TEST_ONE_IO_SLOT";
    const NAME: &str = "a_process_with_one_io_slot_commits";
    if let Some(root) = std::env::var_os(ROOT) {
        let path = Path::new(&root).join("slot.lance");
        write(&path, &[(1, "one".into())], WriteMode::Create).await;
        let mut dataset = write(&path, &[(2, "two".into())], WriteMode::Append).await;
        dataset.delete("id = 1").await.unwrap();
        assert_eq!(dataset.count_rows(None).await.unwrap(), 1);
        return;
    }
    let root = directory("slot");
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", NAME])
        .env(ROOT, &root)
        .env("LANCE_IO_THREADS", "1")
        .spawn()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let status = loop {
        if let Some(status) = child.try_wait().unwrap() {
            break Some(status);
        }
        if std::time::Instant::now() > deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            break None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    };
    assert!(
        status.is_some_and(|status| status.success()),
        "{status:?}: a commit did not end in 60 s"
    );
}

/// The plan of a cleanup, as the writer asks for it, names the files that no
/// version holds and that are older than seven days, also those newer than the
/// oldest version it keeps, and no file that is younger or that a version
/// holds. It names the staging file of an upload as any other file.
#[tokio::test]
async fn cleanup_names_an_orphan_older_than_seven_days_and_no_younger_one() {
    use lance::dataset::cleanup::CleanupPolicy;
    use std::time::{Duration, SystemTime};
    const DAY: u64 = 24 * 3600;
    let root = directory("orphans");
    let path = root.join("orphans.lance");
    let rows = [(1, "one".into()), (3, "three".into())];
    write(&path, &rows, WriteMode::Create).await;
    let mut dataset = write(&path, &[(2, "two".into())], WriteMode::Append).await;
    dataset.delete("id = 1").await.unwrap();
    let listed = |directory: &str| -> Vec<PathBuf> {
        std::fs::read_dir(path.join(directory))
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .collect()
    };
    // Make every version twenty days old: its protobuf holds the seconds of its
    // time, which a varint of the same length replaces.
    let varint = |mut value: u64| {
        let mut bytes = Vec::new();
        while value > 0x7f {
            bytes.push(u8::try_from(value & 0x7f | 0x80).unwrap());
            value >>= 7;
        }
        bytes.push(u8::try_from(value).unwrap());
        bytes
    };
    for version in dataset.versions().await.unwrap() {
        let seconds = u64::try_from(version.timestamp.timestamp()).unwrap();
        let (new, old) = (varint(seconds), varint(seconds - 20 * DAY));
        assert_eq!(new.len(), old.len());
        for file in listed("_versions") {
            let mut bytes = std::fs::read(&file).unwrap();
            let found: Vec<usize> = bytes
                .windows(new.len())
                .enumerate()
                .filter(|(_, window)| *window == new.as_slice())
                .map(|(at, _)| at)
                .collect();
            for at in found {
                bytes[at..at + old.len()].copy_from_slice(&old);
            }
            std::fs::write(&file, bytes).unwrap();
        }
    }
    let age = |file: &Path, days: u64| {
        std::fs::File::options()
            .write(true)
            .open(file)
            .unwrap()
            .set_modified(
                SystemTime::from(fyrr_core::clock::now()) - Duration::from_secs(days * DAY),
            )
            .unwrap();
    };
    let mut old = Vec::new();
    for directory in ["data", "_transactions", "_deletions"] {
        let held = listed(directory);
        let extension = held[0].extension().unwrap().to_str().unwrap().to_owned();
        let name = |age: &str| match directory {
            "_deletions" => format!("7-7-{}.{extension}", age.len()),
            _ => format!("00000000-0000-0000-0000-{:012}.{extension}", age.len()),
        };
        for (age_name, days) in [("eight", 8), ("sixday", 6)] {
            let file = path.join(directory).join(name(age_name));
            std::fs::copy(&held[0], &file).unwrap();
            age(&file, days);
            if days == 8 {
                old.push(file);
            }
        }
        for file in held {
            age(&file, 19);
        }
    }
    for (name, days) in [("upload.lance#17", 8), ("upload.lance#18", 6)] {
        let file = path.join("data").join(name);
        std::fs::write(&file, "staged").unwrap();
        age(&file, days);
        if days == 8 {
            old.push(file);
        }
    }
    let dataset = Dataset::open(path.to_str().unwrap()).await.unwrap();
    let plan = dataset
        .cleanup(CleanupPolicy {
            before_version: Some(1),
            delete_unverified: false,
            ..Default::default()
        })
        .with_max_candidate_files(100)
        .explain()
        .await
        .unwrap();
    let mut named: Vec<PathBuf> = plan
        .candidate_files
        .iter()
        .map(|file| {
            let name = file.path.replace("%23", "#");
            Path::new("/").join(name.trim_start_matches('/'))
        })
        .collect();
    named.sort();
    old.sort();
    assert_eq!(named, old);
}

/// A text query of several terms finds the best hits when a term is dense in
/// the first blocks of its postings and a later row holds it many times, while
/// another term is rare: the best of an OR query and of a boolean query of OR
/// queries on one attribute and on two, as the reader ranks by several
/// attributes, are those of an unlimited search.
#[tokio::test]
async fn an_or_query_finds_its_best_hits_alone_and_inside_a_boolean() {
    const ROWS: usize = 15 * 128 + 1;
    // How often a row of one attribute holds each word. Lance cuts postings into
    // blocks of 128 rows.
    let count = |word: &str, row: usize, title: bool| match (word, title) {
        ("park", false) if row.is_multiple_of(256) => 4 + row / 128,
        ("drive", false) if row == 319 || row == 361 => 11,
        ("drive", false) => usize::from(row < 258),
        ("perk", false) if row % 601 == 61 => 10,
        ("perk", false) => row * 8 % 13 % 2,
        ("drove", false) if row.is_multiple_of(512) => 3 + row / 307,
        ("park", true) if [426, 499, 548].contains(&row) => 14,
        ("park", true) => usize::from(row < 385),
        ("drive", true) if row.is_multiple_of(640) => 8,
        ("drove", true) => usize::from(row < 257) + 16 * usize::from(row == 265),
        _ => 0,
    };
    let text = |row: usize, title: bool| {
        let mut words: Vec<&str> = ["park", "drive", "perk", "drove"]
            .into_iter()
            .flat_map(|word| std::iter::repeat_n(word, count(word, row, title)))
            .collect();
        words.resize(words.len().max(60), "pad");
        words.join(" ")
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("content", DataType::Utf8, false),
        Field::new("title", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(ROWS).unwrap(),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|row| text(row, false)),
            )),
            Arc::new(StringArray::from_iter_values(
                (0..ROWS).map(|row| text(row, true)),
            )),
        ],
    )
    .unwrap();
    let root = directory("best-hits");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        root.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    for column in ["content", "title"] {
        dataset
            .create_index(
                &[column],
                IndexType::Inverted,
                None,
                &InvertedIndexParams::default()
                    .stem(false)
                    .remove_stop_words(false),
                false,
            )
            .await
            .unwrap();
    }
    let or = |column: &str, text: &str| {
        FtsQuery::Match(MatchQuery::new(text.into()).with_column(Some(column.into())))
    };
    let boolean = |queries: Vec<(Occur, FtsQuery)>| FtsQuery::Boolean(BooleanQuery::new(queries));
    let words = "park drive perk";
    for (name, query) in [
        ("alone", or("content", words)),
        (
            "one attribute",
            boolean(vec![
                (Occur::Should, or("content", words)),
                (Occur::Should, or("content", "perk drove")),
            ]),
        ),
        (
            "two attributes",
            boolean(vec![
                (Occur::Should, or("content", words)),
                (Occur::Should, or("title", words)),
            ]),
        ),
        (
            "required",
            boolean(vec![
                (Occur::Must, or("content", words)),
                (Occur::Should, or("title", "perk drove")),
            ]),
        ),
    ] {
        let every = found(&dataset, query.clone(), None, None).await;
        let mut ranked: Vec<f32> = every.values().copied().collect();
        ranked.sort_by(|a, b| b.total_cmp(a));
        for limit in [1, 2, 3, 5, 10] {
            let top = found(&dataset, query.clone(), Some(limit), None).await;
            let mut best: Vec<f32> = top.values().copied().collect();
            best.sort_by(|a, b| b.total_cmp(a));
            assert_eq!(best.len(), usize::try_from(limit).unwrap(), "{name}");
            for (got, want) in best.iter().zip(&ranked) {
                assert!(
                    (got - want).abs() < 1e-4,
                    "{name}, best {limit}: {best:?}, not {:?}",
                    &ranked[..best.len()]
                );
            }
        }
    }
}

/// An n-gram index of a string array holds one document per element: an AND
/// match needs every n-gram of the text within one element, never one part in
/// one element and the rest in another, in the indexed rows and after them.
#[tokio::test]
async fn ngram_index_of_a_string_array_matches_within_one_element() {
    let rows: [&[&str]; 5] = [
        &["hat", "red shoes"],
        &["red", "shoes"],
        // Each n-gram of "red sh" is in one of the elements, in none all are.
        &["a red d", "ed s sh"],
        &["blue red sh", "x"],
        &["omega"],
    ];
    let field = Arc::new(Field::new("item", DataType::Utf8, false));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tags", DataType::List(field.clone()), false),
    ]));
    let batch = |first: i64| {
        let values = rows.iter().flat_map(|row| row.iter().copied());
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(first..first + 5)),
                Arc::new(ListArray::new(
                    field.clone(),
                    OffsetBuffer::from_lengths(rows.iter().map(|row| row.len())),
                    Arc::new(StringArray::from(values.collect::<Vec<_>>())),
                    None,
                )),
            ],
        )
        .unwrap()
    };
    for (prefix_only, expected) in [(true, vec![0, 10]), (false, vec![0, 3, 10, 13])] {
        let root = directory(&format!("ngram-tags-{prefix_only}"));
        let path = root.join("tags.lance");
        let write = |first: i64, mode: WriteMode| {
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch(first))], schema.clone()),
                path.to_str().unwrap(),
                Some(WriteParams {
                    mode,
                    ..Default::default()
                }),
            )
        };
        let mut dataset = write(0, WriteMode::Create).await.unwrap();
        let params = InvertedIndexParams::default()
            .base_tokenizer("ngram".into())
            .ngram_min_length(3)
            // Not the whole text as one n-gram, which no part holds.
            .ngram_max_length(if prefix_only { 6 } else { 3 })
            .ngram_prefix_only(prefix_only)
            .stem(false)
            .remove_stop_words(false)
            .with_position(false)
            .document_granularity(DocumentGranularity::ListElement);
        dataset
            .create_index(&["tags"], IndexType::Inverted, None, &params, false)
            .await
            .unwrap();
        let dataset = write(10, WriteMode::Append).await.unwrap();
        let query = FtsQuery::Match(
            MatchQuery::new("red sh".into())
                .with_column(Some("tags".into()))
                .with_operator(Operator::And),
        );
        let every = found(&dataset, query, None, None).await;
        assert_eq!(
            every.keys().copied().collect::<Vec<_>>(),
            expected,
            "prefix_only {prefix_only}"
        );
    }
}

/// The Levenshtein distance of two texts, in characters.
fn edits(a: &str, b: &str) -> usize {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.iter().enumerate() {
        let mut diagonal = std::mem::replace(&mut row[0], i + 1);
        for (j, y) in b.iter().enumerate() {
            let replaced = diagonal + usize::from(x != y);
            diagonal = row[j + 1];
            row[j + 1] = replaced.min(row[j] + 1).min(row[j + 1] + 1);
        }
    }
    row[b.len()]
}

/// The words of the full-text indexes of `content` that a term expands to, as the
/// reader asks for them: of every segment, at most `most`.
async fn expansions(
    dataset: &Dataset,
    term: &str,
    edits: u32,
    most: usize,
) -> lance_core::Result<Vec<String>> {
    let mut segments = Vec::new();
    for index in dataset.load_indices().await?.iter() {
        let opened = dataset
            .open_generic_index("content", &index.uuid, &NoOpMetricsCollector)
            .await?;
        let opened = opened.as_any().downcast_ref::<InvertedIndex>().unwrap();
        segments.push(Arc::new(opened.clone()));
    }
    let params = FtsSearchParams::new()
        .with_fuzziness(Some(edits))
        .with_max_expansions(most)
        .with_prefix_length(1);
    let tokens = Tokens::new(vec![term.into()], DocType::Text);
    let found = prepare_bm25_query(&segments, tokens, &params, None, None).await?;
    Ok(found.tokens().as_ref().into_iter().cloned().collect())
}

/// What the reader builds a fuzzy text ranking on. Lance expands a term to the words of
/// the index within a number of edits of a character; a transposition is two edits, and
/// the prefix length keeps the first characters. The words come in alphabetical order
/// over every segment and not by their distance, so a small number of them loses the
/// near ones: the reader asks for one edit first.
#[tokio::test]
async fn a_term_expands_to_the_words_within_its_edits_in_alphabetical_order() {
    const WORDS: [&str; 13] = [
        "retrieval",
        "retrievals",
        "retrival",
        "retriaval",
        "retreival",
        "zetrieval",
        "retrievalist",
        "cat",
        "cut",
        "at",
        "it",
        "žluťoučký",
        "žlutoučký",
    ];
    let rows: Vec<(i64, String)> = WORDS
        .iter()
        .zip(0..)
        .map(|(word, id)| (id, (*word).to_owned()))
        .collect();
    let root = directory("fuzzy");
    let path = root.join("words.lance");
    let params = InvertedIndexParams::default()
        .stem(false)
        .remove_stop_words(false)
        .ascii_folding(false)
        .with_position(false);
    let mut dataset = write(&path, &rows[..6], WriteMode::Create).await;
    index(&mut dataset, params, false).await;
    let mut dataset = write(&path, &rows[6..], WriteMode::Append).await;
    dataset
        .optimize_indices(&OptimizeOptions::append())
        .await
        .unwrap();
    assert_eq!(dataset.load_indices().await.unwrap().len(), 2);
    for term in [
        "retrieval",
        "retreival",
        "cat",
        "at",
        "žluťoučký",
        "žluťoucky",
        "nothing",
    ] {
        for distance in [1, 2] {
            let mut expected: Vec<&str> = WORDS
                .into_iter()
                .filter(|word| {
                    edits(word, term) <= distance as usize
                        && word.chars().next() == term.chars().next()
                })
                .collect();
            expected.sort_unstable();
            let found = expansions(&dataset, term, distance, 50).await.unwrap();
            assert_eq!(found, expected, "{term} {distance}");
        }
    }
    // One insert, delete and substitute are one edit each, a transposition is two.
    let near = async |edits: u32| expansions(&dataset, "retrieval", edits, 50).await.unwrap();
    let one = ["retriaval", "retrieval", "retrievals", "retrival"];
    assert_eq!(near(1).await, one);
    assert_eq!(near(2).await[0], "retreival");
    assert_eq!(near(2).await.len(), one.len() + 1);
    // The first ones in alphabetical order are not the nearest: the word itself is out.
    let two = expansions(&dataset, "retrieval", 2, 2).await.unwrap();
    assert_eq!(two, ["retreival", "retriaval"]);
    // The rule of the library by the length of a term, which its scanner does not follow:
    // it makes an automatic match an exact one. The reader asks for the rule.
    for (term, edits) in [("it", 0), ("cat", 1), ("žluto", 1), ("report", 2)] {
        assert_eq!(MatchQuery::auto_fuzziness(term), edits, "{term}");
    }
    let automatic = MatchQuery::new("cat".into())
        .with_column(Some("content".into()))
        .with_fuzziness(None);
    let found = found(&dataset, FtsQuery::Match(automatic), None, None).await;
    assert_eq!(found.into_keys().collect::<Vec<_>>(), [7]);
}

/// The automaton of a term of up to 24 characters, the longest the reader expands,
/// always builds. Of a longer one it may not, which is an error.
#[tokio::test]
async fn every_term_of_up_to_24_characters_expands() {
    let root = directory("fuzzy-length");
    let path = root.join("words.lance");
    let mut dataset = write(&path, &[(0, "alpha".into())], WriteMode::Create).await;
    let params = InvertedIndexParams::default().with_position(false);
    index(&mut dataset, params, false).await;
    // As different characters as a term can hold: letters of one, two, three and
    // four bytes, and one letter only.
    let letters = |from: char, count: usize| -> String {
        (from..)
            .filter(|c| c.is_alphanumeric())
            .take(count)
            .collect()
    };
    for edits in [1, 2] {
        for from in ['a', 'À', 'Ѐ', '一', '𠀀'] {
            let term = letters(from, 24);
            assert!(
                expansions(&dataset, &term, edits, 50).await.is_ok(),
                "{from}"
            );
        }
        let term = "a".repeat(24);
        assert!(expansions(&dataset, &term, edits, 50).await.is_ok());
    }
    let term = letters('a', 24).repeat(4);
    assert!(expansions(&dataset, &term, 2, 50).await.is_err());
}

/// The words of the table of [`fuzzy_table`].
const FAMILY: [&str; 12] = [
    "park", "parks", "pork", "perk", "par", "spark", "drive", "drives", "drove", "dive", "strive",
    "pad",
];
type Texts = Vec<Vec<&'static str>>;

/// A table of `id` and the text columns `title` and `body`, written in three parts
/// that each index covers as one segment, the last one only if `indexed`, and the
/// words of the two columns.
async fn fuzzy_table(name: &str, indexed: bool) -> (TempDir, Dataset, [Texts; 2]) {
    const ROWS: usize = 1200;
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = |bound: u64| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state % bound
    };
    // Dense, rare and repeated words, so that blocks of postings differ.
    let mut text = |row: usize| -> Vec<&'static str> {
        let mut words: Vec<&str> = (0..3 + next(9))
            .map(|_| FAMILY[usize::try_from(next(12) * next(12) / 12).unwrap()])
            .collect();
        if row % 311 == 5 {
            words.extend(["strive"; 7]);
            words.extend(["parks"; 9]);
        }
        words
    };
    let columns: [Texts; 2] = [
        (0..ROWS).map(&mut text).collect(),
        (0..ROWS).map(&mut text).collect(),
    ];
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("title", DataType::Utf8, false),
        Field::new("body", DataType::Utf8, false),
    ]));
    let root = directory(name);
    let path = root.join("attributes.lance");
    let mut dataset = None;
    for part in 0..3 {
        let range = part * ROWS / 3..(part + 1) * ROWS / 3;
        let joined = |texts: &Texts| {
            StringArray::from_iter_values(texts[range.clone()].iter().map(|text| text.join(" ")))
        };
        let ids = range.clone().map(|n| i64::try_from(n).unwrap());
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(ids)),
                Arc::new(joined(&columns[0])),
                Arc::new(joined(&columns[1])),
            ],
        )
        .unwrap();
        let mode = match part {
            0 => WriteMode::Create,
            _ => WriteMode::Append,
        };
        let mut written = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema.clone()),
            path.to_str().unwrap(),
            Some(WriteParams {
                mode,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        if part == 0 {
            let params = InvertedIndexParams::default()
                .stem(false)
                .remove_stop_words(false)
                .with_position(false);
            for column in ["title", "body"] {
                let name = Some(format!("{column}_fts"));
                written
                    .create_index(&[column], IndexType::Inverted, name, &params, false)
                    .await
                    .unwrap();
            }
        } else if part == 1 || indexed {
            written
                .optimize_indices(&OptimizeOptions::append())
                .await
                .unwrap();
        }
        dataset = Some(written);
    }
    let dataset = dataset.unwrap();
    let segments = dataset.load_indices().await.unwrap().len();
    assert_eq!(segments, if indexed { 6 } else { 4 });
    (root, dataset, columns)
}

/// The score of every row for the terms a query's matches expand to, each a word, by
/// the BM25 formula over the texts of one column: `bm25` of any length and frequency.
fn brute_bm25(texts: &[Vec<&'static str>], terms: &[&str]) -> BTreeMap<i64, f32> {
    let n = texts.len() as f32;
    let average = texts.iter().map(Vec::len).sum::<usize>() as f32 / n;
    let mut scores = BTreeMap::new();
    for term in terms {
        let count = |text: &Vec<&str>| text.iter().filter(|word| *word == term).count() as f32;
        let df = texts.iter().filter(|text| count(text) > 0.0).count() as f32;
        let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
        for (id, text) in (0..).zip(texts) {
            let tf = count(text);
            if tf > 0.0 {
                let length = 1.2 * (0.25 + 0.75 * text.len() as f32 / average);
                *scores.entry(id).or_insert(0.0) += idf * tf * 2.2 / (tf + length);
            }
        }
    }
    scores
}

/// The words of the family within the edits of a term that share its first character,
/// and the term.
fn near_words(term: &'static str, distance: u32) -> BTreeSet<&'static str> {
    FAMILY
        .into_iter()
        .filter(|word| edits(word, term) <= distance as usize && word[..1] == term[..1])
        .chain([term])
        .collect()
}

/// A fuzzy text query as the reader builds it: one match of the near words of every
/// term, each term with its own, so that a word near two terms is in it twice, for every
/// attribute with its weight.
fn fuzzy_query(attributes: &[(&str, f32)], terms: &[&'static str], distance: u32) -> FtsQuery {
    let words: Vec<&str> = terms
        .iter()
        .flat_map(|term| near_words(term, distance))
        .collect();
    let text = words.join(" ");
    let mut queries: Vec<FtsQuery> = attributes
        .iter()
        .map(|(column, weight)| {
            FtsQuery::Match(
                MatchQuery::new(text.clone())
                    .with_column(Some((*column).into()))
                    .with_boost(*weight),
            )
        })
        .collect();
    match queries.len() {
        1 => queries.remove(0),
        _ => FtsQuery::Boolean(BooleanQuery::new(
            queries.into_iter().map(|query| (Occur::Should, query)),
        )),
    }
}

/// The score of every row that [`fuzzy_query`] finds, computed from the texts: of each
/// term the sum of its words, each by BM25 over every row.
fn fuzzy_truth(
    columns: &[Texts; 2],
    attributes: &[(&str, f32)],
    terms: &[&'static str],
    distance: u32,
) -> BTreeMap<i64, f32> {
    let mut scores: BTreeMap<i64, f32> = BTreeMap::new();
    for (texts, (_, weight)) in columns.iter().zip(attributes) {
        for term in terms {
            let words: Vec<&str> = near_words(term, distance).into_iter().collect();
            for (id, score) in brute_bm25(texts, &words) {
                *scores.entry(id).or_insert(0.0) += weight * score;
            }
        }
    }
    scores
}

/// Lance's own fuzzy match scores a row by the sum, over the terms of the query, of the
/// scores of the words each term expands to: a word near two terms counts for each, a
/// repeated term counts again. It scores as the match of each term's words one after the
/// other, which a repeated word counts again, too. The reader uses that match: the fuzzy
/// one collects every posting of every such word before it ranks, and the match reads
/// only what it needs for the best rows. (Lance's one budget of words for all terms
/// does not bind here.)
#[tokio::test]
async fn a_fuzzy_match_scores_as_a_match_of_the_words_it_expands_to() {
    let (_root, dataset, columns) = fuzzy_table("fuzzy-native", true).await;
    let queries: [(&[&str], u32); 6] = [
        (&["park"], 1),
        (&["drive"], 2),
        (&["park", "pork"], 1),
        (&["park", "park"], 1),
        (&["park", "perk", "spark", "pork"], 1),
        (&["drive", "dive", "drove"], 2),
    ];
    for (terms, distance) in queries {
        let native = MatchQuery::new(terms.join(" "))
            .with_column(Some("title".into()))
            .with_fuzziness(Some(distance))
            .with_max_expansions(1000)
            .with_prefix_length(1);
        let native = found(&dataset, FtsQuery::Match(native), None, None).await;
        let query = fuzzy_query(&[("title", 1.0)], terms, distance);
        let words = found(&dataset, query, None, None).await;
        let truth = fuzzy_truth(&columns, &[("title", 1.0)], terms, distance);
        assert_eq!(
            native.keys().collect::<Vec<_>>(),
            words.keys().collect::<Vec<_>>()
        );
        assert_eq!(truth.len(), words.len());
        for (id, score) in &native {
            assert!((score - words[id]).abs() < 1e-3, "{terms:?}: row {id}");
            assert!((score - truth[id]).abs() < 1e-3, "{terms:?}: row {id}");
        }
    }
}

const FUZZY_QUERIES: [(&[&str], u32); 7] = [
    (&["park"], 1),
    (&["drvie"], 2),
    (&["park", "drive"], 1),
    (&["prak", "drove", "stirve"], 2),
    (&["park", "nothing"], 1),
    (&["park", "pork", "park"], 1),
    (&["drive", "drove"], 2),
];
const FUZZY_ATTRIBUTES: [&[(&str, f32)]; 2] = [&[("title", 1.0)], &[("title", 3.0), ("body", 1.0)]];

/// Whether a row of [`fuzzy_table`] is readable under a mask.
type Readable = fn(i64) -> bool;

/// The fuzzy queries of the reader find the true best rows with their true scores, on
/// three segments and under a row mask; every row counts in the statistics.
#[tokio::test]
async fn fuzzy_queries_return_the_true_top_10_on_three_segments_and_under_a_mask() {
    let (_root, dataset, columns) = fuzzy_table("fuzzy-top", true).await;
    let mask = even_rows(&dataset).await;
    // Few rows, which Lance scores one by one instead of reading the postings.
    let few: RowAddrTreeMap = (0..400).filter(|row| row % 7 == 0).collect();
    let kept: [(Option<&RowAddrTreeMap>, Readable); 3] = [
        (None, |_| true),
        (Some(&mask), |id| id % 2 == 0),
        (Some(&few), |id| id < 400 && id % 7 == 0),
    ];
    for (terms, distance) in FUZZY_QUERIES {
        for attributes in FUZZY_ATTRIBUTES {
            let query = fuzzy_query(attributes, terms, distance);
            let truth = fuzzy_truth(&columns, attributes, terms, distance);
            for (allowed, readable) in kept {
                let mut ranked = truth.clone();
                ranked.retain(|id, _| readable(*id));
                let mut ranked: Vec<f32> = ranked.into_values().collect();
                ranked.sort_by(|a, b| b.total_cmp(a));
                for limit in [3, 10] {
                    let name = format!("{terms:?} {distance} {attributes:?} {limit}");
                    let top = found(&dataset, query.clone(), Some(limit), allowed).await;
                    for (id, score) in &top {
                        assert!(readable(*id), "{name}: row {id}");
                        assert!((score - truth[id]).abs() < 1e-3, "{name}: row {id}");
                    }
                    let mut best: Vec<f32> = top.into_values().collect();
                    best.sort_by(|a, b| b.total_cmp(a));
                    assert_eq!(
                        best.len(),
                        ranked.len().min(usize::try_from(limit).unwrap())
                    );
                    for (got, want) in best.iter().zip(&ranked) {
                        assert!((got - want).abs() < 1e-3, "{name}: {got} is not {want}");
                    }
                }
            }
        }
    }
}

/// With a part that no index covers, which the reader does not serve, the same queries
/// find the same rows.
#[tokio::test]
async fn fuzzy_queries_find_the_rows_after_the_index() {
    let (_root, dataset, columns) = fuzzy_table("fuzzy-tail", false).await;
    for (terms, distance) in FUZZY_QUERIES {
        for attributes in FUZZY_ATTRIBUTES {
            let query = fuzzy_query(attributes, terms, distance);
            let truth = fuzzy_truth(&columns, attributes, terms, distance);
            let every = found(&dataset, query, None, None).await;
            assert_eq!(
                every.keys().collect::<Vec<_>>(),
                truth.keys().collect::<Vec<_>>(),
                "{terms:?} {distance} {attributes:?}"
            );
        }
    }
}

/// A model of an explicit partition count, trained on a sample of the whole
/// table (`build_ivf_model`), takes the place of the model of the first write
/// the way maintenance grows one (#385): a segment built over the fragments of
/// one old segment with those centroids (`create_index_builder(..).fragments(..)
/// .execute_uncommitted()`), the rest encoded against it, then copied into one
/// segment. The index has the count asked for, not one Lance derives from the
/// rows, and every state in between returns the true top 10.
#[tokio::test]
async fn an_explicitly_trained_model_replaces_the_first_and_serves_the_true_top_10() {
    use arrow_array::{FixedSizeListArray, types::Float32Type};
    use lance::index::{
        optimize::{IndexSegmentResult, OptimizeIndexTask, commit_optimize_indices},
        vector::{StageParams, VectorIndexParams, ivf::build_ivf_model},
    };
    use lance_index::{
        progress::NoopIndexBuildProgress,
        vector::{bq::RQBuildParams, ivf::builder::IvfBuildParams},
    };
    use lance_linalg::distance::DistanceType;
    // One-bit codes estimate a distance with an error that shrinks as one over the square root
    // of the dimension: at 64 dimensions they missed a row of the top 10 now and then.
    const DIM: usize = 256;
    const FRAGMENT_ROWS: usize = 250;
    const FRAGMENTS: usize = 8;
    const PARTITIONS: usize = 16;
    // 32 clusters, each row a small offset from its cluster's center.
    let vector = |n: usize| -> Vec<f32> {
        (0..DIM)
            .map(|d| {
                (((n % 32 + 1) * (d + 3)) as f32 * 0.37).sin()
                    + 0.15 * (((n + 1) * (d + 11)) as f32 * 0.73).sin()
            })
            .collect()
    };
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(
                Arc::new(Field::new("item", DataType::Float32, true)),
                i32::try_from(DIM).unwrap(),
            ),
            true,
        ),
    ]));
    let batch = |fragment: usize| {
        let rows = fragment * FRAGMENT_ROWS..(fragment + 1) * FRAGMENT_ROWS;
        RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(
                    rows.clone().map(|n| i64::try_from(n).unwrap()),
                )),
                Arc::new(
                    FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                        rows.map(|n| Some(vector(n).into_iter().map(Some))),
                        i32::try_from(DIM).unwrap(),
                    ),
                ),
            ],
        )
        .unwrap()
    };
    let root = directory("explicit-ivf");
    let uri = root.to_str().unwrap();
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch(0))], schema.clone()),
        uri,
        None,
    )
    .await
    .unwrap();
    let params = |partitions: usize, centroids: Option<FixedSizeListArray>| {
        VectorIndexParams::with_ivf_rq_params(
            DistanceType::Cosine,
            IvfBuildParams {
                num_partitions: Some(partitions),
                target_partition_size: Some(FRAGMENT_ROWS / 2),
                centroids: centroids.map(Arc::new),
                sample_rate: 64,
                ..Default::default()
            },
            RQBuildParams::new(1),
        )
    };
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some("vector_idx".into()),
            &params(2, None),
            false,
        )
        .await
        .unwrap();
    // Each write appends a segment of the first model.
    for fragment in 1..FRAGMENTS {
        dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch(fragment))], schema.clone()),
            uri,
            Some(WriteParams {
                mode: WriteMode::Append,
                ..Default::default()
            }),
        )
        .await
        .unwrap();
        dataset
            .optimize_indices(&OptimizeOptions::append())
            .await
            .unwrap();
    }
    // The partitions of each segment, and whether the index returns the true top 10.
    let check = |dataset: Dataset| async move {
        let mut partitions = Vec::new();
        for segment in dataset.load_indices_by_name("vector_idx").await.unwrap() {
            let index = dataset
                .open_vector_index("vector", &segment.uuid, &NoOpMetricsCollector)
                .await
                .unwrap();
            partitions.push(index.total_partitions());
        }
        for q in 0..10 {
            let query = Float32Array::from(vector(FRAGMENT_ROWS * FRAGMENTS + 7 * q));
            let top = |indexed: bool| {
                let (dataset, query) = (&dataset, &query);
                async move {
                    let mut scan = dataset.scan();
                    scan.project(&["id"]).unwrap();
                    scan.nearest("vector", query, 10)
                        .unwrap()
                        .use_index(indexed)
                        .distance_metric(DistanceType::Cosine)
                        .nprobes(PARTITIONS)
                        .refine(10);
                    let batch = scan.try_into_batch().await.unwrap();
                    let ids = batch["id"].as_any().downcast_ref::<Int64Array>().unwrap();
                    ids.values().iter().copied().collect::<BTreeSet<_>>()
                }
            };
            assert_eq!(
                top(true).await,
                top(false).await,
                "query {q}: {partitions:?}"
            );
        }
        (dataset, partitions)
    };
    let (mut dataset, partitions) = check(dataset).await;
    assert_eq!(partitions, [2; FRAGMENTS]);

    // Train: a model of the count asked for on a sample of the whole table, and a segment of
    // the newest write's fragment with it, which replaces that write's segment.
    let model = build_ivf_model(
        &dataset,
        "vector",
        DIM,
        DistanceType::Cosine,
        &IvfBuildParams {
            num_partitions: Some(PARTITIONS),
            sample_rate: 64,
            ..Default::default()
        },
        None,
        Arc::new(NoopIndexBuildProgress),
    )
    .await
    .unwrap();
    let explicit = params(PARTITIONS, model.centroids.clone());
    assert!(matches!(&explicit.stages[0], StageParams::Ivf(ivf) if ivf.centroids.is_some()));
    let segments = dataset.load_indices_by_name("vector_idx").await.unwrap();
    let newest = segments.last().unwrap().clone();
    let newest_fragments: Vec<u32> = newest.fragment_bitmap.as_ref().unwrap().iter().collect();
    let segment = dataset
        .create_index_builder(&["vector"], IndexType::Vector, &explicit)
        .name("vector_idx".into())
        .replace(true)
        .fragments(newest_fragments)
        .execute_uncommitted()
        .await
        .unwrap();
    let read_version = dataset.version().version;
    commit_optimize_indices(
        &mut dataset,
        vec![IndexSegmentResult {
            plan_id: segment.uuid,
            read_version,
            group: 0,
            segment: segment.clone(),
            replaces: vec![newest.uuid],
        }],
        &OptimizeOptions::default(),
    )
    .await
    .unwrap();
    let (mut dataset, partitions) = check(dataset).await;
    assert_eq!(partitions, [2, 2, 2, 2, 2, 2, 2, PARTITIONS]);

    // Encode: the other segments again against the new one, as one segment.
    let old: Vec<_> = segments[..FRAGMENTS - 1].to_vec();
    let task = OptimizeIndexTask {
        plan_id: segment.uuid,
        read_version: dataset.version().version,
        group: 0,
        fragments: old
            .iter()
            .flat_map(|segment| segment.fragment_bitmap.as_ref().unwrap().iter())
            .collect(),
        reference: segment,
        old_segments: Vec::new(),
        num_indices_to_merge: Some(0),
        enable_partition_rebalancing: false,
        retrain: false,
    };
    let mut result = task.execute(&dataset).await.unwrap().unwrap();
    result.replaces = old.iter().map(|segment| segment.uuid).collect();
    commit_optimize_indices(&mut dataset, vec![result], &OptimizeOptions::default())
        .await
        .unwrap();
    let (mut dataset, partitions) = check(dataset).await;
    assert_eq!(partitions, [PARTITIONS; 2]);

    // Copy: segments of one model merge into one.
    dataset
        .optimize_indices(&OptimizeOptions::merge(usize::MAX))
        .await
        .unwrap();
    let (_, partitions) = check(dataset).await;
    assert_eq!(partitions, [PARTITIONS]);
}

/// The CPU tasks a search hands to Lance's compute pool.
#[derive(Debug, Default)]
struct CpuTasks(std::sync::atomic::AtomicUsize);
impl lance_index::metrics::MetricsCollector for CpuTasks {
    fn record_timing(&self, stage: lance_index::metrics::IndexTiming, _: std::time::Duration) {
        if matches!(stage, lance_index::metrics::IndexTiming::CpuQueueWait) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }
    fn record_parts_loaded(&self, _: usize) {}
    fn record_index_loads(&self, _: usize) {}
    fn record_comparisons(&self, _: usize) {}
}

/// Only the rows of a mask, as a request's grants admit them.
struct Admitted(RowAddrMask);
#[async_trait::async_trait]
impl lance_index::prefilter::FilterLoader for Admitted {
    async fn load(self: Box<Self>) -> lance::Result<Arc<RowAddrMask>> {
        Ok(Arc::new(self.0))
    }
}

/// An IVF_RQ index of 1-bit codes scores the probes of one query on as many CPU
/// tasks as its `query_parallelism` asks for, and returns the rows and distances
/// it returns on one task, with and without a row mask (#1055). This holds for
/// 1 bit only: with more bits Lance prunes a row by a bound against the k-th
/// distance of each task's own heap, so tasks return other rows, and the reader
/// scores those on one task. Lance splits a search only above a size per task
/// that it reads once per process: a child of this test lowers it, so that a
/// small index splits.
#[tokio::test]
async fn an_ivf_rq_search_scored_on_several_tasks_returns_the_rows_of_one_task() {
    use arrow_array::{FixedSizeListArray, types::Float32Type};
    use lance::index::{prefilter::DatasetPreFilter, vector::VectorIndexParams};
    use lance_index::vector::{ApproxMode, Query, bq::RQBuildParams, ivf::builder::IvfBuildParams};
    use lance_linalg::distance::DistanceType;
    const ROOT: &str = "FYRR_TEST_SCORING_TASKS";
    const NAME: &str = "an_ivf_rq_search_scored_on_several_tasks_returns_the_rows_of_one_task";
    const DIM: i32 = 64;
    const ROWS: i64 = 4000;
    const PARTITIONS: usize = 16;
    let Some(root) = std::env::var_os(ROOT) else {
        let root = directory("scoring_tasks");
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", NAME])
            .env(ROOT, &root)
            .env("LANCE_IVF_SCORING_TASK_BYTES", "1")
            .env("LANCE_CPU_THREADS", "4")
            .status()
            .unwrap();
        assert!(status.success(), "{status:?}");
        return;
    };
    // Distinct pseudo-random vectors: no two rows tie at a distance.
    let mut state = 0x9e37_79b9_7f4a_7c15_u64;
    let mut next = || {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        f32::from(u16::try_from(state >> 48).unwrap()) / 32768.0 - 1.0
    };
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        (0..ROWS).map(|_| Some((0..DIM).map(|_| Some(next())).collect::<Vec<_>>())),
        DIM,
    );
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("vector", vectors.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
            Arc::new(vectors),
        ],
    )
    .unwrap();
    let path = Path::new(&root).join("vectors.lance");
    let mut dataset = Dataset::write(
        RecordBatchIterator::new(vec![Ok(batch)], schema),
        path.to_str().unwrap(),
        None,
    )
    .await
    .unwrap();
    dataset
        .create_index(
            &["vector"],
            IndexType::Vector,
            Some("vector_idx".into()),
            &VectorIndexParams::with_ivf_rq_params(
                DistanceType::Cosine,
                IvfBuildParams {
                    num_partitions: Some(PARTITIONS),
                    ..Default::default()
                },
                RQBuildParams::new(1),
            ),
            false,
        )
        .await
        .unwrap();
    let dataset = Arc::new(dataset);
    let indices = dataset.load_indices().await.unwrap();
    let index = dataset
        .open_vector_index("vector", &indices[0].uuid, &NoOpMetricsCollector)
        .await
        .unwrap();
    let key: ArrayRef = Arc::new(Float32Array::from_iter_values(
        (0..DIM).map(|d| (d as f32).sin()),
    ));
    // Every 10th row, as a subject that reads 10% of them.
    let tenth: BTreeSet<u64> = {
        let mut scan = dataset.scan();
        scan.project(&["id"]).unwrap().with_row_id();
        let batch = scan.try_into_batch().await.unwrap();
        let rows = batch["_rowid"]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        rows.values().iter().copied().step_by(10).collect()
    };
    // The row ids and distances of a search of every partition, and the CPU
    // tasks that scored it.
    let search = |parallelism: i32, admitted: Option<&BTreeSet<u64>>| {
        let (dataset, index, indices, key) = (&dataset, index.clone(), &indices, key.clone());
        let admitted: Option<RowAddrTreeMap> = admitted.map(|rows| rows.iter().collect());
        async move {
            let query = Query {
                column: "vector".into(),
                key,
                k: 50,
                lower_bound: None,
                upper_bound: None,
                minimum_nprobes: PARTITIONS,
                maximum_nprobes: Some(PARTITIONS),
                search_effort: 0.5,
                ef: None,
                refine_factor: None,
                metric_type: None,
                use_index: true,
                query_parallelism: parallelism,
                dist_q_c: 0.0,
                approx_mode: ApproxMode::default(),
                rq_graph_scoring: Default::default(),
            };
            let (partitions, distances) = index.find_partitions(&query).unwrap();
            assert_eq!(partitions.len(), PARTITIONS);
            let filter = admitted.map(|rows| {
                Box::new(Admitted(RowAddrMask::from_allowed(rows)))
                    as Box<dyn lance_index::prefilter::FilterLoader>
            });
            let tasks = Arc::new(CpuTasks::default());
            let batches: Vec<RecordBatch> = futures::TryStreamExt::try_collect(
                index
                    .search_partitions(
                        query,
                        Arc::new(partitions),
                        Arc::new(distances),
                        0,
                        PARTITIONS,
                        Arc::new(DatasetPreFilter::new(dataset.clone(), indices, filter)),
                        None,
                        tasks.clone(),
                    )
                    .await
                    .unwrap(),
            )
            .await
            .unwrap();
            let mut found = Vec::new();
            for batch in &batches {
                let rows = batch["_rowid"]
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap();
                let distance = batch["_distance"]
                    .as_any()
                    .downcast_ref::<Float32Array>()
                    .unwrap();
                found.extend(
                    rows.values()
                        .iter()
                        .copied()
                        .zip(distance.values().iter().copied()),
                );
            }
            // Lance answers in the order of its heap, which the split changes;
            // the reader orders the candidates by distance and row id itself.
            found.sort_unstable_by(|a, b| a.1.total_cmp(&b.1).then(a.0.cmp(&b.0)));
            let tasks = tasks.0.load(std::sync::atomic::Ordering::Relaxed);
            (found, tasks)
        }
    };
    for admitted in [None, Some(&tenth)] {
        let (one, one_task) = search(1, admitted).await;
        let (four, four_tasks) = search(4, admitted).await;
        assert_eq!(one.len(), 50);
        // One task scores the whole search; four score it apart.
        assert_eq!((one_task, four_tasks), (1, 4));
        // The same rows at the same distances.
        assert_eq!(one, four, "masked: {}", admitted.is_some());
        let distinct: BTreeSet<u32> = one.iter().map(|(_, d)| d.to_bits()).collect();
        assert_eq!(distinct.len(), one.len(), "no tie: {one:?}");
        if let Some(admitted) = admitted {
            assert!(one.iter().all(|(row, _)| admitted.contains(row)));
        }
    }
}
