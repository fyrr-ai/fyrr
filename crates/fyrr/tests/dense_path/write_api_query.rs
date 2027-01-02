//! Queries of documents written through the write API: dense, full-text and
//! hybrid ranking, sub-queries, boosts, caps, reranking, excerpts and named
//! and multi-vector attributes.
use super::mcp::{Mcp, body, error};
use super::write_service::{
    ADMIN_KEY, READ_KEY, RECALL_KEY, WRITE_KEY, Writer, configure, configured, embed, secret,
    started, vector,
};
use super::write_service::{ask, invalid, paired};
use super::*;

/// A reader of vectors of `dimensions` numbers that probes every partition. It
/// answers once it has mirrored the namespace, so that its dense lane takes the
/// partition-map path.
async fn warm_reader(config: &Path, root: &Path, dimensions: usize) -> super::http_reader::Reader {
    let text = std::fs::read_to_string(config).unwrap();
    let variant = root.join("warm.toml");
    std::fs::write(
        &variant,
        text.replace_exactly(
            "[embedding]\n",
            &format!("[embedding]\ndimensions = {dimensions}\n"),
            1,
        )
        .replace_exactly("nprobes = 1\n", "nprobes = 65536\n", 1),
    )
    .unwrap();
    let reader = super::http_reader::Reader::start_appended(&variant, root, |address, base| {
        format!(
            "\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n\
             user_requests_per_minute=1000\ngroup_requests_per_minute=1000\n"
        )
    })
    .await;
    reader.warm().await;
    reader
}

/// The document keys and the telemetry of the answer to `vector`.
async fn indexed_answer(
    reader: &super::http_reader::Reader,
    vector: &[f32],
    limit: usize,
) -> (Vec<String>, Value) {
    let answer = ask(
        reader,
        json!({"vector": vector, "limit": limit, "output": "metadata"}),
    )
    .await;
    let telemetry = answer.1["metadata"]["telemetry"].clone();
    (roots(&answer), telemetry)
}

/// Rows at one distance rank by document key, whichever rows the subject may
/// read: the deferred key read keeps every row of a tie at the cutoff.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_orders_equal_dense_scores_by_document_key_on_storage() {
    let (config, root, writer) = started("").await;
    // 3,603 rows written in reverse key order; the reader may read every third
    // of them, more than the first rescore pool. The first 600 share the query's
    // vector, so 200 readable rows tie at the cutoff of the 75 that the dense
    // lane answers with; the others lie farther away. A cut before the key
    // order would keep an arbitrary 75 of the tie.
    let rows: Vec<Value> = (0..3603)
        .rev()
        .map(|n| {
            let reader = if n % 3 == 0 { "usr:x" } else { "usr:other" };
            let vector = if n < 600 { vec![0.5; 16] } else { vector(n, 16) };
            let terms = if n < 30 { "čaj čaj" } else { "čaj med" };
            let text = format!("row {n} {terms}");
            json!({"id": format!("r{n:04}"), "text": text, "title": text, "vector": vector, "readers": [reader]})
        })
        .collect();
    writer
        .upsert(
            "dense-fixture",
            &json!({"settings": {
                    "embedding": {"dimensions": 16},
                    "attributes": {"title": "string"},
                    "attribute_indexes": {"title": {"full_text": true}}
                }, "upserts": rows}),
            3603,
        )
        .await;
    let expected: Vec<String> = (0..75).map(|n| format!("r{:04}", n * 3)).collect();
    let exact = json!({"vector": vec![0.5; 16], "exact": true, "limit": 75, "output": "metadata"});
    // Without a mirror a wider retry can cost extra object-store reads.
    let cold = root.join("cold.toml");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "reader_live = true",
        "reader_live = false",
        1,
    );
    std::fs::write(
        &cold,
        text.replace_exactly("[embedding]\n", "[embedding]\ndimensions = 16\n", 1)
            .replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 0", 1),
    )
    .unwrap();
    let cold = super::http_reader::Reader::start_http(&cold, &root).await;
    let answer = ask(&cold, exact.clone()).await;
    assert_eq!(roots(&answer), expected);
    assert_eq!(
        answer.1["metadata"]["telemetry"]["dense_candidates_fetched"],
        76 + 152 + 304
    );
    // Ten readable rows tie for first. The tie at 200 affects normalization
    // but its keys cannot change the first five. Compare the full ranking.
    let mut query =
        json!({"query":"čaj", "limit":5, "fields":{"scores":true}, "output":"metadata"});
    let page = ask(&cold, query.clone()).await;
    assert_eq!(roots(&page), expected[..5]);
    query["query_attributes"] = json!([{"attribute":"searchable_text"}]);
    let named = ask(&cold, query.clone()).await;
    drop(cold);
    let local = root.join("local.toml");
    std::fs::write(&local, text).unwrap();
    let reader = warm_reader(&local, &root, 16).await;
    query["query_attributes"] = json!([{"attribute":"title"}]);
    let title = ask(&reader, query.clone()).await;
    // A cap that admits the whole page keeps the full ranking as an oracle.
    query["caps"] = json!([{"attribute":"source_type","max":5}]);
    let full = ask(&reader, query).await;
    for answer in [&page, &named, &title] {
        assert_eq!(answer.1["hits"], full.1["hits"]);
        assert_eq!(
            answer.1["metadata"]["telemetry"]["lexical_candidates_fetched"],
            201
        );
    }
    let (found, telemetry) = indexed_answer(&reader, &[0.5; 16], 75).await;
    assert_eq!(found, expected, "{telemetry}");
    // The refinement ranked the first pool, 300 of the 1,201 rows the reader
    // may read, and the tie of 200 fit in it.
    assert_eq!(telemetry["dense_candidates_fetched"], 300, "{telemetry}");
    assert!(
        telemetry.get("dense_tie_bound_hits").is_none(),
        "{telemetry}"
    );
    let mut hybrid = json!({"query":"row", "vector":vec![0.5;16], "limit":5});
    let plain = reader
        .post(secret(RECALL_KEY), "dense-fixture/query", &hybrid)
        .await;
    hybrid["diagnostics"] = json!(true);
    let explained = reader
        .post(secret(RECALL_KEY), "dense-fixture/query", &hybrid)
        .await;
    assert_eq!(roots(&explained), roots(&plain));
    let path = &explained.1["metadata"]["telemetry"]["diagnostics"];
    assert_eq!(path["dense"]["route"], "indexed");
    assert_eq!(path["dense"]["filter"], "partition_routing");
    assert_eq!(path["rerank"], false);
    assert_eq!(path["dense"]["retained"], 75);
    assert_eq!(path["lexical"]["retained"], 200);
    assert_eq!(path["lexical"]["widened"], true);

    // Take all selected rows through the tie bound, then keep the scan
    // above it. The same 75 keys must win the 200-way tie in every case.
    for (end, fetched) in [("r0900", 300), ("r3600", 1200), ("r3601", 76 + 304)] {
        let mut filtered = exact.clone();
        filtered["filter"] = json!({"field": "root_id", "op": "lt", "value": end});
        filtered["diagnostics"] = json!(true);
        let answer = reader
            .post(secret(RECALL_KEY), "dense-fixture/query", &filtered)
            .await;
        assert_eq!(roots(&answer), expected);
        let dense = &answer.1["metadata"]["telemetry"]["diagnostics"]["dense"];
        assert_eq!(dense["route"], "exact_requested");
        assert_eq!(dense["widened"], end == "r3601");
        assert_eq!(
            answer.1["metadata"]["telemetry"]["dense_candidates_fetched"], fetched,
            "{end}"
        );
    }
    // With the data mirrored, resolve the same tie in one more scan.
    let answer = ask(&reader, exact).await;
    assert_eq!(roots(&answer), expected);
    assert_eq!(
        answer.1["metadata"]["telemetry"]["dense_candidates_fetched"],
        76 + 304
    );
    // A small page can defer record IDs. It must still match the full
    // ranking, including both scores when a scan returns complete keys.
    let fused = async |query: &str, limit: usize, exact: bool| {
        let body = json!({"query": query, "vector": vec![0.5; 16], "limit": limit,
            "exact": exact, "group_documents": false, "fields": {"scores": true}, "output": "metadata"});
        let answer = ask(&reader, body).await;
        assert_eq!(roots(&answer).len(), limit);
        answer.1["hits"].as_array().unwrap().clone()
    };
    for exact in [false, true] {
        assert_eq!(
            fused("row", 50, exact).await,
            fused("row", 75, exact).await[..50]
        );
        // One overlap and three lexical-only hits tied for the last place.
        // The smallest root is last in physical order.
        let terms = "0 3594 3597 3600";
        let page = fused(terms, 2, exact).await;
        assert_eq!(page, fused(terms, 75, exact).await[..2]);
        assert_eq!(page[0]["root_id"], "r0000");
        assert_eq!(page[1]["root_id"], "r3594");
        assert!(page[1]["distance"].is_null());
    }

    // A single matching identifier beats a full page of equally close vectors.
    // The match is outside the dense shortlist, even at its maximum depth.
    let identifier = ask(
        &reader,
        json!({"query": "3600", "vector": vec![0.5; 16], "limit": 1,
               "output": "metadata", "fields": {"scores": true}}),
    )
    .await;
    assert_eq!(roots(&identifier), ["r3600"]);
    assert!(identifier.1["hits"][0]["distance"].is_null());
}

/// A filter that excludes the rows near a query leaves rows that are all about as
/// far as each other, which one-bit codes cannot order: the index then rescores
/// its deepest pool. A filter that keeps some of them leaves the first pool.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_rescores_more_rows_when_a_filter_excludes_the_near_ones_on_storage() {
    const DIMENSIONS: usize = 128;
    const CLUSTERS: usize = 12;
    // A maintenance step would publish while the reader warms.
    let (config, root, writer) = started("[writer.serve]\nmaintenance = false").await;
    // Normal numbers around cluster centres: sums of 12 uniform ones.
    let mut state = 1729_u64;
    let mut normal = || {
        (0..12)
            .map(|_| {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                (state >> 40) as f32 / (1_u64 << 24) as f32
            })
            .sum::<f32>()
            - 6.0
    };
    let centres: Vec<Vec<f32>> = (0..CLUSTERS)
        .map(|_| (0..DIMENSIONS).map(|_| normal()).collect())
        .collect();
    let mut near = |cluster: usize| -> Vec<f32> {
        centres[cluster]
            .iter()
            .map(|centre| centre + 0.6 * normal())
            .collect()
    };
    // A row of ten is another reader's, each of them an odd one.
    let hidden = |n: usize| n % 10 == 3;
    let rows: Vec<Value> = (0..CLUSTERS * 500)
        .map(|n| {
            json!({"id": format!("r{n}"), "text": "row", "vector": near(n / 500),
                   "cluster": n / 500, "half": n % 2,
                   "readers": [if hidden(n) { "usr:other" } else { "usr:x" }]})
        })
        .collect();
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": {"embedding": {"dimensions": DIMENSIONS},
                                     "attributes": {"cluster": "int", "half": "int"}},
                        "upserts": rows}),
            )
            .await,
        (200, json!({"upserted": CLUSTERS * 500, "deleted": 0}))
    );
    let reader = warm_reader(&config, &root, DIMENSIONS).await;
    let answer = async |vector: &[f32], filter: &Value, exact: bool| {
        let body = json!({"vector": vector, "limit": 10, "output": "metadata",
                          "filter": filter, "exact": exact});
        let answer = ask(&reader, body).await;
        let pool = answer.1["metadata"]["telemetry"]["dense_candidates_fetched"].clone();
        (roots(&answer), pool)
    };
    let queries: Vec<Vec<f32>> = (0..120)
        .map(|n| near(CLUSTERS / 2 + n % (CLUSTERS / 2)))
        .collect();
    // Both filters keep about half of the rows, so both take the index. The first
    // keeps whole clusters, none of them a query's own.
    let far = json!({"field": "cluster", "op": "lt", "value": CLUSTERS / 2});
    let spread = json!({"field": "half", "op": "eq", "value": 0});
    let mut deep = 0;
    let mut found = 0;
    for vector in &queries {
        let (nearest, pool) = answer(vector, &far, false).await;
        let (truth, _) = answer(vector, &far, true).await;
        assert_eq!((nearest.len(), truth.len()), (10, 10));
        assert!(nearest.iter().all(|id| {
            let n: usize = id[1..].parse().unwrap();
            n / 500 < CLUSTERS / 2 && !hidden(n)
        }));
        deep += usize::from(pool == 1200);
        found += nearest.iter().filter(|id| truth.contains(id)).count();
    }
    // The first pool of 300 finds 1,147 to 1,180 of these 1,200, as the random
    // rotation of the index falls; the pool of 1,200, of 2,700 rows, at least 1,199.
    assert!(
        deep >= 115 && found >= 1195,
        "{deep} deep pools, {found} found"
    );
    for vector in &queries[..20] {
        assert_eq!(answer(vector, &spread, false).await.1, 300);
    }
}

/// A JSON query with `fields.highlights` reports where the tokens that match
/// the query lie in an excerpt, as the namespace's analyzer cuts and reduces
/// them, in codepoints of the record; without it the answer is what it was.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_highlights_the_tokens_an_excerpt_matches_on_storage() {
    let (config, root, address) = crate::dense_path::write_service::configured("");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "[namespace]\n",
        "[namespace]\nanalyzer = { language = \"english\", ascii_folding = true }\n",
        1,
    );
    std::fs::write(&config, text).unwrap();
    let record = "\u{1f600} Alphas sold at the caf\u{e9}, then ALPHA again";
    embed(&root, &[record, "alpha"]);
    let writer = Writer::start(&config, &root, address).await;
    writer
        .upsert(
            "dense-fixture",
            &json!({"upserts": [{"id": "a", "text": record, "vector": vector(0, 1024),
                                     "readers": ["usr:x"]}]}),
            1,
        )
        .await;
    let mut reader = super::http_reader::Reader::start_http(&config, &root).await;
    let post = async |body: Value| ask(&reader, body).await;
    let ask = async |query: &str, fields: Value| {
        let mut body = json!({"query": query, "vector": vector(0, 1024)});
        if !fields.is_null() {
            body["fields"] = fields;
        }
        post(body).await
    };
    let excerpt = |answer: (u16, Value)| {
        assert_eq!(answer.0, 200, "{}", answer.1);
        answer.1["hits"][0]["excerpt"].clone()
    };

    // The stemmed `Alphas` and the upper-case `ALPHA` match `alpha`, and the
    // offsets count the emoji before them as one codepoint.
    let original = ask("alpha", json!({"highlights": true})).await;
    assert!(original.1["hits"][0].get("snippet").is_none());
    let marked = excerpt(original);
    let answer = ask("alpha", json!({"highlights": true, "snippet": true})).await;
    assert_eq!(
        answer.1["hits"][0]["snippet"],
        json!({"field": "searchable_text", "text": record, "ranges": [[2, 8], [32, 37]]}),
        "{answer:?}"
    );
    assert_eq!(excerpt(answer), marked);
    let dense = post(json!({"query": "alpha", "vector": vector(0, 1024),
                            "retrieval": "vector", "fields": {"snippet": true}}))
    .await;
    assert_eq!(roots(&dense), ["a"]);
    assert!(dense.1["hits"][0].get("snippet").is_none());
    assert_eq!(marked["highlights"], json!([[2, 8], [32, 37]]));
    let chars: Vec<char> = record.chars().collect();
    let words: Vec<String> = marked["highlights"]
        .as_array()
        .unwrap()
        .iter()
        .map(|range| {
            chars[range[0].as_u64().unwrap() as usize..range[1].as_u64().unwrap() as usize]
                .iter()
                .collect()
        })
        .collect();
    assert_eq!(words, ["Alphas", "ALPHA"]);
    // The analyzer folds the accent of `caf\u{e9}` and cuts it from the comma.
    assert_eq!(
        excerpt(ask("cafe", json!({"highlights": true})).await)["highlights"],
        json!([[21, 25]])
    );
    assert_eq!(
        excerpt(ask("zulu", json!({"highlights": true})).await)["highlights"],
        json!([])
    );
    // Without the option the excerpt has no `highlights` and is otherwise the same.
    let plain = excerpt(ask("alpha", Value::Null).await);
    assert!(plain.get("highlights").is_none(), "{plain}");
    let mut unmarked = marked.clone();
    unmarked.as_object_mut().unwrap().remove("highlights");
    assert_eq!(plain, unmarked);
    assert_eq!(
        excerpt(ask("alpha", json!({"highlights": false})).await),
        plain
    );
    // A hit without an excerpt has no text to mark and is no error.
    let metadata = post(json!({"query": "alpha", "vector": vector(0, 1024),
                               "output": "metadata", "fields": {"highlights": true}}))
    .await;
    assert_eq!(metadata.0, 200, "{}", metadata.1);
    assert_eq!(metadata.1["hits"][0]["excerpt"], Value::Null);
    assert_eq!(
        ask("alpha", json!({"highlights": "yes"})).await,
        (
            400,
            json!({"error": "invalid_argument", "member": "fields.highlights"})
        )
    );
    reader.stop().await;
}

/// The `analyzer` of `[namespace]` cuts and reduces the text of `searchable_text`
/// as an attribute's analyzer does: with German and the `unicode` tokenizer a
/// stemmed query matches in the text lane, and a highlight marks the stemmed
/// match.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_text_follows_the_namespace_analyzer_on_storage() {
    use lance::index::DatasetIndexExt;
    let (config, root, address) = crate::dense_path::write_service::configured("");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!("{text}\n[namespace.analyzer]\ntokenizer = \"unicode\"\nlanguage = \"german\"\n"),
    )
    .unwrap();
    let record = "Die Katzen schlafen";
    embed(&root, &[record, "andere", "Katze"]);
    let writer = Writer::start(&config, &root, address).await;
    writer
        .upsert(
            "dense-fixture",
            &json!({"upserts": [
                {"id": "a", "text": record, "vector": vector(0, 1024),
                 "readers": ["usr:x"]},
                {"id": "b", "text": "andere", "vector": vector(1, 1024),
                 "readers": ["usr:x"]},
            ]}),
            2,
        )
        .await;
    // The index of the text is built with the analyzer.
    let (head, _) = super::hosts::publication(&config).await;
    let loaded = fyrr_core::config::load(&config).unwrap();
    let dataset = fyrr_storage::pinned(&loaded.config, &head).await.unwrap();
    // One transaction installs all built-ins except the final text index.
    let tx = dataset
        .read_version_transaction(dataset.version().version - 1)
        .await
        .unwrap()
        .transaction
        .unwrap();
    let lance::dataset::transaction::Operation::CreateIndex {
        new_indices,
        removed_indices,
    } = tx.operation
    else {
        panic!("missing first index transaction");
    };
    assert!(removed_indices.is_empty());
    assert_eq!(
        new_indices.len() + 1,
        dataset.load_indices().await.unwrap().len()
    );
    assert!(new_indices.iter().all(|index| index.name != "fts_idx"
        && index.dataset_version == tx.read_version
        && index.fragment_bitmap.as_ref() == Some(dataset.fragment_bitmap().as_ref())));
    let params = dataset
        .index_statistics("fts_idx")
        .await
        .unwrap()
        .replace(' ', "");
    assert!(params.contains("\"base_tokenizer\":\"icu\""), "{params}");
    assert!(params.contains("\"language\":\"German\""), "{params}");

    let mut reader = super::http_reader::Reader::start_http(&config, &root).await;
    assert_eq!(
        ask(
            &reader,
            json!({"query":"Katze","query_match":"identifier",
                              "retrieval":"lexical","limit":1,"consistency":"strong"})
        )
        .await
        .0,
        400
    );
    let post = async |body: Value| -> Value {
        let answer = ask(&reader, body).await;
        assert_eq!(answer.0, 200);
        answer.1
    };
    // The roots the text lane found, and the highlights of the first hit.
    let ask = async |query: &str, vector_seed: usize| {
        post(json!({"query": query, "vector": vector(vector_seed, 1024),
                    "output": "metadata", "fields": {"scores": true}}))
        .await["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|hit| hit.get("lexical_score").is_some_and(|s| !s.is_null()))
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    // `Katze` and `Katzen` have one stem in German.
    assert_eq!(ask("Katze", 1).await, ["a"]);
    let marked = post(json!({"query": "Katze", "vector": vector(0, 1024),
                             "fields": {"highlights": true}}))
    .await;
    assert_eq!(marked["hits"][0]["excerpt"]["highlights"], json!([[4, 10]]));
    reader.stop().await;
}

/// A search takes its query vector from the request instead of the embedding
/// provider, scans exactly when asked, and stays inside the filter and the
/// caller's permissions.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_searches_by_a_query_vector_exact_or_approximate_on_storage() {
    let (config, root, writer) = started("").await;
    let texts = ["alpha", "bravo", "charlie", "delta", "echo", "foxtrot"];
    let mut upserts: Vec<Value> = texts
        .iter()
        .enumerate()
        .map(|(n, text)| {
            let id = ["a", "b", "c", "d", "e", "f"][n];
            // `usr:x` is the read key of the JSON routes.
            let readers = ["grp:allow", "usr:x"];
            json!({"id": id, "text": text, "vector": vector(n, 1024), "readers": readers})
        })
        .collect();
    // As close to the query as a row can be, but nobody may read it.
    upserts.push(json!({"id": "hidden", "text": "golf", "vector": vector(1, 1024), "readers": ["usr:nobody"]}));
    writer
        .upsert("dense-fixture", &json!({"upserts": upserts}), 7)
        .await;
    let log = root.join("exact.stderr");
    let mut client = Mcp::open_logged(&config, &log);
    let mut listed = |arguments: Value| -> Vec<String> {
        let mut arguments = arguments;
        arguments["output"] = json!("metadata");
        crate::dense_path::hit_roots(&body(client.call("search", arguments)))
    };
    let query = vector(1, 1024);
    let calls = root.embedding.calls();

    // A vector without text searches the dense lane alone.
    let approximate = listed(json!({"vector": query, "limit": 5}));
    assert_eq!(approximate.len(), 5);
    assert_eq!(approximate[0], "b");
    assert!(!approximate.contains(&"hidden".to_owned()));
    // An exact search finds the same rows in the same order.
    assert_eq!(
        listed(json!({"vector": query, "limit": 5, "exact": true})),
        approximate
    );
    // With text, the vector stands in for the embedding of the text.
    let hybrid = listed(json!({"query": "charlie", "vector": query, "limit": 3}));
    let mut top = hybrid[..2].to_vec();
    top.sort();
    assert_eq!(top, ["b", "c"]);
    // The filter and the caller's permissions still bound an exact scan.
    let mut filtered = listed(json!({
        "vector": query,
        "exact": true,
        "filter": {"field": "root_id", "op": "in", "value": ["a", "c", "hidden"]},
    }));
    filtered.sort();
    assert_eq!(filtered, ["a", "c"]);
    assert_eq!(root.embedding.calls(), calls, "no embedding call");

    // An exact search whose text cannot be embedded fails instead of
    // answering from the lexical lane alone, as the same search without exact does.
    root.embedding.reject("alpha");
    assert_eq!(
        listed(json!({"query": "alpha", "limit": 3}))[0],
        "a",
        "the lexical lane answers"
    );
    error(
        client.call("search", json!({"query": "alpha", "exact": true})),
        "storage_unavailable",
    );
    // The client sees the closed code; the operator's log names the internal
    // one: the provider's `502` is `embedding_provider_unavailable`.
    let logs = std::fs::read_to_string(&log).unwrap();
    assert_eq!(
        logs.matches("telemetry error=renamed internal=").count(),
        1,
        "{logs}"
    );
    assert!(
        logs.contains(
            "telemetry error=renamed internal=embedding_provider_unavailable \
             client=storage_unavailable tool=search\n"
        ),
        "{logs}"
    );
    // The JSON route answers and logs alike.
    let mut reader = super::http_reader::Reader::start_http(&config, &root).await;
    let refused = ask(&reader, json!({"query": "alpha", "exact": true})).await;
    assert_eq!(refused.0, 503, "{}", refused.1);
    assert_eq!(refused.1["error"], "storage_unavailable");
    let logs = reader.stderr_text();
    assert_eq!(
        logs.matches("telemetry error=renamed internal=").count(),
        1,
        "{logs}"
    );
    assert!(
        logs.contains(
            "telemetry error=renamed internal=embedding_provider_unavailable \
             client=storage_unavailable tool=search\n"
        ),
        "{logs}"
    );
    // Explicit retrieval keeps the text for excerpts but runs only the chosen lane.
    let calls = root.embedding.calls();
    let filter = json!({"field":"root_id","op":"in","value":["b","c","hidden"]});
    let lexical = ask(
        &reader,
        json!({"query":"alpha bravo golf","retrieval":"lexical",
        "filter":filter,"fields":{"scores":true}}),
    )
    .await;
    assert_eq!(roots(&lexical), ["b"]);
    let hit = &lexical.1["hits"][0];
    assert!(hit["lexical_score"].is_number() && hit.get("distance").is_none());
    assert_eq!(hit["score"], hit["lexical_score"]);
    assert_eq!(lexical.1["metadata"]["degraded"], json!([]));
    assert!(
        lexical.1["metadata"]["telemetry"]
            .get("dense_candidates_fetched")
            .is_none()
    );
    let batch = ask(
        &reader,
        json!({"queries":["bravo golf","charlie"],"retrieval":"lexical"}),
    )
    .await;
    assert_eq!(roots(&batch), ["b", "c"]);
    let empty = ask(
        &reader,
        json!({"query":"golf","retrieval":"lexical",
        "filter":{"field":"root_id","op":"eq","value":"hidden"}}),
    )
    .await;
    assert!(roots(&empty).is_empty());
    assert_eq!(empty.1["metadata"]["degraded"], json!([]));
    let supplied = ask(
        &reader,
        json!({"query":"alpha","vector":query,
        "retrieval":"vector","exact":true,"limit":1}),
    )
    .await;
    assert_eq!(roots(&supplied), ["b"]);
    assert_eq!(root.embedding.calls(), calls);

    root.embedding.insert_both("charlie", query.clone());
    let by_text = ask(
        &reader,
        json!({"query":"charlie","retrieval":"vector",
        "filter":filter,"fields":{"scores":true}}),
    )
    .await;
    assert_eq!(roots(&by_text), ["b", "c"]);
    for hit in by_text.1["hits"].as_array().unwrap() {
        assert!(hit.get("lexical_score").is_none());
        assert_eq!(hit["score"], json!(-hit["distance"].as_f64().unwrap()));
    }
    assert!(
        by_text.1["metadata"]["telemetry"]
            .get("lexical_candidates_fetched")
            .is_none()
    );
    assert_eq!(root.embedding.calls(), calls + 1);
    root.embedding.insert_both("bravo", vector(2, 1024));
    let batch = ask(
        &reader,
        json!({"queries":["charlie","bravo"],"retrieval":"vector","limit":1}),
    )
    .await;
    assert_eq!(roots(&batch), ["b", "c"]);
    assert_eq!(root.embedding.calls(), calls + 2);
    for body in [
        json!({"query":"alpha","retrieval":"vector"}),
        json!({"queries":["charlie","alpha"],"retrieval":"vector"}),
    ] {
        assert_eq!(
            ask(&reader, body).await,
            (503, json!({"error":"storage_unavailable"}))
        );
    }
    for (retrieval, member, value) in [
        ("lexical", "vector", json!([1])),
        ("lexical", "vectors", json!([[1]])),
        ("lexical", "vector_attribute", json!("a")),
        ("lexical", "exact", json!(false)),
        ("vector", "query_match", json!("any")),
        ("vector", "query_fuzziness", json!(0)),
        ("vector", "query_attributes", json!([{"attribute":"title"}])),
    ] {
        let body = json!({"query":"a","retrieval":retrieval, (member):value});
        assert_eq!(ask(&reader, body).await, (400, invalid(Some(member))));
    }
    for body in [
        json!({"order":"updated_at","retrieval":"vector"}),
        json!({"retrieval":"lexical","sub_queries":[{"query":"a","limit":1}]}),
        json!({"query":"a","retrieval":"unknown"}),
    ] {
        assert_eq!(ask(&reader, body).await, (400, invalid(Some("retrieval"))));
    }
    let conflict =
        json!({"sub_queries":[{"retrieval":"lexical","query":"a","vector":[1],"limit":1}]});
    assert_eq!(
        ask(&reader, conflict).await,
        (400, invalid(Some("sub_queries[0].vector")))
    );
    let post =
        async |key, body: Value| reader.post(secret(key), "dense-fixture/query", &body).await;
    for key in [READ_KEY, ADMIN_KEY] {
        assert_eq!(
            post(key, json!({"query":"alpha","diagnostics":true}))
                .await
                .0,
            403
        );
    }
    for body in [
        json!({"order":"updated_at","diagnostics":true}),
        json!({"queries":["a","b"],"diagnostics":true}),
        json!({"sub_queries":[{"query":"a","limit":1}],"diagnostics":true}),
    ] {
        assert_eq!(
            post(RECALL_KEY, body).await,
            (400, invalid(Some("diagnostics")))
        );
    }
    reader.warm().await;
    for (mut request, lexical, route) in [
        (
            json!({"query":"bravo","retrieval":"lexical","filter":filter}),
            true,
            None,
        ),
        (
            json!({"query":"bravo","vector":query,"filter":filter}),
            true,
            Some("exact_fallback"),
        ),
        (
            json!({"retrieval":"vector","vector":query,"exact":true,"filter":filter}),
            false,
            Some("exact_requested"),
        ),
        (json!({"query":"alpha"}), true, None),
    ] {
        let degraded = request["query"] == "alpha";
        let plain = post(RECALL_KEY, request.clone()).await;
        request["diagnostics"] = json!(true);
        let traced = post(RECALL_KEY, request).await;
        assert!(!roots(&traced).is_empty());
        assert_eq!(traced.1["hits"], plain.1["hits"]);
        let metadata = &traced.1["metadata"];
        assert_eq!(
            metadata["publication_id"],
            plain.1["metadata"]["publication_id"]
        );
        assert_eq!(metadata["degraded"], plain.1["metadata"]["degraded"]);
        if degraded {
            assert_eq!(metadata["degraded"], json!(["dense"]));
        }
        let telemetry = &metadata["telemetry"];
        let base = &plain.1["metadata"]["telemetry"];
        assert!(base.get("diagnostics").is_none());
        for key in [
            "s3_requests",
            "lexical_candidates_fetched",
            "dense_candidates_fetched",
        ] {
            assert_eq!(telemetry[key], base[key]);
        }
        assert!(telemetry.get("stage_us").is_none() && telemetry.get("rerank_us").is_none());
        assert_eq!(telemetry["queue_wait_ms"], 0);
        let path = &telemetry["diagnostics"];
        assert_eq!(path.get("lexical").is_some(), lexical);
        assert_eq!(path.get("dense").is_some(), route.is_some());
        if let Some(route) = route {
            assert_eq!(
                path["dense"],
                json!({
                    "candidate_limit":75,"retained":2,"filter":"selected_rows","route":route,
                    "widened":false,"probes_widened":false,"probes_cut_short":false
                })
            );
        }
        if lexical {
            assert_eq!(path["lexical"]["candidate_limit"], 200);
            assert_eq!(path["lexical"]["retained"], 1);
            assert!(matches!(
                path["lexical"]["filter"].as_str(),
                Some("row_mask" | "sql_and_row_mask")
            ));
            assert_eq!(path["lexical"]["widened"], false);
        }
        assert!(!path.to_string().contains("hidden"));
    }
    // The read key primed "charlie". A fresh text, its repeat and a supplied
    // vector must describe the same work, independent of provider calls.
    root.embedding.insert_both("fresh", query.clone());
    let calls = root.embedding.calls();
    let mut paths = Vec::new();
    for mut body in [
        json!({"query":"charlie"}),
        json!({"query":"fresh"}),
        json!({"query":"fresh"}),
        json!({"vector":query}),
    ] {
        body["retrieval"] = json!("vector");
        body["diagnostics"] = json!(true);
        body["filter"] = filter.clone();
        let response = post(RECALL_KEY, body).await;
        assert_eq!(roots(&response), ["b", "c"]);
        paths.push(response.1["metadata"]["telemetry"]["diagnostics"].clone());
    }
    assert_eq!(root.embedding.calls(), calls + 1);
    assert!(paths.windows(2).all(|pair| pair[0] == pair[1]));
    // Compare the wire bodies for an empty selection, including a primed
    // text, an unseen one and the same request without diagnostics.
    let mut baseline = None;
    for (text, explain) in [("fresh", false), ("fresh", true), ("unseen", true)] {
        let mut body = json!({"query":text,"authors":["missing"]});
        if explain {
            body["diagnostics"] = json!(true);
        }
        let bytes = reader
            .client
            .post(format!("{}/v1/namespaces/dense-fixture/query", reader.base))
            .bearer_auth(secret(RECALL_KEY))
            .json(&body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .bytes()
            .await
            .unwrap();
        let response: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(response["hits"], json!([]));
        assert!(
            response["metadata"]["telemetry"]
                .get("diagnostics")
                .is_none()
        );
        assert_eq!(&bytes, baseline.get_or_insert_with(|| bytes.clone()));
    }
    assert_eq!(root.embedding.calls(), calls + 1);
    for body in [
        json!({"query":"golf","retrieval":"lexical"}),
        json!({"query":"alpha","filter":filter}),
    ] {
        let plain = post(RECALL_KEY, body.clone()).await;
        let mut request = body;
        request["diagnostics"] = json!(true);
        let traced = post(RECALL_KEY, request).await;
        assert!(roots(&traced).is_empty());
        assert_eq!(plain, traced);
    }
    reader.stop().await;

    // A cached text with no lexical match must still contribute its dense hit
    // when the provider refuses a sibling. Exact queries still fail as a whole.
    root.embedding.insert_both("cached", query.clone());
    assert_eq!(
        body(client.call("search", json!({"query":"cached","limit":1})))["hits"][0]["root_id"],
        "b"
    );
    let batch = body(client.call("search", json!({"queries":["alpha","cached"],"limit":1})));
    assert_eq!(batch["metadata"]["degraded"], json!(["dense"]));
    assert_eq!(batch["hits"][1]["root_id"], "b");
    assert_eq!(batch["hits"][1]["query_index"], 1);

    let mut short = query.clone();
    short.pop();
    for arguments in [
        json!({"vector": short}),
        json!({"vector": vec![0.0; 1024]}),
        // Zero once stored as 16-bit floats.
        json!({"vector": vec![1e-10; 1024]}),
        json!({"vector": [], "query": "alpha"}),
        json!({"vector": query, "queries": ["alpha", "bravo"]}),
        json!({"exact": true, "order": "updated_at"}),
    ] {
        error(client.call("search", arguments), "invalid_argument");
    }
}

fn roots(answer: &(u16, Value)) -> Vec<String> {
    assert_eq!(answer.0, 200, "{}", answer.1);
    crate::dense_path::hit_roots(&answer.1)
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_fuses_the_sub_queries_of_a_query_as_it_asks_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    // At most three documents in an answer to `queries`, whatever the limit.
    configure(
        &config,
        &address,
        "[namespace.retrieval]\nmax_documents = 3",
    );
    let texts = ["alpha", "bravo", "charlie", "delta"];
    embed(&root, &texts);
    let writer = Writer::start(&config, &root, address).await;
    let upserts: Vec<Value> = texts
        .iter()
        .map(|text| json!({"id": &text[..1], "text": text, "readers": ["usr:x"]}))
        .collect();
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": upserts}))
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let search = |fusion: Value| {
        let mut body = json!({"queries": ["alpha", "bravo"], "limit": 4, "output": "metadata"});
        if !fusion.is_null() {
            body["fusion"] = fusion;
        }
        body
    };

    // Without `fusion` each sub-query keeps its own hits, merged round-robin:
    // `limit` counts the hits of each sub-query, `max_documents` the documents.
    let merged = ask(&reader, search(Value::Null)).await;
    assert_eq!(roots(&merged).len(), 3);
    assert_eq!(merged.1["hits"][0]["query_index"], 0);
    assert_eq!(merged.1["hits"][1]["query_index"], 1);

    // A member that is `null` is the default, as the schema says: the same answer.
    let mut nulls = search(Value::Null);
    for member in [
        "consistency",
        "fields",
        "fusion",
        "rerank",
        "sub_queries",
        "query_match",
        "query_fuzziness",
        "query_attributes",
        "phrase",
        "contains",
        "boosts",
        "group_documents",
        "caps",
    ] {
        nulls[member] = Value::Null;
    }
    let defaulted = ask(&reader, nulls).await;
    assert_eq!(defaulted.0, 200, "{}", defaulted.1);
    assert_eq!(defaulted.1["hits"], merged.1["hits"]);

    // With it, one ranking of at most `max_documents` documents, though the
    // limit is 4. The first hit is the
    // one the heavier sub-query ranks first, and it scores its weight over the
    // rank constant plus one, plus what the other sub-query gives it.
    for (weights, first, query_index) in [([3.0, 1.0], "a", 0), ([1.0, 3.0], "b", 1)] {
        let fused = ask(
            &reader,
            search(json!({"method": "rrf", "weights": weights})),
        )
        .await;
        assert_eq!(roots(&fused).len(), 3, "{}", fused.1);
        let hit = &fused.1["hits"][0];
        assert_eq!(hit["root_id"], first);
        assert_eq!(hit["query_index"], query_index);
        let score = hit["score"].as_f64().unwrap();
        assert!(
            score > 3.0 / 61.0 && score < 3.0 / 61.0 + 1.0 / 61.0,
            "{score}"
        );
        let scores: Vec<f64> = fused.1["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["score"].as_f64().unwrap())
            .collect();
        assert!(
            scores.windows(2).all(|pair| pair[0] >= pair[1]),
            "{scores:?}"
        );
    }
    // A large rank constant flattens the parts of the ranks: the weights decide.
    let flat = ask(
        &reader,
        search(json!({"method": "rrf", "rank_constant": 1000000, "weights": [1.0, 2.0]})),
    )
    .await;
    assert_eq!(roots(&flat)[0], "b");

    // Single hybrid `query` accepts per-query `fusion` (`rrf` or `l2`):
    // RRF scales scores into (0, 1] (rank 1 in both lanes scores 1.0) and
    // preserves raw lane scores in `fields.scores`.
    let single_rrf = reader
        .post(
            secret(RECALL_KEY),
            "dense-fixture/query",
            &json!({
                "query": "alpha",
                "fusion": {"method": "rrf"},
                "fields": {"scores": true},
                "diagnostics": true,
                "output": "metadata"
            }),
        )
        .await;
    assert_eq!(single_rrf.0, 200, "{}", single_rrf.1);
    assert_eq!(roots(&single_rrf)[0], "a");
    let top_rrf = &single_rrf.1["hits"][0];
    assert!(
        (top_rrf["score"].as_f64().unwrap() - 1.0).abs() < 1e-9,
        "{top_rrf}"
    );
    assert!(top_rrf["lexical_score"].is_number());
    assert!(top_rrf["distance"].is_number());
    assert!(top_rrf.get("query_index").is_none());
    let rrf_diag = &single_rrf.1["metadata"]["telemetry"]["diagnostics"];
    assert_eq!(rrf_diag["lexical"]["candidate_limit"], 50);
    assert_eq!(rrf_diag["dense"]["candidate_limit"], 50);
    let single_l2 = reader
        .post(
            secret(RECALL_KEY),
            "dense-fixture/query",
            &json!({
                "query": "alpha",
                "fusion": {"method": "l2"},
                "diagnostics": true,
                "output": "metadata"
            }),
        )
        .await;
    assert_eq!(single_l2.0, 200, "{}", single_l2.1);
    assert_eq!(roots(&single_l2)[0], "a");
    let l2_diag = &single_l2.1["metadata"]["telemetry"]["diagnostics"];
    assert_eq!(l2_diag["lexical"]["candidate_limit"], 200);
    assert_eq!(l2_diag["dense"]["candidate_limit"], 75);
    // RRF with `boosts` or `caps` retains the full 200/75 candidate windows so
    // boosted or post-cap hits past rank 50 are never dropped prematurely.
    let boosted_rrf = reader
        .post(
            secret(RECALL_KEY),
            "dense-fixture/query",
            &json!({
                "query": "alpha",
                "fusion": {"method": "rrf", "rank_constant": 20},
                "boosts": [{
                    "function": "recency",
                    "attribute": "updated_at",
                    "weight": 0.1,
                    "midpoint": "1d",
                    "origin": "2026-01-01T00:00:00Z"
                }],
                "diagnostics": true,
                "output": "metadata"
            }),
        )
        .await;
    assert_eq!(boosted_rrf.0, 200, "{}", boosted_rrf.1);
    let boosted_diag = &boosted_rrf.1["metadata"]["telemetry"]["diagnostics"];
    assert_eq!(boosted_diag["lexical"]["candidate_limit"], 200);
    assert_eq!(boosted_diag["dense"]["candidate_limit"], 75);
    let capped_rrf = reader
        .post(
            secret(RECALL_KEY),
            "dense-fixture/query",
            &json!({
                "query": "alpha",
                "fusion": {"method": "rrf"},
                "caps": [{"attribute": "source_type", "max": 2}],
                "diagnostics": true,
                "output": "metadata"
            }),
        )
        .await;
    assert_eq!(capped_rrf.0, 200, "{}", capped_rrf.1);
    let capped_diag = &capped_rrf.1["metadata"]["telemetry"]["diagnostics"];
    assert_eq!(capped_diag["lexical"]["candidate_limit"], 200);
    assert_eq!(capped_diag["dense"]["candidate_limit"], 75);

    // Fusion is refused for single-lane queries, invalid weights/rank constants,
    // and `l2` on multi-query requests.
    for ((body, fusion), member) in paired(
        [
            (
                json!({"query": "alpha", "retrieval": "lexical", "output": "metadata"}),
                json!({"method": "rrf"}),
            ),
            (
                json!({"query": "alpha", "output": "metadata"}),
                json!({"method": "rrf", "weights": [1.0]}),
            ),
            (
                json!({"query": "alpha", "output": "metadata"}),
                json!({"method": "l2", "rank_constant": 60}),
            ),
            (search(Value::Null), json!({"method": "l2"})),
            (
                search(Value::Null),
                json!({"method": "rrf", "weights": [1.0]}),
            ),
            (
                search(Value::Null),
                json!({"method": "rrf", "weights": [1.0, -1.0]}),
            ),
            (
                search(Value::Null),
                json!({"method": "rrf", "weights": [1.0, 1.0000001e6]}),
            ),
            (
                search(Value::Null),
                json!({"method": "rrf", "rank_constant": 0}),
            ),
            (search(Value::Null), json!({"method": "borda"})),
            (search(Value::Null), json!({"weights": [1.0, 1.0]})),
            (search(Value::Null), json!({"method": "rrf", "k": 60})),
        ],
        [
            Some("fusion"),
            Some("fusion.weights"),
            Some("fusion.rank_constant"),
            Some("fusion.method"),
            Some("fusion.weights"),
            Some("fusion.weights[1]"),
            Some("fusion.weights[1]"),
            Some("fusion.rank_constant"),
            Some("fusion.method"),
            Some("fusion.method"),
            None,
        ],
    ) {
        let mut body = body;
        body["fusion"] = fusion.clone();
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{fusion}"
        );
    }
    // The namespace has no reranker: a request cannot switch one on, or name
    // what it scores, but it may switch it off.
    for rerank in [
        json!({}),
        json!({"query": "alpha"}),
        json!({"enabled": true}),
    ] {
        let mut body = search(Value::Null);
        body["rerank"] = rerank.clone();
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(None)),
            "{rerank}"
        );
    }
    let mut off = search(Value::Null);
    off["rerank"] = json!({"enabled": false});
    assert_eq!(roots(&ask(&reader, off).await).len(), 3);
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_answers_sub_queries_with_their_own_filters_limits_and_ranking_on_storage()
 {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    let reranker = super::rerank_provider::Provider::open().await;
    // At most four documents in an unfused answer. Zero rerank weight must
    // preserve each query's ranking depth as well as skip the provider call.
    configure(
        &config,
        &address,
        &format!(
            "[namespace.retrieval]\nmax_documents = 4\n[namespace.rerank]\nendpoint='{}'\nmodel='local'\ncandidates=3\nweight=0\ndeadline='5s'\nspend_limit_microusd=10\nmax_call_cost_microusd=1",
            reranker.endpoint
        ),
    );
    let texts = ["alpha", "bravo", "charlie", "delta"];
    embed(&root, &texts);
    let writer = Writer::start(&config, &root, address).await;
    // The read key reads `usr:x`: it may not read delta.
    let tags = ["red", "blue", "red", "blue"];
    let upserts: Vec<Value> = texts
        .iter()
        .zip(tags)
        .enumerate()
        .map(|(n, (text, tag))| {
            let reader = if n == 3 { "usr:y" } else { "usr:x" };
            json!({"id": &text[..1], "text": text, "tag": tag, "readers": [reader]})
        })
        .collect();
    let settings = json!({"attributes": {"tag": "string"}});
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": upserts})
            )
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let mut fused = json!({"queries":["alpha","bravo"], "limit":1,
                           "fusion":{"method":"rrf"}, "output":"metadata"});
    let zero = ask(&reader, fused.clone()).await;
    fused["rerank"] = json!({"enabled":false});
    let off = ask(&reader, fused).await;
    assert_eq!(roots(&off).len(), 1);
    assert_eq!(zero.0, 200);
    assert_eq!(zero.1["hits"], off.1["hits"]);
    assert_eq!(reranker.calls(), 0);

    let tag = |value: &str| json!({"field": "tag", "op": "eq", "value": value});
    let sub = |query: &str, filter: Value, limit: u32| {
        let mut sub = json!({"query": query, "limit": limit});
        if !filter.is_null() {
            sub["filter"] = filter;
        }
        sub
    };
    let search = |subs: Vec<Value>| json!({"sub_queries": subs, "output": "metadata"});
    let indexes = |answer: &(u16, Value)| -> Vec<u64> {
        answer.1["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["query_index"].as_u64().unwrap())
            .collect()
    };

    let calls = root.embedding.calls();
    let mut empty = search(vec![sub("never embed an empty selection", Value::Null, 1)]);
    empty["filter"] = tag("absent");
    assert_eq!(roots(&ask(&reader, empty).await), Vec::<String>::new());
    assert_eq!(root.embedding.calls(), calls);
    // Only the middle arm needs an embedding. Its text matches a different row.
    root.embedding
        .insert_both("charlie delta", root.embedding.vector("bravo"));
    let mixed = json!({"fields":{"scores":true},"sub_queries":[
        {"retrieval":"lexical","query":"alpha bravo delta","filter":tag("blue"),"limit":2},
        {"retrieval":"vector","query":"charlie delta","limit":1},
        {"retrieval":"vector","query":"alpha","vector":root.embedding.vector("charlie"),"limit":1}
    ]});
    let answer = ask(&reader, mixed).await;
    assert_eq!(roots(&answer), ["b", "b", "c"]);
    assert_eq!(
        answer.1["hits"][0]["score"],
        answer.1["hits"][0]["lexical_score"]
    );
    assert_eq!(indexes(&answer), [0, 1, 2]);
    for (index, hit) in answer.1["hits"].as_array().unwrap().iter().enumerate() {
        assert_eq!(hit["lexical_score"].is_number(), index == 0);
        assert_eq!(hit["distance"].is_number(), index != 0);
    }
    assert_eq!(root.embedding.calls(), calls + 1);
    assert_eq!(
        root.embedding
            .state
            .requests
            .lock()
            .unwrap()
            .last()
            .unwrap()["input"],
        json!(["charlie delta"])
    );
    root.embedding.refuse("refused");
    let failed = search(vec![
        json!({"query":"bravo","retrieval":"lexical","limit":1}),
        json!({"query":"refused","retrieval":"vector","limit":1}),
    ]);
    assert_eq!(
        ask(&reader, failed).await,
        (424, json!({"error":"embedding_provider_refused"}))
    );
    // Each sub-query has its own filter and limit, and its hits come one after
    // the other in request order: two red documents, then the one blue
    // document the key may read, though delta is blue too.
    let answer = ask(
        &reader,
        search(vec![
            sub("alpha", tag("red"), 2),
            sub("bravo", tag("blue"), 1),
        ]),
    )
    .await;
    assert_eq!(roots(&answer), ["a", "c", "b"], "{}", answer.1);
    assert_eq!(indexes(&answer), [0, 0, 1]);
    // A document two sub-queries find is in both answers.
    let answer = ask(
        &reader,
        search(vec![
            sub("alpha", Value::Null, 1),
            sub("alpha", tag("red"), 1),
        ]),
    )
    .await;
    assert_eq!(roots(&answer), ["a", "a"], "{}", answer.1);
    assert_eq!(indexes(&answer), [0, 1]);
    // The limit cuts a sub-query's hits.
    let answer = ask(&reader, search(vec![sub("bravo", Value::Null, 2)])).await;
    assert_eq!(roots(&answer).len(), 2, "{}", answer.1);
    assert_eq!(roots(&answer)[0], "b");
    // A sub-query ranks by vector alone, with the vector the fixture gives bravo.
    let by_vector: Vec<f32> = (0..1024)
        .map(|d| (((1 + 2000) * (d + 7)) as f32).sin())
        .collect();
    let answer = ask(
        &reader,
        search(vec![
            sub("alpha", tag("red"), 1),
            json!({"vector": by_vector, "filter": tag("blue"), "limit": 1}),
        ]),
    )
    .await;
    assert_eq!(roots(&answer), ["a", "b"], "{}", answer.1);
    // The request's own filters bind every sub-query.
    let mut body = search(vec![
        sub("alpha", Value::Null, 2),
        sub("bravo", tag("blue"), 2),
    ]);
    body["filter"] = tag("red");
    let answer = ask(&reader, body).await;
    assert_eq!(roots(&answer), ["a", "c"], "{}", answer.1);
    assert_eq!(indexes(&answer), [0, 0]);

    // A filter that selects only what the key may not read gives no hits and
    // no error, next to a sub-query that gives some.
    let denied = json!({"field": "root_id", "op": "eq", "value": "d"});
    let answer = ask(
        &reader,
        search(vec![
            sub("delta", denied.clone(), 2),
            sub("delta", tag("blue"), 2),
        ]),
    )
    .await;
    assert_eq!(roots(&answer), ["b"], "{}", answer.1);
    assert_eq!(indexes(&answer), [1]);
    let answer = ask(&reader, search(vec![sub("delta", denied, 2)])).await;
    assert!(roots(&answer).is_empty());

    // With `fusion` one ranking of the documents of all sub-queries, each read
    // through its own filter: the first hit is the one the heavier sub-query
    // ranks first, and `limit` sizes the fused answer, not the sub-queries.
    for (weights, first, query_index) in [([3.0, 1.0], "a", 0), ([1.0, 3.0], "b", 1)] {
        let mut body = search(vec![
            sub("alpha", tag("red"), 4),
            sub("bravo", tag("blue"), 4),
        ]);
        body["fusion"] = json!({"method": "rrf", "weights": weights});
        let fused = ask(&reader, body.clone()).await;
        assert_eq!(roots(&fused).len(), 3, "{}", fused.1);
        assert_eq!(fused.1["hits"][0]["root_id"], first);
        assert_eq!(fused.1["hits"][0]["query_index"], query_index);
        let score = fused.1["hits"][0]["score"].as_f64().unwrap();
        assert!((score - 3.0 / 61.0).abs() < 1e-9, "{score}");
        body["limit"] = json!(2);
        assert_eq!(roots(&ask(&reader, body).await).len(), 2);
    }
    // Their limits may add up to more than `max_documents` once fused.
    let mut body = search(vec![
        sub("alpha", Value::Null, 3),
        sub("bravo", Value::Null, 3),
    ]);
    body["fusion"] = json!({"method": "rrf"});
    assert_eq!(roots(&ask(&reader, body).await).len(), 3);
    // Parallel single-lane lexical + vector sub-queries with RRF fusion produce
    // exact RRF ranking without extra lexical scans.
    let single_lane_rrf = ask(
        &reader,
        json!({
            "sub_queries": [
                {"retrieval": "lexical", "query": "alpha", "limit": 2},
                {"retrieval": "vector", "vector": root.embedding.vector("alpha"), "limit": 2}
            ],
            "fusion": {"method": "rrf"},
            "limit": 2,
            "rerank": {"enabled": false},
            "output": "metadata"
        }),
    )
    .await;
    assert_eq!(single_lane_rrf.0, 200, "{}", single_lane_rrf.1);
    assert_eq!(roots(&single_lane_rrf)[0], "a");
    let lex_fetched = single_lane_rrf.1["metadata"]["telemetry"]["lexical_candidates_fetched"]
        .as_u64()
        .unwrap_or(0);
    assert_eq!(lex_fetched, 1, "single matching doc should scan once");

    // Refused: no sub-query, more than 16, a sub-query without a ranking, a
    // limit out of range or missing, an unknown member or field, a limit sum
    // above `max_documents` without fusion, and what sub-queries replace or
    // do not take.
    let one = || sub("alpha", Value::Null, 1);
    let many: Vec<Value> = (0..17).map(|_| one()).collect();
    for (body, member) in paired(
        [
            search(vec![]),
            search(many),
            search(vec![json!({"limit": 1})]),
            search(vec![json!({"query": "alpha", "limit": 0})]),
            search(vec![json!({"query": "alpha", "limit": 76})]),
            search(vec![json!({"query": "alpha"})]),
            search(vec![json!({"query": "alpha", "limit": 1, "exact": true})]),
            search(vec![json!({"query": " ", "limit": 1})]),
            search(vec![json!({"vector": [1.0], "limit": 1})]),
            search(vec![sub(
                "alpha",
                json!({"field": "nope", "op": "eq", "value": 1}),
                1,
            )]),
            search(vec![
                sub("alpha", Value::Null, 3),
                sub("bravo", Value::Null, 2),
            ]),
            {
                let mut body = search(vec![one()]);
                body["query"] = json!("alpha");
                body
            },
            {
                let mut body = search(vec![one()]);
                body["queries"] = json!(["alpha", "bravo"]);
                body
            },
            {
                let mut body = search(vec![one()]);
                body["exact"] = json!(true);
                body
            },
            {
                let mut body = search(vec![one()]);
                body["limit"] = json!(2);
                body
            },
            {
                let mut body = search(vec![one(), one()]);
                body["fusion"] = json!({"method": "rrf", "weights": [1.0]});
                body
            },
        ],
        [
            Some("sub_queries"),
            Some("sub_queries"),
            Some("sub_queries[0].query"),
            Some("sub_queries[0].limit"),
            Some("sub_queries[0].limit"),
            Some("sub_queries[0].limit"),
            None,
            Some("sub_queries[0].query"),
            None,
            None,
            None,
            Some("sub_queries"),
            Some("sub_queries"),
            Some("exact"),
            Some("limit"),
            Some("fusion.weights"),
        ],
    ) {
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{body}"
        );
    }
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_narrows_a_query_by_the_tokens_of_a_full_text_attribute_on_storage() {
    let (config, root, address) = configured("");
    let keys = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "roles=['read','admin']\nreaders=['usr:x']",
        "roles=['read','admin']\nreaders=['usr:x','usr:other']",
        1,
    );
    std::fs::write(&config, keys).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    embed(&root, &["alpha", "bravo", "alpha beta"]);
    // `d` meets every condition below but the caller may not read it.
    let rows = [
        ("a", "alpha", "red shoes", "red running shoes", "usr:x"),
        ("b", "alpha", "red hat", "blue hat", "usr:x"),
        ("c", "bravo", "blue shoes", "red shoes", "usr:x"),
        ("d", "alpha", "red shoes", "red shoes", "usr:other"),
        ("e", "alpha beta", "green hat", "green hat", "usr:x"),
    ];
    let upserts: Vec<Value> = rows
        .iter()
        .map(|(id, text, title, note, reader)| {
            json!({"id": id, "text": text, "title": title, "note": note, "code": title,
                   "cut": title, "readers": [reader]})
        })
        .collect();
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {
                        "attributes": {"title": "string", "note": "string", "code": "string",
                                       "cut": "string", "price": "float"},
                        "attribute_indexes": {
                            "cut": {"full_text": true, "analyzer": {
                                "tokenizer": "ngram", "ngram_min_length": 3,
                                "ngram_max_length": 8, "prefix_only": true,
                                "max_token_length": 4}},
                            "title": {"full_text": true},
                            "note": {"full_text": true},
                            "code": {"full_text": true, "analyzer": {
                                "tokenizer": "ngram", "ngram_min_length": 1,
                                "ngram_max_length": 8, "prefix_only": true}},
                        },
                    },
                    "upserts": upserts,
                })
            )
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let with = |mut body: Value, contains: Value| {
        body["output"] = json!("metadata");
        body["contains"] = contains;
        body
    };
    let found = async |body: Value, contains: Value| {
        let mut found = roots(&ask(&reader, with(body, contains)).await);
        found.sort();
        found
    };
    let refused = async |body: Value, contains: Value, member: Option<&str>| {
        let body = with(body, contains);
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{body}"
        );
    };
    let text = json!({"query": "alpha"});
    let by_vector = json!({"vector": vector(7, 1024)});

    // Both rankings return the rows the caller may read that meet the
    // conditions, and no others: not `b`, and not `d`, which is unreadable.
    for ranking in [&text, &by_vector] {
        let all = json!([{"attribute": "note", "all": "red shoes"}]);
        assert_eq!(found(ranking.clone(), all).await, ["a", "c"]);
        let any = json!([{"attribute": "note", "any": "hat shoes"}]);
        assert_eq!(found(ranking.clone(), any).await, ["a", "b", "c", "e"]);
        let none = json!([{"attribute": "note", "all": "hat shoes"}]);
        assert!(found(ranking.clone(), none).await.is_empty());
        // Conditions are joined by AND.
        let both = json!([
            {"attribute": "note", "any": "red"},
            {"attribute": "title", "all": "red shoes"},
        ]);
        assert_eq!(found(ranking.clone(), both).await, ["a"]);
    }
    // A condition also narrows what a filter selects.
    let filtered = json!({"query": "alpha",
                          "filter": {"field": "title", "op": "starts_with", "value": "red"}});
    assert_eq!(
        found(filtered, json!([{"attribute": "note", "any": "shoes"}])).await,
        ["a"]
    );

    // A text ranking can require all terms: only `e` holds both of them in its
    // lexical lane, which is the one `query_match` narrows.
    let lexical = async |query_match: Value| {
        let mut body = json!({"query": "alpha beta", "output": "metadata",
                              "fields": {"scores": true}});
        if !query_match.is_null() {
            body["query_match"] = query_match;
        }
        let answer = ask(&reader, body).await;
        let mut lexical: Vec<String> = answer.1["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter(|hit| hit.get("lexical_score").is_some_and(|s| !s.is_null()))
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect();
        lexical.sort();
        lexical
    };
    assert_eq!(lexical(json!("all")).await, ["e"]);
    assert_eq!(lexical(json!("any")).await, ["a", "b", "e"]);
    assert_eq!(lexical(Value::Null).await, ["a", "b", "e"]);

    // The tokens of an index of the starts of a value are those starts, of up to
    // 8 characters: `all` finds the values that start with the text, or with its
    // first 8 characters, and `any` those that share a start with it.
    for (condition, expected) in [
        (json!({"all": "red"}), &["a", "b"][..]),
        (json!({"all": "red sh"}), &["a"]),
        (json!({"all": "Red Shoes for"}), &["a"]),
        (json!({"all": "shoes"}), &[]),
        (json!({"any": "red sh"}), &["a", "b"]),
    ] {
        let mut condition = condition;
        condition["attribute"] = json!("code");
        assert_eq!(
            found(text.clone(), json!([condition])).await,
            expected,
            "{condition}"
        );
    }
    // An analyzer that keeps only the n-grams below four bytes keeps "red" of
    // "red shoes": the condition holds for "red hat", too.
    let cut = json!([{"attribute": "cut", "all": "red shoes"}]);
    assert_eq!(found(text.clone(), cut).await, ["a", "b"]);
    // There is no `prefix` member. The attribute needs a full-text index, and a
    // condition has one text.
    for (contains, member) in paired(
        [
            json!([{"attribute": "note", "all": "red sh", "prefix": true}]),
            json!([{"attribute": "price", "all": "red"}]),
            json!([{"attribute": "missing", "all": "red"}]),
            json!([{"attribute": "note"}]),
            json!([{"attribute": "note", "all": "red", "any": "blue"}]),
            json!([{"attribute": "note", "all": " "}]),
            json!([]),
        ],
        [
            None,
            None,
            None,
            Some("contains[0]"),
            Some("contains[0]"),
            Some("contains[0].all"),
            Some("contains"),
        ],
    ) {
        refused(text.clone(), contains, member).await;
    }
    // A listing has no ranking to narrow, `query_match` needs a text query, and
    // a sub-query has a ranking of its own.
    refused(
        json!({"order_by": [{"field": "root_id", "direction": "asc"}]}),
        json!([{"attribute": "note", "all": "red"}]),
        Some("contains"),
    )
    .await;
    refused(
        json!({"sub_queries": [{"query": "alpha", "limit": 3}]}),
        json!([{"attribute": "note", "all": "red"}]),
        Some("contains"),
    )
    .await;
    for (body, member) in paired(
        [
            json!({"vector": vector(7, 1024), "output": "metadata", "query_match": "all"}),
            json!({"sub_queries": [{"query": "alpha", "limit": 3}], "query_match": "all"}),
        ],
        [Some("query_match"), Some("query_match")],
    ) {
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{body}"
        );
    }

    // Shorter rows score better for the same tokens. Only one readable row
    // has the literal spelling, past a long line that also holds the tokens.
    let prefix = format!("řeka 🚲 Cache KEY {}\r\n", "žlutá ".repeat(110));
    let line = "    let x = Cache_key(42);";
    let source = format!("{prefix}{line}\r\n{}", "tail ".repeat(150));
    let mut docs: Vec<_> = (0..63)
        .map(|n| json!({"id": format!("short-{n}"), "text": "cache_key", "readers": ["usr:x"]}))
        .collect();
    docs.push(json!({"id": "allowed", "text": source, "readers": ["usr:x"]}));
    docs.push(json!({"id": "hidden", "text": "Cache_key", "readers": ["usr:other"]}));
    embed(&root, &["cache_key", "Cache_key", &source]);
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": docs}))
            .await
            .0,
        200
    );
    let mut request = json!({"query": "Cache_key", "retrieval": "lexical", "query_match": "all",
                             "limit": 1, "text_hits": 1, "excerpt_chars": 512, "consistency": "strong",
                             "fields": {"scores": true, "highlights": true}});
    assert_eq!(roots(&ask(&reader, request.clone()).await), ["short-0"]);
    request["query_match"] = json!("identifier");
    let answer = ask(&reader, request.clone()).await;
    assert_eq!(roots(&answer), ["allowed"]);
    let hit = &answer.1["hits"][0];
    assert_eq!(hit["score"], hit["lexical_score"]);
    let excerpt = &hit["excerpt"];
    let start = excerpt["start"].as_u64().unwrap() as usize;
    let end = excerpt["end"].as_u64().unwrap() as usize;
    let span: String = source.chars().skip(start).take(end - start).collect();
    assert_eq!(excerpt["text"], span);
    assert!(end - start <= 512 && span.lines().any(|s| s == line));
    let offset = prefix.chars().count() + line.find("Cache").unwrap();
    assert_eq!(
        excerpt["highlights"],
        json!([[offset, offset + 5], [offset + 6, offset + 9]])
    );
    let (status, fetched) = reader
        .post(
            secret(READ_KEY),
            "dense-fixture/fetch",
            &json!({"source_id": hit["source_id"], "root_id": hit["root_id"],
                    "consistency": "strong", "window": {"record_id": hit["record_id"],
                    "revision": hit["revision"], "start": start, "end": end}}),
        )
        .await;
    assert_eq!(status, 200);
    let record = &fetched["documents"][0]["records"][0];
    assert_eq!(record["revision"], hit["revision"]);
    assert_eq!(record["text"], span);

    // Even when the line is too long, a cap equal to the literal fits
    // the whole identifier. The cut tokens still use record offsets.
    let mut narrow = request.clone();
    narrow["excerpt_chars"] = json!(9);
    let answer = ask(&reader, narrow).await;
    assert_eq!(answer.1["hits"][0]["excerpt"]["text"], "Cache_key");

    for (field, invalid) in [
        ("excerpt_chars", json!(8)),
        ("query", json!("x".repeat(40))),
        ("text_hits", json!(0)),
        ("retrieval", Value::Null),
        ("query", json!("cache key")),
        ("query_fuzziness", json!(0)),
    ] {
        let mut bad = request.clone();
        bad[field] = invalid;
        assert_eq!(ask(&reader, bad).await.0, 400, "{field}");
    }
    let mut filtered = request.clone();
    filtered["filter"] = json!({"field": "root_id", "op": "starts_with", "value": "short-"});
    assert!(roots(&ask(&reader, filtered).await).is_empty());
    // Exactly 64 readable candidates. A denied 65th cannot trigger a scan error.
    let mut miss = request.clone();
    miss["query"] = json!("CACHE_KEY");
    assert!(roots(&ask(&reader, miss.clone()).await).is_empty());
    miss["query"] = json!("cache");
    // No substring in cache_key or Cache_key qualifies.
    assert!(roots(&ask(&reader, miss).await).is_empty());
    miss = request.clone();
    miss["query"] = json!("Cache_missing");
    assert!(roots(&ask(&reader, miss).await).is_empty());

    // The highest scoring record can also belong to the right document.
    let sections =
        json!([{"text": "cache key"}, {"text": source, "location": {"kind": "page", "index": 2}}]);
    let long = format!("whole whole {}", ".".repeat(600));
    let short = "πwhole whole_9 whole";
    let decoy = "GET target get_abc řget get2";
    let wide = format!("{} Render(3) {}", "č".repeat(599), ".".repeat(600));
    let uses = format!("ř(Render)\r\nrender()\r\n  Render(1); Render(2)\nXRender\n{wide}");
    let many = "Many\n".repeat(120);
    embed(
        &root,
        &[
            "cache key",
            &long,
            short,
            decoy,
            "whole",
            "get",
            &uses,
            &many,
        ],
    );
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"upserts": [
                    {"id": "allowed", "sections": sections, "readers": ["usr:x"]},
                    {"id": "earlier", "text": long, "readers": ["usr:x"]},
                    {"id": "later", "sections":[{"text":short},{"text":"whole","location":{"kind":"page","index":2}}],"readers":["usr:x"]},
                    {"id": "decoy", "text": decoy, "readers": ["usr:x"]},
                    {"id": "uses", "text": uses, "readers": ["usr:x"]},
                    {"id": "many-1", "text": many, "readers": ["usr:x"]},
                    {"id": "many-2", "text": many, "readers": ["usr:x"]},
                    {"id": "many-3", "text": many, "readers": ["usr:x"]}
                ]})
            )
            .await
            .0,
        200
    );
    // Only the 64 records with another case were checked. The answer says so
    // and where to go on, and the next page has the record.
    let covers = |answer: &(u16, Value)| {
        let found = &answer.1["identifier"];
        let passed = found["next_cursor"]
            .as_str()
            .map(|c| c.split('.').next().unwrap());
        (found["complete"].as_bool(), passed.map(str::to_owned))
    };
    let first = ask(&reader, request.clone()).await;
    assert_eq!((first.0, roots(&first).len()), (200, 0));
    assert_eq!(covers(&first), (Some(false), Some("64".into())));
    assert_eq!(first.1["metadata"]["degraded"], json!(["lexical"]));
    let after = |answer: &(u16, Value)| answer.1["identifier"]["next_cursor"].clone();
    let mut second = request.clone();
    second["cursor"] = after(&first);
    let answer = ask(&reader, second.clone()).await;
    assert_eq!(roots(&answer), ["allowed"]);
    assert_eq!(covers(&answer), (Some(true), None));
    // The cursor of another name, of a selection with fewer records, or of none.
    let stale = (409, json!({"error": "stale_cursor"}));
    for (field, value) in [
        ("query", json!("cache_KEY")),
        (
            "filter",
            json!({"field": "root_id", "op": "eq", "value": "short-1"}),
        ),
        (
            "filter",
            json!({"field": "root_id", "op": "eq", "value": "absent"}),
        ),
        ("cursor", json!("64")),
    ] {
        let mut other = second.clone();
        other[field] = value;
        assert_eq!(ask(&reader, other).await, stale, "{field}");
    }
    // Only the person who got a cursor can use it, also when both may read the
    // records before it. Nobody can make one without the key. The deadline of a
    // page is its own.
    use fyrr_core::limits::{Json, digest_json};
    let by = async |key, body: &Value| {
        let answer = reader.post(secret(key), "dense-fixture/query", body);
        answer.await
    };
    let mut named = request.clone();
    named["query"] = json!("Many");
    let (mut own, mut foreign, mut forged) = (named.clone(), named.clone(), named.clone());
    let page = by(READ_KEY, &named).await;
    own["cursor"] = after(&page);
    foreign["cursor"] = after(&by(RECALL_KEY, &named).await);
    let asked: fyrr_core::http_api::QueryRequest = serde_json::from_value(named).unwrap();
    let publication = &page.1["metadata"]["publication_id"];
    let bound = (publication, asked, Vec::<()>::new(), false);
    let digest = digest_json(&bound, Json::Compact);
    forged["cursor"] = json!(format!("0.0.{}", &digest["sha256:".len()..]));
    let statuses = [
        by(RECALL_KEY, &own).await.0,
        by(READ_KEY, &foreign).await.0,
        by(READ_KEY, &forged).await.0,
    ];
    own["deadline_ms"] = json!(60_000);
    assert_eq!((statuses, by(READ_KEY, &own).await.0), ([409; 3], 200));
    // A filter for a document the caller may not read answers like one for nothing.
    for root in ["hidden", "absent"] {
        let mut none = request.clone();
        none["filter"] = json!({"field": "root_id", "op": "eq", "value": root});
        let none = ask(&reader, none).await;
        assert_eq!((roots(&none).len(), covers(&none)), (0, (Some(true), None)));
    }
    // Every line with the whole name; a part of the line that is too long.
    let mut named = request.clone();
    named["query"] = json!("Render");
    let answer = ask(&reader, named).await;
    let lines = answer.1["hits"][0]["lines"].as_array().unwrap();
    let starts = [
        0,
        21,
        uses.chars().count() - wide.chars().count() + 600 - 253,
    ];
    assert_eq!(lines.len(), 3);
    for (line, start) in lines.iter().zip(starts) {
        let text = line["text"].as_str().unwrap();
        let span: String = uses
            .chars()
            .skip(start)
            .take(text.chars().count())
            .collect();
        assert_eq!((&line["start"], text), (&json!(start), span.as_str()));
    }
    assert_eq!(lines[1]["text"], "  Render(1); Render(2)");
    assert_eq!(lines[2]["text"].as_str().unwrap().chars().count(), 512);
    assert_eq!(answer.1["hits"][0]["excerpt"]["text"], "ř(Render)");
    // The MCP tool pages through the same lines. A page ends at 200 lines.
    let mut arguments = json!({"query": "Many", "query_match": "identifier"});
    for (want, next) in [
        (&["many-1", "many-2"][..], Some("2".to_owned())),
        (&["many-3"], None),
    ] {
        let answer = reader
            .call(&secret(READ_KEY), 1, "search", arguments.clone())
            .await;
        let answer = (200, super::mcp::body(answer));
        assert_eq!(roots(&answer), want);
        assert_eq!(answer.1["hits"][0]["lines"].as_array().unwrap().len(), 120);
        assert_eq!(covers(&answer), (Some(next.is_none()), next));
        arguments["cursor"] = after(&answer);
    }
    for without_query in [
        json!({"queries": ["a", "b"]}),
        json!({"order": "updated_at"}),
    ] {
        let mut arguments = without_query;
        arguments["query_match"] = json!("identifier");
        let refused = reader.call(&secret(READ_KEY), 1, "search", arguments).await;
        assert_eq!(refused["structuredContent"]["member"], "query_match");
    }
    // A page that left out lines makes no later page complete.
    let mut page = request.clone();
    page["query"] = json!("Many");
    page["limit"] = json!(2);
    page["cursor"] = after(&ask(&reader, page.clone()).await);
    let last = ask(&reader, page).await;
    assert_eq!(roots(&last), ["many-3"]);
    assert_eq!(covers(&last), (Some(false), None));
    let mut page = request.clone();
    page["query"] = json!("cache_key");
    page["limit"] = json!(75);
    let partial = ask(&reader, page.clone()).await;
    assert_eq!(roots(&partial).len(), 63);
    assert_eq!(partial.1["metadata"]["degraded"], json!(["lexical"]));
    assert_eq!(covers(&partial), (Some(false), Some("64".into())));
    page["query"] = json!("get");
    assert!(roots(&ask(&reader, page.clone()).await).is_empty());
    page["query"] = json!("whole");
    page["text_hits"] = Value::Null;
    page["group_documents"] = json!(false);
    let hits = ask(&reader, page.clone()).await;
    assert_eq!(roots(&hits), ["earlier", "later", "later"]);
    let hits = hits.1["hits"].as_array().unwrap();
    assert!(hits.iter().all(|h| h["score"] == h["lexical_score"]));
    assert!(hits.iter().any(|h| h["excerpt"]["text"] == short));
    assert!(hits[0]["excerpt"]["text"].as_str().unwrap().len() <= 512);
    for limit in [json!(1), json!(2), json!(5), Value::Null, json!(75)] {
        page["limit"] = limit;
        let answer = ask(&reader, page.clone()).await;
        let count = page["limit"].as_u64().unwrap_or(50).min(3) as usize;
        assert_eq!(answer.1["hits"], json!(hits[..count]));
        let next = (count < 3).then(|| count.to_string());
        assert_eq!(covers(&answer), (Some(next.is_none()), next));
    }
    page["group_documents"] = json!(true);
    page["excerpt_chars"] = json!(1200);
    page["consistency"] = Value::Null;
    let grouped = ask(&reader, page).await;
    assert_eq!(roots(&grouped), ["earlier", "later"]);
    // The second record of `later` holds the name, too.
    assert_eq!(covers(&grouped), (Some(false), None));
    assert_eq!(grouped.1["hits"][0]["excerpt"]["text"], long);
    request["filter"] = json!({"field":"root_id", "op":"eq", "value":"allowed"});
    let answer = ask(&reader, request.clone()).await;
    assert_eq!(roots(&answer), ["allowed"]);
    assert_eq!(answer.1["hits"][0]["excerpt"]["text"], line);
    // A record of an earlier page lost the name, so the others moved up.
    request["query"] = json!("Many");
    request["filter"] = Value::Null;
    request["cursor"] = after(&ask(&reader, request.clone()).await);
    let changed = json!({"upserts": [{"id": "many-1", "text": "whole", "readers": ["usr:x"]}]});
    let written = writer.post(WRITE_KEY, "dense-fixture", &changed).await;
    assert_eq!(written.0, 200);
    assert_eq!(ask(&reader, request).await, stale);
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_ranks_a_text_query_by_several_full_text_attributes_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["zeta", "alpha", "alpha beta"]);
    // `d` matches every ranking best but the caller may not read it. No text
    // holds the query: only the attributes do.
    let rows = [
        ("a", "alpha", "beta", json!(vec!["alpha"; 4097]), "usr:x"),
        (
            "b",
            "beta",
            "alpha",
            json!(["alpha beta", "alpha delta", "alpha x y"]),
            "usr:x",
        ),
        (
            "c",
            "gamma",
            "alpha alpha",
            json!(["beta", "alpha x y"]),
            "usr:x",
        ),
        (
            "d",
            "alpha",
            "alpha",
            json!(["alpha beta", "alpha beta"]),
            "usr:other",
        ),
        ("e", "delta", "delta", json!(["delta"]), "usr:x"),
    ];
    let upserts: Vec<Value> = rows
        .iter()
        .map(|(id, subject, body, tags, reader)| {
            json!({"id": id, "text": "zeta", "subject": subject, "body": body,
                   "tags": tags, "code": subject, "plain": subject, "readers": [reader]})
        })
        .collect();
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {
                        "attributes": {"subject": "string", "body": "string",
                                       "tags": {"array": "string"}, "code": "string",
                                       "plain": "string", "price": "float"},
                        "attribute_indexes": {
                            "subject": {"full_text": true},
                            "body": {"full_text": true},
                            "tags": {"full_text": true},
                            "code": {"full_text": true, "analyzer": {
                                "tokenizer": "ngram", "ngram_min_length": 1,
                                "ngram_max_length": 8, "prefix_only": true}},
                        },
                    },
                    "upserts": upserts,
                })
            )
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    // The documents the text lane scored, best first.
    let lexical = async |query: &str, attributes: Value, query_match: &str| {
        let mut body = json!({"query": query, "output": "metadata", "fields": {"scores": true},
                              "query_match": query_match, "consistency": "strong"});
        if !attributes.is_null() {
            body["query_attributes"] = attributes;
        }
        let answer = ask(&reader, body).await;
        assert_eq!(answer.0, 200, "{}", answer.1);
        let mut scored: Vec<(f64, String)> = answer.1["hits"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|hit| {
                Some((
                    hit.get("lexical_score")?.as_f64()?,
                    hit["root_id"].as_str()?.to_owned(),
                ))
            })
            .collect();
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        scored.into_iter().map(|(_, root)| root).collect::<Vec<_>>()
    };
    let by = |attribute: &str, weight: f64| json!({"attribute": attribute, "weight": weight});
    let sorted = |mut roots: Vec<String>| {
        roots.sort();
        roots
    };

    let snippets = async |query: &str, attributes: Value, fields: Value| {
        let body = json!({"query": query, "retrieval": "lexical", "query_match": "all",
                          "output": "metadata", "query_attributes": attributes,
                          "fields": fields, "consistency": "strong"});
        let answer = ask(&reader, body).await;
        assert_eq!(answer.0, 200, "{answer:?}");
        answer.1["hits"].as_array().unwrap().clone()
    };
    let both = json!([by("subject", 1.0), by("body", 1.0)]);
    let fields = json!({"snippet": true, "include": ["body"]});
    let hits = snippets("alpha", both, fields).await;
    assert_eq!(hits.len(), 3);
    let hit = |id| hits.iter().find(|h| h["root_id"] == id).unwrap();
    assert!(hit("a").get("snippet").is_none());
    assert_eq!(
        hit("c")["snippet"],
        json!({"field": "body", "text": "alpha alpha", "ranges": [[0, 5], [6, 11]]})
    );
    // Earlier elements of b hold only one of the two required words.
    let fields = json!({"snippet": true, "include": ["tags"]});
    let hits = snippets("alpha x", json!([by("tags", 1.0)]), fields).await;
    let b = hits.iter().find(|h| h["root_id"] == "b").unwrap();
    assert_eq!(
        b["snippet"],
        json!({"field": "tags", "index": 2, "text": "alpha x y", "ranges": [[0, 5], [6, 7]]})
    );

    // One attribute ranks by its own text: `a` alone has "alpha" in its
    // subject, `b` and `c` in their body (`d` is not readable).
    assert_eq!(
        lexical("alpha", json!([by("subject", 1.0)]), "any").await,
        ["a"]
    );
    assert_eq!(
        sorted(lexical("alpha", json!([by("body", 1.0)]), "any").await),
        ["b", "c"]
    );
    // An attribute indexed by the starts of its value ranks by them.
    assert_eq!(lexical("alp", json!([by("code", 1.0)]), "all").await, ["a"]);
    // Several attributes score the sum of their weighted scores, and the weights
    // decide the order of the three documents that match: the subject
    // outweighs the body, or the body the subject.
    let subject_first = lexical(
        "alpha",
        json!([by("subject", 10.0), by("body", 1.0)]),
        "any",
    )
    .await;
    assert_eq!(subject_first[0], "a");
    assert_eq!(subject_first.len(), 3);
    let body_first = lexical(
        "alpha",
        json!([by("subject", 1.0), by("body", 10.0)]),
        "any",
    )
    .await;
    assert_eq!(body_first[2], "a");
    assert_eq!(sorted(body_first), ["a", "b", "c"]);
    // `searchable_text` is one of the attributes, and the weight defaults to 1.
    let with_text = json!([{"attribute": "searchable_text"}, by("subject", 2.0)]);
    assert_eq!(lexical("alpha", with_text, "any").await, ["a"]);

    // A string array has one document per element. The query holds "alpha" and
    // "beta": no element of `a` or `c` holds both, `b` has one that does.
    let tags = json!([{"attribute": "tags"}]);
    assert_eq!(lexical("alpha beta", tags.clone(), "all").await, ["b"]);
    // Even the largest fetch (4,096 elements) fits only matches from `a`.
    // The refill must skip it and rank `b` above `c` by its best element.
    assert_eq!(lexical("alpha", tags.clone(), "any").await, ["a", "b", "c"]);
    // `contains` takes an array the same way.
    let contained = ask(
        &reader,
        json!({"query": "alpha", "output": "metadata",
               "contains": [{"attribute": "tags", "all": "alpha beta"}]}),
    )
    .await;
    assert_eq!(roots(&contained), ["b"]);

    // A later write is indexed by the commit as a segment of its own. `f` is
    // readable and `g` is not, and `g` matches as well as `f` does: it is
    // never a candidate, by an array or by several attributes.
    let later = [
        ("f", "alpha", "gamma", json!(["alpha"]), "usr:x"),
        ("g", "alpha", "alpha", json!(vec!["alpha"; 5]), "usr:other"),
    ];
    let upserts: Vec<Value> = later
        .iter()
        .map(|(id, subject, body, tags, reader)| {
            json!({"id": id, "text": "zeta", "subject": subject, "body": body,
                   "tags": tags, "code": subject, "plain": subject, "readers": [reader]})
        })
        .collect();
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": upserts}))
            .await
            .0,
        200
    );
    assert_eq!(lexical("alpha", tags, "any").await, ["a", "f", "b", "c"]);
    let weighted = json!([by("subject", 3.0), by("body", 1.0)]);
    let by_several = lexical("alpha", weighted, "any").await;
    assert!(by_several.contains(&"f".to_owned()), "{by_several:?}");
    assert!(!by_several.contains(&"g".to_owned()), "{by_several:?}");

    // Refused: an attribute with no full-text index, one that is
    // not text, an unknown one, an array next to another attribute, a repeat, a
    // weight out of range, no attribute, and more than eight.
    let nine: Vec<Value> = (0..9)
        .map(|n| json!({"attribute": format!("a{n}")}))
        .collect();
    for (attributes, member) in paired(
        [
            json!([{"attribute": "plain"}]),
            json!([{"attribute": "price"}]),
            json!([{"attribute": "missing"}]),
            json!([{"attribute": "tags"}, {"attribute": "subject"}]),
            json!([{"attribute": "subject"}, {"attribute": "subject"}]),
            json!([by("subject", 0.0)]),
            json!([by("subject", -1.0)]),
            json!([by("subject", 1e-100)]),
            json!([by("subject", 1e-7)]),
            json!([by("subject", 100.5)]),
            json!([]),
            json!(nine),
        ],
        [
            None,
            None,
            None,
            None,
            Some("query_attributes[1].attribute"),
            Some("query_attributes[0].weight"),
            Some("query_attributes[0].weight"),
            Some("query_attributes[0].weight"),
            Some("query_attributes[0].weight"),
            Some("query_attributes[0].weight"),
            Some("query_attributes"),
            Some("query_attributes"),
        ],
    ) {
        let body = json!({"query": "alpha", "output": "metadata", "query_attributes": attributes});
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{attributes}"
        );
    }
    // A ranking by attributes needs a text query, and a sub-query has its own.
    for (body, member) in paired(
        [
            json!({"vector": vector(7, 1024), "output": "metadata",
               "query_attributes": [{"attribute": "subject"}]}),
            json!({"order_by": [{"field": "root_id", "direction": "asc"}],
               "query_attributes": [{"attribute": "subject"}]}),
            json!({"sub_queries": [{"query": "alpha", "limit": 3}],
               "query_attributes": [{"attribute": "subject"}]}),
        ],
        [
            Some("query_attributes"),
            Some("query_attributes"),
            Some("query_attributes"),
        ],
    ) {
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{body}"
        );
    }
}

/// A text ranking finds words within the edits a request allows, and no others: one
/// insert, delete or substitute at 1, a transposition at 2, the first character as it
/// is. The analyzer of the index cuts the query, a row the caller may not read is no
/// candidate, and neither excerpt nor highlight claims a word that is not the query's.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_finds_the_near_spellings_of_a_text_query_on_storage() {
    let (config, root, writer) = started("").await;
    // 676 words at most two edits from "zebra", 104 of them before "zebru" in
    // alphabetical order.
    let many = ('a'..='z')
        .flat_map(|a| ('a'..='z').map(move |b| format!("z{a}{b}ra")))
        .collect::<Vec<_>>()
        .join(" ");
    // Words whose English stems ("tbawe" of "tbaweed") the stemmer would reduce
    // again, 148 of them within two edits of "trawe" and before "tyawl" in
    // alphabetical order.
    let stems = "bcdfghjklmnpqrstvwxz"
        .chars()
        .flat_map(|c| {
            "aeiou"
                .chars()
                .flat_map(move |v| "wxy".chars().map(move |k| (c, v, k)))
        })
        .filter(|(c, v, k)| {
            usize::from(*c != 'r') + usize::from(*v != 'a') + usize::from(*k != 'w') <= 2
        })
        .map(|(c, v, k)| format!("t{c}{v}{k}eed"))
        .collect::<Vec<_>>()
        .join(" ");
    let rows = [
        ("restore", "Long prefix 📦 Restore Restore", "usr:x"),
        ("word", "retrieval", "usr:x"),
        ("insert", "retrievals", "usr:x"),
        ("delete", "retrival", "usr:x"),
        ("substitute", "retriaval", "usr:x"),
        ("transpose", "retreival", "usr:x"),
        ("first", "zetrieval", "usr:x"),
        ("far", "retroactive", "usr:x"),
        ("both", "a retrival of Čáslav žluťoučký", "usr:x"),
        ("hidden", "retrieval", "usr:other"),
        ("hidden-near", "retrieva", "usr:other"),
        ("nearest", "zebru", "usr:x"),
        ("stem", "agreed", "usr:x"),
        ("stem-again", "agr", "usr:x"),
        ("many", &many, "usr:other"),
        ("turkish", "İzmir", "usr:x"),
        ("stems", &stems, "usr:other"),
        ("valid", "tyawl", "usr:x"),
    ];
    let mut texts: Vec<&str> = rows.iter().map(|(_, text, _)| *text).collect();
    texts.push("retrievel");
    embed(&root, &texts);
    let upserts: Vec<Value> = rows
        .iter()
        .map(|(id, text, reader)| {
            json!({"id": id, "text": text, "title": text, "code": text, "tags": [text],
                   "cut": format!("x-{text}"), "readers": [reader]})
        })
        .collect();
    let settings = json!({
        "attributes": {"title": "string", "code": "string", "cut": "string",
                       "tags": {"array": "string"}},
        "attribute_indexes": {
            "title": {"full_text": true, "analyzer": {"language": "english",
                                                      "ascii_folding": true}},
            "cut": {"full_text": true, "analyzer": {"tokenizer": "whitespace"}},
            "code": {"full_text": true, "analyzer": {"tokenizer": "ngram"}},
            "tags": {"full_text": true},
        },
    });
    let body = json!({"settings": settings, "upserts": upserts});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let refused = async |body: Value, member: Option<&str>| {
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{body}"
        );
    };
    // The answer, and the documents the text lane scored, best first.
    let search = async |query: &str, fuzziness: Value, more: Value| {
        let mut body = json!({"query": query, "query_fuzziness": fuzziness,
                              "fields": {"scores": true, "highlights": true},
                              "consistency": "strong"});
        for (name, value) in more.as_object().unwrap() {
            body[name] = value.clone();
        }
        let answer = ask(&reader, body).await;
        assert_eq!(answer.0, 200, "{}", answer.1);
        let hits = answer.1["hits"].as_array().unwrap().clone();
        let mut scored: Vec<(f64, String)> = hits
            .iter()
            .filter_map(|hit| {
                let score = hit.get("lexical_score")?.as_f64()?;
                Some((score, hit["root_id"].as_str()?.to_owned()))
            })
            .collect();
        scored.sort_by(|a, b| b.0.total_cmp(&a.0).then(a.1.cmp(&b.1)));
        let roots: Vec<String> = scored.into_iter().map(|(_, root)| root).collect();
        (hits, roots)
    };
    let found = async |query: &str, fuzziness: Value, more: Value| {
        let mut roots = search(query, fuzziness, more).await.1;
        roots.sort();
        roots
    };
    let none = json!({});
    for exact in [Value::Null, json!(0)] {
        assert_eq!(found("retrieval", exact, none.clone()).await, ["word"]);
    }
    let one = ["both", "delete", "insert", "substitute", "word"];
    assert_eq!(found("retrieval", json!(1), none.clone()).await, one);
    // Two edits, and `auto` for nine letters.
    let two = [
        "both",
        "delete",
        "insert",
        "substitute",
        "transpose",
        "word",
    ];
    for fuzziness in [json!(2), json!("auto")] {
        assert_eq!(found("Retrieval", fuzziness, none.clone()).await, two);
    }
    // `auto` is no edit for two characters and one for five.
    assert!(found("oa", json!("auto"), none.clone()).await.is_empty());
    assert_eq!(found("ož", json!(1), none.clone()).await, ["both"]);
    let (hits, _) = search("retrieval", json!(1), none.clone()).await;
    // A document with two near words, one to a term, ranks first.
    let (_, ranked) = search("retrivl žlutoučký", json!(1), none.clone()).await;
    assert_eq!(ranked, ["both", "delete"]);
    // More words are near than a term expands to: the nearest come first.
    assert_eq!(found("zebra", json!(2), none.clone()).await, ["nearest"]);
    // An excerpt shows the text, and marks only the words of the query.
    for hit in &hits {
        let excerpt = &hit["excerpt"];
        let marked = excerpt["highlights"].as_array().unwrap().len();
        assert_eq!(marked, usize::from(hit["root_id"] == "word"), "{hit}");
        assert!(!excerpt["text"].as_str().unwrap().is_empty());
    }
    // The analyzer of an attribute reduces the query as it did the value: folded and
    // stemmed, so "retrievals" is the exact word.
    let by = |attribute: &str| json!({"query_attributes": [{"attribute": attribute}]});
    let (hits, _) = search(
        "restroe",
        json!(2),
        json!({"retrieval": "lexical", "excerpt_chars": 15,
               "fields": {"snippet": true, "highlights": true}}),
    )
    .await;
    assert_eq!(
        hits[0]["snippet"],
        json!({"field": "searchable_text", "text": "ix 📦 Restore Re", "ranges": [[5, 12]]})
    );
    assert_eq!(hits[0]["excerpt"]["highlights"], json!([]));
    let (hits, _) = search(
        "CASLEV",
        json!(1),
        json!({"retrieval": "lexical", "query_attributes": [{"attribute": "title"}],
               "fields": {"snippet": true, "include": ["title"]}}),
    )
    .await;
    assert_eq!(
        hits[0]["snippet"],
        json!({"field": "title", "text": "a retrival of Čáslav žluťoučký", "ranges": [[14, 20]]})
    );
    assert_eq!(found("CASLEV", json!(1), by("title")).await, ["both"]);
    assert_eq!(
        found("Retrievals", json!(0), by("title")).await,
        ["insert", "word"]
    );
    // "agreed" is the term "agre" of the index, which the stemmer would reduce to "agr":
    // it is no near word, and no other word is found for it.
    assert!(found("agrex", json!(1), by("title")).await.is_empty());
    assert_eq!(found("agreed", json!(0), by("title")).await, ["stem"]);
    // The stems the stemmer would reduce again are no near words, and take no place
    // among the 50 of a term.
    assert_eq!(found("traweed", json!(2), by("title")).await, ["valid"]);
    // Lowercasing makes the `İ` of "İzmir" an `i` and a combining dot, which the
    // tokenizer would cut: the near word is asked for as "İzmir".
    assert_eq!(found("İzmir", json!(0), none.clone()).await, ["turkish"]);
    assert_eq!(found("izmir", json!(1), none.clone()).await, ["turkish"]);
    // A term holds what the tokenizer of the index leaves in a token, and the index
    // of an array has the words of its elements.
    assert_eq!(found("x-retrivl", json!(1), by("cut")).await, ["delete"]);
    assert_eq!(
        found("retrivl", json!(1), by("tags")).await,
        ["both", "delete"]
    );
    // Several attributes, with conditions that stay exact.
    let several = json!({"query_attributes": [{"attribute": "title", "weight": 2},
                                              {"attribute": "searchable_text"}],
                         "contains": [{"attribute": "title", "all": "retrival"}]});
    assert_eq!(
        found("retrieval", json!(1), several).await,
        ["both", "delete"]
    );
    // A later write is indexed as a segment of its own, and shares the vocabulary.
    let later = json!({"upserts": [
        {"id": "later", "text": "retrievel", "readers": ["usr:x"]},
        {"id": "later-hidden", "text": "retrievel", "readers": ["usr:other"]},
    ]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &later).await.0, 200);
    let mut more = one.to_vec();
    more.insert(3, "later");
    assert_eq!(found("retrieval", json!(1), none).await, more);

    // Refused: other values, no text ranking, a sub-query, an n-gram index, every term
    // required, and more terms than the limit, whatever the number of attributes.
    for fuzziness in [json!(3), json!(-1), json!(1.5), json!("2"), json!("fuzzy")] {
        refused(
            json!({"query": "retrieval", "query_fuzziness": fuzziness}),
            Some("query_fuzziness"),
        )
        .await;
    }
    for (body, member) in paired(
        [
            json!({"vector": vector(7, 1024), "query_fuzziness": 1}),
            json!({"order_by": [{"field": "root_id", "direction": "asc"}], "query_fuzziness": 1}),
            json!({"sub_queries": [{"query": "retrieval", "limit": 3}], "query_fuzziness": 1}),
            json!({"query": "retrieval", "query_fuzziness": 1,
               "query_attributes": [{"attribute": "code"}]}),
            json!({"query": "retrieval", "query_fuzziness": 1, "query_match": "all"}),
            json!({"query": "retrieval", "query_fuzziness": 0, "query_match": "all"}),
            json!({"query": "retrieval", "query_fuzziness": 0,
               "query_attributes": [{"attribute": "code"}]}),
            json!({"query": "retrieval", "phrase": {"text": "retrieval", "query_fuzziness": 1}}),
            json!({"query": "retrieval",
               "contains": [{"attribute": "title", "all": "retrieval", "query_fuzziness": 1}]}),
        ],
        [
            Some("query_fuzziness"),
            Some("query_fuzziness"),
            Some("query_fuzziness"),
            None,
            Some("query_fuzziness"),
            Some("query_fuzziness"),
            None,
            None,
            None,
        ],
    ) {
        refused(body, member).await;
    }
    let words = |count: usize| {
        let word = |n: usize| format!("word{}", char::from(b'a' + u8::try_from(n).unwrap() % 26));
        (0..count)
            .map(|n| word(n) + &"z".repeat(n / 26))
            .collect::<Vec<_>>()
            .join(" ")
    };
    assert!(found(&words(32), json!(1), json!({})).await.is_empty());
    refused(json!({"query": words(33), "query_fuzziness": 1}), None).await;
    refused(
        json!({"query": words(17), "query_fuzziness": 1,
                   "query_attributes": [{"attribute": "title"}, {"attribute": "searchable_text"}]}),
        None,
    )
    .await;
    refused(
        json!({"queries": ["retrieval", words(33)], "query_fuzziness": "auto"}),
        None,
    )
    .await;
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_boosts_a_ranking_by_an_attribute_and_by_recency_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["alpha"]);
    // The vector `embed` gives the text "alpha": the documents hold it, or its
    // opposite.
    let alpha: Vec<f32> = (0..1024)
        .map(|d: usize| ((2000 * (d + 7)) as f32).sin())
        .collect();
    let towards = |sign: f32| alpha.iter().map(|x| x * sign).collect::<Vec<f32>>();
    // `a`, `b` and `c` match the query best, by text and by vector, and tie.
    // `f` matches it worst and is the most viewed and the most recent. `g`
    // matches it best and has more of both, but the caller may not read it.
    let long = "alpha beta gamma delta epsilon zeta eta theta iota kappa lambda";
    let rows = [
        ("a", "alpha", 1.0, 1.0, "2020-01-01T00:00:00Z", "usr:x"),
        ("b", "alpha", 1.0, 2.0, "2020-01-02T00:00:00Z", "usr:x"),
        ("c", "alpha", 1.0, -3.0, "2020-01-03T00:00:00Z", "usr:x"),
        ("f", long, -1.0, 500.0, "2026-11-20T00:00:00Z", "usr:x"),
        ("g", "alpha", 1.0, 1e9, "2026-11-22T00:00:00Z", "usr:other"),
    ];
    let upserts: Vec<Value> = rows
        .iter()
        .map(|(id, text, sign, views, seen, reader)| {
            json!({"id": id, "text": text, "vector": towards(*sign), "views": views,
                   "seen": seen, "title": id, "readers": [reader]})
        })
        .collect();
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {"attributes": {"views": "float", "seen": "datetime",
                                                "title": "string"}},
                    "upserts": upserts,
                })
            )
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let with = |mut body: Value, boosts: Value| {
        body["output"] = json!("metadata");
        if !boosts.is_null() {
            body["boosts"] = boosts;
        }
        body
    };
    let ask_with = async |body: Value, boosts: Value| ask(&reader, with(body, boosts)).await;
    let views = json!({"function": "attribute", "attribute": "views", "weight": 2.0,
                       "midpoint": 100.0});
    let recent = json!({"function": "recency", "attribute": "seen", "weight": 2.0,
                        "midpoint": "7d", "origin": "2026-11-23T00:00:00Z"});
    // A text query with no vector of the request's own: both lanes rank it.
    let text = json!({"query": "alpha", "limit": 2});

    // By relevance alone `f` comes last of the four, outside the top 2.
    assert_eq!(
        roots(&ask_with(json!({"query": "alpha", "limit": 4}), Value::Null).await),
        ["a", "b", "c", "f"]
    );
    assert_eq!(
        roots(&ask_with(text.clone(), Value::Null).await),
        ["a", "b"]
    );
    // A boost lifts it to the first rank, and the other hit is the one the
    // boost favours among the rest: the more viewed `b`, the more recent `c`.
    // A negative value counts as 0, and a weight of 0 changes nothing.
    for (boosts, expected) in [
        (json!([views]), ["f", "b"]),
        (json!([recent]), ["f", "c"]),
        (json!([views, recent]), ["f", "b"]),
        (
            json!([{"function": "attribute", "attribute": "views", "weight": 0.0,
                    "midpoint": 1.0}]),
            ["a", "b"],
        ),
    ] {
        assert_eq!(
            roots(&ask_with(text.clone(), boosts.clone()).await),
            expected,
            "{boosts}"
        );
    }
    // The same for a ranking by vector alone, and for the caller's rows only:
    // `g` never shows, whatever its values.
    let by_vector = json!({"vector": alpha, "limit": 2});
    assert_eq!(
        roots(&ask_with(by_vector.clone(), Value::Null).await),
        ["a", "b"]
    );
    assert_eq!(
        roots(&ask_with(by_vector, json!([views])).await),
        ["f", "b"]
    );
    // A hybrid request with its own vector is boosted the same way.
    let hybrid = json!({"query": "alpha", "vector": alpha, "limit": 2});
    assert_eq!(roots(&ask_with(hybrid, json!([views])).await), ["f", "b"]);
    // `updated_at` takes recency as well.
    let updated = json!([{"function": "recency", "attribute": "updated_at", "weight": 1.0,
                          "midpoint": "1d", "origin": "2026-11-23T00:00:00Z"}]);
    assert_eq!(roots(&ask_with(text.clone(), updated).await).len(), 2);

    // A boost needs a declared attribute of the right type, a weight from 0 to
    // 1000000, a midpoint above 0, an origin, and at most 8 of them. It does
    // not go with a listing, which has no ranking, or with sub-queries or a
    // fusion, which rank by their own rules.
    let refused = paired(
        [
            json!([{"function": "recency", "attribute": "views", "weight": 1.0,
                "midpoint": "7d", "origin": "2026-11-23T00:00:00Z"}]),
            json!([{"function": "attribute", "attribute": "seen", "weight": 1.0, "midpoint": 1.0}]),
            json!([{"function": "attribute", "attribute": "title", "weight": 1.0, "midpoint": 1.0}]),
            json!([{"function": "attribute", "attribute": "missing", "weight": 1.0, "midpoint": 1.0}]),
            json!([{"function": "attribute", "attribute": "views", "weight": -1.0, "midpoint": 1.0}]),
            json!([{"function": "attribute", "attribute": "views", "weight": 1000001.0,
                "midpoint": 1.0}]),
            json!([{"function": "attribute", "attribute": "views", "weight": 1.0, "midpoint": 0.0}]),
            json!([{"function": "attribute", "attribute": "views", "weight": 1.0, "midpoint": -1.0}]),
            json!([{"function": "attribute", "attribute": "views", "weight": 1.0}]),
            json!([{"function": "recency", "attribute": "seen", "weight": 1.0, "midpoint": "0s",
                "origin": "2026-11-23T00:00:00Z"}]),
            json!([{"function": "recency", "attribute": "seen", "weight": 1.0, "midpoint": "7",
                "origin": "2026-11-23T00:00:00Z"}]),
            json!([{"function": "recency", "attribute": "seen", "weight": 1.0, "midpoint": "7d"}]),
            json!([{"function": "recency", "attribute": "seen", "weight": 1.0, "midpoint": "7d",
                "origin": "yesterday"}]),
            json!([{"function": "log", "attribute": "views", "weight": 1.0, "midpoint": 1.0}]),
            json!([{"function": "attribute", "attribute": "views", "weight": 1.0, "midpoint": 1.0,
                "extra": true}]),
            json!([]),
            Value::Array(vec![views.clone(); 9]),
        ],
        [
            None,
            None,
            None,
            None,
            Some("boosts[0].weight"),
            Some("boosts[0].weight"),
            Some("boosts[0].midpoint"),
            Some("boosts[0].midpoint"),
            Some("boosts[0].midpoint"),
            Some("boosts[0].midpoint"),
            Some("boosts[0]"),
            Some("boosts[0].origin"),
            Some("boosts[0]"),
            Some("boosts[0].function"),
            None,
            Some("boosts"),
            Some("boosts"),
        ],
    );
    for (boosts, member) in refused {
        assert_eq!(
            ask_with(text.clone(), boosts.clone()).await,
            (400, invalid(member)),
            "{boosts}"
        );
    }
    for (body, member) in paired(
        [
            json!({"order": "updated_at"}),
            json!({"sub_queries": [{"query": "alpha", "limit": 3}]}),
            json!({"queries": ["alpha", "bravo"], "fusion": {"method": "rrf"}}),
        ],
        [Some("boosts"), Some("boosts"), Some("boosts")],
    ) {
        assert_eq!(
            ask_with(body.clone(), json!([views])).await,
            (400, invalid(member)),
            "{body}"
        );
    }
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_caps_the_hits_per_attribute_value_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["alpha"]);
    let alpha: Vec<f32> = (0..1024)
        .map(|d: usize| ((2000 * (d + 7)) as f32).sin())
        .collect();
    // `a` to `e` match the query equally, by text and by vector, so they rank
    // by their ids. `0h` would rank first, but the caller may not read it.
    let rows = [
        ("0h", "red", "en", "usr:other"),
        ("a", "red", "en", "usr:x"),
        ("b", "red", "en", "usr:x"),
        ("c", "red", "de", "usr:x"),
        ("d", "blue", "en", "usr:x"),
        ("e", "blue", "de", "usr:x"),
    ];
    let upserts: Vec<Value> = rows
        .iter()
        .map(|(id, kind, lang, reader)| {
            json!({"id": id, "text": "alpha", "vector": alpha, "kind": kind, "lang": lang,
                   "readers": [reader]})
        })
        .collect();
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {"attributes": {"kind": "string", "lang": "string",
                                                "views": "float"}},
                    "upserts": upserts,
                })
            )
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let with = |mut body: Value, members: Value| {
        body["output"] = json!("metadata");
        for (name, member) in members.as_object().into_iter().flatten() {
            body[name] = member.clone();
        }
        body
    };
    let ask_with = async |body: Value, members: Value| ask(&reader, with(body, members)).await;
    let by_kind = json!([{"attribute": "kind", "max": 2}]);
    let by_lang = json!([{"attribute": "lang", "max": 2}]);
    let both = json!([{"attribute": "kind", "max": 2}, {"attribute": "lang", "max": 2}]);
    // Text and vector alone, and the two fused.
    let rankings = [
        json!({"query": "alpha", "limit": 5}),
        json!({"vector": alpha, "limit": 5}),
        json!({"query": "alpha", "vector": alpha, "limit": 5}),
    ];
    for ranking in rankings {
        let plain = ask_with(ranking.clone(), json!({})).await;
        assert_eq!(roots(&plain), ["a", "b", "c", "d", "e"], "{ranking}");
        // Without the new members, or with `group_documents` on, the answer is the same.
        let grouped = ask_with(ranking.clone(), json!({"group_documents": true})).await;
        assert_eq!(grouped.1["hits"], plain.1["hits"], "{ranking}");
        // A cap is hard: `c` is over the two reds, and no one takes its place
        // but the next candidates.
        for (caps, expected) in [
            (&by_kind, vec!["a", "b", "d", "e"]),
            (&by_lang, vec!["a", "b", "c", "e"]),
            (&both, vec!["a", "b", "e"]),
            // Every row is `api`; no row has an author.
            (
                &json!([{"attribute": "source_type", "max": 3}]),
                vec!["a", "b", "c"],
            ),
            (
                &json!([{"attribute": "author", "max": 1}]),
                vec!["a", "b", "c", "d", "e"],
            ),
        ] {
            assert_eq!(
                roots(&ask_with(ranking.clone(), json!({"caps": caps})).await),
                expected,
                "{ranking} {caps}"
            );
        }
        // The limit still applies after the cap.
        let mut limited = ranking.clone();
        limited["limit"] = json!(3);
        assert_eq!(
            roots(&ask_with(limited, json!({"caps": by_kind})).await),
            ["a", "b", "d"],
            "{ranking}"
        );
    }

    // A cap names a declared `string` attribute or `author`, `project` or
    // `source_type`, 1 to 4 times, once each, and at most 1 to 75 hits; the
    // members go with neither a listing nor `queries` nor `sub_queries`.
    let text = json!({"query": "alpha", "limit": 5});
    let cap = |attribute: &str, max: Value| json!([{"attribute": attribute, "max": max}]);
    let refused = paired(
        [
            cap("views", json!(1)),
            cap("missing", json!(1)),
            cap("updated_at", json!(1)),
            cap("kind", json!(0)),
            cap("kind", json!(76)),
            cap("kind", json!(-1)),
            cap("kind", json!("2")),
            json!([{"attribute": "kind"}]),
            json!([{"attribute": "kind", "max": 1, "extra": true}]),
            json!([{"attribute": "kind", "max": 1}, {"attribute": "kind", "max": 2}]),
            json!([]),
            json!([{"attribute": "kind", "max": 1}, {"attribute": "lang", "max": 1},
               {"attribute": "author", "max": 1}, {"attribute": "project", "max": 1},
               {"attribute": "source_type", "max": 1}]),
        ],
        [
            None,
            None,
            None,
            Some("caps[0].max"),
            Some("caps[0].max"),
            Some("caps[0].max"),
            Some("caps[0].max"),
            Some("caps[0].max"),
            None,
            Some("caps[1].attribute"),
            Some("caps"),
            Some("caps"),
        ],
    );
    for (caps, member) in refused {
        assert_eq!(
            ask_with(text.clone(), json!({"caps": caps})).await,
            (400, invalid(member)),
            "{caps}"
        );
    }
    for (members, member) in paired(
        [
            json!({"group_documents": "no"}),
            json!({"group_documents": 1}),
        ],
        [Some("group_documents"), Some("group_documents")],
    ) {
        assert_eq!(
            ask_with(text.clone(), members.clone()).await,
            (400, invalid(member)),
            "{members}"
        );
    }
    // Grouping on is the default, so saying it is no refusal.
    assert_eq!(
        ask_with(
            json!({"queries": ["alpha", "bravo"]}),
            json!({"group_documents": true})
        )
        .await
        .0,
        200
    );
    for body in [
        json!({"order": "updated_at"}),
        json!({"queries": ["alpha", "bravo"]}),
        json!({"queries": ["alpha", "bravo"], "fusion": {"method": "rrf"}}),
        json!({"sub_queries": [{"query": "alpha", "limit": 3}]}),
    ] {
        for (members, member) in paired(
            [json!({"caps": by_kind}), json!({"group_documents": false})],
            [Some("caps"), Some("group_documents")],
        ) {
            assert_eq!(
                ask_with(body.clone(), members.clone()).await,
                (400, invalid(member)),
                "{body} {members}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_reranks_as_a_query_asks_within_the_spend_limit_on_storage() {
    let provider = super::rerank_provider::Provider::open().await;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    // Room for seven provider calls of at most 10 millionths of a dollar.
    configure(
        &config,
        &address,
        &format!(
            "[namespace.rerank]\nendpoint='{}'\nmodel='fixture-rerank'\napi_key={{env='FYRR_TEST_SECRET'}}\n\
             candidates=75\nweight=1\ndeadline='5s'\nspend_limit_microusd=75\nmax_call_cost_microusd=10\n",
            provider.endpoint
        ),
    );
    let texts = ["alpha", "bravo", "charlie", "delta"];
    embed(&root, &texts);
    let writer = Writer::start(&config, &root, address).await;
    let tags = [Some("red"), Some("blue"), None, Some("green")];
    let upserts: Vec<Value> = texts
        .iter()
        .zip(tags)
        .map(|(text, tag)| {
            let mut row = json!({"id": &text[..1], "text": text, "readers": ["usr:x"]});
            if let Some(tag) = tag {
                row["tag"] = json!(tag);
            }
            row
        })
        .collect();
    let settings = json!({"attributes": {"tag": "string", "price": "float"}});
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": upserts})
            )
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let search = |rerank: Value| {
        let mut body = json!({"query": "alpha", "limit": 4, "output": "metadata"});
        if !rerank.is_null() {
            body["rerank"] = rerank;
        }
        body
    };
    let last_request = || {
        provider
            .state
            .requests
            .lock()
            .unwrap()
            .last()
            .unwrap()
            .clone()
    };
    let documents = |request: &Value| {
        let mut documents: Vec<String> = request["documents"]
            .as_array()
            .unwrap()
            .iter()
            .map(|text| text.as_str().unwrap().to_owned())
            .collect();
        documents.sort();
        documents
    };

    // Switched off, the request makes no call and keeps the fusion order.
    let off = ask(&reader, search(json!({"enabled": false}))).await;
    let fused = roots(&off);
    assert_eq!(fused.len(), 4);
    assert_eq!(provider.calls(), 0);
    let reversed: Vec<String> = fused.iter().rev().cloned().collect();

    // Without the member the namespace's policy applies: the fixture provider
    // puts the last candidate first, and scores the text of the record.
    let mut body = search(Value::Null);
    body["diagnostics"] = json!(true);
    let policy = reader
        .post(secret(RECALL_KEY), "dense-fixture/query", &body)
        .await;
    assert_eq!(roots(&policy), reversed);
    let telemetry = &policy.1["metadata"]["telemetry"];
    assert_eq!(telemetry["diagnostics"]["rerank"], true);
    assert!(telemetry.get("rerank_us").is_none());
    assert_eq!(provider.calls(), 1);
    let request = last_request();
    assert_eq!(request["query"], "alpha");
    assert_eq!(documents(&request), texts);

    // The request names the text the candidates are scored against.
    let named = ask(&reader, search(json!({"query": "something else"}))).await;
    assert_eq!(roots(&named), reversed);
    assert_eq!(provider.calls(), 2);
    assert_eq!(last_request()["query"], "something else");

    // And the attribute: a string one, with "" for a row that sets none, or
    // the namespace's text attribute.
    assert_eq!(
        roots(&ask(&reader, search(json!({"attribute": "tag"}))).await),
        reversed
    );
    assert_eq!(provider.calls(), 3);
    assert_eq!(documents(&last_request()), ["", "blue", "green", "red"]);
    assert_eq!(
        roots(&ask(&reader, search(json!({"attribute": "text"}))).await),
        reversed
    );
    assert_eq!(provider.calls(), 4);
    assert_eq!(documents(&last_request()), texts);

    // Anything else is refused, before any call.
    for (rerank, member) in paired(
        [
            json!({"attribute": "price"}),
            json!({"attribute": "nope"}),
            json!({"query": ""}),
            json!({"enabled": "yes"}),
            json!({"other": 1}),
        ],
        [
            None,
            None,
            Some("rerank.query"),
            Some("rerank.enabled"),
            None,
        ],
    ) {
        assert_eq!(
            ask(&reader, search(rerank.clone())).await,
            (400, invalid(member)),
            "{rerank}"
        );
    }
    // A listing has no ranking to rerank, so only switching it off is no refusal.
    for (rerank, status) in [
        (json!({}), 400),
        (json!({"query": "alpha"}), 400),
        (json!({"attribute": "text"}), 400),
        (json!({"enabled": false}), 200),
    ] {
        let listing =
            json!({"order": "updated_at", "output": "metadata", "rerank": rerank.clone()});
        assert_eq!(ask(&reader, listing).await.0, status, "{rerank}");
    }
    assert_eq!(provider.calls(), 4);

    // A search by vector alone has no text to score against, unless the
    // request supplies it.
    let by_vector = |rerank: Value| {
        let mut body = json!({"vector": vector(0, 1024), "limit": 4, "output": "metadata"});
        if !rerank.is_null() {
            body["rerank"] = rerank;
        }
        body
    };
    assert_eq!(roots(&ask(&reader, by_vector(Value::Null)).await).len(), 4);
    assert_eq!(provider.calls(), 4);
    assert_eq!(
        roots(&ask(&reader, by_vector(json!({"query": "alpha"}))).await).len(),
        4
    );
    assert_eq!(provider.calls(), 5);

    // Only the text arm spends a call. Its last candidate wins, and only
    // that winner can join the vector arm in the fused answer.
    let mixed = json!({
        "sub_queries": [
            {"vector": vector(0, 1024), "limit": 1,
             "filter": {"field": "root_id", "op": "eq", "value": fused[0]}},
            {"query": "alpha", "limit": 1}
        ],
        "fusion": {"method": "rrf", "weights": [2.0, 1.0]},
        "limit": 4, "output": "metadata"
    });
    let answer = ask(&reader, mixed).await;
    assert_eq!(roots(&answer), [fused[0].as_str(), reversed[0].as_str()]);
    assert_eq!(answer.1["hits"][1]["query_index"], 1);
    assert_eq!(provider.calls(), 6);
    assert_eq!(last_request()["query"], "alpha");
    assert_eq!(documents(&last_request()), texts);

    // The provider scores as many fused candidates as the namespace asks for,
    // whatever the limit of the request.
    let fillers: Vec<Value> = (0..80)
        .map(|n| json!({"id": format!("f{n}"), "text": "filler", "vector": vector(100 + n, 1024), "readers": ["usr:x"]}))
        .collect();
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": fillers}))
            .await
            .0,
        200
    );
    let pooled = json!({"query": "filler", "vector": vector(100, 1024), "limit": 4,
                        "output": "metadata", "consistency": "strong"});
    assert_eq!(roots(&ask(&reader, pooled).await).len(), 4);
    assert_eq!(provider.calls(), 7);
    assert_eq!(documents(&last_request()).len(), 75);

    // The spend limit is the namespace's, whoever asks: the next call is not
    // made and the answer says so.
    let fused = roots(&ask(&reader, search(json!({"enabled": false}))).await);
    let spent = ask(&reader, search(json!({"query": "again"}))).await;
    assert_eq!(roots(&spent), fused);
    assert_eq!(spent.1["metadata"]["degraded"], json!(["rerank"]));
    assert_eq!(provider.calls(), 7);
}

/// A namespace declares named vector attributes beside the built-in `vector`,
/// each with its own dimensions and index: a query names the one it searches,
/// text is embedded only for an attribute that names a `string` attribute it
/// is embedded from, a row may leave one null, and a row nobody may read is
/// not returned though it is the nearest one.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_searches_named_vector_attributes_on_storage() {
    let (config, root, writer) = started("").await;
    let ids = ["a", "b", "c", "d", "e", "f"];
    let mut upserts: Vec<Value> = Vec::new();
    for (n, id) in ids.iter().enumerate() {
        let mut row = json!({
            "id": id,
            "text": format!("row{id}"),
            "vector": vector(n, 1024),
            "readers": ["grp:allow"],
        });
        // Row e has no `image` and row f no caption: their vectors are null.
        if *id != "e" {
            row["image"] = json!(vector(10 + n, 1024));
        }
        if *id != "f" {
            // The provider embeds the caption: the vector is not in the row.
            let caption = format!("caption {id}");
            root.embedding.insert_both(&caption, vector(20 + n, 1024));
            row["caption"] = json!(caption);
        }
        if n < 3 {
            row["small"] = json!(vector(30 + n, 16));
            row["order"] = json!(vector(40 + n, 8));
        }
        upserts.push(row);
    }
    // As near to every query as a row can be, but nobody may read it.
    upserts.push(json!({
        "id": "hidden",
        "text": "rowhidden",
        "vector": vector(1, 1024),
        "image": vector(11, 1024),
        "caption": "caption b",
        "readers": ["usr:nobody"],
    }));
    let settings = json!({
        "attributes": {"caption": "string"},
        "vectors": {
            "image": {"dimensions": 1024},
            "caption_vec": {"dimensions": 1024, "from": "caption"},
            "small": {"dimensions": 16},
            // Names that are words of SQL: a predicate on them needs quoting.
            "order": {"dimensions": 8},
            "null": {"dimensions": 1024, "from": "caption"},
        },
    });
    writer
        .upsert(
            "dense-fixture",
            &json!({"settings": settings, "upserts": upserts}),
            7,
        )
        .await;

    // The manifest records them, with an index of each.
    let (_, manifest) = super::hosts::publication(&config).await;
    assert_eq!(manifest.schema_version.major, 6);
    assert_eq!(
        manifest
            .settings
            .namespace
            .vectors
            .keys()
            .collect::<Vec<_>>(),
        ["caption_vec", "image", "null", "order", "small"]
    );
    let indexes: Vec<_> = manifest.indexes.iter().map(|i| i.name.as_str()).collect();
    for name in [
        "vector_idx",
        "vec_image_idx",
        "vec_caption_vec_idx",
        "vec_small_idx",
        "vec_order_idx",
        "vec_null_idx",
    ] {
        assert!(indexes.contains(&name), "{name} is not among {indexes:?}");
    }

    let mut client = Mcp::open(&config);
    let mut listed = |arguments: Value| -> Vec<String> {
        let mut arguments = arguments;
        arguments["output"] = json!("metadata");
        crate::dense_path::hit_roots(&body(client.call("search", arguments)))
    };
    let sorted = |mut ids: Vec<String>| {
        ids.sort();
        ids
    };

    // The default attribute is the built-in vector, as before.
    let built_in = listed(json!({"vector": vector(1, 1024), "limit": 10}));
    assert_eq!(built_in.len(), 6);
    assert_eq!(built_in[0], "b");
    assert!(!built_in.contains(&"hidden".to_owned()));

    // A query that names an attribute searches its column: the nearest row is
    // the one whose `image` is the query, never the hidden one that ties with
    // it, and row e, which has none, is not returned at all.
    let image =
        listed(json!({"vector": vector(11, 1024), "vector_attribute": "image", "limit": 10}));
    assert_eq!(image[0], "b");
    assert_eq!(sorted(image.clone()), ["a", "b", "c", "d", "f"]);
    // An exact search finds the same rows in the same order.
    assert_eq!(
        listed(
            json!({"vector": vector(11, 1024), "vector_attribute": "image", "limit": 10, "exact": true})
        ),
        image
    );
    // The filter bounds it, and the permissions still bound the scan.
    assert_eq!(
        sorted(listed(json!({
            "vector": vector(11, 1024),
            "vector_attribute": "image",
            "exact": true,
            "filter": {"field": "root_id", "op": "in", "value": ["a", "c", "e", "hidden"]},
        }))),
        ["a", "c"]
    );

    // The dimensions are the attribute's own.
    let small = listed(json!({"vector": vector(31, 16), "vector_attribute": "small", "limit": 10}));
    assert_eq!(small[0], "b");
    assert_eq!(sorted(small), ["a", "b", "c"]);

    let order = listed(json!({"vector": vector(41, 8), "vector_attribute": "order", "limit": 10}));
    assert_eq!(order[0], "b");
    assert_eq!(sorted(order), ["a", "b", "c"]);

    // A caption's embedding is made by the writer; a query text is embedded by
    // the namespace's model for an attribute that is embedded from text, and
    // the row without a caption is not returned.
    let caption =
        listed(json!({"query": "caption c", "vector_attribute": "caption_vec", "limit": 10}));
    assert_eq!(caption[0], "c");
    assert_eq!(sorted(caption), ["a", "b", "c", "d", "e"]);
    let tie = listed(json!({"query": "caption b", "vector_attribute": "caption_vec", "limit": 10}));
    assert_eq!(tie[0], "b");
    assert!(!tie.contains(&"hidden".to_owned()));
    assert_eq!(
        sorted(listed(
            json!({"vector": vector(22, 1024), "vector_attribute": "caption_vec", "limit": 10})
        )),
        ["a", "b", "c", "d", "e"]
    );
    // Row f has no caption and so no vector, but its text is what "rowf" says: a
    // text query of an attribute selects only the rows that have a vector, so the
    // lexical lane does not return it either, exact or not, whatever the
    // attribute is called.
    root.embedding.insert_both("rowf", vector(25, 1024));
    for attribute in ["caption_vec", "null"] {
        for exact in [false, true] {
            let found = listed(json!({
                "query": "rowf",
                "vector_attribute": attribute,
                "limit": 10,
                "exact": exact,
            }));
            assert!(
                !found.contains(&"f".to_owned()),
                "{attribute} {exact}: {found:?}"
            );
            assert!(!found.contains(&"hidden".to_owned()), "{attribute} {exact}");
            assert_eq!(found.len(), 5, "{attribute} {exact}: {found:?}");
        }
    }

    // A name the namespace does not declare, a text query of an attribute that
    // is not embedded from text, and a vector of another dimension are refused.
    for arguments in [
        json!({"vector": vector(11, 1024), "vector_attribute": "nope"}),
        json!({"query": "rowa", "vector_attribute": "image"}),
        json!({"vector": vector(11, 1024), "vector_attribute": "small"}),
        json!({"vector": vector(31, 16), "vector_attribute": "image"}),
        json!({"vector": vector(31, 16)}),
        json!({"query": "rowa", "vector_attribute": "vector"}),
    ] {
        error(client.call("search", arguments), "invalid_argument");
    }

    // A patch keeps the stored vectors: it brings none, and it cannot change
    // the attribute one was embedded from.
    for (patch, code) in [
        (
            json!({"id": "a", "image": vector(10, 1024)}),
            "vector_not_patchable",
        ),
        (
            json!({"id": "a", "caption": "caption z"}),
            "text_not_patchable",
        ),
    ] {
        assert_eq!(
            writer
                .post(WRITE_KEY, "dense-fixture", &json!({"patches": [patch]}))
                .await,
            (400, json!({"error": code}))
        );
    }
    // A vector of another dimension is refused, and the vector attributes are
    // fixed for the life of the namespace.
    let row = json!({"id": "x", "text": "rowx", "image": vector(10, 16)});
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": [row]}))
            .await,
        (400, json!({"error": "vector_invalid"}))
    );
    let more = json!({"settings": {"vectors": {"extra": {"dimensions": 8}}}, "upserts": [{"id": "x", "text": "rowx"}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &more).await,
        (409, json!({"error": "namespace_settings_fixed"}))
    );
}

/// A multi-vector attribute holds a list of vectors in each row, and a query of
/// several vectors is one query that Lance scores by the best similarity of each
/// of them: the nearest row is the one that holds all of them, though a row
/// nobody may read does too. A row with no vectors is no result. The same holds
/// under both element types and below the number of vectors an index is trained
/// from, where the search scans, and above it, where the index answers.
async fn multi_vector_case(element: &str, background: usize) {
    // Not an open namespace: its readers are enforced.
    let (config, root, writer) = started("").await;
    let axis = |pairs: &[(usize, f32)]| {
        let mut vector = vec![0.0_f32; 16];
        for (at, value) in pairs {
            vector[*at] = *value;
        }
        vector
    };
    // The query is the axes 0 and 1. A holds both, B holds the second at
    // cosine 0.9, C at 0.5 and D holds each at 0.6 and 0.5; E and F have none.
    let planted = [
        ("a", vec![axis(&[(0, 1.0)]), axis(&[(1, 1.0)])]),
        ("b", vec![axis(&[(0, 1.0)]), axis(&[(1, 0.9), (2, 0.436)])]),
        ("c", vec![axis(&[(0, 1.0)]), axis(&[(1, 0.5), (2, 0.866)])]),
        (
            "d",
            vec![axis(&[(0, 0.6), (3, 0.8)]), axis(&[(1, 0.5), (2, 0.866)])],
        ),
    ];
    let mut upserts: Vec<Value> = Vec::new();
    for (n, (id, tokens)) in planted.iter().enumerate() {
        upserts.push(json!({
            "id": id, "text": format!("row{id}"), "vector": vector(n, 1024),
            "readers": ["grp:allow", "usr:x"], "tokens": tokens,
        }));
    }
    upserts.push(json!({
        "id": "e", "text": "rowe", "vector": vector(4, 1024), "readers": ["grp:allow", "usr:x"],
    }));
    upserts.push(json!({
        "id": "f", "text": "rowf", "vector": vector(5, 1024), "readers": ["grp:allow", "usr:x"],
        "tokens": [],
    }));
    // As near to the query as a row can be, but nobody may read it.
    upserts.push(json!({
        "id": "hidden", "text": "rowhidden", "vector": vector(6, 1024),
        "readers": ["usr:nobody"], "tokens": [axis(&[(0, 1.0)]), axis(&[(1, 1.0)])],
    }));
    // Rows of eight vectors near the axes 8 to 15, away from the query.
    for n in 0..background {
        let tokens: Vec<_> = (0..8)
            .map(|j| {
                (0..16)
                    .map(|d| {
                        let noise = ((n * 31 + j * 17 + d * 7) % 11) as f32 / 100.0;
                        noise + f32::from(d == 8 + (n + j) % 8)
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        upserts.push(json!({
            "id": format!("bg{n}"), "text": format!("rowbg{n}"), "vector": vector(10 + n, 1024),
            "readers": ["grp:allow", "usr:x"], "tokens": tokens,
        }));
    }
    let count = upserts.len();
    let settings = json!({
        "dense_element": element,
        "vectors": {
            "tokens": {"dimensions": 16, "multi": true},
            "single": {"dimensions": 16},
        },
    });
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": upserts})
            )
            .await,
        (200, json!({"upserted": count, "deleted": 0})),
        "{element} {background}"
    );
    let (_, manifest) = super::hosts::publication(&config).await;
    assert!(manifest.settings.namespace.vectors["tokens"].multi);
    assert!(
        manifest
            .indexes
            .iter()
            .any(|index| index.name == "vec_tokens_idx"),
        "{element} {background}"
    );

    let mut client = Mcp::open(&config);
    let mut listed = |arguments: Value| -> Vec<String> {
        let mut arguments = arguments;
        arguments["output"] = json!("metadata");
        crate::dense_path::hit_roots(&body(client.call("search", arguments)))
    };
    let both = json!([axis(&[(0, 1.0)]), axis(&[(1, 1.0)])]);
    let found = listed(json!({"vectors": both, "vector_attribute": "tokens", "limit": 10}));
    let context = format!("{element} {background}: {found:?}");
    assert_eq!(found[..4], ["a", "b", "c", "d"], "{context}");
    // Rows without vectors and the row nobody may read are not returned, though
    // the hidden one is as near as the best.
    for denied in ["e", "f", "hidden"] {
        assert!(!found.contains(&denied.to_owned()), "{context}");
    }
    if background == 0 {
        assert_eq!(found.len(), 4, "{context}");
    }
    // An exact search finds the same rows in the same order, and a filter
    // bounds it under the permissions.
    let exact =
        listed(json!({"vectors": both, "vector_attribute": "tokens", "limit": 10, "exact": true}));
    assert_eq!(exact[..4], ["a", "b", "c", "d"], "{context}");
    assert_eq!(
        listed(json!({
            "vectors": both,
            "vector_attribute": "tokens",
            "exact": true,
            "filter": {"field": "root_id", "op": "in", "value": ["a", "c", "e", "hidden"]},
        })),
        ["a", "c"],
        "{context}"
    );
    // One vector is a query of one.
    let single =
        listed(json!({"vectors": [axis(&[(1, 1.0)])], "vector_attribute": "tokens", "limit": 10}));
    assert_eq!(single[..2], ["a", "b"], "{context}");
    // Another dimension, `vectors` of an attribute that holds one vector in a
    // row, a `vector` of the one that holds a list, a count of vectors out of
    // bounds and a text query of the attribute are refused.
    for arguments in [
        json!({"vectors": [axis(&[(0, 1.0)])], "vector_attribute": "single"}),
        json!({"vectors": [vec![1.0; 8]], "vector_attribute": "tokens"}),
        // Vectors of half the dimensions, or of twice, are not vectors of the
        // attribute though they make as many numbers as its dimensions are.
        json!({"vectors": [vec![1.0; 8], vec![1.0; 8]], "vector_attribute": "tokens"}),
        json!({"vectors": [vec![1.0; 32]], "vector_attribute": "tokens"}),
        json!({"vectors": vec![vec![1.0; 32]; 32], "vector_attribute": "tokens"}),
        json!({"vector": axis(&[(0, 1.0)]), "vector_attribute": "tokens"}),
        json!({"vectors": both}),
        json!({"vectors": both, "vector": axis(&[(0, 1.0)]), "vector_attribute": "tokens"}),
        json!({"vectors": [axis(&[(0, 1.0)]), vec![1.0; 8]], "vector_attribute": "tokens"}),
        json!({"vectors": [], "vector_attribute": "tokens"}),
        json!({"vectors": vec![axis(&[(0, 1.0)]); 33], "vector_attribute": "tokens"}),
        json!({"query": "rowa", "vector_attribute": "tokens"}),
    ] {
        error(client.call("search", arguments.clone()), "invalid_argument");
    }
    // A sub-query of the JSON query route takes them as `search` does, and
    // refuses the same.
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let sub = |vectors: Value| {
        json!({
            "sub_queries": [{"vectors": vectors, "vector_attribute": "tokens", "limit": 10}],
            "output": "metadata",
        })
    };
    assert_eq!(
        roots(&ask(&reader, sub(both.clone())).await)[..4],
        ["a", "b", "c", "d"],
        "{context}"
    );
    if background > 0 {
        // With more than 75 eligible rows this native Lance index can fill
        // its page, even though rows without tokens are never returned.
        reader.warm().await;
        let mut body =
            json!({"vectors":both, "vector_attribute":"tokens", "limit":10, "output":"metadata"});
        let query = async |body: &Value| {
            reader
                .post(secret(RECALL_KEY), "dense-fixture/query", body)
                .await
        };
        let plain = query(&body).await;
        body["diagnostics"] = json!(true);
        let traced = query(&body).await;
        assert_eq!(roots(&traced)[..4], ["a", "b", "c", "d"]);
        assert_eq!(traced.1["hits"], plain.1["hits"]);
        let work = &traced.1["metadata"]["telemetry"];
        let dense = &work["diagnostics"]["dense"];
        assert_eq!(dense["route"], "indexed", "{work}");
        assert_eq!(dense["filter"], "sql");
        for key in ["s3_requests", "dense_candidates_fetched"] {
            assert_eq!(work[key], plain.1["metadata"]["telemetry"][key]);
        }
    }
    for bad in [
        json!([vec![1.0; 8], vec![1.0; 8]]),
        json!([vec![1.0; 32]]),
        json!(vec![vec![1.0; 32]; 32]),
    ] {
        assert_eq!(
            ask(&reader, sub(bad.clone())).await.0,
            400,
            "{context} {bad}"
        );
    }
    // A row brings its vectors as a list of vectors of the attribute's
    // dimensions, and a patch keeps what is stored.
    for (row, code) in [
        (
            json!({"id": "x", "text": "rowx", "tokens": axis(&[(0, 1.0)])}),
            "vector_invalid",
        ),
        (
            json!({"id": "x", "text": "rowx", "tokens": [vec![1.0; 8]]}),
            "vector_invalid",
        ),
        (
            json!({"id": "x", "text": "rowx", "tokens": "text"}),
            "vector_invalid",
        ),
    ] {
        assert_eq!(
            writer
                .post(WRITE_KEY, "dense-fixture", &json!({"upserts": [row]}))
                .await,
            (400, json!({"error": code}))
        );
    }
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"patches": [{"id": "a", "tokens": [axis(&[(0, 1.0)])]}]})
            )
            .await,
        (400, json!({"error": "vector_not_patchable"}))
    );
}

/// The metric of the namespace is cosine for a multi-vector attribute, and a
/// namespace of another metric is refused one.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_searches_multi_vector_attributes_on_storage() {
    for (element, background) in [("f16", 0), ("f32", 0), ("f16", 100)] {
        multi_vector_case(element, background).await;
    }
    let (_config, _root, writer) = started("open = true").await;
    for metric in ["dot", "squared_l2"] {
        let settings = json!({"dense_metric": metric, "vectors": {"tokens": {"dimensions": 16, "multi": true}}});
        assert_eq!(
            writer
                .post(
                    WRITE_KEY,
                    "dense-fixture",
                    &json!({"settings": settings, "upserts": [{"id": "x", "text": "rowx"}]})
                )
                .await,
            (400, json!({"error": "settings_invalid"})),
            "{metric}"
        );
    }
}

/// A `phrase` member keeps the hits whose text holds its tokens next to one
/// another in this order, for a text and a vector ranking alike; a `slop`
/// above 0 is refused, because Lance loses matches for it; it is joined to the filter by AND and refused where
/// there is no ranking to narrow.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_requires_a_phrase_of_the_text_on_storage() {
    let (config, root, address) = crate::dense_path::write_service::configured("");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "[namespace]\n",
        "[namespace]\nfts_positions = true\n",
        1,
    );
    std::fs::write(&config, text).unwrap();
    embed(&root, &["alpha"]);
    let writer = Writer::start(&config, &root, address).await;
    // `d` holds the phrase but the caller may not read it; `b` holds both
    // tokens in the other order.
    let rows = [
        ("a", "alpha beta gamma", "usr:x"),
        ("b", "beta alpha gamma", "usr:x"),
        ("c", "alpha gamma beta", "usr:x"),
        ("d", "alpha beta", "usr:other"),
        ("e", "alpha delta epsilon beta", "usr:x"),
    ];
    let upserts: Vec<Value> = rows
        .iter()
        .enumerate()
        .map(|(n, (id, text, reader))| {
            json!({"id": id, "text": text, "vector": vector(n, 1024), "readers": [reader]})
        })
        .collect();
    writer
        .upsert("dense-fixture", &json!({"upserts": upserts}), 5)
        .await;
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let with = |mut body: Value, phrase: Value| {
        body["output"] = json!("metadata");
        body["phrase"] = phrase;
        body
    };
    let found = async |body: Value, phrase: Value| {
        let mut found = roots(&ask(&reader, with(body, phrase)).await);
        found.sort();
        found
    };
    let refused = async |body: Value, phrase: Value, member: Option<&str>| {
        let body = with(body, phrase);
        assert_eq!(
            ask(&reader, body.clone()).await,
            (400, invalid(member)),
            "{body}"
        );
    };
    let text = json!({"query": "alpha"});
    let by_vector = json!({"vector": vector(7, 1024)});
    for ranking in [&text, &by_vector] {
        let phrase = |text: &str, slop: u32| json!({"text": text, "slop": slop});
        assert_eq!(
            found(ranking.clone(), json!({"text": "alpha beta"})).await,
            ["a"]
        );
        assert_eq!(found(ranking.clone(), phrase("alpha beta", 0)).await, ["a"]);
        assert_eq!(found(ranking.clone(), phrase("beta alpha", 0)).await, ["b"]);
        assert!(
            found(ranking.clone(), phrase("beta gamma alpha", 0))
                .await
                .is_empty()
        );
    }
    // The phrase and the filter are joined by AND.
    let filtered = json!({"query": "alpha",
                          "filter": {"field": "root_id", "op": "ne", "value": "b"}});
    assert_eq!(found(filtered, json!({"text": "alpha gamma"})).await, ["c"]);
    // A phrase has a text of at most 4096 bytes and a slop of 0, and it names
    // nothing else; there is no ranking in a listing to narrow, and a
    // sub-query has its own.
    for (phrase, member) in paired(
        [
            json!({"text": ""}),
            json!({"text": " "}),
            json!({"text": "alpha beta", "slop": 1}),
            json!({"text": "alpha beta", "slop": 17}),
            json!({"text": "alpha beta", "slop": -1}),
            json!({"text": "alpha beta", "attribute": "title"}),
            json!({"slop": 1}),
        ],
        [
            Some("phrase.text"),
            Some("phrase.text"),
            Some("phrase.slop"),
            Some("phrase.slop"),
            Some("phrase.slop"),
            None,
            Some("phrase.text"),
        ],
    ) {
        refused(text.clone(), phrase, member).await;
    }
    refused(
        json!({"order_by": [{"field": "root_id", "direction": "asc"}]}),
        json!({"text": "alpha beta"}),
        Some("phrase"),
    )
    .await;
    refused(
        json!({"sub_queries": [{"query": "alpha", "limit": 3}]}),
        json!({"text": "alpha beta"}),
        Some("phrase"),
    )
    .await;
}

/// A namespace stores no token positions unless `fts_positions` asks for them,
/// and a phrase on one is refused, not answered by a scan.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_refuses_a_phrase_on_a_namespace_without_positions_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["alpha"]);
    writer
        .upsert(
            "dense-fixture",
            &json!({"upserts": [{"id": "a", "text": "alpha beta", "vector": vector(0, 1024),
                                     "readers": ["usr:x"]}]}),
            1,
        )
        .await;
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let body = json!({"query": "alpha", "output": "metadata"});
    assert_eq!(roots(&ask(&reader, body.clone()).await), ["a"]);
    for ranking in [
        body,
        json!({"vector": vector(0, 1024), "output": "metadata"}),
    ] {
        let mut phrase = ranking.clone();
        phrase["phrase"] = json!({"text": "alpha beta"});
        assert_eq!(
            ask(&reader, phrase.clone()).await,
            (400, invalid(None)),
            "{phrase}"
        );
    }
}

/// Sub-queries that find the same record each get their own excerpt: the
/// record is a hit of each, in request order, with the passage and highlights
/// of its own query, as a request with that query alone answers.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_gives_each_sub_query_its_own_excerpt_of_a_shared_record_on_storage() {
    let (config, root, writer) = started("").await;
    // `alpha` opens the record and `bravo` ends it, farther apart than an excerpt.
    let text = format!("alpha {}bravo", "filler words between them. ".repeat(100));
    assert!(text.chars().count() > 2 * 1200);
    embed(&root, &[&text, "alpha", "bravo"]);
    let row = json!({"id": "x", "text": text, "readers": ["usr:x"]});
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": [row]}))
            .await
            .0,
        200
    );
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let excerpts = |answer: &(u16, Value)| -> Vec<Value> {
        assert_eq!(answer.0, 200, "{}", answer.1);
        answer.1["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| {
                assert_eq!(hit["record_id"], "x:0", "{hit}");
                hit["excerpt"].clone()
            })
            .collect()
    };
    let fields = json!({"highlights": true});
    let alone = |query: &str| json!({"query": query, "limit": 1, "fields": fields});
    let alpha = excerpts(&ask(&reader, alone("alpha")).await);
    let bravo = excerpts(&ask(&reader, alone("bravo")).await);
    let both = ask(
        &reader,
        json!({"sub_queries": [{"query": "alpha", "limit": 1}, {"query": "bravo", "limit": 1}],
               "fields": fields}),
    )
    .await;
    let indexes: Vec<_> = both.1["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["query_index"].clone())
        .collect();
    assert_eq!(indexes, [json!(0), json!(1)], "{}", both.1);
    assert_eq!(excerpts(&both), [alpha[0].clone(), bravo[0].clone()]);
    assert_ne!(alpha[0]["start"], bravo[0]["start"]);
    assert_eq!(alpha[0]["highlights"], json!([[0, 5]]));
    let end = text.chars().count();
    assert_eq!(bravo[0]["highlights"], json!([[end - 5, end]]));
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

/// Near words that only documents outside the caller's grant hold give their
/// places to the next words. Ten families of sixty such words and a target the
/// read key is granted, one edit from a base: a request of the ten bases finds
/// the targets of the first eight, which take the eight checks of the request.
/// Once the key is granted the whole family, neither a filter on the target
/// nor deleting the other documents removes their words from a retained segment.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_gives_near_word_places_of_ungranted_documents_to_granted_ones_on_storage()
 {
    let (config, root, writer) = started("[writer.serve]\nmaintenance = false").await;
    let bases = [
        "bebra", "cebra", "debra", "febra", "gebra", "hebra", "kebra", "lebra", "mebra", "nebra",
    ];
    let target = |base: &str| format!("{}ezra", &base[..1]);
    let upsert = async |words: &[String], reader: &str| {
        let rows: Vec<Value> = words
            .iter()
            .enumerate()
            .map(|(n, word)| {
                json!({"id": word, "text": format!("{word} filler"), "vector": vector(n, 1024),
                       "readers": [reader]})
            })
            .collect();
        let answer = writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": rows}))
            .await;
        assert_eq!(answer.0, 200, "{}", answer.1);
    };
    let mut families = Vec::new();
    for base in bases {
        let others = one_edit(base, &target(base), 60);
        assert_eq!(others.len(), 60, "{base}");
        upsert(&others, "usr:y").await;
        upsert(&[target(base)], "usr:x").await;
        families.push(others);
    }
    let reader = super::http_reader::Reader::start_http(&config, &root).await;
    let ask_fuzzy = async |body: Value| {
        let mut body = body;
        body["query_fuzziness"] = json!(1);
        body["consistency"] = json!("strong");
        roots(&ask(&reader, body).await)
    };

    let found = ask_fuzzy(json!({"queries": bases, "limit": 2})).await;
    for (n, base) in bases.iter().enumerate() {
        assert_eq!(found.contains(&target(base)), n < 8, "{base}: {found:?}");
    }

    // The read key granted every document of the first family.
    // A live row keeps the segment and its vocabulary after the delete.
    let mut granted = families[0].clone();
    granted.push("zulu".to_owned());
    upsert(&granted, "usr:x").await;
    let filtered = json!({"query": bases[0],
        "filter": {"field": "root_id", "op": "in", "value": [target(bases[0])]}});
    assert_eq!(ask_fuzzy(filtered).await, [] as [String; 0]);
    let answer = writer
        .post(WRITE_KEY, "dense-fixture", &json!({"deletes": families[0]}))
        .await;
    assert_eq!(answer.0, 200, "{}", answer.1);
    assert_eq!(
        ask_fuzzy(json!({"query": bases[0]})).await,
        [] as [String; 0]
    );
}

/// A provider that refuses a text (`401`) is named (#922): an `exact` search for
/// it is `424 embedding_provider_refused` without `Retry-After` over HTTP and a
/// tool error that is not retryable in MCP, while the same search without
/// `exact` answers from the lexical lane; a write whose text must be embedded is
/// refused `424` alike.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_names_a_refusal_of_the_embedding_provider_on_storage() {
    let (config, root, writer) = started("").await;
    let readers = ["usr:x", "grp:allow"];
    let upserts = json!({"upserts": [
        {"id": "a", "text": "alpha", "vector": vector(0, 1024), "readers": readers},
        {"id": "b", "text": "bravo", "vector": vector(1, 1024), "readers": readers},
    ]});
    writer.upsert("dense-fixture", &upserts, 2).await;
    root.embedding.refuse("alpha");
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"upserts": [{"id": "c", "text": "alpha"}]})
            )
            .await,
        (424, json!({"error": "embedding_provider_refused"}))
    );
    root.embedding
        .insert_both("fyrr model verification", vector(0, 1024));
    let limit = &root.embedding.state.max_input_bytes;
    limit.store(32, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"upserts": [{"id": "c", "text": "x".repeat(1024)}]})
            )
            .await,
        (424, json!({"error": "embedding_text_refused"}))
    );
    limit.store(0, std::sync::atomic::Ordering::SeqCst);
    let mut reader = super::http_reader::Reader::start_http(&config, &root).await;
    let lexical = ask(&reader, json!({"query": "alpha", "limit": 2})).await;
    assert_eq!(lexical.0, 200, "{}", lexical.1);
    assert_eq!(lexical.1["hits"][0]["root_id"], "a");
    assert_eq!(lexical.1["metadata"]["degraded"], json!(["dense"]));
    let refused = reader
        .client
        .post(format!("{}/v1/namespaces/dense-fixture/query", reader.base))
        .bearer_auth(secret(READ_KEY))
        .json(&json!({"query": "alpha", "exact": true}))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 424);
    assert!(refused.headers().get("retry-after").is_none());
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body, json!({"error": "embedding_provider_refused"}));
    reader.stop().await;
    let mut client = Mcp::open(&config);
    error(
        client.call("search", json!({"query": "alpha", "exact": true})),
        "embedding_provider_refused",
    );
}
