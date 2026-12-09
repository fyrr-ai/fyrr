//! Vectors a write brings or the writer embeds: vector and sparse vector
//! attributes, the embedding spend limit and embedding ahead.
use super::*;

/// A patch that changes the text brings the vector of the new text, and a
/// process without an embedding provider cannot embed it for the patch.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_patches_the_text_with_its_vector_on_storage() {
    use arrow_array::Array;
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let (from, to) = (
        text.find("[embedding]").unwrap(),
        text.find("[identity]").unwrap(),
    );
    std::fs::write(&config, format!("{}{}", &text[..from], &text[to..])).unwrap();
    let address = free_address();
    configure(&config, &address, "open = true");
    let writer = Writer::start(&config, &root, address).await;
    let fingerprint = fyrr_core::envelope::EmbeddingSettings {
        api_style: fyrr_core::envelope::EmbeddingApiStyle::OpenaiCompatible,
        roles: Default::default(),
        send_dimensions: false,
    }
    .fingerprint("BAAI/bge-m3", 16);
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings": {"embedding": {"dimensions": 16, "fingerprint": fingerprint}},
                    "upserts": [{"id": "a", "text": "alpha", "vector": vector(0, 16)}],
                })
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let vector_before = stored(&config, "root_id = 'a'").await["vector"].to_data();
    // A text without its vector would keep the embedding of the old text.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"patches": [{"id": "a", "text": "alpha two"}]})
            )
            .await,
        (400, json!({"error": "embedding_not_configured"}))
    );
    assert_eq!(
        stored(&config, "root_id = 'a' AND searchable_text = 'alpha'")
            .await
            .num_rows(),
        1
    );
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"patches": [{"id": "a", "text": "alpha two", "vector": vector(1, 16)}]})
            )
            .await,
        (
            200,
            json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 0})
        )
    );
    let one = stored(&config, "root_id = 'a' AND searchable_text = 'alpha two'").await;
    assert_eq!(one.num_rows(), 1);
    assert_ne!(
        one["vector"].to_data(),
        vector_before,
        "the vector went with the text"
    );
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_stores_the_vectors_a_caller_supplies_on_storage() {
    let (config, root, writer) = started("open = true").await;
    let namespace = "dense-fixture";
    let rows = json!({"upserts": [
        {"id": "a", "text": "alpha", "vector": vector(0, 1024)},
        {"id": "b", "text": "bravo", "vector": vector(1, 1024)},
        {"id": "c", "text": "charlie", "vector": vector(2, 1024)},
    ]});
    // A row that carries its vector makes no embedding call, though a provider is configured.
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &rows).await,
        (200, json!({"upserted": 3, "deleted": 0}))
    );
    assert_eq!(root.embedding.calls(), 0);

    // The stored vector is the caller's: a query that embeds to it finds its row first.
    root.embedding.insert_both("vector query", vector(1, 1024));
    assert_eq!(hits(&config, "vector query")[0], "b");

    // A vector of another dimension, a number that is not a finite float32, a
    // zero vector and a value that is no list are refused with a named error.
    let mut short = vector(3, 1024);
    short.pop();
    for bad in [
        json!(short),
        json!(vec![0.0; 1024]),
        json!(["x"]),
        json!("x"),
        json!(
            std::iter::once(1e39)
                .chain(std::iter::repeat_n(1.0, 1023))
                .collect::<Vec<_>>()
        ),
    ] {
        assert_eq!(
            writer
                .post(
                    WRITE_KEY,
                    namespace,
                    &json!({"upserts": [{"id": "x", "text": "alpha", "vector": bad}]})
                )
                .await,
            (400, json!({"error": "vector_invalid"}))
        );
    }
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_without_embedding_settings_takes_only_vectors_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let (from, to) = (
        text.find("[embedding]").unwrap(),
        text.find("[identity]").unwrap(),
    );
    std::fs::write(&config, format!("{}{}", &text[..from], &text[to..])).unwrap();
    let address = free_address();
    configure(&config, &address, "open = true");
    let writer = Writer::start(&config, &root, address).await;
    let namespace = "dense-fixture";

    // The creating request declares the dimension of the namespace's vectors. A
    // fingerprint it sends must be that of what it declares.
    let row = json!({"id": "a", "text": "alpha", "vector": vector(0, 16)});
    let wrong = format!("sha256:{}", "0".repeat(64));
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"dimensions": 16, "fingerprint": wrong}}, "upserts": [row]})
            )
            .await,
        (400, json!({"error": "settings_invalid"}))
    );
    // A dimension the dense index cannot be built over is refused before the
    // namespace exists; the 16-dimension creation below is accepted.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"dimensions": 4}}, "upserts": [{"id": "a", "text": "alpha", "vector": vector(0, 4)}]})
            )
            .await,
        (400, json!({"error": "settings_invalid"}))
    );
    let fingerprint = fyrr_core::envelope::EmbeddingSettings {
        api_style: fyrr_core::envelope::EmbeddingApiStyle::OpenaiCompatible,
        roles: Default::default(),
        send_dimensions: false,
    }
    .fingerprint("BAAI/bge-m3", 16);
    let create = json!({
        "settings": {"embedding": {"dimensions": 16, "fingerprint": fingerprint}},
        "upserts": [
            {"id": "a", "text": "alpha", "vector": vector(0, 16)},
            {"id": "b", "text": "bravo", "vector": vector(1, 16)},
        ],
    });
    assert_eq!(
        writer.post(WRITE_KEY, namespace, &create).await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    let fetched = body(Mcp::open(&config).call("fetch", json!({"source_id":"_api","root_id":"b"})));
    assert!(fetched.to_string().contains("bravo"));
    // The settings are fixed, a fingerprint that differs from the namespace's included.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                namespace,
                &json!({"settings": {"embedding": {"fingerprint": wrong}}, "upserts": [row]})
            )
            .await,
        (409, json!({"error": "namespace_settings_fixed"}))
    );

    // Nothing embeds the text of a row without a vector, and the dimension is the namespace's.
    for (row, code) in [
        (
            json!({"id": "x", "text": "alpha"}),
            "embedding_not_configured",
        ),
        (
            json!({"id": "x", "text": "alpha", "vector": null}),
            "embedding_not_configured",
        ),
        (
            json!({"id": "x", "text": "alpha", "vector": vector(2, 1024)}),
            "vector_invalid",
        ),
    ] {
        assert_eq!(
            writer
                .post(WRITE_KEY, namespace, &json!({"upserts": [row]}))
                .await,
            (400, json!({"error": code}))
        );
    }
}

/// A first publication of more rows than one index partition holds, all with the
/// same vector, publishes: index training does not fail on identical vectors.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_ends_a_first_publication_of_identical_vectors_on_storage() {
    let (_config, root, writer) = started("open = true").await;
    let rows: Vec<Value> = (0..600)
        .map(
            |n| json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": vec![0.5; 16]}),
        )
        .collect();
    let answer = tokio::time::timeout(
        Duration::from_secs(180),
        writer.post(
            WRITE_KEY,
            "dense-fixture",
            &json!({"settings": {"embedding": {"dimensions": 16}}, "upserts": rows}),
        ),
    )
    .await;
    let stderr = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(
        answer.is_ok(),
        "the publication did not end in 180s; writer stderr: {stderr}"
    );
    assert_eq!(
        answer.unwrap(),
        (200, json!({"upserted": 600, "deleted": 0}))
    );
}

/// A vector attribute that most rows leave null keeps the model of its first
/// build: Lance sizes a new model by all the rows of the table, and two writes
/// of 1,100 rows ask for 4 partitions, which 6 vectors cannot train. The
/// built-in vector, which every row has, gets its model of 4 partitions, and
/// `writer maintain` succeeds.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_maintains_a_sparse_vector_attribute_on_storage() {
    const ROWS: usize = 1_100;
    let (config, root, writer) = started("").await;
    for first in [0, ROWS] {
        let mut upserts = Vec::new();
        for n in first..first + ROWS {
            let mut row = json!({
                "id": format!("r{n}"),
                "text": format!("row{n}"),
                "vector": vector(n, 1024),
                "readers": ["grp:allow"],
            });
            if n < first + 3 {
                row["small"] = json!(vector(30 + n, 16));
            }
            upserts.push(row);
        }
        let mut body = json!({"upserts": upserts});
        if first == 0 {
            body["settings"] = json!({"vectors": {"small": {"dimensions": 16}}});
        }
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    }
    let maintained = run_when_free(&config, &["writer", "maintain"]).await;
    let (_, manifest) = super::hosts::publication(&config).await;
    let partitions = |name: &str| -> Vec<_> {
        manifest
            .indexes
            .iter()
            .filter(|index| index.name == name)
            .map(|index| index.partitions)
            .collect()
    };
    assert_eq!(partitions("vector_idx"), [Some(4)], "{maintained}");
    let small = partitions(&fyrr_core::attributes::vector_index_name("small"));
    assert!(
        !small.is_empty() && small.iter().all(|p| *p == Some(1)),
        "{small:?}"
    );
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A vector attribute that no row has a vector for has no index, and a search
/// of it finds nothing; the commit that brings the first vector builds the
/// index, and the rows after it are indexed with the others.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_builds_a_vector_index_when_the_first_vector_arrives_on_storage() {
    let (config, _root, writer) = started("open = true").await;
    let settings = json!({"vectors": {"image": {"dimensions": 16}}});
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": [
                    {"id": "a", "text": "alpha", "vector": vector(0, 1024)},
                ]})
            )
            .await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let index_names = async || -> Vec<String> {
        let (_, manifest) = super::hosts::publication(&config).await;
        assert_eq!(manifest.schema_version.major, 6);
        manifest.indexes.iter().map(|i| i.name.clone()).collect()
    };
    assert!(!index_names().await.contains(&"vec_image_idx".to_owned()));
    // A new reader for each question: it serves the publication that is the latest.
    let query = |n: usize| {
        body(Mcp::open(&config).call(
            "search",
            json!({"vector": vector(n, 16), "vector_attribute": "image", "output": "metadata"}),
        ))["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert!(query(40).is_empty());
    let rows: Vec<Value> = (0..3)
        .map(|n| json!({"id": format!("r{n}"), "text": format!("row{n}"), "vector": vector(n + 1, 1024), "image": vector(40 + n, 16)}))
        .collect();
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": rows}))
            .await,
        (200, json!({"upserted": 3, "deleted": 0}))
    );
    assert!(index_names().await.contains(&"vec_image_idx".to_owned()));
    assert_eq!(query(41)[0], "r1");
}

/// The embedding spend limit of the write API is the `writer serve` process's
/// (#922), as the reader's is: once the calls of its requests reserved
/// `limit_microusd`, a write whose texts need embedding is refused,
/// `503 embedding_spend_limit_exceeded` without `Retry-After`, until the process
/// starts again. A write that brings its vectors embeds nothing and is accepted.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_write_api_shares_one_spend_limit_in_a_process_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    let limited = text.replace(
        "spend = { limit_microusd = 1000000, max_call_microusd = 10 }",
        "spend = { limit_microusd = 40, max_call_microusd = 10 }",
    );
    assert_ne!(limited, text);
    std::fs::write(&config, limited).unwrap();
    let texts: Vec<String> = (0..8).map(|n| format!("text to embed {n}")).collect();
    embed(&root, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let write = |n: usize| json!({"upserts": [{"id": format!("d{n}"), "text": texts[n]}]});
    let writer = Writer::start(&config, &root, address).await;
    // Each write would fit a limit of its own: the process's runs out.
    let mut accepted = 0;
    let refused = loop {
        assert!(accepted < 6, "the writes of a process have no common limit");
        let response = writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .json(&write(accepted))
            .send()
            .await
            .unwrap();
        if response.status() != 200 {
            break response;
        }
        accepted += 1;
    };
    assert!(accepted >= 1, "a single write needs more than the limit");
    assert_eq!(refused.status(), 503);
    assert!(refused.headers().get("retry-after").is_none());
    let body: Value = refused.json().await.unwrap();
    assert_eq!(body, json!({"error": "embedding_spend_limit_exceeded"}));
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &write(accepted + 1))
            .await,
        (503, json!({"error": "embedding_spend_limit_exceeded"})),
        "the limit stays used up"
    );
    // A refused write that adds an attribute publishes nothing (review of #977).
    let loaded = fyrr_core::config::load(&config).unwrap();
    let before = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap();
    let adds = json!({"upserts": [{"id": "r", "text": texts[7], "review_field": 7}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &adds).await,
        (503, json!({"error": "embedding_spend_limit_exceeded"}))
    );
    let after = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap();
    // The schema is the policy's; a publication of the committer may come meanwhile.
    assert_eq!(
        after.as_ref().map(|head| &head.policy),
        before.as_ref().map(|head| &head.policy),
        "the refused write published its attribute"
    );
    let supplied = json!({"upserts": [
        {"id": "v", "text": "brings its vector", "vector": vector(0, 1024), "review_field": "seven"},
    ]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &supplied).await.0,
        200
    );
    drop(writer);
    // A process that starts again has the whole limit.
    let writer = Writer::start(&config, &root, address).await;
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &write(accepted))
            .await
            .0,
        200
    );
}

/// The write API keeps the embedding cache and the provider's client of a
/// `writer serve` process (#1092): the model is checked once, every call goes
/// over one connection, and the writes that embed reserve their calls and one
/// check, against a limit of 4 calls: 3 writes are accepted, the 4th refused.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_keeps_its_embedding_client_and_cache_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    let limited = text.replace(
        "spend = { limit_microusd = 1000000, max_call_microusd = 10 }",
        "spend = { limit_microusd = 40, max_call_microusd = 10 }",
    );
    assert_ne!(limited, text);
    std::fs::write(&config, limited).unwrap();
    let texts: Vec<String> = (0..4).map(|n| format!("kept client text {n}")).collect();
    embed(&root, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let write = |n: usize| json!({"upserts": [{"id": format!("d{n}"), "text": texts[n]}]});
    let writer = Writer::start(&config, &root, address).await;
    for n in 0..3 {
        assert_eq!(
            writer.post(WRITE_KEY, "dense-fixture", &write(n)).await,
            (200, json!({"upserted": 1, "deleted": 0})),
            "write {n}"
        );
    }
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &write(3)).await,
        (503, json!({"error": "embedding_spend_limit_exceeded"}))
    );
    assert_eq!(root.embedding.catalog_calls(), 1);
    assert_eq!(root.embedding.connections(), 1);
}

/// A write that adds an attribute embeds its texts before it publishes it, and
/// its rows take those vectors: no provider call follows the publication, also
/// when the writer's cache (256 MiB) cannot hold them all (review of #977). It
/// makes main's calls, and a limit one call short publishes nothing.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_embeds_a_schema_change_once_whatever_its_cache_holds_on_storage() {
    // One vector more than the cache holds at 1024 dimensions.
    const TEXTS: usize = 21_846;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let base = std::fs::read_to_string(&config).unwrap();
    let limited = |limit: usize| {
        let text = base.replace(
            "spend = { limit_microusd = 1000000, max_call_microusd = 10 }",
            &format!("spend = {{ limit_microusd = {limit}, max_call_microusd = 10 }}"),
        );
        assert_ne!(text, base);
        std::fs::write(&config, text).unwrap();
    };
    let texts: Vec<String> = (0..TEXTS).map(|n| format!("evicted text {n}")).collect();
    for (n, text) in texts.iter().enumerate() {
        root.embedding.insert_both(text, vector(n, 1024));
    }
    let rows: Vec<Value> = (texts.iter().enumerate())
        .map(|(n, text)| json!({"id": format!("e{n}"), "text": text, "review_field": 7}))
        .collect();
    let write = json!({ "upserts": rows });
    // Main's calls: the model check, and one per 32 texts.
    let calls = 1 + TEXTS.div_ceil(32);
    let inputs = || -> usize {
        let requests = root.embedding.state.requests.lock().unwrap();
        requests
            .iter()
            .map(|r| r["input"].as_array().unwrap().len())
            .sum()
    };
    let loaded = fyrr_core::config::load(&config).unwrap();
    // The schema is the policy's; a publication of the committer may come meanwhile.
    let policy = async || {
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap();
        head.map(|head| head.policy)
    };

    limited((calls - 1) * 10);
    let writer = Writer::start(&config, &root, address).await;
    let seed = json!({"upserts": [{"id": "seed", "text": "seed", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &seed).await.0, 200);
    let (before, made) = (policy().await, root.embedding.calls());
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &write).await,
        (503, json!({"error": "embedding_spend_limit_exceeded"}))
    );
    assert_eq!(root.embedding.calls() - made, calls - 1, "one call short");
    assert_eq!(
        policy().await,
        before,
        "the refused write published its attribute"
    );
    drop(writer);

    // Without what the refused write left in the cache, with main's limit.
    let cache = loaded.config.embedding.local_cache.clone().unwrap();
    std::fs::remove_dir_all(&cache).unwrap();
    limited(calls * 10);
    let writer = Writer::start(&config, &root, address).await;
    let (made, embedded) = (root.embedding.calls(), inputs());
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &write).await.0, 200);
    assert_eq!(root.embedding.calls() - made, calls, "main's calls");
    assert_eq!(inputs() - embedded, TEXTS, "every text embedded once");
}

/// A write whose texts are both sections and the source of a vector attribute,
/// beyond what the cache holds, embeds them before it publishes an attribute
/// as main would after: the sections, then the attribute, each looking at the
/// cache as it is then (review of #977). So it makes main's calls, leaves main's
/// cache, and a later write of the text main embedded again makes no call.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn identity_write_api_embeds_ahead_step_by_step_as_main_does_on_storage() {
    // One vector more than the cache holds at 1024 dimensions.
    const TEXTS: usize = 21_846;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let texts: Vec<String> = (0..TEXTS).map(|n| format!("t{n}")).collect();
    for (n, text) in texts.iter().enumerate() {
        root.embedding.insert_both(text, vector(n, 1024));
    }
    let writer = Writer::start(&config, &root, address).await;
    let settings = json!({
        "attributes": {"caption": "string"},
        "vectors": {"caption_vec": {"dimensions": 1024, "from": "caption"}},
    });
    let seed = json!({"settings": settings, "upserts": [
        {"id": "seed", "text": "seed", "vector": vector(0, 1024), "caption": "seed", "caption_vec": vector(0, 1024)},
    ]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &seed).await.0, 200);
    let rows: Vec<Value> = (texts.iter().enumerate())
        .map(|(n, text)| json!({"id": format!("e{n}"), "text": text, "caption": text, "review_field": 7}))
        .collect();
    let posts = || root.embedding.state.requests.lock().unwrap().len();
    let (calls, posted) = (root.embedding.calls(), posts());
    let write = json!({ "upserts": rows });
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &write).await.0, 200);
    // Main's calls: the model check, one per 32 sections, and one for the
    // caption the cache no longer holds when the attribute is embedded.
    let evicted = TEXTS - 21_845;
    assert_eq!(
        root.embedding.calls() - calls,
        1 + TEXTS.div_ceil(32) + evicted
    );
    assert_eq!(posts() - posted, TEXTS.div_ceil(32) + evicted);
    let again: Vec<String> = {
        let requests = root.embedding.state.requests.lock().unwrap();
        let last = requests.last().unwrap()["input"]
            .as_array()
            .unwrap()
            .clone();
        last.iter()
            .map(|text| text.as_str().unwrap().to_owned())
            .collect()
    };
    assert_eq!(again.len(), evicted, "{again:?}");
    // That caption is in the cache again, as main left it: a later write of it
    // makes no call.
    let calls = root.embedding.calls();
    let later = json!({"upserts": [{"id": "later", "text": again[0], "caption": again[0]}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &later).await.0, 200);
    assert_eq!(root.embedding.calls() - calls, 0);
}
