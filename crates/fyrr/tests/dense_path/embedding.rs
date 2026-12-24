//! Native reader and MCP requests over real S3, using only a local fake provider.
use super::mcp::body;
use super::*;
use common::embedding::Provider;
use mcp::Mcp;
use std::sync::atomic::Ordering;

fn configured(config: &Path, provider: &Provider, cap: u64) -> PathBuf {
    let text = configure_embedding(
        &std::fs::read_to_string(config).unwrap(),
        &format!(
            "endpoint = '{}'\nreader_live = true\napi_key = {{env='FYRR_TEST_SECRET'}}\ntimeout = '1s'\nspend = {{limit_microusd={cap},max_call_microusd=10}}",
            provider.endpoint
        ),
    );
    let path = config.with_file_name(format!("embedding-{cap}.toml"));
    std::fs::write(&path, text).unwrap();
    path
}
fn query(text: &str) -> Value {
    json!({"query":text,"limit":4,"output":"metadata"})
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable, local fake embedding provider and local storage; scripts/ci"]
async fn tools_embedding_empty_admission_and_namespace_profile_make_no_calls_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let live = configured(&config, &provider, 1000);
    let mut client = Mcp::open(&live);
    let empty = body(client.call("search", json!({"queries":["fixture private one", "fixture private two"],"sources":["denied"],"limit":4})));
    assert_eq!(empty["hits"], json!([]));
    assert_eq!(
        provider.calls(),
        0,
        "not even a model probe before nonempty authorization"
    );
    drop(client);
    // A process configured for another embedding profile serves the namespace
    // with the namespace's own.
    let mismatch = root.join("embedding-mismatch.toml");
    std::fs::write(
        &mismatch,
        std::fs::read_to_string(&live).unwrap().replace_exactly(
            "[embedding]\n",
            "[embedding]\ndimensions=512\n",
            1,
        ),
    )
    .unwrap();
    let mut client = Mcp::open(&mismatch);
    let served = body(client.call("search", json!({"queries":["fixture private one", "fixture private two"],"sources":["denied"],"limit":4})));
    assert_eq!(served["hits"], json!([]));
    assert_eq!(provider.calls(), 0);
    drop(client);
    let committed = run(&mismatch, &["writer", "commit"]);
    assert!(
        committed.status.success(),
        "{}",
        String::from_utf8_lossy(&committed.stderr)
    );
    // Creating the namespace again with another profile is refused by name.
    let rejected = run(&mismatch, &["writer", "namespace", "create"]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("namespace_settings_fixed"));
    let uncapped = root.join("embedding-uncapped.toml");
    std::fs::write(
        &uncapped,
        std::fs::read_to_string(&live).unwrap().replace_exactly(
            "spend = {limit_microusd=1000,max_call_microusd=10}",
            "",
            1,
        ),
    )
    .unwrap();
    let rejected = run(&uncapped, &["reader", "search", "fixture uncapped"]);
    assert!(!rejected.status.success());
    assert!(String::from_utf8_lossy(&rejected.stderr).contains("embedding_spend_limit_required"));
    assert_eq!(provider.calls(), 0);
    let denied = root.join("embedding-no-document-subject.toml");
    std::fs::write(
        &denied,
        std::fs::read_to_string(&config)
            .unwrap()
            .replace_exactly("fixture-subject", "no-document-subject", 1)
            .replace_exactly(
                "stdio_readers = [\"grp:allow\"]",
                "stdio_readers = [\"grp:nobody\"]",
                1,
            ),
    )
    .unwrap();
    success(&denied, &["writer", "commit"]);
    let denied = configured(&denied, &provider, 1000);
    let mut client = Mcp::open(&denied);
    let empty = body(client.call(
        "search",
        json!({"queries":["fixture private one", "fixture private two"],"limit":4}),
    ));
    assert_eq!(empty["hits"], json!([]));
    assert_eq!(
        provider.calls(),
        0,
        "a subject with no document grants never probes or embeds"
    );
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A vector a provider returns that the namespace cannot store (a number beyond
/// 16 bits) is neither searched nor kept: the query is answered by its text, and
/// asked again it reaches the provider again, which may have been fixed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable, local fake embedding provider and local storage; scripts/ci"]
async fn tools_embedding_provider_vector_the_namespace_cannot_store_is_not_cached_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let live = configured(&config, &provider, 1000);
    let mut huge = vec![1.0f32; 1024];
    huge[0] = 70_000.0;
    provider.insert_both("fixture huge", huge);
    let mut client = Mcp::open(&live);
    let first = body(client.call("search", query("fixture huge")));
    assert!(first["hits"].is_array(), "{first}");
    // The first text query of the reader process is one embedding call; it
    // reads no model catalog.
    assert_eq!(provider.state.models.load(Ordering::SeqCst), 0);
    assert_eq!(provider.state.requests.lock().unwrap().len(), 1);
    let calls = provider.calls();
    let second = body(client.call("search", query("fixture huge")));
    assert!(second["hits"].is_array(), "{second}");
    assert!(provider.calls() > calls, "the refused vector was not kept");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

fn writer_config(
    config: &Path,
    root: &Path,
    provider: &Provider,
    dimensions: usize,
    cap: u64,
    batch: usize,
) -> PathBuf {
    let text = std::fs::read_to_string(config).unwrap();
    let text = configure_embedding(
        &text,
        &format!(
            "endpoint='{}'\ndimensions={dimensions}\nsend_dimensions=true\nbatch_size={batch}\nreader_live=true\nlocal_cache='{}'\napi_key={{env='FYRR_TEST_SECRET'}}\ntimeout='1s'\nspend={{limit_microusd={cap},max_call_microusd=10}}\nroles={{document={{input_type='document'}},query={{input_type='query'}}}}",
            provider.endpoint,
            root.join("writer-cache").display()
        ),
    );
    let text = if dimensions == 1024 {
        text.replace_exactly("send_dimensions=true\n", "", 1)
            .replace_exactly(
                "roles={document={input_type='document'},query={input_type='query'}}",
                "",
                1,
            )
    } else {
        text
    };
    let path = root.join(format!("writer-{dimensions}-{cap}.toml"));
    std::fs::write(&path, text).unwrap();
    path
}
fn writer_sync(config: &Path, args: &[&str]) -> Value {
    let output = run(config, args);
    assert!(
        output.status.success(),
        "{} {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let reports = serde_json::Deserializer::from_slice(&output.stdout)
        .into_iter::<Value>()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    if reports.len() == 1 {
        reports.into_iter().next().unwrap()
    } else {
        json!(reports)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI worker, fake HTTP provider, local storage and native reader warming; scripts/ci"]
async fn tools_writer_embedding_512_batches_restart_mcp_recall_and_routing_on_storage() {
    let provider = Provider::open().await;
    let (config, root) = setup();
    let config = writer_config(&config, &root, &provider, 512, 100000, 32);
    // The recall check needs a missed neighbor even with a filter. With
    // only three partitions the filtered search can visit every allowed row.
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "[namespace]\n",
        "[namespace]\ndense_partition_rows = 128\n",
        1,
    );
    std::fs::write(&config, text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let first = writer_sync(&config, &["writer", "sync"]);
    assert!(first.to_string().contains("paid_calls"));
    let posts = provider.state.requests.lock().unwrap().clone();
    let calls = provider.calls();
    assert_eq!(
        posts.len(),
        48,
        "768 novel texts per source, in batches of 32"
    );
    assert!(
        posts
            .iter()
            .all(|post| post["input"].as_array().unwrap().len() == 32
                && post["input_type"] == "document"
                && post["dimensions"] == 512)
    );
    success(&config, &["writer", "commit"]);
    let (_, manifest) = super::hosts::publication(&config).await;
    assert_eq!(manifest.settings.embedding.unwrap().dimensions, 512);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let head = fyrr_storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let dataset = fyrr_storage::pinned(&loaded.config, &head).await.unwrap();
    let batch = dataset
        .scan()
        .project(&["vector"])
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    use arrow_array::Array;
    let vectors = batch
        .column_by_name("vector")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeListArray>()
        .unwrap();
    assert_eq!(vectors.value_length(), 512);
    assert_eq!(vectors.len(), 1536);
    // New root, unchanged text: only a host-local cache can satisfy this restart.
    std::fs::copy(
        root.join("sources/0.txt"),
        root.join("sources/restarted.txt"),
    )
    .unwrap();
    writer_sync(&config, &["writer", "sync", "--full"]);
    assert_eq!(provider.state.requests.lock().unwrap().len(), posts.len());
    assert_eq!(
        provider.calls(),
        calls + 2,
        "restart makes only the required startup model probes"
    );
    success(&config, &["writer", "commit"]);
    std::fs::remove_dir_all(root.join("writer-cache")).unwrap();
    writer_sync(&config, &["writer", "sync", "--full"]);
    assert_eq!(
        provider.state.requests.lock().unwrap().len(),
        posts.len(),
        "empty local cache must not re-embed published revisions"
    );
    success(&config, &["writer", "commit"]);
    assert_eq!(
        provider.calls(),
        calls + 4,
        "unchanged revisions with an empty cache make only startup probes"
    );
    // The same HTTP profile supplies document and query embeddings.
    let mut client = Mcp::open(&config);
    let result = body(client.call("search", query("fixture novel writer query")));
    assert_eq!(result["metadata"]["degraded"], json!([]));
    assert!(!result["hits"].as_array().unwrap().is_empty());
    drop(client);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly(
            "[reader]",
            "[reader]\nconcurrency=1\nversion_check_interval='30s'",
            1,
        )
        .replace_exactly(
            "mirror_max_bytes = 16777216",
            "mirror_max_bytes = 67108864",
            1,
        );
    std::fs::write(&config, text).unwrap();
    let binary =
        std::env::var_os("FYRR_ROUTING_TEST_BINARY").expect("reader libtest built by scripts/ci");
    for (selection, count) in [
        (
            "serve::tests::recall_matches_an_exact_reference_of_the_test",
            1,
        ),
        (
            "serve::tests::warming_waits_for_a_pin_that_outlives_its_request",
            1,
        ),
        ("serve::tests::warming_keeps_a_failed_check", 1),
    ] {
        let output = Command::new(&binary)
            .args([selection, "--ignored", "--nocapture"])
            .env("FYRR_TEST_RECALL_CONFIG", &config)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success(),
            "{stdout} {}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            stdout.contains(&format!("{count} passed; 0 failed")),
            "{stdout}"
        );
    }
    let before_delete = provider.calls();
    std::fs::remove_file(root.join("sources/restarted.txt")).unwrap();
    writer_sync(&config, &["writer", "sync", "--full"]);
    success(&config, &["writer", "commit"]);
    success(&config, &["writer", "verify"]);
    assert_eq!(
        provider.calls(),
        before_delete + 2,
        "deletes need only startup probes, never text embedding calls"
    );
    let head = fyrr_storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let dataset = fyrr_storage::pinned(&loaded.config, &head).await.unwrap();
    let markers = dataset
        .scan()
        .filter("source_id LIKE '__fyrr_state_%'")
        .unwrap()
        .project(&["vector"])
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(markers.num_rows(), 2);
    let markers = markers
        .column(0)
        .as_any()
        .downcast_ref::<arrow_array::FixedSizeListArray>()
        .unwrap();
    assert_eq!(markers.value_length(), 512);
    std::fs::remove_dir_all(root).unwrap();
}

async fn envelopes(config: &Path) -> Vec<fyrr_core::envelope::PreparedEnvelope> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let listed = store
        .list_with_delimiter(Some(&root.join("envelopes")))
        .await
        .unwrap();
    let mut result = Vec::new();
    for object in listed.objects {
        result.push(
            fyrr_storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap(),
        );
    }
    result
}
fn small_writer_fixture(provider: &Provider, cap: u64) -> (PathBuf, FixtureRoot) {
    let (config, root) = setup_sized(Backend::selected(), 4);
    let config = writer_config(&config, &root, provider, 1024, cap, 2);
    let text = std::fs::read_to_string(&config).unwrap();
    let (prefix, sources) = text.split_once("[[sources]]").unwrap();
    let source = sources.split("[[sources]]").next().unwrap();
    std::fs::write(&config, format!("{prefix}\n[[sources]]{source}")).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    (config, root)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI worker, fake HTTP provider and local storage; scripts/ci"]
async fn tools_writer_embedding_failures_deadline_spend_and_no_partial_stage_on_storage() {
    let provider = Provider::open().await;
    // The fixture's 4 texts make 2 batches of 2 (`batch_size=2`), sent
    // together: each makes its own attempts, the first with its 3 retries.
    for (mode, cap, code, calls) in [
        (3, 1000, "embedding_provider_unavailable", 8),
        (4, 1000, "embedding_timeout", 2),
        (2, 1000, "embedding_invalid", 2),
        (5, 1000, "embedding_response_invalid", 2),
        // The namespace stores 16-bit vectors.
        (6, 1000, "embedding_batch_invalid", 2),
        (1, 1000, "embedding_model_mismatch", 0),
        (0, 10, "embedding_spend_limit_exceeded", 0),
        (0, 1000, "embedding_spend_limit_required", 0),
    ] {
        let (config, root) = small_writer_fixture(&provider, cap);
        let mut text = std::fs::read_to_string(&config).unwrap();
        if code == "embedding_timeout" {
            text = text.replace_exactly("timeout='1s'", "timeout='100ms'", 1);
        }
        if code == "embedding_spend_limit_required" {
            text = text.replace_exactly("spend={limit_microusd=1000,max_call_microusd=10}", "", 1);
        }
        // Disable reader_live validation so the writer runtime itself must
        // refuse an uncapped live document path before a provider request.
        text = text.replace_exactly("reader_live=true", "reader_live=false", 1);
        std::fs::write(&config, text).unwrap();
        provider.state.mode.store(mode, Ordering::SeqCst);
        let before = provider.state.requests.lock().unwrap().len();
        let model_before = provider.state.models.load(Ordering::SeqCst);
        let output = run(
            &config,
            &["writer", "sync", "allowed", "--kind", "content", "--full"],
        );
        assert!(!output.status.success());
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["error"], code, "{report}");
        assert_eq!(
            report["paid_calls"], calls,
            "failed attempts remain accounted for"
        );
        if calls > 0 {
            assert!(report["reserved_microusd"].as_u64().unwrap() >= calls as u64 * 10);
        }
        assert_eq!(
            provider.state.requests.lock().unwrap().len() - before,
            calls
        );
        if code == "embedding_spend_limit_required" {
            assert_eq!(provider.state.models.load(Ordering::SeqCst), model_before);
        }
        assert!(
            envelopes(&config).await.is_empty(),
            "no partially embedded envelope"
        );
        let loaded = fyrr_core::config::load(&config).unwrap();
        let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
        let staged = store
            .list_with_delimiter(Some(&ns.join("dataset.lance").join("data")))
            .await
            .unwrap();
        assert!(
            staged.objects.is_empty() && staged.common_prefixes.is_empty(),
            "failed embeddings never stage Lance data files"
        );
        for bytes in [&output.stdout, &output.stderr] {
            assert!(!String::from_utf8_lossy(bytes).contains("PRIVATE_EMBEDDING_RESPONSE"));
            assert!(
                !String::from_utf8_lossy(bytes)
                    .contains(&std::env::var("FYRR_TEST_SECRET").unwrap())
            );
        }
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[tokio::test]
#[ignore = "real S3, native reader and SDK; revocation during embedding"]
async fn tools_embedding_wait_revocation_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::embedding_wait_revocation_refuses_old_authorization_on_storage",
    );
}

#[tokio::test]
#[ignore = "real S3, native reader and SDK; policy change before a cancellation"]
async fn tools_policy_change_before_a_cancellation_on_storage() {
    let (config, root, text) = mcp::fixture();
    std::fs::write(
        &config,
        text.replace_exactly("nprobes = 1", "nprobes = 1\nfilter_count_max_rows = 1", 1),
    )
    .unwrap();
    reader_test_on(
        &config,
        "serve::tests::embedding::a_policy_change_before_a_cancellation_refuses_the_request_on_storage",
    );
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "real publication and native payload take counts"]
fn tools_fetch_and_ranking_bound_payload_reads_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::fetch_and_ranking_read_only_the_requested_payload_on_storage",
    );
}

#[test]
#[ignore = "real publication, native scheduler and a provider that fails on request"]
fn tools_a_query_without_its_slot_back_answers_deadline_exceeded_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::a_query_without_its_slot_back_answers_deadline_exceeded_on_storage",
    );
}

#[test]
#[ignore = "real publication, native scheduler and a gated provider"]
fn tools_parked_sub_queries_leave_the_native_slot_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::parked_sub_queries_leave_the_native_slot_to_other_requests_on_storage",
    );
}

#[test]
#[ignore = "real publication and the serving memory budget"]
fn tools_batch_claims_the_dimensions_of_the_attributes_it_names_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::a_batch_claims_the_dimensions_of_the_attributes_it_names_on_storage",
    );
}

/// 24 rows of a multi-vector attribute of 1,024 vectors of 128 dimensions each: a
/// Lance batch of 12.6 MB in `f32`, which the claim of a batch must cover (#399).
#[tokio::test]
#[ignore = "real writer, publication of a multi-vector attribute and the serving memory budget"]
async fn tools_batch_claims_the_vectors_of_a_multi_vector_attribute_on_storage() {
    multi_vector_claim(&[(1024, true); 24]).await;
}

/// 64 rows of 1,024 vectors that the caller may read among 1,920 of one that it
/// may not: the rows a search rescores are the longest, not those of the mean.
#[tokio::test]
#[ignore = "real writer, publication of a multi-vector attribute and the serving memory budget"]
async fn tools_batch_claims_the_longest_lists_a_caller_may_read_on_storage() {
    let rows: Vec<_> = (0..1984)
        .map(|n| if n < 64 { (1024, true) } else { (1, false) })
        .collect();
    multi_vector_claim(&rows).await;
}

/// Publishes rows whose `tokens` (128 dimensions) hold lists of the given lengths,
/// readable by the reader's caller or not, and runs the reader's test of the claim
/// of a batch of them.
async fn multi_vector_claim(rows: &[(usize, bool)]) {
    let (config, root, writer) = super::write_service::started("").await;
    mirrored(&config);
    posted(&writer, lists(rows, 0, true)).await;
    drop(writer);
    let manifest = super::hosts::publication(&config).await.1;
    let longest = rows.iter().map(|&(length, _)| length as u64).max();
    assert_eq!(manifest.longest_lists.get("tokens").copied(), longest);
    reader_test_on(
        &config,
        "serve::tests::embedding::a_batch_claims_the_vectors_of_a_multi_vector_attribute_on_storage",
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A copy keeps the longest lists of its source: 64 lists of 1,024 vectors copied,
/// then one of a single vector written to the copy, still claim for 1,024.
#[tokio::test]
#[ignore = "real writer, namespace copy, publication of a multi-vector attribute and the serving memory budget"]
async fn tools_batch_claims_the_lists_of_a_copied_namespace_on_storage() {
    let (config, root, writer) = super::write_service::started("").await;
    mirrored(&config);
    posted(&writer, lists(&[(1024, true); 64], 0, true)).await;
    drop(writer);
    let copy = super::namespaces::elsewhere(&config, "copy", None);
    super::namespaces::copied(&config, &copy);
    let text = std::fs::read_to_string(&copy).unwrap();
    let listen = text.lines().find_map(|line| line.strip_prefix("listen='"));
    let address = listen.unwrap().trim_end_matches('\'').parse().unwrap();
    let writer = super::write_service::Writer::start(&copy, &root, address).await;
    posted(&writer, lists(&[(1, true)], 64, false)).await;
    drop(writer);
    let manifest = super::hosts::publication(&copy).await.1;
    assert_eq!(manifest.longest_lists.get("tokens").copied(), Some(1024));
    reader_test_on(
        &copy,
        "serve::tests::embedding::a_batch_claims_the_vectors_of_a_multi_vector_attribute_on_storage",
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A warm reader's flat scan of 3,000 rows in one fragment decodes them in
/// bounded batches, one ahead, and a batch the index answers claims no flat scan.
#[tokio::test]
#[ignore = "real writer, publication of 3,000 rows and a warm reader"]
async fn tools_a_warm_flat_scan_decodes_bounded_batches_on_storage() {
    let (config, root, writer) = super::write_service::started("").await;
    mirrored(&config);
    let mut body = lists(&[(1, true); 3000], 0, true);
    body["settings"]["attributes"] = json!({"numbers": {"array":"int"}});
    // Each of the rows tied for the first vector has the same large field.
    for row in (1..3000).step_by(1024) {
        body["upserts"][row]["numbers"] = json!(vec![0; 65536]);
    }
    posted(&writer, body).await;
    drop(writer);
    for test in [
        "an_index_search_batch_claims_no_flat_scan_on_storage",
        "a_warm_flat_scan_decodes_bounded_batches_on_storage",
        "a_cancelled_hybrid_scan_keeps_its_claims_on_storage",
    ] {
        reader_test_on(&config, &format!("serve::tests::embedding::{test}"));
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// 64 rows of a multi-vector attribute of 8,192 dimensions, 16 vectors each: a
/// batch of two queries fits a pool its flat scan priced at every row would not.
#[tokio::test]
#[ignore = "real writer, publication of a multi-vector attribute and the serving memory budget"]
async fn tools_a_wide_multi_vector_batch_is_admitted_on_storage() {
    let (config, root, writer) = super::write_service::started("").await;
    mirrored(&config);
    let axis = |at: usize, dimensions: usize| -> Vec<u8> {
        (0..dimensions)
            .map(|d| u8::from(d == at % dimensions))
            .collect()
    };
    let upserts: Vec<Value> = (0..64)
        .map(|n| {
            let wide: Vec<_> = (0..16).map(|j| axis(n * 16 + j, 8192)).collect();
            json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": axis(n, 1024),
                "readers": ["grp:allow"], "wide": wide})
        })
        .collect();
    let settings = json!({"dense_element": "f32",
        "vectors": {"wide": {"dimensions": 8192, "multi": true}}});
    posted(&writer, json!({"settings": settings, "upserts": upserts})).await;
    drop(writer);
    reader_test_on(
        &config,
        "serve::tests::embedding::a_wide_multi_vector_batch_is_admitted_on_storage",
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Lets the reader of `config` mirror long lists whole.
fn mirrored(config: &std::path::Path) {
    let text = std::fs::read_to_string(config).unwrap();
    let mirror = text.replace_exactly(
        "mirror_max_bytes = 16777216",
        "mirror_max_bytes = 134217728",
        1,
    );
    assert_ne!(mirror, text);
    std::fs::write(config, mirror).unwrap();
}

/// A write of rows `r{first}`.. whose `tokens` (128 dimensions) hold lists of the given
/// lengths, readable by the reader's caller or not; the first write declares `tokens`.
fn lists(rows: &[(usize, bool)], first: usize, declares: bool) -> Value {
    // Vectors of zeros and ones keep a row's body under the 1 MiB of a row.
    let axis = |at: usize, dimensions: usize| -> Vec<u8> {
        (0..dimensions)
            .map(|d| u8::from(d == at % dimensions))
            .collect()
    };
    let upserts: Vec<Value> = (rows.iter().enumerate())
        .map(|(n, &(length, readable))| {
            let n = first + n;
            let tokens: Vec<_> = (0..length).map(|j| axis(n + j, 128)).collect();
            let readers = [if readable { "grp:allow" } else { "grp:deny" }];
            json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": axis(n, 1024),
                "readers": readers, "tokens": tokens})
        })
        .collect();
    let mut body = json!({"upserts": upserts});
    if declares {
        body["settings"] = json!({"dense_element": "f32",
            "vectors": {"tokens": {"dimensions": 128, "multi": true}}});
    }
    body
}

async fn posted(writer: &super::write_service::Writer, body: Value) {
    let (status, answer) = writer
        .post(super::write_service::WRITE_KEY, "dense-fixture", &body)
        .await;
    assert_eq!(status, 200, "{answer}");
}

fn parked_reader_test(selection: &str) {
    let (config, root, _) = mcp::fixture();
    reader_test_on(&config, selection);
    std::fs::remove_dir_all(root).unwrap();
}

/// Runs the reader's libtest `selection` against the publication of `config`.
fn reader_test_on(config: &std::path::Path, selection: &str) {
    let binary =
        std::env::var_os("FYRR_ROUTING_TEST_BINARY").expect("reader libtest built by scripts/ci");
    let output = Command::new(binary)
        .args([selection, "--exact", "--ignored", "--nocapture"])
        .env("FYRR_TEST_EMBED_CONFIG", config)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
}

#[test]
#[ignore = "real S3 and stdio admission cancellation"]
fn tools_cancelled_admission_rebuild_refuses_stale_mask_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::cancelled_admission_rebuild_cannot_reuse_stale_stdio_mask_on_storage",
    );
}

#[test]
#[ignore = "real S3 and stdio admission deadline"]
fn tools_timed_out_admission_rebuild_refuses_stale_mask_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::timed_out_admission_rebuild_cannot_reuse_stale_stdio_mask_on_storage",
    );
}

#[test]
#[ignore = "real S3 and a stdio deadline with a slow cleanup"]
fn tools_slow_cleanup_after_a_deadline_answers_deadline_exceeded_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::a_slow_cleanup_after_a_deadline_answers_deadline_exceeded_on_storage",
    );
}

#[test]
#[ignore = "real publication and stdio"]
fn tools_a_stdio_call_refused_before_dispatch_leaves_its_id_free_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::a_stdio_call_refused_before_dispatch_leaves_its_id_free_on_storage",
    );
}

#[test]
#[ignore = "real S3 and stdio failure lifecycle"]
fn tools_failed_scheduler_terminates_stdio_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::stdio_terminates_after_scheduler_failure_on_storage",
    );
}

#[test]
#[ignore = "real S3 and MCP request-filter cancellation"]
fn tools_request_filters_preserve_base_admission_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::request_filters_preserve_base_admission_on_storage",
    );
}

#[test]
#[ignore = "real publication and shared embedding cache over MCP"]
fn tools_empty_selection_hides_query_cache_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::empty_selection_metadata_does_not_reveal_query_cache_on_storage",
    );
}

#[test]
#[ignore = "real publication and eight simultaneous MCP clients"]
fn tools_default_concurrency_serves_eight_clients_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::default_concurrency_serves_eight_simultaneous_clients_on_storage",
    );
}

#[test]
#[ignore = "real publication and one namespace saturated by 32 MCP clients"]
fn tools_saturated_namespace_leaves_another_every_slot_on_storage() {
    parked_reader_test(
        "serve::tests::embedding::saturated_namespace_leaves_another_namespace_every_slot_on_storage",
    );
}
