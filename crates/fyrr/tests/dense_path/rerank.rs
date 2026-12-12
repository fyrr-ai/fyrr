//! Fake HTTP reranker over the real executable and a real S3 publication.
use super::mcp::body;
use super::rerank_provider::Provider;
use super::*;
use mcp::Mcp;
use std::sync::{Arc, atomic::Ordering};

/// The fixture's configuration with a reranker, for a namespace of its own: a
/// namespace keeps the retrieval settings it is created with. `extra` adds keys
/// to the `[namespace.rerank]` table.
fn configured(
    config: &Path,
    provider: &Provider,
    weight: f64,
    cap: u64,
    deadline: &str,
    extra: &str,
) -> PathBuf {
    let name = format!("rerank-{weight}-{cap}-{deadline}");
    let text = std::fs::read_to_string(config)
        .unwrap()
        .replace_exactly("[reader]\n", "[reader]\nconcurrency=1\n", 1)
        .replace_exactly("name = \"dense-fixture\"", &format!("name = \"{name}\""), 1);
    let path = config.with_file_name(format!("{name}.toml"));
    std::fs::write(&path, format!("{text}\n[namespace.rerank]\nendpoint='{}'\nmodel='fixture-rerank'\napi_key={{env='FYRR_TEST_SECRET'}}\ncandidates=10\nweight={weight}\ndeadline='{deadline}'\nspend_limit_microusd={cap}\nmax_call_cost_microusd=10\n{extra}", provider.endpoint)).unwrap();
    success(&path, &["writer", "namespace", "create"]);
    super::mcp::sync_fixture(&path);
    success(&path, &["writer", "commit"]);
    path
}
fn query() -> Value {
    json!({"query":"exactneedle","limit":5,"output":"metadata"})
}
fn roots(body: &Value) -> Vec<String> {
    body["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_rerank_text_window_and_response_budget_are_authorized_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let configured = configured(&config, &provider, 1.0, 1000, "5s", "text_chars=200\n");
    let text = std::fs::read_to_string(&configured)
        .unwrap()
        .replace_exactly("[reader]\n", "[reader]\nmax_response_bytes=4096\n", 1);
    std::fs::write(&configured, text).unwrap();
    let log = root.join("bounded-rerank.log");
    let mut reader = Mcp::open_logged(&configured, &log);
    for output in ["metadata", "excerpt", "content"] {
        let result = reader.call(
            "search",
            json!({
                "queries":["exactneedle","exactneedle","exactneedle"],
                "limit":10,"output":output
            }),
        );
        assert_eq!(result["isError"], false, "bounded search failed");
        assert!(serde_json::to_vec(&result).unwrap().len() <= 4096);
        let body = &result["structuredContent"];
        let counts = &body["truncated"];
        assert!(counts["hits_dropped"].as_u64().unwrap() > 0);
        assert!(counts["text_dropped"].as_u64().unwrap() <= 30);
        assert!(counts["hits_dropped"].as_u64().unwrap() <= 30);
        assert!(!result.to_string().contains("HIDDEN_LENGTH_AND_TEXT"));
        let text_copy: Value =
            serde_json::from_str(result["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(&text_copy, body);
    }
    assert!(provider.calls() > 0);
    for request in provider.state.requests.lock().unwrap().iter() {
        assert!(!request.to_string().contains("HIDDEN_LENGTH_AND_TEXT"));
        for text in request["documents"].as_array().unwrap() {
            assert!(text.as_str().unwrap().chars().count() <= 200);
        }
    }
    drop(reader);
    let log = std::fs::read_to_string(log).unwrap();
    for marker in ["exactneedle", "HIDDEN_LENGTH_AND_TEXT", "fixture document"] {
        assert!(!log.contains(marker));
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_rerank_default_and_success_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let mut plain = Mcp::open(&config);
    let baseline = body(plain.call("search", query()));
    let again = body(plain.call("search", query()));
    assert_eq!(baseline["hits"], again["hits"]);
    assert!(baseline["metadata"]["telemetry"].get("rerank_us").is_none());
    assert_eq!(provider.calls(), 0);
    let extended = body(plain.call(
        "search",
        json!({"query":"exactneedle","limit":10,"output":"metadata"}),
    ));
    let log = root.join("rerank.log");
    let mut enabled = Mcp::open_logged(&configured(&config, &provider, 1.0, 1000, "5s", ""), &log);
    for mode in [0, 4] {
        provider.state.mode.store(mode, Ordering::SeqCst);
        let ranked = body(enabled.call("search", query()));
        assert_eq!(
            roots(&ranked),
            roots(&extended)
                .into_iter()
                .rev()
                .take(5)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            ranked["metadata"]["degraded"],
            baseline["metadata"]["degraded"]
        );
        assert!(ranked["metadata"]["telemetry"].get("rerank_us").is_none());
        assert!(ranked["metadata"]["telemetry"].get("stage_us").is_none());
    }
    for request in provider.state.requests.lock().unwrap().iter() {
        assert_eq!(request.as_object().unwrap().len(), 3);
        assert_eq!(request["model"], "fixture-rerank");
        assert_eq!(request["query"], "exactneedle");
        assert!(!request.to_string().contains("HIDDEN_LENGTH_AND_TEXT"));
        assert_eq!(
            request["documents"].as_array().unwrap().len(),
            extended["hits"].as_array().unwrap().len()
        );
    }
    let mut zero = Mcp::open(&configured(&config, &provider, 0.0, 1000, "5s", ""));
    let calls = provider.calls();
    let unchanged = body(zero.call("search", query()));
    assert_eq!(unchanged["hits"], baseline["hits"]);
    assert_eq!(
        unchanged["metadata"]["degraded"],
        baseline["metadata"]["degraded"]
    );
    assert_eq!(
        provider.calls(),
        calls,
        "a zero-weight reranker has no work"
    );
    drop(enabled);
    let log = std::fs::read_to_string(log).unwrap();
    for marker in [
        "exactneedle",
        "HIDDEN_LENGTH_AND_TEXT",
        "PRIVATE_PROVIDER_RESPONSE",
        "fixture document",
    ] {
        assert!(!log.contains(marker));
    }
    drop(zero);
    drop(plain);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_rerank_settings_come_from_the_namespace_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let enabled = configured(&config, &provider, 1.0, 1000, "5s", "");
    let mut client = Mcp::open(&enabled);
    let expected = roots(&body(client.call("search", query())));
    drop(client);
    // Another weight and candidate count in a process's file change nothing.
    let text = std::fs::read_to_string(&enabled).unwrap();
    let other = enabled.with_file_name("other-rerank.toml");
    std::fs::write(
        &other,
        text.replace_exactly("candidates=10", "candidates=2", 1)
            .replace_exactly("weight=1\n", "weight=0\n", 1),
    )
    .unwrap();
    let mut client = Mcp::open(&other);
    assert_eq!(roots(&body(client.call("search", query()))), expected);
    drop(client);
    // A file without a reranker can neither serve nor write the namespace.
    let bare = enabled.with_file_name("bare-rerank.toml");
    std::fs::write(&bare, text.split("\n[namespace.rerank]").next().unwrap()).unwrap();
    for (args, code) in [
        (["reader", "search", "exactneedle"], "incompatible_index"),
        (
            ["writer", "commit", "--stage-timings"],
            "configuration_invalid",
        ),
    ] {
        let output = hosts::host_command(&bare).args(args).output().unwrap();
        assert!(!output.status.success(), "{args:?}");
        let error = String::from_utf8_lossy(&output.stderr);
        assert!(error.contains(code), "{args:?}: {error}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_rerank_denied_and_listing_make_no_calls_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let enabled = configured(&config, &provider, 1.0, 1000, "5s", "");
    let mut client = Mcp::open(&enabled);
    assert!(
        body(client.call("search", json!({"order":"updated_at","limit":5})))["hits"].is_array()
    );
    assert!(
        body(client.call(
            "search",
            json!({"query":"exactneedle","sources":["unknown"],"output":"metadata"})
        ))["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(client);
    // Published identity owns the caller's grants; change document permissions
    // through the writer, rather than mutating a reader's local group list.
    let documents = root.join("documents.json");
    let mut input: Value = serde_json::from_slice(&std::fs::read(&documents).unwrap()).unwrap();
    for document in input["documents"].as_array_mut().unwrap() {
        document["readers"] = json!(["grp:deny"]);
        document["revision"] = json!("r2");
    }
    std::fs::write(documents, serde_json::to_vec(&input).unwrap()).unwrap();
    hosts::worker_sync(&enabled, &["--full"]);
    success(&enabled, &["writer", "commit"]);
    let mut client = Mcp::open(&enabled);
    assert!(
        body(client.call("search", query()))["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert_eq!(provider.calls(), 0);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable, gated provider connection and local storage; scripts/ci"]
async fn tools_rerank_revoke_before_body_emission_sends_no_text_on_storage() {
    use std::sync::atomic::AtomicBool;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    provider.endpoint = format!("http://{}/rerank", socket.local_addr().unwrap());
    let accepted = Arc::new(tokio::sync::Notify::new());
    let read_body = Arc::new(tokio::sync::Semaphore::new(0));
    let receive = tokio::spawn({
        let accepted = accepted.clone();
        let read_body = read_body.clone();
        async move {
            let (mut socket, _) = socket.accept().await.unwrap();
            accepted.notify_one();
            // The connection is established, but the provider does not read yet.
            read_body.acquire().await.unwrap().forget();
            let mut received = Vec::new();
            tokio::time::timeout(std::time::Duration::from_secs(60), async {
                loop {
                    let mut chunk = [0; 4096];
                    let count = socket.read(&mut chunk).await?;
                    if count == 0 {
                        break;
                    }
                    received.extend_from_slice(&chunk[..count]);
                    // The streaming body uses chunked HTTP/1. Read the complete
                    // request before responding, so a 502 cannot suppress bytes.
                    if received.ends_with(b"\r\n0\r\n\r\n") {
                        break;
                    }
                }
                Ok::<_, std::io::Error>(())
            })
            .await
            .unwrap()
            .unwrap();
            let _ = socket
                .write_all(
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            received
        }
    });
    // Both deadlines are the maximum: the request stays parked while the
    // revocation is synchronized and committed, however slow the runner is.
    // An expired request deadline before that commit is a correct
    // deadline_exceeded, not the refusal this case verifies.
    let enabled = configured(&config, &provider, 1.0, 1000, "300s", "");
    let stop = Arc::new(AtomicBool::new(false));
    let resume = Arc::new(AtomicBool::new(false));
    let held = Arc::new(tokio::sync::Notify::new());
    let hook: boundary::BoundaryHook = Arc::new({
        let (stop, resume, held) = (stop.clone(), resume.clone(), held.clone());
        move |request, _, after| {
            if !after && request.starts_with("RERANK ") && request.contains("/body-authorization ")
            {
                held.notify_one();
                while !resume.load(Ordering::SeqCst) && !stop.load(Ordering::SeqCst) {
                    std::thread::sleep(std::time::Duration::from_millis(5));
                }
            }
            false
        }
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let (proxy, mut guard) = boundary::proxy_at_boundary(endpoint.clone(), stop, hook);
    guard.resume = resume.clone(); // Also release held reads on assertion unwind.
    let proxied = root.join("body-disclosure.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(&enabled)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1),
    )
    .unwrap();
    let admitted = hosts::publication(&enabled).await.0;
    let mut client = Mcp::open(&proxied);
    let mut search = query();
    search["deadline_ms"] = json!(fyrr_core::limits::mcp::MAX_DEADLINE_MS);
    client.send(json!({
        "jsonrpc": "2.0", "id": "rerank", "method": "tools/call",
        "params": {"name": "search", "arguments": search}
    }));
    // The request is parked at its own body-authorization boundary. Provider
    // acceptance and other head reads are unordered with it and gate nothing.
    tokio::time::timeout(std::time::Duration::from_secs(60), held.notified())
        .await
        .unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(60), accepted.notified())
        .await
        .unwrap();
    // At concurrency one, a fetch can finish only if the waiting reranker
    // released its native slot. Keep the provider parked until after the fetch.
    let fetched = body(client.call(
        "fetch",
        json!({"source_id":"allowed", "root_id":"r0", "deadline_ms":10000}),
    ));
    assert_eq!(fetched["documents"][0]["root_id"], "r0");
    let path = root.join("documents.json");
    let mut input: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    for document in input["documents"].as_array_mut().unwrap() {
        document["readers"] = json!(["grp:deny"]);
        document["revision"] = json!("r2");
    }
    std::fs::write(path, serde_json::to_vec(&input).unwrap()).unwrap();
    hosts::worker_sync(&enabled, &["--full"]);
    success(&enabled, &["writer", "commit"]);
    let revoked = hosts::publication(&enabled).await.0;
    assert_ne!(
        revoked.policy, admitted.policy,
        "revocation is published before release"
    );
    resume.store(true, Ordering::SeqCst);
    read_body.add_permits(1);
    let received = receive.await.unwrap();
    assert!(
        !String::from_utf8_lossy(&received).contains("fixture document"),
        "revoked document text must not leave the reader"
    );
    assert!(
        !String::from_utf8_lossy(&received).contains("exactneedle"),
        "the rejected payload emits no query either"
    );
    let reply = client.read();
    assert_eq!(reply["id"], "rerank");
    let result = &reply["result"];
    assert_eq!(
        result["structuredContent"]["code"],
        "authorization_unavailable"
    );
    assert!(!result.to_string().contains("fixture document"));
    assert!(!result.to_string().contains("exactneedle"));
    drop(client);
    drop(guard);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage, MCP stdio and in-request admission rebuilding"]
async fn tools_rerank_refresh_preserves_rebuilt_admission_on_storage() {
    let provider = Provider::open().await;
    let (config, root, _) = mcp::fixture();
    let config = configured(&config, &provider, 1.0, 1000, "5s", "");
    let binary =
        std::env::var_os("FYRR_ROUTING_TEST_BINARY").expect("reader libtest built by scripts/ci");
    let output = Command::new(binary)
        .args([
            "serve::tests::embedding::rerank_refresh_preserves_rebuilt_admission_on_storage",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("FYRR_TEST_EMBED_CONFIG", &config)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    assert_eq!(
        provider.calls(),
        2,
        "only the two authorized controls reach the reranker"
    );
    std::fs::remove_dir_all(root).unwrap();
}
