//! The JSON query and fetch routes of the real reader executable: the gates of `/mcp`, plain JSON out.
use super::http_reader::{Issuer, Reader, fixture, fixture_with_documents};
use super::*;

async fn post(reader: &Reader, token: &str, path: &str, body: &Value) -> reqwest::Response {
    reader
        .client
        .post(format!("{}{path}", reader.base))
        .bearer_auth(token)
        .json(body)
        .send()
        .await
        .unwrap()
}

/// A refusal carries only its code in `error`; the headers come back.
async fn refusal(
    response: reqwest::Response,
    status: u16,
    code: &str,
) -> reqwest::header::HeaderMap {
    assert_eq!(response.status(), status);
    let headers = response.headers().clone();
    let body: Value = response.json().await.unwrap();
    assert_eq!(body, json!({ "error": code }));
    headers
}

/// A refused request names at most the member of the schema that failed: no
/// value and no name the request gives reaches the answer, over the JSON route
/// or MCP, nor the reader's log (#1085).
#[tokio::test]
#[ignore = "real HTTP reader executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_refusals_keep_the_values_of_the_request_private_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, _, root, _) = fixture(&issuer).await;
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let reader = Reader::start(&worker, &root, &issuer, 1000, 1000).await;
    let token = issuer.token("subject-0", json!({}), json!({}));
    let mut sentinels = crate::common::Sentinels::new();
    let value = sentinels.mark("refused-value");
    let key = sentinels.mark("refused-key");
    let query = format!("/v1/namespaces/{namespace}/query");
    refusal(
        post(
            &reader,
            &token,
            &query,
            &json!({"query":"x","diagnostics":true}),
        )
        .await,
        403,
        "forbidden",
    )
    .await;
    let mut unknown = json!({"query": "x"});
    unknown[&key] = json!(value);
    // A value of another type under a member the schema declares, at the top
    // and deeper; and a name the schema does not declare, holding a marker,
    // at the top or in an object where the schema takes none.
    let cases = [
        (json!({"query": "x", "limit": value}), json!("limit")),
        (json!({"query": "x", "limit": [value]}), json!("limit")),
        (json!({"query": "x", "limit": {"x": value}}), Value::Null),
        (
            json!({"query": "x", "limit": [0, {"x": value}]}),
            Value::Null,
        ),
        (
            json!({"query": "x", "exclude": [{"source_id": "s", "root_id": [value]}]}),
            json!("exclude[0].root_id"),
        ),
        (unknown, Value::Null),
    ];
    let mut answers = String::new();
    for (id, (body, member)) in (20..).zip(&cases) {
        let response = post(&reader, &token, &query, body).await;
        assert_eq!(response.status(), 400, "{body}");
        let answer: Value = response.json().await.unwrap();
        assert_eq!(answer["error"], "invalid_argument", "{body}");
        assert_eq!(answer["member"], *member, "{body}");
        answers.push_str(&answer.to_string());
        let result = reader.call(&token, id, "search", body.clone()).await;
        assert_eq!(result["isError"], true, "{body}");
        assert_eq!(result["structuredContent"]["code"], "invalid_argument");
        assert_eq!(result["structuredContent"]["member"], *member, "{body}");
        answers.push_str(&result.to_string());
    }
    // Values that fail a bound, and a cursor the reader cannot read, whatever
    // the answer names.
    let filter = sentinels.mark("filter");
    let cursor = sentinels.mark("cursor");
    let revision = sentinels.mark("window-revision");
    let fetch = format!("/v1/namespaces/{namespace}/fetch");
    for (id, (path, tool, body)) in (40..).zip([
        (
            &query,
            "search",
            json!({"query": "x", "authors": [filter.repeat(512)]}),
        ),
        (
            &fetch,
            "fetch",
            json!({"source_id": "s", "root_id": "r", "window": {"record_id": "r:0", "revision": revision, "start": 2, "end": 1}}),
        ),
        (&fetch, "fetch", json!({"cursor": cursor})),
    ]) {
        let response = post(&reader, &token, path, &body).await;
        assert!(response.status().is_client_error(), "{body}");
        answers.push_str(&response.text().await.unwrap());
        let result = reader.call(&token, id, tool, body.clone()).await;
        assert_eq!(result["isError"], true, "{body}");
        answers.push_str(&result.to_string());
    }
    for (what, text) in [("answers", answers), ("stderr", reader.stderr_text())] {
        assert_eq!(sentinels.found_in(&text), Vec::<String>::new(), "{what}");
    }
}

#[tokio::test]
#[ignore = "real HTTP reader executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_json_routes_share_the_mcp_gates_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, _, root, _) = fixture(&issuer).await;
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    // 16 requests a minute for each user: the most any user below sends,
    // the one in the last check, is 14.
    let reader = Reader::start(&worker, &root, &issuer, 16, 1000).await;
    let tokens: Vec<_> = (0..4)
        .map(|i| issuer.token(&format!("subject-{i}"), json!({}), json!({})))
        .collect();
    let query = format!("/v1/namespaces/{namespace}/query");
    let fetch = format!("/v1/namespaces/{namespace}/fetch");
    let search = json!({"query":"fixture query","sources":["incremental"],"limit":5});

    // Authentication comes first: a wrong namespace does not show to a stranger.
    for path in [
        &query,
        "/v1/namespaces/other/query",
        "/v1/namespaces//query",
        "/v1/namespaces//fetch",
    ] {
        let response = reader
            .client
            .post(format!("{}{path}", reader.base))
            .json(&search)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 401, "{path}");
        assert!(response.headers().contains_key("www-authenticate"));
    }
    let unmapped = issuer.token("unmapped", json!({}), json!({}));
    let unavailable = refusal(
        post(&reader, &unmapped, &query, &search).await,
        503,
        "authorization_unavailable",
    )
    .await;
    assert_eq!(unavailable["retry-after"], "1");
    let foreign = reader
        .client
        .post(format!("{}{query}", reader.base))
        .header("Host", "untrusted.invalid")
        .bearer_auth(&tokens[0])
        .json(&search)
        .send()
        .await
        .unwrap();
    refusal(foreign, 403, "host_mismatch").await;
    assert_eq!(
        reader
            .client
            .get(format!("{}{query}", reader.base))
            .bearer_auth(&tokens[0])
            .send()
            .await
            .unwrap()
            .status(),
        405
    );

    // An empty name is no namespace. A namespace that does not exist is
    // refused as the one a caller is not bound in, whatever the route.
    refusal(
        post(&reader, &tokens[0], "/v1/namespaces//query", &search).await,
        404,
        "invalid_argument",
    )
    .await;
    for (path, body) in [
        ("/v1/namespaces/other/query", &search),
        ("/v1/namespaces/other/fetch", &json!({"cursor":"x"})),
    ] {
        let missing = refusal(
            post(&reader, &tokens[0], path, body).await,
            503,
            "authorization_unavailable",
        )
        .await;
        assert_eq!(missing["retry-after"], unavailable["retry-after"], "{path}");
    }

    // Without API keys a reader prewarms the configured namespace and no other.
    let prewarm = format!("/v1/namespaces/{namespace}/prewarm");
    let started = post(&reader, &tokens[0], &prewarm, &json!({})).await;
    assert_eq!(started.status(), 202);
    assert_eq!(started.text().await.unwrap(), "");
    for (token, path) in [
        (&tokens[0], "/v1/namespaces/other/prewarm"),
        (&unmapped, prewarm.as_str()),
    ] {
        refusal(
            post(&reader, token, path, &json!({})).await,
            503,
            "authorization_unavailable",
        )
        .await;
    }

    // The same permission filter as MCP: each caller reads its own document
    // and the output is the tool's own structured result.
    for (i, token) in tokens.iter().enumerate() {
        let response = post(&reader, token, &query, &search).await;
        assert_eq!(response.status(), 200);
        let body: Value = response.json().await.unwrap();
        let mcp = reader.call(token, 1, "search", search.clone()).await;
        assert_eq!(body["hits"], mcp["structuredContent"]["hits"]);
        assert_eq!(
            body["metadata"]["publication_id"],
            mcp["structuredContent"]["metadata"]["publication_id"]
        );
        let hits = body["hits"].as_array().unwrap();
        assert_eq!(hits.len(), 1, "caller {i} reads one document");
        assert_eq!(hits[0]["root_id"], format!("{namespace}-http-{i}"));
    }
    let own = json!({"source_id":"incremental","root_id":format!("{namespace}-http-1")});
    let fetched: Value = post(&reader, &tokens[1], &fetch, &own)
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(
        fetched["documents"][0]["root_id"],
        format!("{namespace}-http-1")
    );
    let denied = post(&reader, &tokens[0], &fetch, &own).await;
    assert_eq!(denied.status(), 200, "a denied document is not an error");
    assert_eq!(
        denied.json::<Value>().await.unwrap()["documents"],
        json!([]),
        "a denied document is an empty result"
    );

    // Tool errors keep their code, each at its status. A refused argument
    // names the member that failed by its path in the published schema, and
    // never a key or a value of the body (#1085).
    let caps = json!({"query":"x","caps":[{"attribute":"author","max":2},{"attribute":"project","max":0}]});
    let unknown = json!({"query":"x","sentinel-key-7f3a":"sentinel-value-7f3a"});
    for (body, answer) in [
        (
            json!({"query":"x","limit":76}),
            json!({"error":"invalid_argument","member":"limit"}),
        ),
        (
            caps.clone(),
            json!({"error":"invalid_argument","member":"caps[1].max"}),
        ),
        (unknown.clone(), json!({"error":"invalid_argument"})),
        (json!([]), json!({"error":"invalid_argument"})),
    ] {
        let response = post(&reader, &tokens[0], &query, &body).await;
        assert_eq!(response.status(), 400, "{body}");
        assert_eq!(response.json::<Value>().await.unwrap(), answer, "{body}");
    }
    // The per-user limit counts each of these: they are spread over two users.
    let text = async |token: &str, path: &str, body: &str| {
        reader
            .client
            .post(format!("{}{path}", reader.base))
            .bearer_auth(token)
            .header("Content-Type", "application/json")
            .body(body.to_owned())
            .send()
            .await
            .unwrap()
    };
    refusal(text(&tokens[1], &query, "{").await, 400, "invalid_argument").await;
    // A member named twice, at any depth, is refused; each once is served
    // (#1082).
    let document = format!("{namespace}-http-1");
    for (token, path, once, twice) in [
        (
            &tokens[1],
            &query,
            r#"{"query":"fixture query","limit":5}"#.to_owned(),
            r#"{"query":"fixture query","limit":5,"limit":5}"#.to_owned(),
        ),
        (
            &tokens[1],
            &query,
            r#"{"query":"fixture query","filter":{"field":"source_id","op":"eq","value":"incremental"}}"#.to_owned(),
            r#"{"query":"fixture query","filter":{"field":"source_id","field":"source_id","op":"eq","value":"incremental"}}"#.to_owned(),
        ),
        (
            &tokens[2],
            &fetch,
            format!(r#"{{"source_id":"incremental","root_id":"{document}"}}"#),
            format!(r#"{{"source_id":"incremental","root_id":"{document}","root_id":"{document}"}}"#),
        ),
    ] {
        assert_eq!(text(token, path, &once).await.status(), 200, "{once}");
        refusal(text(token, path, &twice).await, 400, "invalid_argument").await;
    }
    // So is a tool call over MCP whose message names a member twice.
    let call = |arguments: &str| {
        format!(
            r#"{{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{{"name":"search","arguments":{arguments}}}}}"#
        )
    };
    let mcp = async |message: String| {
        reader
            .client
            .post(format!("{}/mcp", reader.base))
            .bearer_auth(&tokens[2])
            .header("Accept", "application/json, text/event-stream")
            .header("MCP-Protocol-Version", "2025-11-25")
            .header("Content-Type", "application/json")
            .body(message)
            .send()
            .await
            .unwrap()
    };
    let params = |params: &str| {
        format!(r#"{{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{params}}}"#)
    };
    for (message, error) in [
        (call(r#"{"query":"fixture query","limit":5}"#), false),
        (
            call(r#"{"query":"fixture query","limit":5,"limit":5}"#),
            true,
        ),
        // A member of the call's params named twice, which rmcp would read as
        // a request of another method.
        (
            params(r#"{"name":"search","name":"fetch","arguments":{"query":"fixture query"}}"#),
            true,
        ),
        (
            params(
                r#"{"name":"search","arguments":{"query":"fixture query"},"arguments":{"query":"x"}}"#,
            ),
            true,
        ),
        (
            params(
                r#"{"name":"search","arguments":{"query":"fixture query"},"_meta":{},"_meta":{}}"#,
            ),
            true,
        ),
    ] {
        let response = mcp(message.clone()).await;
        assert_eq!(response.status(), 200, "{message}");
        let answer = response.json::<Value>().await.unwrap();
        let result = &answer["result"];
        assert_eq!(result["isError"], error, "{message}: {answer}");
        if error {
            assert_eq!(result["structuredContent"]["code"], "invalid_argument");
        }
    }
    // A refused tool call names the member as the JSON route does, in the
    // tool's own schema: `caps` is a member of the JSON body only.
    for (arguments, member) in [
        (&json!({"query":"x","limit":76}), json!("limit")),
        (&caps, Value::Null),
        (&unknown, Value::Null),
    ] {
        let result = reader
            .call(&tokens[1], 10, "search", arguments.clone())
            .await;
        assert_eq!(result["isError"], true, "{arguments}");
        let error = &result["structuredContent"];
        assert_eq!(error["code"], "invalid_argument", "{arguments}");
        assert_eq!(error["member"], member, "{arguments}");
        assert!(!result.to_string().contains("sentinel"), "{result}");
    }
    // A member of the JSON-RPC message itself named twice, known or not,
    // makes no request: the answer is the JSON-RPC error of an invalid
    // request. So is a message with a result, whatever its params repeat.
    for envelope in [
        r#"{"jsonrpc":"2.0","id":9,"id":10,"method":"tools/call","params":{"name":"search","arguments":{"query":"fixture query"}}}"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"search","arguments":{"query":"fixture query"}},"x":1,"x":2}"#,
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"search","name":"fetch","arguments":{"query":"fixture query"}},"result":{}}"#,
    ] {
        let response = mcp(envelope.to_owned()).await;
        assert_eq!(response.status(), 400, "{envelope}");
        let answer = response.json::<Value>().await.unwrap();
        assert_eq!(answer["error"]["code"], -32600, "{envelope}: {answer}");
    }
    // The reader's own answer to a repeated member of the message names no
    // id, as JSON-RPC asks: `"id": null`.
    let response = mcp(
        r#"{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{"name":"search","arguments":{"query":"fixture query"}},"x":1,"x":2}"#.to_owned(),
    )
    .await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"jsonrpc": "2.0", "id": null, "error": {
            "code": -32600, "message": "a member of the message is named twice"
        }})
    );
    refusal(
        post(&reader, &tokens[1], &fetch, &json!({"cursor":"untrusted"})).await,
        409,
        "stale_cursor",
    )
    .await;

    // Over the per-user limit: 429 with a delay; other users are unaffected.
    let mut limited = None;
    for _ in 0..16 {
        let response = post(&reader, &tokens[3], &query, &search).await;
        if response.status() == 429 {
            limited = Some(response);
            break;
        }
        assert_eq!(response.status(), 200);
    }
    let limited = refusal(
        limited.expect("the user limit applies"),
        429,
        "rate_limited",
    )
    .await;
    assert_eq!(limited["retry-after"], "60");
    let limited = post(&reader, &tokens[3], &prewarm, &json!({})).await;
    refusal(limited, 429, "rate_limited").await;
    assert_eq!(
        post(&reader, &tokens[2], &query, &search).await.status(),
        200
    );
}

#[tokio::test]
#[ignore = "real HTTP reader executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_metrics_listener_counts_requests_without_identity_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, _, root, _) = fixture(&issuer).await;
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let reserve = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let metrics = reserve.local_addr().unwrap();
    drop(reserve);
    let listen = |address: &std::net::SocketAddr, base: &str| {
        format!(
            "\n[identity.oidc]\nissuer='{0}'\naudience='fyrr-http-test'\njwks_url='{0}/jwks'\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nmetrics_listen='{metrics}'\n",
            issuer.url
        )
    };
    let reader = Reader::start_appended(&worker, &root, listen).await;
    let token = issuer.token("subject-0", json!({}), json!({}));
    let query = format!("/v1/namespaces/{namespace}/query");
    let search = json!({"query":"fixture query","sources":["incremental"],"limit":5});
    root.embedding.refuse("žluťoučký");
    let own = json!({"source_id":"incremental","root_id":format!("{namespace}-http-0")});
    let hidden = json!({"source_id":"incremental","root_id":format!("{namespace}-http-1")});
    let cases = [
        ("query", "search", search.clone(), 200),
        (
            "query",
            "search",
            json!({"query":"fixture query","projects":["absent"]}),
            200,
        ),
        // Both queries found the same document before deduplication.
        (
            "query",
            "search",
            json!({"queries":["fixture query","dense-only query"],"sources":["incremental"]}),
            200,
        ),
        ("query", "search", json!({"query":"žluťoučký"}), 200),
        (
            "query",
            "search",
            json!({"query":"žluťoučký","exact":true}),
            424,
        ),
        ("query", "search", json!({"query":""}), 400),
        ("fetch", "fetch", own, 200),
        ("fetch", "fetch", hidden, 200),
        (
            "aggregate",
            "aggregate",
            json!({"aggregations":[{"op":"count"}]}),
            200,
        ),
    ];
    let scrape_tools = async |reader: &Reader| {
        let body = reader
            .client
            .get(format!("http://{metrics}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        body.lines()
            .filter_map(|line| line.strip_prefix("fyrr_reader_tool_calls_total"))
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    let baseline = scrape_tools(&reader).await;
    for pass in 1..=2 {
        for (id, (route, tool, args, status)) in (10..).zip(&cases) {
            if pass == 1 {
                let path = format!("/v1/namespaces/{namespace}/{route}");
                let response = post(&reader, &token, &path, args).await;
                assert_eq!(response.status(), *status, "{args}");
            } else {
                let result = reader.call(&token, id, tool, args.clone()).await;
                assert_eq!(result["isError"], *status != 200, "{result}");
            }
        }
        let expected = [
            ("aggregate", "with_hits", 1),
            ("fetch", "with_hits", 1),
            ("fetch", "without_hit", 1),
            ("search", "failed", 1),
            ("search", "incomplete", 1),
            ("search", "refused", 1),
            ("search", "with_hits", 3),
            ("search", "without_hit", 1),
        ]
        .map(|(tool, outcome, count)| {
            format!(r#"{{tool="{tool}",outcome="{outcome}"}} {}"#, pass * count)
        });
        let mut observed = scrape_tools(&reader).await;
        observed.retain(|line| !line.ends_with(" 0"));
        assert_eq!(observed, expected);
    }
    assert_eq!(baseline.len(), 20);
    assert!(
        baseline.iter().all(|line| line.ends_with(" 0")),
        "{baseline:?}"
    );

    // Disconnect while the provider holds the request. The reader must count
    // both queries without waiting for the provider to answer.
    use std::time::Duration;
    let held = json!({"queries":["fixture document 2","fixture document 3"],"deadline_ms":60000});
    root.embedding.hold();
    tokio::select! {
        response = post(&reader, &token, &query, &held) => panic!("unexpected response: {response:?}"),
        () = wait_until_async("embedding held", Duration::from_secs(10), Duration::from_millis(10), async || {
            (root.embedding.held() > 0).then_some(()).ok_or(())
        }) => {}
    }
    wait_until_async(
        "disconnected batch counted",
        Duration::from_secs(5),
        Duration::from_millis(10),
        async || {
            let lines = scrape_tools(&reader).await;
            lines
                .iter()
                .any(|line| line == r#"{tool="search",outcome="failed"} 4"#)
                .then_some(())
                .ok_or(lines)
        },
    )
    .await;
    root.embedding.release();
    // Admission can refuse a whole batch after parsing it, before dispatch.
    let unmapped = issuer.token("unmapped", json!({}), json!({}));
    let batch = json!({"queries":["fixture query","dense-only query"]});
    assert_eq!(post(&reader, &unmapped, &query, &batch).await.status(), 503);
    let params = json!({"name":"search","arguments":batch});
    assert_eq!(
        reader
            .rpc(&unmapped, 29, "tools/call", params)
            .await
            .status(),
        503
    );
    let filters = reader.call(&token, 30, "list_filters", json!({})).await;
    assert_eq!(filters["isError"], false);
    let unknown = reader
        .call(&token, 31, "private-tool-name", json!({}))
        .await;
    assert_eq!(unknown["isError"], true);
    assert_eq!(
        reader
            .rpc(&token, 32, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    let invalid = json!({"name":"search","arguments":[]});
    reader.rpc(&token, 33, "tools/call", invalid).await;
    let subs = json!({"sub_queries":[
        {"retrieval":"lexical","query":"fixture","limit":1},
        {"retrieval":"lexical","query":"absentword","limit":1}
    ]});
    assert_eq!(post(&reader, &token, &query, &subs).await.status(), 200);
    let anonymous = reader
        .client
        .post(format!("{}{query}", reader.base))
        .json(&search)
        .send()
        .await
        .unwrap();
    assert_eq!(anonymous.status(), 401);

    // The public listener serves no metrics; the extra one needs no credential.
    let public = reader
        .client
        .get(format!("{}/metrics", reader.base))
        .send()
        .await
        .unwrap();
    assert_ne!(public.status(), 200);
    let scrape = reader
        .client
        .get(format!("http://{metrics}/metrics"))
        .send()
        .await
        .unwrap();
    assert_eq!(scrape.status(), 200);
    assert!(
        scrape.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/plain; version=0.0.4")
    );
    let body = scrape.text().await.unwrap();
    for line in [
        "fyrr_reader_http_request_duration_seconds_count{route=\"search\",code=\"200\"} 5",
        r#"fyrr_reader_tool_calls_total{tool="list_filters",outcome="with_hits"} 1"#,
        r#"fyrr_reader_tool_calls_total{tool="search",outcome="with_hits"} 7"#,
        r#"fyrr_reader_tool_calls_total{tool="search",outcome="without_hit"} 3"#,
        r#"fyrr_reader_tool_calls_total{tool="search",outcome="refused"} 8"#,
        "fyrr_reader_http_request_duration_seconds_count{route=\"search\",code=\"401\"} 1",
        "fyrr_reader_open_namespaces 1",
        "# TYPE fyrr_reader_queue_wait_seconds histogram",
        "# TYPE fyrr_reader_tool_calls_total counter",
        "# TYPE fyrr_reader_object_store_requests_total counter",
        "# TYPE fyrr_reader_object_store_bytes_total counter",
        "# TYPE fyrr_reader_mirror_bytes gauge",
    ] {
        assert!(body.contains(line), "{line}\n{body}");
    }
    // Nothing that names a namespace, a caller, a query or a document.
    for private in [
        namespace.as_str(),
        "subject-0",
        "fixture query",
        "fixture document",
        "http-0",
        "private-tool-name",
        "žluťoučký",
        "incremental",
    ] {
        assert!(!body.contains(private), "{private}\n{body}");
    }

    // With live embeddings off, text search is complete even in a vector namespace.
    drop(reader);
    let text = std::fs::read_to_string(&worker).unwrap().replace_exactly(
        "reader_live = true",
        "reader_live = false",
        1,
    );
    std::fs::write(&worker, text).unwrap();
    let reader = Reader::start_appended(&worker, &root, listen).await;
    for (args, hits) in [
        (json!({"query":"fixture"}), 1),
        (json!({"query":"zzzabsent"}), 0),
        (json!({"query":"fixture","projects":["absent"]}), 0),
    ] {
        let response = post(&reader, &token, &query, &args).await;
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["hits"].as_array().unwrap().len(), hits, "{body}");
    }
    let mut observed = scrape_tools(&reader).await;
    observed.retain(|line| !line.ends_with(" 0"));
    assert_eq!(
        observed,
        [
            r#"{tool="search",outcome="with_hits"} 1"#,
            r#"{tool="search",outcome="without_hit"} 2"#,
        ]
    );
}

#[tokio::test]
#[ignore = "real HTTP reader executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_json_query_returns_every_record_and_caps_the_hits_per_author_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    // `multi` has three records; `hidden` is not readable by the caller.
    let documents = [
        (
            "multi",
            vec!["alpha one", "alpha two", "alpha three"],
            "Ada",
            "usr:u0",
        ),
        ("ada", vec!["alpha four"], "Ada", "usr:u0"),
        ("lin", vec!["alpha five"], "Lin", "usr:u0"),
        ("hidden", vec!["alpha six"], "Ada", "usr:u1"),
    ]
    .map(|(id, texts, author, reader)| {
        let mut document = super::incremental_source::doc(id, "r1", "");
        document["texts"] = json!(texts);
        document["author"] = json!(author);
        document["readers"] = json!([reader]);
        // Sections with a location are records of their own.
        document["section_readers"] = json!(vec![
            vec![reader];
            document["texts"].as_array().unwrap().len()
        ]);
        document
    });
    let (worker, _, root, _) =
        fixture_with_documents(&issuer.url, Backend::selected(), documents.to_vec()).await;
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let reader = Reader::start(&worker, &root, &issuer, 1000, 1000).await;
    let token = issuer.token("subject-0", json!({}), json!({}));
    let query = format!("/v1/namespaces/{namespace}/query");
    let ask = async |members: Value| -> Vec<(String, String)> {
        let mut body = json!({"query": "alpha", "sources": ["incremental"], "limit": 20,
                              "output": "metadata"});
        for (name, member) in members.as_object().unwrap() {
            body[name] = member.clone();
        }
        let response = post(&reader, &token, &query, &body).await;
        assert_eq!(response.status(), 200, "{body}");
        let body: Value = response.json().await.unwrap();
        body["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| {
                (
                    hit["root_id"].as_str().unwrap().to_owned(),
                    hit["record_id"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    };
    let roots = |hits: &[(String, String)]| {
        let mut roots: Vec<_> = hits.iter().map(|hit| hit.0.as_str()).collect();
        roots.sort_unstable();
        roots.into_iter().map(str::to_owned).collect::<Vec<_>>()
    };

    // One hit per document: the best record of `multi`. Saying so changes nothing.
    let grouped = ask(json!({})).await;
    assert_eq!(roots(&grouped), ["ada", "lin", "multi"]);
    assert_eq!(ask(json!({"group_documents": true})).await, grouped);
    // Every record is a hit, and `hidden` is never one.
    let every = ask(json!({"group_documents": false})).await;
    assert_eq!(roots(&every), ["ada", "lin", "multi", "multi", "multi"]);
    assert_eq!(
        every
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        5,
        "{every:?}"
    );
    for hit in &grouped {
        assert!(every.contains(hit), "the best record is among them");
    }
    assert_eq!(
        ask(json!({"group_documents": false, "limit": 2}))
            .await
            .len(),
        2
    );

    // At most one hit per author: one of the two Ada documents, and Lin.
    let by_author = |max: u32| json!([{"attribute": "author", "max": max}]);
    let one = ask(json!({"caps": by_author(1)})).await;
    assert_eq!(one.len(), 2, "{one:?}");
    assert!(roots(&one).contains(&"lin".to_owned()));
    // Capped records: two of the four records of Ada, and Lin.
    let two = ask(json!({"group_documents": false, "caps": by_author(2)})).await;
    assert_eq!(two.len(), 3, "{two:?}");
    assert!(roots(&two).contains(&"lin".to_owned()));
    // A cap that nothing reaches changes nothing.
    assert_eq!(ask(json!({"caps": by_author(3)})).await, grouped);
    assert_eq!(
        ask(json!({"group_documents": false, "caps": by_author(4)})).await,
        every
    );
    // A cap is an object, as the schema says: the positional array form of its
    // fields is refused (#1080).
    let positional = json!({"query": "alpha", "caps": [["author", 1]]});
    let response = post(&reader, &token, &query, &positional).await;
    assert_eq!(response.status(), 400);
    assert_eq!(
        response.json::<Value>().await.unwrap(),
        json!({"error": "invalid_argument", "member": "caps[0]"})
    );
}

/// `reader.max_response_bytes` bounds what is sent: the JSON body of a query
/// route, which holds no text copy of the answer, and the MCP tool result,
/// which does. A JSON answer over half of the budget but within it keeps every
/// hit; the same search over MCP is trimmed as before.
#[tokio::test]
#[ignore = "real HTTP reader executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_json_query_is_budgeted_by_its_body_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let text = "alpha budget \"quoted\" line\n".repeat(80);
    let documents: Vec<_> = (0..8)
        .map(|n| {
            let mut document = super::incremental_source::doc(&format!("budget-{n}"), "r1", "");
            document["texts"] = json!([text]);
            document["readers"] = json!(["usr:u0"]);
            document
        })
        .collect();
    let (worker, _, root, _) =
        fixture_with_documents(&issuer.url, Backend::selected(), documents).await;
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let token = issuer.token("subject-0", json!({}), json!({}));
    let query = format!("/v1/namespaces/{namespace}/query");
    let search = json!({"query": "alpha budget", "sources": ["incremental"], "limit": 8,
                        "output": "content"});
    let answer = async |reader: &Reader| -> Value {
        let response = post(reader, &token, &query, &search).await;
        assert_eq!(response.status(), 200);
        response.json().await.unwrap()
    };

    // The unbudgeted answer and the size of its body.
    let mut reader = Reader::start(&worker, &root, &issuer, 1000, 1000).await;
    let whole = answer(&reader).await;
    let hits = whole["hits"].as_array().unwrap().clone();
    assert_eq!(hits.len(), 8, "{whole}");
    let size = whole.to_string().len();
    reader.stop().await;

    // A budget of one and a half bodies: the JSON body fits it, the MCP tool
    // result, about two bodies, does not.
    let budgeted = root.join("budgeted.toml");
    let config = std::fs::read_to_string(&worker).unwrap();
    let config = config.replace_exactly(
        "[reader]\n",
        &format!("[reader]\nmax_response_bytes={}\n", size * 3 / 2),
        1,
    );
    std::fs::write(&budgeted, config).unwrap();
    let reader = Reader::start(&budgeted, &root, &issuer, 1000, 1000).await;
    let json_answer = answer(&reader).await;
    assert!(json_answer.get("truncated").is_none(), "{json_answer}");
    assert_eq!(json_answer["hits"], json!(hits));
    let mcp = reader.call(&token, 1, "search", search.clone()).await;
    let structured = &mcp["structuredContent"];
    assert!(structured["truncated"].is_object(), "{mcp}");
    assert!(
        mcp.to_string().len() <= size * 3 / 2,
        "{}",
        mcp.to_string().len()
    );
    drop(reader);

    // A tighter budget trims the HTTP JSON body itself on overflow.
    let tight_cap = size / 2;
    let tight = root.join("budgeted-tight.toml");
    let tight_config = std::fs::read_to_string(&worker).unwrap().replace_exactly(
        "[reader]\n",
        &format!("[reader]\nmax_response_bytes={tight_cap}\n"),
        1,
    );
    std::fs::write(&tight, tight_config).unwrap();
    let reader = Reader::start(&tight, &root, &issuer, 1000, 1000).await;
    let response = post(&reader, &token, &query, &search).await;
    assert_eq!(response.status(), 200);
    let body = response.bytes().await.unwrap();
    assert!(body.len() <= tight_cap, "{} > {tight_cap}", body.len());
    let trimmed: Value = serde_json::from_slice(&body).unwrap();
    assert!(trimmed["truncated"].is_object(), "{trimmed}");
    let trimmed_hits = trimmed["hits"].as_array().unwrap().len();
    assert!(trimmed_hits > 0 && trimmed_hits < 8, "{trimmed}");
}
