//! The storage requests of a reader that opens a namespace, waits for its
//! first commit, reports and lists namespaces.
use super::*;

/// The same for switching to a publication that adds one document, warming
/// of the new generation included. Sharing small index files saves at least
/// the five requests it saves at open, and more across segments.
const SWITCH_BUDGET: usize = 30;

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_running_reader_stays_within_its_storage_request_budget() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = checked_every(&config, "1s");
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);

    // Only the reader runs behind the observer; the writer keeps `config`.
    let seen = Seen::default();
    let (reader, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());

    // Open, the first search and warming.
    let started = std::time::Instant::now();
    let mut client = super::mcp::Mcp::open(&reader);
    let first = served(&mut client).unwrap().0;
    seen.settle();
    let allowed = head_reads_allowed(started.elapsed(), 1);
    // The budgets are upper bounds: a detached observer would pass them.
    let opened = seen.since(0);
    assert!(
        opened.0 >= 1 && !opened.1.is_empty(),
        "the observer saw {} head reads and {} other requests while the reader opened",
        opened.0,
        opened.1.len()
    );
    within("open", opened, OPEN_BUDGET, allowed);

    // A warm reader: searches cost nothing, an idle reader only checks.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for _ in 0..20 {
        assert_eq!(served(&mut client).unwrap().0, first);
    }
    std::thread::sleep(Duration::from_secs(3));
    let allowed = head_reads_allowed(started.elapsed(), 0);
    within("warm", seen.since(mark), 0, allowed);

    // A new publication: one switch and its warming, then nothing again.
    // The writer is not observed, so the mark can precede its commit.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    success(&config, &["writer", "commit"]);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(second, first);
    wait_until(
        "the reader switches",
        Duration::from_secs(60),
        Duration::from_millis(250),
        || match served(&mut client) {
            Ok((publication, _)) if publication == second => Ok(()),
            answer => Err(answer),
        },
    );
    // A switched generation serves at once and is warmed 30 s later.
    std::thread::sleep(Duration::from_secs(WARM_DELAY_SECS + 2));
    seen.settle();
    let allowed = head_reads_allowed(started.elapsed(), 1);
    within("switch", seen.since(mark), SWITCH_BUDGET, allowed);

    let (mark, started) = (seen.len(), std::time::Instant::now());
    for _ in 0..20 {
        served(&mut client).unwrap();
    }
    std::thread::sleep(Duration::from_secs(3));
    let allowed = head_reads_allowed(started.elapsed(), 0);
    within("warm after the switch", seen.since(mark), 0, allowed);

    // A fresh process must find the same copy even if a newer segment's
    // path sorts before the one that originally populated the mirror.
    let mark = seen.len();
    let mut restarted = super::mcp::Mcp::open(&reader);
    assert_eq!(served(&mut restarted).unwrap().0, second);
    seen.settle();
    let fetched: Vec<_> = seen
        .all(mark)
        .into_iter()
        .filter(|op| op.starts_with("GET dataset.lance/_indices/"))
        .collect();
    assert!(fetched.is_empty(), "warm index downloads: {fetched:?}");
    // Mark teardown before the reader is killed mid-observation.
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(restarted);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// Declared but unset attributes in the one-document namespace.
const ATTRIBUTES: usize = 64;
/// Extra downloads for all 64 attributes together. Their small index files
/// share bytes across columns of the same type (8 extra downloads measured).
const ATTRIBUTE_OPEN_BUDGET: usize = 16;

/// The storage requests, other than the version check's, of a reader that
/// opens a one-document namespace declaring `attributes` attributes, answers
/// its first search and warms the generation.
async fn open_requests(attributes: usize, bitmap: bool, budget: usize) -> usize {
    let (config, root) = setup_on(Backend::Local);
    let kinds = ["string", "int", "float", "bool", "datetime"];
    let declared: Vec<_> = (0..attributes)
        .map(|n| (format!("attribute_{n}"), kinds[n % kinds.len()]))
        .collect();
    let declared: Vec<_> = declared.iter().map(|(n, k)| (n.as_str(), *k)).collect();
    let mut text = super::hosts::declare(&config, &declared)
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1);
    if bitmap {
        text.push_str("\n[namespace.attribute_indexes.status]\nindex = 'bitmap'\n");
    }
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    let seen = Seen::default();
    let (reader, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let started = std::time::Instant::now();
    let mut client = super::mcp::Mcp::open(&reader);
    served(&mut client).unwrap();
    seen.settle();
    let allowed = head_reads_allowed(started.elapsed(), 1);
    let opened = seen.since(0);
    let requests = opened.1.len();
    within(
        &format!("open with {attributes} attributes, bitmap status: {bitmap}"),
        opened,
        budget,
        allowed,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
    requests
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_attribute_costs_a_reader_a_bounded_number_of_storage_requests() {
    // Independent builds can share different numbers of lookup files.
    // Hold both index kinds to the same cold-open budget.
    let without = open_requests(0, false, OPEN_BUDGET).await;
    open_requests(0, true, OPEN_BUDGET).await;
    open_requests(ATTRIBUTES, false, without + ATTRIBUTE_OPEN_BUDGET).await;
}

/// Storage requests one declared vector attribute adds to a reader that opens
/// a namespace on an empty mirror, warms it and answers a first search of each
/// attribute: Lance opens an index when it is first searched, so the open
/// itself costs none, and the first search reads the files of the index and of
/// the column. Raise it only on purpose.
const VECTOR_OPEN_BUDGET: usize = 2;
// The most vector attributes a namespace declares cost a reader no more to open
// than a whole namespace without any: `limits::schema::MAX_VECTOR_ATTRIBUTES` is
// held to the measured cost.
const _: () =
    assert!(fyrr_core::limits::schema::MAX_VECTOR_ATTRIBUTES * VECTOR_OPEN_BUDGET <= OPEN_BUDGET);

/// The storage requests, other than the version check's, of a reader that
/// opens a one-document namespace written through the API with `vectors` named
/// vector attributes, each with a vector and so an index, answers its first
/// search, warms the generation, and answers a first search of each attribute.
/// Count a shared bitmap lookup once per column for the comparison.
async fn vector_open_requests(vectors: usize) -> usize {
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    super::write_service::configure(&config, &address, "open = true");
    let text = checked_every(&config, "1s");
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector.clone());
    let writer = super::write_service::Writer::start(&config, &root, address).await;
    let mut row = json!({"id": "kept", "text": "ledger", "vector": vector});
    let mut declared = serde_json::Map::new();
    for n in 0..vectors {
        declared.insert(format!("v{n}"), json!({"dimensions": 8}));
        let value: Vec<f32> = (0..8).map(|d| (((n + 1) * (d + 3)) as f32).sin()).collect();
        row[format!("v{n}")] = json!(value);
    }
    let answer = writer
        .post(
            super::write_service::WRITE_KEY,
            "dense-fixture",
            &json!({"settings": {"vectors": declared}, "upserts": [row]}),
        )
        .await;
    assert_eq!(answer, (200, json!({"upserted": 1, "deleted": 0})));
    drop(writer);
    // Independent builds can share different bitmap lookups. Add back only
    // the savings predicted by the manifest, so repeated GETs still count.
    let (_, manifest) = super::hosts::publication(&config).await;
    let mut lookups = std::collections::BTreeSet::new();
    let shared = manifest
        .files
        .iter()
        .filter(|file| {
            file.path.starts_with("_indices/")
                && file.path.ends_with("/bitmap_page_lookup.lance")
                && file.size_bytes <= fyrr_core::pages::PAGE_BYTES as u64
        })
        .filter(|file| !lookups.insert((file.size_bytes, &file.digest)))
        .count();
    let seen = Seen::default();
    let (reader, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let started = std::time::Instant::now();
    let mut client = super::mcp::Mcp::open(&reader);
    served(&mut client).unwrap();
    for n in 0..vectors {
        let value: Vec<f32> = (0..8).map(|d| (((n + 1) * (d + 3)) as f32).sin()).collect();
        let hits = super::mcp::body(client.call(
            "search",
            json!({"vector": value, "vector_attribute": format!("v{n}"), "output": "metadata"}),
        ));
        assert_eq!(hits["hits"].as_array().unwrap().len(), 1);
    }
    seen.settle();
    let allowed = head_reads_allowed(started.elapsed(), 1);
    let opened = seen.since(0);
    let requests = opened.1.len();
    within(
        &format!("open and search with {vectors} vector attributes, {shared} shared lookups"),
        opened,
        OPEN_BUDGET + vectors * VECTOR_OPEN_BUDGET,
        allowed,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
    requests + shared
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn a_vector_attribute_costs_a_reader_a_bounded_number_of_storage_requests() {
    const VECTORS: usize = fyrr_core::limits::schema::MAX_VECTOR_ATTRIBUTES;
    let without = vector_open_requests(0).await;
    let with = vector_open_requests(VECTORS).await;
    let added = with.saturating_sub(without);
    eprintln!(
        "budget vectors before bitmap sharing: {without} without, {with} with {VECTORS}: {added} added, {:.2} per vector attribute",
        added as f64 / VECTORS as f64
    );
    assert!(
        added <= VECTORS * VECTOR_OPEN_BUDGET,
        "{VECTORS} vector attributes added {added} requests before bitmap sharing ({without} without, {with} with), budget {VECTOR_OPEN_BUDGET} each"
    );
}

/// `reader serve` over HTTP before its namespace has a content publication
/// does not exit (#926): it answers every request, `/readyz` included,
/// `503 publication_unavailable` until the first commit, then becomes ready on
/// the same address and answers queries; SIGTERM ends it with success.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_reader_started_before_the_first_commit_waits_for_it() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let key = format!("fyrr_key_{:064}", 6);
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        checked_every(&config, "1s")
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut reader = super::http_reader::Reader::spawn_http(&config, &root);
    let readyz = |reader: &super::http_reader::Reader| {
        reader.client.get(format!("{}/readyz", reader.base)).send()
    };
    // Several version checks pass with no publication: the reader keeps waiting.
    let waiting = std::time::Instant::now() + Duration::from_secs(4);
    let mut answered = 0;
    while std::time::Instant::now() < waiting || answered == 0 {
        assert!(reader.exited().is_none(), "{}", reader.stderr_text());
        if let Ok(response) = readyz(&reader).await {
            assert_eq!(response.status(), 503);
            assert_eq!(
                response.json::<Value>().await.unwrap(),
                json!({"error": "publication_unavailable"})
            );
            answered += 1;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let (status, body) = reader
        .post(&key, "dense-fixture/query", &json!({"query": "ledger"}))
        .await;
    assert_eq!(
        (status, body),
        (503, json!({"error": "publication_unavailable"}))
    );
    let log = reader.stderr_text();
    assert!(log.contains("Namespace dense-fixture has no"), "{log}");
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    // The commit binds the declared key to the namespace, so it reads the key.
    with_budget_key(&config, &["writer", "commit"], &key);
    with_budget_key(&config, &["writer", "keys"], &key);
    wait_until_async(
        "the reader is ready",
        Duration::from_secs(120),
        Duration::from_millis(100),
        async || {
            assert!(reader.exited().is_none(), "{}", reader.stderr_text());
            let status = readyz(&reader).await.map(|response| response.status());
            match status {
                Ok(status) if status == 200 => Ok(()),
                _ => Err((status, reader.stderr_text())),
            }
        },
    )
    .await;
    let (status, body) = reader
        .post(&key, "dense-fixture/query", &json!({"query": "ledger"}))
        .await;
    assert_eq!(status, 200, "{body}");
    assert!(body["metadata"]["publication_id"].is_string(), "{body}");
    reader.stop().await;
}

/// SIGHUP makes a reader that waits for the first content publication open the
/// namespace at once, and does not end it (#926): its next version check is
/// ten minutes away, yet it serves the first commit within seconds of the
/// signal.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn sighup_makes_a_waiting_reader_look_at_once() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let key = format!("fyrr_key_{:064}", 6);
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        checked_every(&config, "10m")
    );
    std::fs::write(&config, &text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let mut reader = super::http_reader::Reader::spawn_http(&config, &root);
    let readyz = |reader: &super::http_reader::Reader| {
        reader.client.get(format!("{}/readyz", reader.base)).send()
    };
    let status = async |reader: &mut super::http_reader::Reader| loop {
        assert!(reader.exited().is_none(), "{}", reader.stderr_text());
        if let Ok(response) = readyz(reader).await {
            return response.status().as_u16();
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(status(&mut reader).await, 503);
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    with_budget_key(&config, &["writer", "commit"], &key);
    with_budget_key(&config, &["writer", "keys"], &key);
    // Without the signal the reader looks again in ten minutes.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(status(&mut reader).await, 503);
    reader.signal("HUP");
    wait_until_async(
        "the reader is ready",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || match status(&mut reader).await {
            200 => Ok(()),
            code => Err((code, reader.stderr_text())),
        },
    )
    .await;
    reader.stop().await;
}

/// A namespace report is built from the head and one manifest at most.
const REPORT_READS: usize = 2;

/// `GET /v1/namespaces/{namespace}` answers from what the reader holds: it
/// reads at most the head and one manifest, here nothing, and keeps the
/// published keys to the version checks.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_namespace_report_reads_at_most_the_head_and_one_manifest() {
    let (_, root, text, namespace, key) = keyed("roles=['list']");

    let seen = Seen::default();
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ask = || {
        reader
            .client
            .get(format!("{}/v1/namespaces/{namespace}", reader.base))
            .bearer_auth(&key)
            .send()
    };
    // The first request may wait for the reader's first version check.
    let response = ask().await.unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    seen.settle();
    let mark = seen.len();
    for _ in 0..5 {
        let response = ask().await.unwrap();
        assert_eq!(response.status(), 200);
        let body: Value = response.json().await.unwrap();
        assert!(body["rows"].as_u64().unwrap() > 0, "{body}");
        assert_eq!(body["unindexed"]["rows"], 0, "{body}");
    }
    let (heads, others) = seen.since(mark);
    let others: Vec<_> = others
        .into_iter()
        .filter(|read| !read.ends_with("/api-keys.json"))
        .collect();
    assert!(
        heads + others.len() <= REPORT_READS,
        "5 reports read {heads} heads and {others:?}"
    );
    within(
        "a namespace report",
        (heads, others),
        REPORT_READS,
        REPORT_READS,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// `GET /v1/namespaces` is one delimited listing of `namespaces/`, 1 LIST
/// request per 1,000 names, and nothing else: no head, no manifest.
const LIST_REQUESTS: usize = 1;

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn listing_namespaces_is_one_delimited_listing() {
    let (_, root, text, namespace, key) = keyed("roles=['list']");

    let seen = Seen::default();
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ask = || {
        reader
            .client
            .get(format!("{}/v1/namespaces", reader.base))
            .bearer_auth(&key)
            .send()
    };
    // The first request may wait for the reader's first version check.
    let response = ask().await.unwrap();
    assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
    seen.settle();
    let mark = seen.len();
    for _ in 0..5 {
        let response = ask().await.unwrap();
        assert_eq!(response.status(), 200);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["namespaces"], json!([namespace]), "{body}");
    }
    let (heads, others) = seen.since(mark);
    let others: Vec<_> = others
        .into_iter()
        .filter(|read| !read.ends_with("/api-keys.json"))
        .collect();
    assert!(
        others.iter().all(|request| request.contains("LISTDIR")),
        "5 listings made {heads} head reads and {others:?}"
    );
    within(
        "5 namespace listings",
        (heads, others),
        5 * LIST_REQUESTS,
        0,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real HTTP reader and local storage; scripts/ci"]
async fn connect_page_is_public_and_reads_nothing() {
    use super::http_reader::{Issuer, Reader};

    let (_, root, text, namespace, key) = keyed("readers=['grp:allow']");
    let issuer = Issuer::new(&root).await;
    let seen = Seen::default();
    let (observed, stop, _observer) = behind(root.join("connect.toml"), &text, seen.hook());
    let mut default = Reader::start_http(&observed, &root).await;
    assert_eq!(
        default
            .client
            .get(&default.base)
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    default.stop().await;

    for (login, collision) in [(false, false), (true, false), (true, true)] {
        let mut reader = Reader::start_appended(&observed, &root, |address, _| {
            let http = format!(
                "\n[reader.http]\nlisten='{address}'\npublic_url='https://{address}/mcp'\nconnect_page=true\noperator_credential={{env='FYRR_HTTP_OPERATOR'}}\n"
            );
            if login {
                let audience = if collision {
                    format!("https://{address}/mcp/chatgpt")
                } else {
                    "fyrr-http-test".to_owned()
                };
                format!(
                    "{http}oauth_client_id=\"tým & <client> ' \\\"\"\n[identity.oidc]\nissuer='{0}'\naudience='{audience}'\njwks_url='{0}/jwks'\n", issuer.url
                )
            } else {
                http
            }
        }).await;
        reader.warm().await;
        let get = || reader.client.get(&reader.base);
        let mark = seen.len();
        let response = get()
            .header("X-Forwarded-Host", "other.invalid")
            .header("X-Forwarded-Proto", "http")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let headers = response.headers();
        assert_eq!(headers["content-type"], "text/html; charset=utf-8");
        let policy = headers["content-security-policy"].to_str().unwrap();
        assert!(policy.contains("default-src 'none'") && policy.contains("frame-ancestors 'none'"));
        assert!(!policy.contains("unsafe-inline"));
        assert_eq!(headers["referrer-policy"], "no-referrer");
        let page = response.text().await.unwrap();
        within("connect page", seen.since(mark), 0, 0);
        let address = reader.base.strip_prefix("http://").unwrap();
        assert!(page.contains(&format!("https://{address}/mcp")));
        for path in ["customize", "admin-settings"] {
            assert!(page.contains(&format!(
                "https://claude.ai/{path}/connectors?modal=add-custom-connector&amp;connectorName=fyrr&amp;connectorUrl=https%3A%2F%2F{}%2Fmcp\"",
                address.replace(':', "%3A")
            )));
        }
        assert!(page.contains("503 authorization_unavailable"));
        assert_eq!(
            page.contains("tým &amp; &lt;client&gt; &#39; &quot;"),
            login
        );
        assert_eq!(page.contains("FYRR_API_KEY"), !login);
        assert_eq!(page.contains("/chatgpt"), !collision);
        let chatgpt = reader.client.post(format!("{}/mcp/chatgpt", reader.base));
        assert_eq!(
            chatgpt.send().await.unwrap().status(),
            if collision { 404 } else { 401 }
        );
        for private in [
            "<script",
            "<client>",
            "other.invalid",
            "owned-http-operator-canary",
            &namespace,
            &key,
            "allowed",
            "denied",
            "kept.txt",
            "publication_id",
            "ledger",
        ] {
            assert!(!page.contains(private));
        }
        for (header, value) in [
            ("Host", "other.invalid"),
            ("Origin", "https://other.invalid"),
        ] {
            assert_eq!(
                get().header(header, value).send().await.unwrap().status(),
                403
            );
        }
        assert_eq!(
            reader
                .client
                .post(format!("{}/mcp", reader.base))
                .send()
                .await
                .unwrap()
                .status(),
            401
        );
        reader.stop().await;
    }
    stop.store(true, Ordering::SeqCst);
}

#[tokio::test]
#[ignore = "real writer and HTTP reader on local storage; scripts/ci"]
async fn public_queries_require_open_api_data_and_read_no_keys() {
    use super::http_reader::Reader;
    use super::write_service::{ADMIN_KEY, WRITE_KEY, started};

    for open in [true, false] {
        let (config, root, writer) = started(&format!("open = {open}")).await;
        let vector = vec![0.5; 16];
        let mut row = json!({"id":"ledger","text":"ledger","vector":vector});
        if !open {
            row["readers"] = json!(["usr:private"]);
        }
        let answer = writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({
                    "settings":{"embedding":{"dimensions":16}}, "upserts":[row]
                }),
            )
            .await;
        assert_eq!(answer.0, 200, "{answer:?}");
        let text = checked_every(&config, "1m").replace_exactly(
            "[embedding]\n",
            "[embedding]\ndimensions = 16\n",
            1,
        );
        let path = "/v1/namespaces/dense-fixture/query";
        let query = json!({"vector":vector, "output":"metadata"});
        if open {
            std::fs::write(&config, &text).unwrap();
            let mut reader = Reader::start_http(&config, &root).await;
            let response = reader
                .client
                .post(format!("{}{path}?public_read=true", reader.base))
                .header("public_read", "true")
                .json(&query)
                .send()
                .await
                .unwrap();
            assert_eq!(response.status(), 401);
            reader.stop().await;
        }

        let seen = Seen::default();
        let (observed, stop, _observer) = behind(
            root.join("public.toml"),
            text.split_once("[[identity.api_keys]]").unwrap().0,
            seen.hook(),
        );
        let mut reader = Reader::start_appended(&observed, &root, |address, base| {
            format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\npublic_read=true\nuser_requests_per_minute=3\noperator_credential={{env='FYRR_HTTP_OPERATOR'}}\n")
        }).await;
        let post = |path: &str| reader.client.post(format!("{}{path}", reader.base));
        for route in [
            "/mcp",
            "/admin/refresh",
            "/v1/namespaces/other/query",
            "/v1/namespaces/dense-fixture/recall",
            "/v1/namespaces/dense-fixture/fetch",
        ] {
            let response = post(route).json(&query).send().await.unwrap();
            assert!(
                matches!(response.status().as_u16(), 401 | 403),
                "{route}: {response:?}"
            );
        }
        let listing = reader
            .client
            .get(format!("{}/v1/namespaces", reader.base))
            .send()
            .await
            .unwrap();
        assert_eq!(listing.status(), 403);
        let diagnostics = post(path)
            .json(&json!({"vector":vector,"diagnostics":true}))
            .send()
            .await
            .unwrap();
        assert_eq!(diagnostics.status(), 401);
        // Any Authorization header must authenticate instead of downgrading to anonymous.
        assert_eq!(
            post(path)
                .bearer_auth("unused")
                .json(&query)
                .send()
                .await
                .unwrap()
                .status(),
            401
        );
        let mark = seen.len();
        for consistency in ["cached", "strong"] {
            let mut body = query.clone();
            body["consistency"] = json!(consistency);
            let response = post(path).json(&body).send().await.unwrap();
            let status = response.status();
            let answer: Value = response.json().await.unwrap();
            if open {
                assert_eq!(status, 200, "{answer}");
                assert_eq!(answer["hits"][0]["root_id"], "ledger", "{answer}");
            } else {
                assert_eq!(status, 503, "{answer}");
                assert_eq!(answer["error"], "authorization_unavailable");
            }
        }
        if open {
            // A policy-only change (freezing the namespace) must not brick public reads.
            assert_eq!(writer.freeze(ADMIN_KEY, "dense-fixture", true).await.0, 200);
            let response = post(path).json(&query).send().await.unwrap();
            let status = response.status();
            let answer: Value = response.json().await.unwrap();
            assert_eq!(status, 200, "{answer}");
            assert_eq!(answer["hits"][0]["root_id"], "ledger", "{answer}");
        } else {
            let response = post(path).json(&query).send().await.unwrap();
            assert_eq!(response.status(), 503);
        }
        assert_eq!(post(path).json(&query).send().await.unwrap().status(), 429);
        let (heads, reads) = seen.since(mark);
        assert!(
            heads >= 4 && !reads.iter().any(|r| r.contains("api-keys.json")),
            "heads={heads} reads={reads:?}"
        );
        drop(writer);
        stop.store(true, Ordering::SeqCst);
        reader.stop().await;
    }
}

/// A storage read that goes silent ends after 5 s, within the deadline of the
/// query, and costs one more request, for the missing bytes alone: a page that
/// Lance reads and the head of a `strong` query, each through its own client,
/// and a page of either namespace listing, which is asked for whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable, HTTP reader and S3; scripts/ci"]
async fn a_silent_storage_read_is_asked_for_again_on_real_s3() {
    let (_, root, text, namespace, key) =
        keyed_on(Backend::S3, "readers=['grp:allow']\nroles=['read','list']");
    // Nothing is kept on disk, so that a query reads its pages from storage.
    let text = text.replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 4096", 1);
    // The path and the range of each GET, the path whose next answer is cut
    // short, with the bytes of it that arrive, and the path that was cut.
    let seen = Arc::new(Mutex::new(Vec::<(String, Option<(usize, usize)>)>::new()));
    let silent = Arc::new(Mutex::new(None::<(&str, usize)>));
    let went = Arc::new(Mutex::new(None::<String>));
    let hook: BoundaryHook = {
        let seen = seen.clone();
        Arc::new(move |request, headers, after| {
            if !after && request.starts_with("GET ") {
                let headers = String::from_utf8_lossy(headers).to_ascii_lowercase();
                let range = headers.lines().find_map(|line| {
                    let (start, end) = line.strip_prefix("range: bytes=")?.split_once('-')?;
                    Some((start.parse().unwrap(), end.parse().unwrap()))
                });
                let path = request.split(' ').nth(1).unwrap().to_owned();
                seen.lock().unwrap().push((path, range));
            }
            false
        })
    };
    let (cut, gone) = (silent.clone(), went.clone());
    let transform: super::super::boundary::ResponseTransform =
        Arc::new(move |request, response| {
            let mut cut = cut.lock().unwrap();
            if let Some((_, arrives)) = cut.take_if(|(object, _)| request.contains(*object)) {
                let body = response.windows(4).position(|b| b == b"\r\n\r\n").unwrap() + 4;
                // Without a byte of the body not even the headers arrive.
                response.truncate(if arrives == 0 { 0 } else { body + arrives });
                *gone.lock().unwrap() = request.split(' ').nth(1).map(str::to_owned);
            }
        });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = super::super::boundary::proxy_transform(
        endpoint.clone(),
        Arc::default(),
        transform,
        Some(hook),
    );
    let observed = root.join("observed.toml");
    std::fs::write(&observed, text.replace_exactly(&endpoint, &proxy, 1)).unwrap();
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    // The documents or namespaces of the answer, and the storage reads for it.
    let ask = async |route: &str| {
        let from = seen.lock().unwrap().len();
        let started = std::time::Instant::now();
        let url = format!("{}/v1/namespaces{route}", reader.base);
        let request = if route.ends_with("/query") {
            let query = json!({"query": "ledger", "consistency": "strong"});
            reader.client.post(url).json(&query)
        } else {
            reader.client.get(url)
        };
        let response = request.bearer_auth(&key).send().await.unwrap();
        let (status, elapsed) = (response.status(), started.elapsed());
        let answer: Value = response.json().await.unwrap();
        assert_eq!(status, 200, "{route}: {answer} after {elapsed:?}");
        let names: Vec<_> = answer["hits"]
            .as_array()
            .or(answer["namespaces"].as_array())
            .unwrap()
            .iter()
            .map(|named| named.get("root_id").unwrap_or(named).clone())
            .collect();
        assert!(!names.is_empty(), "{route}: {answer}");
        (elapsed, names, seen.lock().unwrap()[from..].to_vec())
    };
    let query = format!("/{namespace}/query");
    ask(&query).await;
    for (route, object, arrives) in [
        (query.as_str(), "/dataset.lance/data/", 10),
        (&query, "/head.json", 0),
        ("", "list-type=2", 100),
        ("?page_size=10", "list-type=2", 100),
    ] {
        let (_, names, plain) = ask(route).await;
        *silent.lock().unwrap() = Some((object, arrives));
        let (elapsed, again, mut reads) = ask(route).await;
        let path = went.lock().unwrap().take().expect("an answer went silent");
        assert!(elapsed >= Duration::from_secs(5), "{path}: {elapsed:?}");
        assert_eq!(again, names, "{path}");
        // Beside the reads of the plain request only the one for the rest.
        for read in &plain {
            let at = reads.iter().position(|r| r == read);
            reads.swap_remove(at.unwrap_or_else(|| panic!("{read:?} is not in {reads:?}")));
        }
        let [(repeated, range)] = &reads[..] else {
            panic!("{path}: {reads:?} beside {plain:?}");
        };
        assert_eq!(repeated, &path);
        // Of a data page only the bytes that did not arrive are asked for.
        let resumed = object.ends_with("/data/").then_some(arrives);
        let continues = plain.iter().any(|(read, first)| {
            let start = first.map_or(0, |(start, _)| start);
            *read == path && range.map(|(from, _)| from) == resumed.map(|n| start + n)
        });
        assert!(continues, "{path}: {range:?} after {plain:?}");
    }
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn cold_search_reads_only_the_winning_fragment_with_withdrawals() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = crate::common::without_embedding(&std::fs::read_to_string(&config).unwrap())
        .replace_exactly("[namespace]\n", "[namespace]\nfts_positions = true\n", 1);
    std::fs::write(&config, &text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let hide = |key| {
        success(
            &config,
            &[
                "writer",
                "document",
                "hide",
                "--source",
                "allowed",
                "--root-id",
                key,
            ],
        )
    };
    let publish = || {
        super::hosts::worker_sync(&config, &["allowed", "--full"]);
        success(&config, &["writer", "commit"]);
    };
    let cold = |label: &str, query: Value, winner: &str| {
        let seen = Seen::default();
        let fresh = text.replace_exactly(
            &root.join("mirror").display().to_string(),
            &root.join(label).display().to_string(),
            1,
        );
        let (reader, stop, _observer) =
            behind(root.join(format!("{label}.toml")), &fresh, seen.hook());
        let mut client = super::mcp::Mcp::open(&reader);
        let result = super::mcp::body(client.call("search", query));
        assert_eq!(result["hits"][0]["root_id"], winner, "{result}");
        let reads = seen
            .all(0)
            .into_iter()
            .filter(|op| op.starts_with("GET dataset.lance/data/"))
            .collect::<Vec<_>>();
        stop.store(true, Ordering::SeqCst);
        assert_eq!(reads.len(), 1, "{label}: {reads:?}");
    };
    hide("later.txt");
    for (name, body) in [
        ("one.txt", "common blue cat only"),
        ("two.txt", "common common blue cat"),
        ("three.txt", "common common common blue cat"),
        ("later.txt", "common common common common blue cat"),
    ] {
        std::fs::write(root.join("sources").join(name), body).unwrap();
        publish();
    }
    cold(
        "batch",
        json!({"queries":["common","absent"],"limit":1}),
        "three.txt",
    );
    cold(
        "phrase",
        json!({"query":"common","phrase":{"text":"blue cat"},"limit":1}),
        "three.txt",
    );
    let plain = json!({"query":"common","limit":1});
    cold("first", plain.clone(), "three.txt");
    hide("three.txt");
    cold("second", plain, "two.txt");
    let initial = super::hosts::hidden_rows(&config).await;
    assert_eq!(initial.len(), 2);
    // Merge the index segments first. Only the next run can join the fragments.
    success(&config, &["writer", "maintain"]);
    success(&config, &["writer", "maintain"]);
    let compacted = super::hosts::hidden_rows(&config).await;
    assert_ne!(initial, compacted);
    cold("compacted", json!({"query":"common","limit":1}), "two.txt");
    let later = root.join("sources/later.txt");
    std::fs::remove_file(&later).unwrap();
    publish();
    assert_eq!(super::hosts::hidden_rows(&config).await.len(), 1);
    std::fs::write(later, "only").unwrap();
    publish();
    assert_eq!(super::hosts::hidden_rows(&config).await.len(), 2);
    super::hosts::worker_sync(&config, &["denied", "--full"]);
    success(&config, &["writer", "commit"]);
    cold("sources-both", json!({"query":"only","limit":1}), "one.txt");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_large_hidden_document_keeps_cold_search_within_budget() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = crate::common::without_embedding(&std::fs::read_to_string(&config).unwrap())
        .replace_exactly(
            "readers = [\"grp:allow\"]\n[sources.scope]",
            "readers = [\"grp:allow\"]\n[sources.settings]\nmarkdown_sections = true\n[sources.scope]",
            1,
        );
    std::fs::write(&config, &text).unwrap();
    std::fs::write(
        root.join("sources/large.md"),
        "# hiddenword\n".repeat(65_537),
    )
    .unwrap();
    std::fs::write(root.join("sources/visible.txt"), "visibleword").unwrap();
    success(&config, &["writer", "namespace", "create"]);
    super::hosts::worker_sync(&config, &["allowed", "--full"]);
    success(&config, &["writer", "commit"]);
    let cold = |label: &str, query: &str| {
        let seen = Seen::default();
        let fresh = text.replace_exactly(
            &root.join("mirror").display().to_string(),
            &root.join(label).display().to_string(),
            1,
        );
        let (reader, stop, _observer) =
            behind(root.join(format!("{label}.toml")), &fresh, seen.hook());
        // A one-shot reader has no background warming racing the count.
        let answer = success(&reader, &["reader", "search", query, "--limit", "1"]);
        assert_eq!(
            answer["hits"].as_array().unwrap().len(),
            usize::from(query == "visibleword")
        );
        stop.store(true, Ordering::SeqCst);
        seen.all(0)
            .iter()
            .filter(|op| op.starts_with("GET "))
            .count()
    };
    let miss = cold("miss", "absent");
    let hit = cold("hit", "visibleword");
    assert!(miss > 0 && hit > miss);
    success(
        &config,
        &[
            "writer",
            "document",
            "hide",
            "--source=allowed",
            "--root-id=large.md",
        ],
    );
    assert_eq!(cold("hidden-miss", "absent"), miss);
    assert_eq!(cold("hidden-hit", "visibleword"), hit);
    cold("hidden-term", "hiddenword");
    let (head, _) = super::hosts::publication(&config).await;
    let policy = super::namespaces::storage_of(&config)
        .join("namespaces/dense-fixture")
        .join(head.policy.object);
    assert!(std::fs::metadata(policy).unwrap().len() < 4096);
    assert_eq!(super::hosts::hidden_rows(&config).await.len(), 65_537);
    std::fs::remove_dir_all(root).unwrap();
}
