//! What a running reader asks of storage. Every storage request costs money
//! on an object store, so each phase of a reader's life has a budget here: a
//! change that adds requests fails this test until the budget is raised on
//! purpose.
use super::boundary::writes_storage;
use super::boundary::{BoundaryHook, proxy_at_boundary};
use super::mirror::{EXTRA, KEPT, served, sync_texts};
use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Every storage operation the reader has started, in order.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);
impl Seen {
    fn hook(&self) -> BoundaryHook {
        let seen = self.0.clone();
        Arc::new(move |request, _, after| {
            if !after {
                // `GET /local/<absolute path> HTTP/1.1`, shown from the namespace on.
                let line = request.lines().next().unwrap_or_default();
                // Request boundaries of the reader are labels, not storage requests.
                if ["AUTHORIZE ", "RERANK "]
                    .iter()
                    .any(|label| line.starts_with(label))
                {
                    return false;
                }
                let line = line.trim_end_matches(" HTTP/1.1");
                let shown = match line.split_once("/namespaces/") {
                    Some((method, path)) => {
                        // The observer renders a streamed listing as an S3 list request.
                        let method = if method.contains("?list-type=2") {
                            "LIST"
                        } else {
                            method.split(' ').next().unwrap_or_default()
                        };
                        format!("{method} {}", path.split_once('/').map_or(path, |(_, p)| p))
                    }
                    None => line.to_owned(),
                };
                seen.lock().unwrap().push(shown);
            }
            false
        })
    }
    fn len(&self) -> usize {
        self.0.lock().unwrap().len()
    }
    /// Every operation since `from`.
    fn all(&self, from: usize) -> Vec<String> {
        self.0.lock().unwrap()[from..].to_vec()
    }
    /// The operations since `from`: reads of the serving head, and all others.
    fn since(&self, from: usize) -> (usize, Vec<String>) {
        let seen = self.0.lock().unwrap();
        let (heads, others): (Vec<_>, Vec<_>) = seen[from..]
            .iter()
            .cloned()
            .partition(|request| *request == "GET head.json");
        (heads.len(), others)
    }
    /// Waits until only the version check still reads, for two quiet
    /// windows in a row: background warming has ended.
    fn settle(&self) {
        let (mut quiet, mut mark) = (0, None);
        wait_until(
            "storage reads settle",
            Duration::from_secs(120),
            Duration::from_secs(3),
            || {
                let others = mark.map(|mark| self.since(mark).1);
                quiet = if others.as_ref().is_some_and(Vec::is_empty) {
                    quiet + 1
                } else {
                    0
                };
                mark = Some(self.len());
                if quiet == 2 { Ok(()) } else { Err(others) }
            },
        )
    }
}

/// Writes `text` to `path` with its storage behind `hook`: the path, the flag to
/// set before an observed process is killed, and the observer's guard.
fn behind(
    path: PathBuf,
    text: &str,
    hook: BoundaryHook,
) -> (PathBuf, Arc<AtomicBool>, super::boundary::ProxyGuard) {
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, observer) = proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    std::fs::write(&path, text.replace_exactly(&endpoint, &observed, 1)).unwrap();
    (path, stop, observer)
}

/// The text of `config` for a reader that checks the head every `interval`.
fn checked_every(config: &Path, interval: &str) -> String {
    std::fs::read_to_string(config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly(
            "[reader]",
            &format!("[reader]\nversion_check_interval = '{interval}'"),
            1,
        )
}

/// Publishes the document `kept.txt`; the query `ledger` has its vector.
fn publish_kept(config: &Path, root: &FixtureRoot) {
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(config, &["writer", "namespace", "create"]);
    sync_texts(config, root, &[("kept.txt", KEPT)]);
    success(config, &["writer", "commit"]);
}

/// Runs `args` with the API key `budget` that `config` declares.
fn with_budget_key(config: &Path, args: &[&str], key: &str) {
    let output = super::hosts::host_command(config)
        .args(args)
        .env("FYRR_BUDGET_KEY", key)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
}

/// A published one-document namespace and its API key, which holds `rights`:
/// the configuration, its text, the name and the key. The reader has the
/// longest interval: no check of its own during the test.
fn keyed(rights: &str) -> (PathBuf, FixtureRoot, String, String, String) {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let key = format!("fyrr_key_{:064}", 6);
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\n{rights}\n",
        checked_every(&config, "30s")
    );
    std::fs::write(&config, &text).unwrap();
    let namespace = fyrr_core::config::load(&config)
        .unwrap()
        .config
        .namespace
        .name;
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    // The commit binds the declared key to the namespace, so it reads the key.
    with_budget_key(&config, &["writer", "commit"], &key);
    with_budget_key(&config, &["writer", "keys"], &key);
    (config, root, text, namespace, key)
}

/// Asserts one phase against its budget, printing what it requested.
#[allow(clippy::print_stderr)]
fn within(phase: &str, (heads, others): (usize, Vec<String>), budget: usize, heads_allowed: usize) {
    let report = format!(
        "budget {phase}: {} requests (budget {budget}), {heads} head reads (allowed {heads_allowed})\n{}\n",
        others.len(),
        others.join("\n")
    );
    eprint!("{report}");
    // CI keeps the report of a passing run too.
    if let Some(directory) = std::env::var_os("FYRR_CI_LOG_DIR") {
        use std::io::Write;
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(Path::new(&directory).join("storage-budget.txt"))
            .and_then(|mut file| file.write_all(report.as_bytes()))
            .unwrap();
    }
    assert!(
        others.len() <= budget,
        "{phase} made {} storage requests, budget {budget}",
        others.len()
    );
    assert!(
        heads <= heads_allowed,
        "{phase} read the head {heads} times"
    );
}

/// The version check reads the head once per interval, whatever else happens.
/// Preparing a new generation reads it three more times: when the check
/// finds the publication, when the generation opens and before it serves.
fn head_reads_allowed(elapsed: Duration, switches: usize) -> usize {
    usize::try_from(elapsed.as_millis() / INTERVAL.as_millis()).unwrap() + 5 + 3 * switches
}

const INTERVAL: Duration = Duration::from_secs(1);
/// How long after a switch the reader warms the new generation
/// (`serve/scheduler.rs`, `next_warm`).
const WARM_DELAY_SECS: u64 = 30;
/// Storage requests, other than the version check's, of a reader that opens a
/// one-document namespace on an empty mirror, answers its first search and
/// warms the generation: each control artifact, index file and data file
/// once. They grow with the files of a publication. Raise a budget only on
/// purpose: every request is paid for on an object store. The five attribute
/// columns of a connector namespace (title, team, status, labels, created_at)
/// each have an index, and the title has a full-text index besides: 37
/// requests, 10 more than without them (the full-text index of the title
/// costs one).
const OPEN_BUDGET: usize = 37;
/// The same for switching to a publication that adds one document, warming
/// of the new generation included: 10 more than without the connector columns
/// (the full-text index of the title costs one).
const SWITCH_BUDGET: usize = 35;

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
    // Mark teardown before the reader is killed mid-observation.
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// Attributes of the namespace that measures the cost of one more.
const ATTRIBUTES: usize = 64;
/// Storage requests one declared attribute adds to opening a reader on an
/// empty mirror and warming it: reads of its index files (1.8 measured with
/// 64 attributes). Raise it only on purpose.
const ATTRIBUTE_OPEN_BUDGET: usize = 2;

/// The storage requests, other than the version check's, of a reader that
/// opens a one-document namespace declaring `attributes` attributes, answers
/// its first search and warms the generation.
async fn open_requests(attributes: usize) -> usize {
    let (config, root) = setup_on(Backend::Local);
    let kinds = ["string", "int", "float", "bool", "datetime"];
    let declared: Vec<_> = (0..attributes)
        .map(|n| (format!("attribute_{n}"), kinds[n % kinds.len()]))
        .collect();
    let declared: Vec<_> = declared.iter().map(|(n, k)| (n.as_str(), *k)).collect();
    let text = super::hosts::declare(&config, &declared)
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1);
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
        &format!("open with {attributes} attributes"),
        opened,
        usize::MAX,
        allowed,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
    requests
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn an_attribute_costs_a_reader_a_bounded_number_of_storage_requests() {
    let without = open_requests(0).await;
    let with = open_requests(ATTRIBUTES).await;
    let added = with.saturating_sub(without);
    eprintln!(
        "budget attributes: {without} requests without, {with} with {ATTRIBUTES}: {added} added, {:.2} per attribute",
        added as f64 / ATTRIBUTES as f64
    );
    assert!(
        added <= ATTRIBUTES * ATTRIBUTE_OPEN_BUDGET,
        "{ATTRIBUTES} attributes added {added} storage requests, budget {} each",
        ATTRIBUTE_OPEN_BUDGET
    );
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
        &format!("open and search with {vectors} vector attributes"),
        opened,
        usize::MAX,
        allowed,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
    requests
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
        "budget vectors: {without} requests without, {with} with {VECTORS}: {added} added, {:.2} per vector attribute",
        added as f64 / VECTORS as f64
    );
    assert!(
        added <= VECTORS * VECTOR_OPEN_BUDGET,
        "{VECTORS} vector attributes added {added} storage requests ({without} without, {with} with), budget {VECTOR_OPEN_BUDGET} each"
    );
}

/// Sends a request and its answer's status and body. A reader refuses with
/// 503 `storage_unavailable`, without a read, while the published keys it
/// holds are older than two version checks, and a loaded host can delay its
/// checks that long: that answer is asked for again, at most 1,200 times.
async fn answered(send: impl Fn() -> reqwest::RequestBuilder) -> (u16, String) {
    wait_until_async(
        "an answer other than storage_unavailable",
        Duration::from_secs(120),
        Duration::from_millis(100),
        async || {
            let response = send().send().await.unwrap();
            let status = response.status().as_u16();
            let body = response.text().await.unwrap();
            let refused = status == 503
                && serde_json::from_str::<Value>(&body).ok()
                    == Some(json!({"error": "storage_unavailable"}));
            if refused {
                Err(body)
            } else {
                Ok((status, body))
            }
        },
    )
    .await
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

/// `/readyz` answers from what the version checks hold: probes read no
/// storage. It answers not-ready after a check that failed, here one that
/// cannot read a new publication's manifest while the head stays readable, and
/// while storage refuses every request; ready again after a check succeeds.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn readiness_reads_no_storage_and_follows_the_version_check() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    // An HTTP reader needs a way to authenticate callers: one API key.
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        checked_every(&config, "1s")
    );
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    with_budget_key(&config, &["writer", "keys"], &format!("fyrr_key_{:064}", 6));
    let seen = Seen::default();
    let [outage, manifests]: [Arc<AtomicBool>; 2] = Default::default();
    let hook: BoundaryHook = {
        let (seen, outage, manifests) = (seen.hook(), outage.clone(), manifests.clone());
        Arc::new(move |request, body, after| {
            let manifest = request
                .lines()
                .next()
                .unwrap_or_default()
                .contains("/publications/");
            seen(request, body, after)
                || (!after && outage.load(Ordering::SeqCst))
                || (!after && manifest && manifests.load(Ordering::SeqCst))
        })
    };
    let (observed, _stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ready = || async {
        reader
            .client
            .get(format!("{}/readyz", reader.base))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    };
    // What the version check reads besides the head: the published keys.
    let others = |mark: usize| -> Vec<String> {
        seen.since(mark)
            .1
            .into_iter()
            .filter(|read| !read.ends_with("/api-keys.json"))
            .collect()
    };
    // Warming and the first reads end before probes are counted.
    let (mut quiet, mut mark) = (0, None);
    wait_until_async(
        "storage reads settle",
        Duration::from_secs(120),
        Duration::from_secs(3),
        async || {
            let read = mark.map(others);
            quiet = if read.as_ref().is_some_and(Vec::is_empty) {
                quiet + 1
            } else {
                0
            };
            mark = Some(seen.len());
            if quiet == 2 { Ok(()) } else { Err(read) }
        },
    )
    .await;
    // Probes read nothing: the head reads are the version checks', one per interval.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for _ in 0..50 {
        assert_eq!(ready().await, 200);
    }
    let allowed = head_reads_allowed(started.elapsed(), 0);
    let heads = seen.since(mark).0;
    assert!(
        heads <= allowed,
        "50 probes read the head {heads} times, the version checks {allowed} at most"
    );
    assert_eq!(others(mark), Vec::<String>::new(), "50 probes read storage");

    // A new publication whose manifest cannot be read, while the head can: the
    // check fails, strong reads are refused, and readiness follows the check.
    manifests.store(true, Ordering::SeqCst);
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    // The commit binds the declared key to the namespace, so it reads the key.
    with_budget_key(
        &config,
        &["writer", "commit"],
        &format!("fyrr_key_{:064}", 6),
    );
    wait_until_async(
        "not ready after the check failed",
        Duration::from_secs(30),
        Duration::from_millis(100),
        async || match ready().await {
            status if status != 200 => Ok(()),
            status => Err(status),
        },
    )
    .await;
    let strong = reader
        .client
        .post(format!(
            "{}/v1/namespaces/dense-fixture/aggregate",
            reader.base
        ))
        .bearer_auth(format!("fyrr_key_{:064}", 6))
        .json(&json!({"aggregations":[{"op":"count"}],"consistency":"strong"}))
        .send()
        .await
        .unwrap();
    assert_eq!(strong.status().as_u16(), 503);
    assert_eq!(ready().await, 503, "ready after a refused strong read");
    manifests.store(false, Ordering::SeqCst);
    wait_until_async(
        "ready again after the manifest became readable",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || match ready().await {
            200 => Ok(()),
            status => Err(status),
        },
    )
    .await;

    outage.store(true, Ordering::SeqCst);
    // Two intervals of validity, and the check that finds it gone.
    wait_until_async(
        "not ready in the outage",
        4 * INTERVAL + Duration::from_secs(10),
        Duration::from_millis(100),
        async || match ready().await {
            status if status != 200 => Ok(()),
            status => Err(status),
        },
    )
    .await;
    outage.store(false, Ordering::SeqCst);
    wait_until_async(
        "ready again after storage came back",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || match ready().await {
            200 => Ok(()),
            status => Err(status),
        },
    )
    .await;
}

/// A published one-document namespace with one API key, and its HTTP reader,
/// which checks the head every second behind `hook`: the configuration of the
/// writer, its text, the fixture root and the reader.
async fn readiness_fixture(
    hook: BoundaryHook,
    reader_only: &str,
) -> (
    PathBuf,
    String,
    FixtureRoot,
    super::http_reader::Reader,
    super::boundary::ProxyGuard,
) {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        checked_every(&config, "1s")
    );
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    with_budget_key(&config, &["writer", "keys"], &format!("fyrr_key_{:064}", 6));
    let (observed, _stop, observer) = behind(
        root.join("observed.toml"),
        &format!("{reader_only}{text}"),
        hook,
    );
    let reader = super::http_reader::Reader::start_http(&observed, &root).await;
    (config, text, root, reader, observer)
}

async fn readyz(reader: &super::http_reader::Reader) -> u16 {
    reader
        .client
        .get(format!("{}/readyz", reader.base))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

/// A commit that changes only the identity: the version check reads the new
/// identity once and the reader holds it, so readiness follows it with no
/// request of anyone and the next request reads no identity. The process-wide
/// artifact cache is off, as for an identity over its size bound.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn readiness_follows_an_identity_only_change() {
    let seen = Seen::default();
    let (config, text, _root, reader, _observer) =
        readiness_fixture(seen.hook(), "# fyrr-test-artifact-cache = off\n").await;
    assert_eq!(readyz(&reader).await, 200);
    let before = super::hosts::publication(&config).await.0;
    // Another reader of the key changes the identity, not the content.
    std::fs::write(
        &config,
        text.replace_exactly(
            "readers=['usr:budget']",
            "readers=['usr:budget','usr:other']",
            1,
        ),
    )
    .unwrap();
    with_budget_key(
        &config,
        &["writer", "commit"],
        &format!("fyrr_key_{:064}", 6),
    );
    let after = super::hosts::publication(&config).await.0;
    assert!(after.identity.generation > before.identity.generation);
    assert_eq!(
        after.content.map(|content| content.sequence),
        before.content.map(|content| content.sequence)
    );
    let identity_reads = || {
        seen.all(0)
            .iter()
            .filter(|seen| seen.starts_with("GET ") && seen.ends_with(&after.identity.object))
            .count()
    };
    wait_until_async(
        "ready after an identity-only change",
        Duration::from_secs(20),
        Duration::from_millis(100),
        async || {
            let state = (readyz(&reader).await, identity_reads());
            (state.0 == 200 && state.1 > 0).then_some(()).ok_or(state)
        },
    )
    .await;
    // Later checks and probes keep it without a read, and so does a request.
    for _ in 0..5 {
        tokio::time::sleep(INTERVAL).await;
        assert_eq!(readyz(&reader).await, 200, "not ready at a later check");
    }
    let answered = reader
        .client
        .post(format!(
            "{}/v1/namespaces/dense-fixture/aggregate",
            reader.base
        ))
        .bearer_auth(format!("fyrr_key_{:064}", 6))
        .json(&json!({"aggregations":[{"op":"count"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(answered.status().as_u16(), 200);
    assert_eq!(identity_reads(), 1, "{:?}", seen.all(0));
}

/// A request that arrives while the version check reads a new identity waits
/// for that read and uses what it read: one `GET` of the identity in all.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_request_during_the_checks_identity_read_reads_it_not_again() {
    let seen = Seen::default();
    let (hold, entered) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let hook = {
        let (observe, hold, entered) = (seen.hook(), hold.clone(), entered.clone());
        Arc::new(move |request: &str, body: &[u8], after: bool| {
            let refused = observe(request, body, after);
            if !after && request.starts_with("GET ") && request.contains("/identity/") {
                // One proxy thread per connection: only this read waits.
                while hold.load(Ordering::SeqCst) {
                    entered.store(true, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
            refused
        }) as BoundaryHook
    };
    let (config, text, _root, reader, _observer) =
        readiness_fixture(hook, "# fyrr-test-artifact-cache = off\n").await;
    assert_eq!(readyz(&reader).await, 200);
    hold.store(true, Ordering::SeqCst);
    std::fs::write(
        &config,
        text.replace_exactly(
            "readers=['usr:budget']",
            "readers=['usr:budget','usr:other']",
            1,
        ),
    )
    .unwrap();
    with_budget_key(
        &config,
        &["writer", "commit"],
        &format!("fyrr_key_{:064}", 6),
    );
    let after = super::hosts::publication(&config).await.0;
    wait_until_async(
        "a check reads the new identity",
        Duration::from_secs(20),
        Duration::from_millis(20),
        async || {
            entered
                .load(Ordering::SeqCst)
                .then_some(())
                .ok_or("not read")
        },
    )
    .await;
    // The check's read waits at the boundary; a request arrives.
    let request = tokio::spawn({
        let (client, base) = (reader.client.clone(), reader.base.clone());
        async move {
            client
                .post(format!("{base}/v1/namespaces/dense-fixture/aggregate"))
                .bearer_auth(format!("fyrr_key_{:064}", 6))
                .json(&json!({"aggregations":[{"op":"count"}]}))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    hold.store(false, Ordering::SeqCst);
    assert_eq!(request.await.unwrap(), 200);
    let reads = seen
        .all(0)
        .iter()
        .filter(|seen| seen.starts_with("GET ") && seen.ends_with(&after.identity.object))
        .count();
    assert_eq!(reads, 1, "{:?}", seen.all(0));
}

/// What a reader that declares API keys adds to the budgets above: one `GET`
/// of the published keys when it starts and one per version check, and nothing
/// per request.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_http_reader_with_api_keys_reads_them_once_per_version_check() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = checked_every(&config, "1s");
    let text = format!(
        "{text}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n\
         [[identity.api_keys]]\nname='outside'\nkey={{env='FYRR_BUDGET_OUTSIDE'}}\nreaders=['usr:out']\nnamespace_prefix='zz'\n"
    );
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    let keys = super::hosts::host_command(&config)
        .args(["writer", "keys"])
        .env("FYRR_BUDGET_KEY", format!("fyrr_key_{:064}", 6))
        .env("FYRR_BUDGET_OUTSIDE", format!("fyrr_key_{:064}", 8))
        .output()
        .unwrap();
    assert!(keys.status.success(), "{}", report(&keys));
    // A second namespace of the deployment, which a request path can name.
    let second = root.join("second.toml");
    std::fs::write(
        &second,
        text.replace_exactly(
            "name = \"dense-fixture\"",
            "name = \"dense-fixture-two\"",
            1,
        ),
    )
    .unwrap();
    success(&second, &["writer", "namespace", "create"]);
    sync_texts(&second, &root, &[("kept.txt", KEPT)]);
    let committed = super::hosts::host_command(&second)
        .args(["writer", "commit"])
        .env("FYRR_BUDGET_KEY", format!("fyrr_key_{:064}", 6))
        .output()
        .unwrap();
    assert!(committed.status.success(), "{}", report(&committed));

    let seen = Seen::default();
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let started = std::time::Instant::now();
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    // Requests that carry a key nobody published read no keys.
    let secret = format!("fyrr_key_{:064}", 7);
    for _ in 0..20 {
        let (status, body) = answered(|| {
            reader
                .client
                .post(format!("{}/mcp", reader.base))
                .bearer_auth(&secret)
                .header("Accept", "application/json, text/event-stream")
                .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
        })
        .await;
        assert_eq!(status, 401, "{body}");
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let keys_read = || {
        seen.all(0)
            .iter()
            .filter(|request| request.ends_with("/api-keys.json"))
            .count()
    };
    // A loaded host can hold the version checks back: wait for the second read.
    let keys = wait_until_async(
        "the keys are read twice",
        Duration::from_secs(120),
        Duration::from_millis(250),
        async || {
            let keys = keys_read();
            if keys >= 2 { Ok(keys) } else { Err(keys) }
        },
    )
    .await;
    let allowed =
        usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap() + 2;
    assert!(
        (2..=allowed).contains(&keys),
        "the keys were read {keys} times, allowed {allowed}"
    );

    let post_as = |key: usize, namespace: String| {
        let reader = &reader;
        answered(move || {
            reader
                .client
                .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
                .bearer_auth(format!("fyrr_key_{key:064}"))
                .json(&json!({"query":"ledger"}))
        })
    };
    // A namespace that does not exist costs one read of its head and nothing
    // else; one that does opens within the budget of any namespace. Reads of
    // the published keys belong to the version checks, so they are set apart.
    let phase = |from: usize| {
        let reads = seen.all(from);
        let heads = reads.iter().filter(|read| *read == "GET head.json").count();
        let others: Vec<_> = reads
            .into_iter()
            .filter(|read| read != "GET head.json" && !read.ends_with("/api-keys.json"))
            .collect();
        (heads, others)
    };
    let post = |namespace: String| post_as(6, namespace);
    // A key outside its prefix reads no head: nothing of a namespace is read
    // before the published keys admit the caller.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for i in 0..20 {
        let (status, body) = post_as(8, format!("missing-{i}")).await;
        assert_eq!(status, 403, "{body}");
    }
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within("a key outside its prefix", phase(mark), 0, intervals + 2);
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for i in 0..20 {
        let (status, body) = post(format!("missing-{i}")).await;
        assert_eq!(status, 401, "{body}");
    }
    let (heads, others) = phase(mark);
    assert!(heads >= 20, "the observer saw {heads} head reads");
    // Two readers check their version: allow both their reads.
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within(
        "a namespace that does not exist",
        (heads, others),
        0,
        20 + 2 * intervals + 2,
    );
    let (mark, started) = (seen.len(), std::time::Instant::now());
    let (status, body) = post("dense-fixture-two".to_owned()).await;
    assert_eq!(status, 200, "{body}");
    let (mut quiet, mut before) = (0, None);
    wait_until_async(
        "storage reads settle",
        Duration::from_secs(120),
        Duration::from_secs(3),
        async || {
            let others = before.map(|before| phase(before).1);
            quiet = if others.as_ref().is_some_and(Vec::is_empty) {
                quiet + 1
            } else {
                0
            };
            before = Some(seen.len());
            if quiet == 2 { Ok(()) } else { Err(others) }
        },
    )
    .await;
    let (heads, others) = phase(mark);
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within(
        "a namespace opened by its path",
        (heads, others),
        OPEN_BUDGET,
        2 * intervals + 10,
    );

    // Once it has served nothing for an interval it asks for nothing, so
    // only the configured namespace checks its head; the next request
    // is still answered.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    tokio::time::sleep(Duration::from_secs(8)).await;
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within(
        "an idle namespace opened by its path",
        phase(mark),
        0,
        intervals + 2,
    );
    let (status, body) = post("dense-fixture-two".to_owned()).await;
    assert_eq!(status, 200, "{body}");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A reader of one namespace, and a second one that a key may prewarm. Only
/// the storage operations of the second are seen and held: none of them is a
/// version check of the configured namespace, and before the second is open
/// none is a version check at all.
struct Prewarmed {
    root: FixtureRoot,
    second: PathBuf,
    seen: Seen,
    hold: super::boundary::Hold,
    stop: Arc<AtomicBool>,
    _observer: super::boundary::ProxyGuard,
    reader: super::http_reader::Reader,
}
impl Prewarmed {
    const NAME: &str = "dense-fixture-two";

    /// The reader checks versions every `interval`, so it reads the head for a
    /// request once the one it holds is two of them old.
    async fn new(interval: &str) -> Self {
        let (config, root) = setup_on(Backend::Local);
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        assert_eq!(endpoint, "local-storage", "owned by the local CI row");
        let text = checked_every(&config, interval);
        let first = format!("{text}{}", Self::keys(&[6, 8]));
        std::fs::write(&config, &first).unwrap();
        publish_kept(&config, &root);
        let keys = Self::writer(&config).args(["keys"]).output().unwrap();
        assert!(keys.status.success(), "{}", report(&keys));
        let second = root.join("second.toml");
        let named = format!("name = \"{}\"", Self::NAME);
        std::fs::write(
            &second,
            text.replace_exactly("name = \"dense-fixture\"", &named, 1),
        )
        .unwrap();
        success(&second, &["writer", "namespace", "create"]);
        let (seen, hold) = (Seen::default(), super::boundary::Hold::default());
        let observe = seen.hook();
        let hook: BoundaryHook = Arc::new(move |request, body, after| {
            request.contains(&format!("/namespaces/{}/", Self::NAME))
                && observe(request, body, after)
        });
        let (observed, stop, _observer) =
            behind(root.join("observed.toml"), &first, hold.hook(hook));
        sync_texts(&second, &root, &[("kept.txt", KEPT)]);
        let reader =
            super::http_reader::Reader::start_appended(&observed, &root, super::api_key::key_http)
                .await;
        let test = Self {
            root,
            second,
            seen,
            hold,
            stop,
            _observer,
            reader,
        };
        test.bind(&[6]);
        test.warmed("dense-fixture", 120).await;
        test
    }
    /// The tables of the keys named by their numbers.
    fn keys(keys: &[usize]) -> String {
        keys.iter()
            .map(|n| {
                format!(
                    "\n[[identity.api_keys]]\nname='budget-{n}'\nkey={{env='FYRR_BUDGET_KEY_{n}'}}\nreaders=['usr:budget']\n"
                )
            })
            .collect()
    }
    fn writer(config: &Path) -> std::process::Command {
        let mut command = super::hosts::host_command(config);
        command.arg("writer");
        for n in [6, 8] {
            command.env(format!("FYRR_BUDGET_KEY_{n}"), format!("fyrr_key_{n:064}"));
        }
        command
    }
    /// Publishes the second namespace with exactly `keys` bound in it.
    fn bind(&self, keys: &[usize]) {
        let text = std::fs::read_to_string(&self.second).unwrap();
        let text = text.split("\n[[identity.api_keys]]").next().unwrap();
        std::fs::write(&self.second, format!("{text}{}", Self::keys(keys))).unwrap();
        let committed = Self::writer(&self.second)
            .args(["commit"])
            .output()
            .unwrap();
        assert!(committed.status.success(), "{}", report(&committed));
    }
    /// The files of the second namespace's vector index, which its open does
    /// not read and its warming reads first.
    async fn vector_files(&self) -> String {
        let (_, manifest) = super::hosts::publication(&self.second).await;
        let vector = manifest
            .indexes
            .iter()
            .find(|index| index.name == "vector_idx")
            .unwrap();
        format!("/{}/dataset.lance/_indices/{}/", Self::NAME, vector.uuid)
    }
    async fn post(&self, key: usize, route: &str) -> (u16, String) {
        answered(|| {
            self.reader
                .client
                .post(format!(
                    "{}/v1/namespaces/{}/{route}",
                    self.reader.base,
                    Self::NAME
                ))
                .bearer_auth(format!("fyrr_key_{key:064}"))
                .json(&match route {
                    "query" => json!({"query": "ledger"}),
                    _ => json!({}),
                })
        })
        .await
    }
    /// Asks to prewarm while every storage operation of the namespace is held:
    /// an answer says that the request read nothing of it.
    async fn repeat(&self) {
        self.hold.set(&format!("/namespaces/{}/", Self::NAME));
        for _ in 0..20 {
            let (status, body) = self.post(6, "prewarm").await;
            assert_eq!((status, body.as_str()), (202, ""));
        }
    }
    async fn warmed(&self, name: &str, seconds: u64) {
        self.logged(
            &format!("telemetry namespace=warmed name={name}\n"),
            seconds,
        )
        .await;
    }
    /// Waits until the reader's log has `event`.
    async fn logged(&self, event: &str, seconds: u64) {
        wait_until_async(
            &format!("the reader logs {event}"),
            Duration::from_secs(seconds),
            Duration::from_millis(100),
            async || {
                let log = self.reader.stderr_text();
                if log.contains(event) {
                    Ok(())
                } else {
                    Err(log)
                }
            },
        )
        .await
    }
    async fn end(mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.reader.stop().await;
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

/// A prewarm costs what the first request of a namespace costs and the reads that
/// admit its caller before the open, a repeated one nothing while the namespace opens and while it is warmed, and a caller it
/// refuses the head and the identity.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_prewarm_stays_within_the_budget_of_a_first_request() {
    let test = Prewarmed::new("30s").await;
    let vector = test.vector_files().await;

    assert_eq!(test.post(8, "prewarm").await.0, 401);
    let refused = test.seen.all(0);
    assert!(
        refused.len() == 2
            && refused[0] == "GET head.json"
            && refused[1].starts_with("GET identity/"),
        "{refused:?}"
    );

    let (mark, started) = (test.seen.len(), std::time::Instant::now());
    test.hold
        .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
    let (status, body) = test.post(6, "prewarm").await;
    assert_eq!((status, body.as_str()), (202, ""));
    test.hold.entered().await;
    // The open waits for the read it is held at, and nothing else runs.
    let opening = test.seen.len();
    test.repeat().await;
    assert_eq!(test.seen.all(opening), [] as [String; 0]);
    test.hold.set(&vector);
    test.hold.entered().await;
    test.repeat().await;
    test.hold.release();
    test.warmed(Prewarmed::NAME, 20).await;
    // Besides what a query costs, whose open admits it, the identity and a head
    // read that admit the caller; one more head ends the warming.
    let checks = usize::try_from(started.elapsed().as_secs() / 30).unwrap();
    within(
        "a prewarm",
        test.seen.since(mark),
        OPEN_BUDGET + 1,
        5 + checks,
    );

    let mark = test.seen.len();
    let (status, body) = test.post(6, "query").await;
    assert_eq!(status, 200, "{body}");
    let (_, others) = test.seen.since(mark);
    assert!(others.is_empty(), "{others:?}");
    test.end().await;
}

/// A prewarm in progress is authorized as any request is. While the head it
/// holds is young a repeated one reads nothing, later it reads the head once,
/// and an identity that was published meanwhile once; a binding that was revoked
/// is refused after two intervals, however long the open takes.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_prewarm_in_progress_is_authorized_as_any_request() {
    let test = Prewarmed::new("2s").await;
    let bound = Duration::from_secs(4);
    test.hold
        .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    test.hold.entered().await;

    tokio::time::sleep(bound).await;
    let mark = test.seen.len();
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    assert_eq!(test.seen.all(mark), ["GET head.json"]);

    // An identity alone is published: read once, and it admits its new key.
    test.bind(&[6, 8]);
    tokio::time::sleep(bound).await;
    let mark = test.seen.len();
    assert_eq!(test.post(8, "prewarm").await.0, 202);
    let reads = test.seen.all(mark);
    assert!(
        reads.len() == 2 && reads[0] == "GET head.json" && reads[1].starts_with("GET identity/"),
        "{reads:?}"
    );

    test.bind(&[8]);
    tokio::time::sleep(bound).await;
    assert_eq!(test.post(6, "prewarm").await.0, 401);
    assert_eq!(test.post(8, "prewarm").await.0, 202);
    test.hold.release();
    test.warmed(Prewarmed::NAME, 60).await;
    assert_eq!(test.post(6, "query").await.0, 401);
    assert_eq!(test.post(8, "query").await.0, 200);
    test.end().await;
}

/// Warming goes on although the namespace serves no request for an interval,
/// and the namespace sleeps after it. A repeated prewarm reads no other thing
/// than an identity published meanwhile, once: the version checks read the head.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_prewarmed_namespace_is_awake_until_it_is_warm() {
    let test = Prewarmed::new("1s").await;
    let vector = test.vector_files().await;
    test.hold.set(&vector);
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    test.hold.entered().await;
    test.bind(&[6, 8]);
    let mark = test.seen.len();
    // Four intervals without a request, then every request for two more.
    tokio::time::sleep(4 * INTERVAL).await;
    let started = std::time::Instant::now();
    while started.elapsed() < 2 * INTERVAL {
        assert_eq!(test.post(6, "prewarm").await.0, 202);
        assert_eq!(test.post(8, "prewarm").await.0, 202);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (heads, others) = test.seen.since(mark);
    assert!(heads > 0, "no version check ran");
    let identities: Vec<_> = others
        .iter()
        .filter(|read| !read.contains("/_indices/"))
        .collect();
    assert!(
        identities.len() == 1 && identities[0].starts_with("GET identity/"),
        "{others:?}"
    );
    test.hold.release();
    test.warmed(Prewarmed::NAME, 20).await;

    tokio::time::sleep(4 * INTERVAL).await;
    let mark = test.seen.len();
    tokio::time::sleep(5 * INTERVAL).await;
    assert_eq!(test.seen.all(mark), [] as [String; 0], "not asleep");
    // One for a warm namespace that sleeps reads the head, and no more.
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    tokio::time::sleep(2 * INTERVAL).await;
    let (heads, others) = test.seen.since(mark);
    assert!(heads > 0 && others.is_empty(), "{heads} {others:?}");
    test.end().await;
}

/// A version published while the one before it is warmed takes its place, and
/// is warmed at once, not after the delay of a version that nobody asked for.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_version_published_during_a_prewarm_is_warmed_in_its_place() {
    let test = Prewarmed::new("1s").await;
    test.hold.set(&test.vector_files().await);
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    test.hold.entered().await;
    sync_texts(
        &test.second,
        &test.root,
        &[("kept.txt", KEPT), ("extra.txt", EXTRA)],
    );
    test.bind(&[6]);
    let published = super::hosts::publication(&test.second).await.1;
    // Its check goes on although no request asks, and ends the warming. The
    // configured namespace is a publication behind: the line is the second's.
    let ready = format!(
        "reader_refresh status=ready content_sequence={}\n",
        published.sequence
    );
    test.logged(&ready, 60).await;
    test.hold.release();
    test.warmed(Prewarmed::NAME, WARM_DELAY_SECS - 10).await;
    let mark = test.seen.len();
    let (status, body) = test.post(6, "query").await;
    assert_eq!(status, 200, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["metadata"]["publication_id"], published.publication_id);
    let (_, others) = test.seen.since(mark);
    assert!(others.is_empty(), "{others:?}");
    test.end().await;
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

/// Warming fills the files of the vector index, which the first query of a
/// subject reads whole, before it asks storage for any other file: the last of
/// them has arrived when the first other one is asked for. No request runs, and
/// the HTTP reader admits no subject before one, so warming alone reads them.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn warming_fills_the_vector_index_files_before_the_others() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        std::fs::read_to_string(&config).unwrap()
    );
    std::fs::write(&config, &text).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    success(&config, &["writer", "commit"]);
    let (_, manifest) = super::hosts::publication(&config).await;
    let vector = manifest
        .indexes
        .iter()
        .find(|index| index.name == "vector_idx")
        .map(|index| format!("dataset.lance/_indices/{}/", index.uuid))
        .unwrap();

    let seen = Seen::default();
    let files = Arc::new(Mutex::new(Vec::new()));
    let hook: BoundaryHook = {
        let (observe, files) = (seen.hook(), files.clone());
        Arc::new(move |request, body, after| {
            if request.starts_with("GET ") {
                files.lock().unwrap().push((request.to_owned(), after));
            }
            observe(request, body, after)
        })
    };
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    seen.settle();
    let files = files.lock().unwrap().clone();
    let last = files
        .iter()
        .rposition(|(request, after)| *after && request.contains(&vector))
        .unwrap();
    // Opening the reader reads parts of the other indexes, never these files.
    let other = files
        .iter()
        .position(|(request, _)| {
            request.contains("/page_data.lance ") || request.contains("/dataset.lance/data/")
        })
        .unwrap();
    assert!(last < other, "{files:#?}");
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

/// What a strong read adds to the budgets above: one `GET` of the head when it
/// has not moved. A cached read adds none.
const STRONG_HEAD_READS: usize = 1;

/// A `strong` read of the HTTP JSON route reads the head after it arrived: one
/// request when the head has not moved, the new publication when it has, and
/// a retryable refusal, never the held view, when the head cannot be read.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_strong_read_checks_the_head_and_never_answers_from_a_held_view() {
    let (config, root, text, namespace, key) = keyed("readers=['usr:budget']");

    let seen = Seen::default();
    let unreadable = Arc::new(AtomicBool::new(false));
    let hook: BoundaryHook = {
        let (observe, unreadable) = (seen.hook(), unreadable.clone());
        Arc::new(move |request, body, after| {
            let head = request
                .lines()
                .next()
                .is_some_and(|line| line.starts_with("GET ") && line.contains("/head.json "));
            observe(request, body, after)
                || (!after && head && unreadable.load(std::sync::atomic::Ordering::SeqCst))
        })
    };
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ask = |consistency: Option<&str>| {
        let mut body = json!({"query":"ledger"});
        if let Some(level) = consistency {
            body["consistency"] = json!(level);
        }
        let request = reader
            .client
            .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
            .bearer_auth(&key)
            .json(&body);
        async move {
            let response = request.send().await.unwrap();
            let retry = response.headers().get("retry-after").cloned();
            (
                response.status().as_u16(),
                response.json::<Value>().await.unwrap(),
                retry,
            )
        }
    };
    let publication = |body: &Value| {
        body["metadata"]["publication_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // The requests of a phase other than reads of the published keys.
    let phase = |from: usize| {
        let (heads, others) = seen.since(from);
        let others: Vec<_> = others
            .into_iter()
            .filter(|read| !read.ends_with("/api-keys.json"))
            .collect();
        (heads, others)
    };

    let (status, body, _) = ask(None).await;
    assert_eq!(status, 200, "{body}");
    let first = publication(&body);
    // A value that is no level is refused before anything is read.
    let (status, body, _) = ask(Some("eventual")).await;
    assert_eq!((status, body), (400, json!({"error":"invalid_argument"})));
    seen.settle();
    // The first strong read starts the check that the next ones follow.
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), first);

    // Nothing moved: a cached read asks storage nothing, a strong one reads the head once.
    let mark = seen.len();
    let (status, ..) = ask(Some("cached")).await;
    assert_eq!(status, 200);
    let (status, ..) = ask(None).await;
    assert_eq!(status, 200);
    within("a cached read", phase(mark), 0, 0);
    let mark = seen.len();
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), first);
    let (heads, others) = phase(mark);
    assert_eq!(
        heads, STRONG_HEAD_READS,
        "a strong read reads the head once"
    );
    within("a strong read", (heads, others), 0, STRONG_HEAD_READS);

    // A write acknowledged before the request: the held view lacks it, a strong read has it.
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    with_budget_key(&config, &["writer", "commit"], &key);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(second, first);
    let (status, body, _) = ask(Some("cached")).await;
    assert_eq!(status, 200);
    assert_eq!(publication(&body), first, "the held view is not refreshed");
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), second);

    // A head that cannot be read: a named, retryable refusal, not the held view.
    unreadable.store(true, std::sync::atomic::Ordering::SeqCst);
    let (status, body, retry) = ask(Some("strong")).await;
    assert_eq!(
        (status, body),
        (503, json!({"error":"storage_unavailable"}))
    );
    assert_eq!(retry.unwrap(), "1");
    unreadable.store(false, std::sync::atomic::Ordering::SeqCst);
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), second);

    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A published revocation binds every request that starts two version check
/// intervals later, also when no version check has read a head since: here the
/// check waits for storage, and the request reads the head itself.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn revoke_binds_a_request_two_intervals_later_while_the_version_check_waits() {
    use std::sync::atomic::Ordering;
    let (config, root) = setup_on(Backend::Local);
    publish_kept(&config, &root);

    let seen = Seen::default();
    let held = Arc::new(AtomicBool::new(false));
    let (gate, hook) = super::boundary::RequestGate::new({
        let held = held.clone();
        move |request, _, after| {
            !after && request.contains("/head.json ") && held.load(Ordering::SeqCst)
        }
    });
    let observe = seen.hook();
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        observe(request, body, after) || hook(request, body, after)
    });
    let stop = Arc::new(AtomicBool::new(false));
    let (endpoint, proxy) = proxy_at_boundary("local-storage".into(), stop.clone(), hook);
    let gate = gate;
    let observed = root.join("observed.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &observed,
        text.replace_exactly("local-storage", &endpoint, 1)
            .replace_exactly("# fyrr-test-head-check = every", "", 1)
            .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let mut client = super::mcp::Mcp::open(&observed);
    let reads = |hits: &str, source: &str| hits.contains(&format!("\"source_id\":\"{source}\""));
    assert!(reads(&served(&mut client).unwrap().1, "allowed"));

    // Once warming has ended, the next head read without a request is the check's.
    seen.settle();
    held.store(true, Ordering::SeqCst);
    gate.entered();
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
            1,
        ),
    )
    .unwrap();
    success(&revoked, &["writer", "commit"]);
    let published = std::time::Instant::now();
    loop {
        let late = published.elapsed() >= 2 * INTERVAL;
        match served(&mut client) {
            Ok((_, hits)) if late => {
                assert!(!reads(&hits, "allowed") && reads(&hits, "denied"), "{hits}");
                break;
            }
            Ok(_) => {}
            // The request that meets the new head answers nothing.
            Err(code) => assert_eq!(code, "authorization_unavailable"),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    stop.store(true, Ordering::SeqCst);
    drop(client);
    drop(gate);
    drop(proxy);
    std::fs::remove_dir_all(root).unwrap();
}

/// A running writer service, stopped when dropped, also when a check fails.
struct Service(std::process::Child, Arc<AtomicBool>);
impl Drop for Service {
    fn drop(&mut self) {
        // Mark teardown before the service is stopped mid-observation.
        self.1.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status();
        let _ = self.0.wait();
    }
}

/// Publications made before the writer service starts. Work that grows with
/// the history shows as storage requests that grow with this number.
/// They, the namespace's first publication and the one `writer maintain`
/// makes form a history of six.
const PUBLICATIONS: usize = 4;
/// Seconds after the service settled that it is watched for sync workers:
/// past the minute after the last worker ended, when one used to be started
/// again whatever its intervals.
const RESPAWN_WINDOW_SECS: u64 = 70;

/// Idle ticks of the committer measured once the service has settled: more
/// than `IDLE_TICK_BUDGET`, so that one more request per tick exceeds the tick
/// the budget adds.
const TICKS: usize = 20;
/// Storage requests of one idle committer tick, other than reads of
/// publication manifests: the head, the envelope listing and one HEAD of the
/// manifest of the version after the served one (3 measured; 9 while each tick
/// opened the dataset and asked for its latest version, 11 before the policy
/// and the identity were kept by digest). None of them writes. A service
/// with sources also watches the head (one more read per tick, passed as
/// `held`).
const IDLE_TICK_BUDGET: usize = 3;
/// Reads of publication manifests by one idle tick: none, the served manifest
/// is kept once read (1 before). A walk of the history would read
/// `PUBLICATIONS` or more.
const IDLE_TICK_MANIFESTS: usize = 0;

/// Watches a running writer service: waits until it has written nothing for
/// two seconds in a row, after its first seconds, then follows it for `TICKS`
/// seconds and at least `TICKS` idle ticks of the committer. Returns when it settled, where the window
/// starts in `seen`, the window's requests, the ticks its budget covers, and
/// the committer's published ticks in it.
fn watch_idle(
    child: &mut std::process::Child,
    seen: &Seen,
    log: &Path,
) -> (std::time::Instant, usize, Vec<String>, usize, usize) {
    // Startup runs a sync worker per source, which finds nothing due. The
    // service is idle once, after its first seconds, two seconds in a row
    // write nothing.
    let started = std::time::Instant::now();
    let (mut quiet, mut mark) = (0, None);
    wait_until(
        "the service settles",
        Duration::from_secs(120),
        Duration::from_secs(1),
        || {
            assert!(
                child.try_wait().unwrap().is_none(),
                "the writer service exited"
            );
            let writes = mark.map(|mark| {
                let writes: Vec<_> = seen
                    .all(mark)
                    .into_iter()
                    .filter(|request| writes_storage(request))
                    .collect();
                (writes, seen.len() > mark)
            });
            quiet = match &writes {
                Some((writes, read)) if writes.is_empty() && *read => quiet + 1,
                _ => 0,
            };
            mark = Some(seen.len());
            if quiet >= 2 && started.elapsed() >= Duration::from_secs(5) {
                Ok(())
            } else {
                Err((writes, std::fs::read_to_string(log).unwrap_or_default()))
            }
        },
    );
    let events = |event: &str| {
        std::fs::read_to_string(log)
            .unwrap()
            .matches(&format!("writer_service event={event}"))
            .count()
    };
    let (settled, mark, idle_before, published_before) = (
        std::time::Instant::now(),
        seen.len(),
        events("idle"),
        events("published"),
    );
    // The window lasts `TICKS` seconds. A loaded host ticks late, so it ends
    // only after the service logged `TICKS` idle ticks.
    std::thread::sleep(Duration::from_secs(u64::try_from(TICKS).unwrap()));
    wait_until(
        &format!("the committer ticks idle {TICKS} times or publishes"),
        Duration::from_secs(120).saturating_sub(settled.elapsed()),
        Duration::from_millis(100),
        || {
            // Requests first: a tick logged after them only adds to the budget.
            let requests = seen.all(mark);
            let window = settled.elapsed();
            let (idle, published) = (
                events("idle") - idle_before,
                events("published") - published_before,
            );
            assert!(
                child.try_wait().unwrap().is_none(),
                "the writer service exited"
            );
            if idle < TICKS && published == 0 {
                return Err(idle);
            }
            // The budget follows the window's length, not the logged ticks:
            // the 1 s coalescing timer starts a tick per second of it, one
            // more may be under way at its start, and the service's watch of
            // the head reads it every second whatever the committer does. A
            // committer that ticks faster than its timer exceeds it.
            let seconds = usize::try_from(window.as_secs()).unwrap();
            Ok((settled, mark, requests, seconds + 1, published))
        },
    )
}

/// The budget of an idle window of `ticks`: no write, the ticks' reads, `held`
/// more of each, and one manifest read per tick.
fn assert_idle_window(requests: Vec<String>, ticks: usize, published: usize, held: usize) {
    let (manifests, rest): (Vec<_>, Vec<_>) = requests
        .into_iter()
        .partition(|request| request.starts_with("GET publications/"));
    assert_eq!(published, 0, "an idle service committed");
    let writes: Vec<_> = rest
        .iter()
        .filter(|request| writes_storage(request))
        .collect();
    assert!(writes.is_empty(), "an idle service wrote {writes:?}");
    within(
        "idle writer, manifest reads",
        (0, manifests),
        IDLE_TICK_MANIFESTS * ticks,
        0,
    );
    within(
        "idle writer, other requests",
        (0, rest),
        (IDLE_TICK_BUDGET + held) * ticks,
        0,
    );
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_stays_within_its_storage_request_budget() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    // Before the first of the sources.
    let (head, sources) = text.split_once("[[sources]]").unwrap();
    let text = format!("{head}[writer.commit]\ncoalescing_timer = \"1s\"\n[[sources]]{sources}");
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut texts = Vec::new();
    for i in 0..PUBLICATIONS {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        success(&config, &["writer", "commit"]);
    }
    // The service maintains a namespace that was never maintained, which is not
    // idle; it is measured once that is done.
    success(&config, &["writer", "maintain"]);

    // Only the service runs behind the observer.
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let log = root.join("service.log");
    let mut service = Service(
        Command::new(crate::common::binary())
            .arg("--config")
            .arg(&service)
            .args(["writer", "serve", "--jobs", "1"])
            .env(
                "VIRTUAL_ENV",
                crate::common::repo().join("connectors/.venv"),
            )
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop.clone(),
    );
    let child = &mut service.0;
    let (settled, mark, requests, ticks, published) = watch_idle(child, &seen, &log);
    // Past the minute after which a sync worker used to be started again
    // whatever its intervals: a source with nothing due starts none, and the
    // service writes nothing. A worker reads its cursors first.
    std::thread::sleep(
        (settled + Duration::from_secs(RESPAWN_WINDOW_SECS))
            .saturating_duration_since(std::time::Instant::now()),
    );
    let all = seen.all(mark);
    assert!(
        child.try_wait().unwrap().is_none(),
        "the writer service exited"
    );
    drop(service);
    let workers: Vec<_> = all
        .iter()
        .filter(|request| request.contains(" cursors/"))
        .cloned()
        .collect();
    within(
        "idle writer, sync workers past the first minute",
        (0, workers),
        0,
        0,
    );
    let writes: Vec<_> = all
        .iter()
        .filter(|request| writes_storage(request))
        .cloned()
        .collect();
    within(
        "idle writer, writes over the whole window",
        (0, writes),
        0,
        0,
    );

    // The service has sources, so its head watch reads the head once a tick.
    assert_idle_window(requests, ticks, published, 1);
    std::fs::remove_dir_all(root).unwrap();
}

/// The idle window of a committer without workers.
fn idle_committer(commit: &Path, root: &Path) -> (Vec<String>, usize, usize) {
    let seen = Seen::default();
    let text = std::fs::read_to_string(commit).unwrap();
    let text = text.split("[[sources]]").next().unwrap().replace_exactly(
        "[writer.commit]\n",
        "[writer.serve]\nmaintenance=false\n[writer.commit]\ncoalescing_timer='1s'\n",
        1,
    );
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let log = root.join("service.log");
    let mut service = Service(
        Command::new(crate::common::binary())
            .arg("--config")
            .arg(&service)
            .args(["writer", "serve", "--jobs", "1"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop.clone(),
    );
    let (_, _, requests, ticks, published) = watch_idle(&mut service.0, &seen, &log);
    drop(service);
    (requests, ticks, published)
}

/// A writer service without sources and with its committer off has no worker
/// to wake on a new head: once started, it asks storage for nothing.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_service_without_sources_or_committer_reads_nothing() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    success(&config, &["writer", "namespace", "create"]);
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.split("[[sources]]").next().unwrap().to_owned()
        + "[writer.serve]\ncommitter=false\n[writer.commit]\ncoalescing_timer='1s'\n";
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let log = root.join("service.log");
    let service = Service(
        Command::new(crate::common::binary())
            .arg("--config")
            .arg(&service)
            .args(["writer", "serve", "--jobs", "1"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop.clone(),
    );
    wait_until(
        "the service starts",
        Duration::from_secs(120),
        Duration::from_millis(100),
        || {
            let text = std::fs::read_to_string(&log).unwrap();
            if text.contains("writer_service event=started") {
                Ok(())
            } else {
                Err(text)
            }
        },
    );
    let mark = seen.len();
    std::thread::sleep(Duration::from_secs(u64::try_from(TICKS).unwrap()));
    let requests = seen.since(mark);
    drop(service);
    within("writer without sources or committer", requests, 0, 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer service of the write API without sources reads the head once an idle
/// tick, for its committer: no watch of the head wakes workers it does not have.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_without_sources_reads_the_head_once_a_tick() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1)
        + "[writer.serve]\nmaintenance=false\n";
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt"]);
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    drop(writer);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;
    let log = root.join("service.stderr");
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    let heads = requests.iter().filter(|r| *r == "GET head.json").count();
    within(
        "idle writer without sources, head reads",
        (heads, Vec::new()),
        0,
        ticks,
    );
    assert_idle_window(requests, ticks, published, 0);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A service that publishes while it keeps the dataset of the version served
/// before stays idle afterwards: its next ticks look at the new version, take
/// no lease and write nothing. A dataset kept under the namespace alone would
/// see the new version as one no head published.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_stays_idle_after_it_publishes_a_new_version() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1)
        + "[writer.serve]\nmaintenance=false\n";
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt", "red hat"]);
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    drop(writer);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;
    let log = root.join("service.stderr");
    // Idle ticks first: the service now keeps the served version's dataset.
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_idle_window(requests, ticks, published, 0);
    let before = std::fs::read_to_string(&log)
        .unwrap()
        .matches("writer_service event=published")
        .count();
    let body = json!({"upserts": [{"id": "b", "text": "red hat"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    wait_until(
        "the service publishes",
        Duration::from_secs(120),
        Duration::from_millis(100),
        || {
            let text = std::fs::read_to_string(&log).unwrap();
            let published = text.matches("writer_service event=published").count();
            if published == before {
                Err(text)
            } else {
                Ok(())
            }
        },
    );
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_idle_window(requests, ticks, published, 0);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// On S3, an idle tick asks the dataset one thing: whether the version after
/// the served one exists, by one HEAD of its manifest. It lists no versions,
/// and under an unchanged head opens no dataset again.
#[tokio::test]
#[ignore = "real executable and real S3; scripts/ci"]
async fn an_idle_writer_service_probes_one_manifest_a_tick_on_real_s3() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::S3);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1)
        + "[writer.serve]\nmaintenance=false\n";
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt"]);
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    drop(writer);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;
    let log = root.join("service.stderr");
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_eq!(published, 0, "an idle service committed");
    // A listing's prefix is in its query, percent-encoded.
    let dataset: Vec<String> = requests
        .iter()
        .filter(|r| r.contains("dataset.lance/") || r.contains("dataset.lance%2F"))
        .cloned()
        .collect();
    let listings: Vec<&String> = dataset
        .iter()
        .filter(|r| r.starts_with("LIST") || r.contains("list-type=2"))
        .collect();
    assert!(
        listings.is_empty(),
        "an idle tick listed versions: {listings:?}"
    );
    within(
        "idle writer on S3, dataset requests",
        (0, dataset),
        ticks,
        0,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// After a purge an idle tick reads no envelope of the sources that are left: the
/// log is listed, and an ID states its source.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_after_a_purge_stays_within_its_storage_request_budget() {
    use super::hosts::{command, worker_sync};
    use super::incremental_source::{doc, fixture, input, publish, publish_initial, small_groups};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for epoch in 2..7 {
        let content = [[doc("c", &format!("r{epoch}"), "fixture document 2")]];
        input(&root, json!({"epoch":epoch,"content":content}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    }
    command(
        &commit,
        &["writer", "source", "purge", "allowed", "--confirm"],
    );
    publish(&commit);
    small_groups(&[&commit]);
    let status = success(&commit, &["writer", "status"]);
    assert!(status["envelopes"].as_u64() > Some(6), "{status}");
    let (requests, ticks, published) = idle_committer(&commit, &root);
    let bodies = requests.iter().filter(|r| r.contains(" envelopes/env-"));
    assert_eq!(bodies.count(), 0, "{requests:#?}");
    // The members of the source, and the listing for what a worker of the purged
    // source put late.
    assert_idle_window(requests, ticks, published, 2);
    std::fs::remove_dir_all(root).unwrap();
}

/// Requests by method and the first part of the object key: `GET policy`,
/// `GET head.json`.
fn by_kind(requests: &[String]) -> std::collections::BTreeMap<String, usize> {
    let mut kinds = std::collections::BTreeMap::new();
    for request in requests {
        let (method, path) = request.split_once(' ').unwrap();
        let kind = path.split('/').next().unwrap();
        *kinds.entry(format!("{method} {kind}")).or_insert(0) += 1;
    }
    kinds
}

/// Reads of identity inputs, policies and identities by one idle tick of a
/// namespace with a directory and a source whose members are published: none.
/// The served identity names them, and nothing pending can change it.
const IDLE_IDENTITY_READS: [&str; 5] = [
    "GET policy",
    "GET identity",
    "GET directory",
    "GET members",
    "GET grants",
];

/// An idle tick of a namespace with a snapshot directory and a members source
/// reads neither them nor the policy and identity it serves.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_with_a_directory_reads_no_identity_input() {
    use super::hosts::worker_sync;
    use super::incremental_source::{fixture, input, publish, publish_initial};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let mut directory = super::directory::snapshot(&loaded.config, "snapshot");
    directory.hashing = super::directory::artifact(&commit).await.1.hashing;
    directory.users.push(super::directory::user(
        &loaded.config,
        "fixture@example.test",
    ));
    let file = root.join("directory-snapshot.json");
    std::fs::write(&file, fyrr_core::write_contract(&directory)).unwrap();
    let text = std::fs::read_to_string(&commit).unwrap();
    // The service's committer ticks by `[writer.commit]`, which this fixture has not.
    assert!(!text.contains("[writer.commit]"));
    // Before the first of the sources: `idle_committer` reads only what precedes them.
    let (head, sources) = text.split_once("[[sources]]").unwrap();
    let text = format!(
        "{head}[identity.directory]\nprovider='snapshot'\nsnapshot_file='{}'\n[writer.commit]\n[[sources]]{sources}",
        file.display()
    );
    std::fs::write(&commit, text).unwrap();
    success(&commit, &["writer", "sync", "--directory"]);
    input(
        &root,
        json!({"epoch":2,"members":[
            {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]},
            {"last":true,"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    publish(&commit);
    let identity = super::directory::artifact(&commit).await.1;
    let inputs = identity.inputs.unwrap_or_default();
    assert!(inputs.len() >= 2, "{inputs:?}");
    let (requests, ticks, published) = idle_committer(&commit, &root);
    let kinds = by_kind(&requests);
    let read: Vec<_> = IDLE_IDENTITY_READS
        .iter()
        .map(|kind| (*kind, kinds.get(*kind).copied().unwrap_or(0)))
        .collect();
    assert_eq!(
        read,
        IDLE_IDENTITY_READS.map(|kind| (kind, 0)),
        "{ticks} ticks: {kinds:?}"
    );
    assert_idle_window(requests, ticks, published, 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// Requests of `fyrr writer sync SRC --due` of a source of four kinds with
/// nothing due, by kind: each kind's head and cursor, the policy once, and the
/// served manifest (main: 14 heads and 10 policies).
const NOT_DUE_REQUESTS: [(&str, usize); 4] = [
    ("GET cursors", 4),
    ("GET head.json", 8),
    ("GET policy", 1),
    ("GET publications", 1),
];

/// A sync of a source with nothing due reads the head and the policy once, not
/// once per helper of each kind.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_sync_with_nothing_due_reads_the_policy_once() {
    use super::hosts::worker_command;
    use super::incremental_source::{fixture, publish_initial};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // The first run reads what is due since the fixture, its listing too.
    let first = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--due"])
        .output()
        .unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let seen = Seen::default();
    let text = std::fs::read_to_string(&worker).unwrap();
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let output = worker_command(&observed)
        .args(["writer", "sync", "incremental", "--due"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    for kind in report["kinds"].as_array().unwrap() {
        assert_eq!(kind["skipped"], "interval_not_due", "{report}");
    }
    // Each kind reads its head after its cursor: a rejection published in
    // between, which rewinds the cursor, is seen.
    let requests = seen.all(0);
    let mut after_cursor = false;
    for request in &requests {
        if request.starts_with("GET cursors/") {
            assert!(
                !after_cursor,
                "a cursor without a head after it: {requests:?}"
            );
            after_cursor = true;
        } else if request == "GET head.json" {
            after_cursor = false;
        }
    }
    assert!(
        !after_cursor,
        "a cursor without a head after it: {requests:?}"
    );
    let kinds = by_kind(&requests);
    assert_eq!(
        kinds.into_iter().collect::<Vec<_>>(),
        NOT_DUE_REQUESTS
            .iter()
            .map(|(kind, n)| ((*kind).to_owned(), *n))
            .collect::<Vec<_>>(),
        "{report}"
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
}

/// What one idle tick adds to `IDLE_TICK_BUDGET` while one content envelope is
/// held back by a permissions read of two parts that was rejected: the envelope,
/// the two cursors and the two parts (5 measured), and one more read of a dataset
/// with many versions. It does not follow what the log holds.
const HELD_BACK_TICK_BUDGET: usize = 6;

/// Content that a commit holds back is no work for a service: it takes no lease,
/// and of the log it reads the chains of that content, not what was applied.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_with_held_back_content_stays_within_its_storage_request_budget() {
    use super::hosts::worker_sync;
    use super::incremental_source::{
        doc, fixture, input, many_readers, publish, publish_initial, small_groups,
    };
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    small_groups(&[&commit]);
    let refused = json!([{"id":"a","revision":"p2","readers":many_readers()}]);
    input(&root, json!({"epoch":2,"permissions":[refused]}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":3,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (requests, ticks, published) = idle_committer(&commit, &root);
    let status = success(&commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 1, "{status}");
    assert_idle_window(requests, ticks, published, HELD_BACK_TICK_BUDGET);
    std::fs::remove_dir_all(root).unwrap();
}

/// Reads of a namespace nobody writes to, once per `VERSION_GRACE`: its head and the manifest that
/// it serves.
const SWEEP_NAMESPACE_READS: [&str; 2] = ["head.json", "publications/"];
/// Listings of the deployment's names by such a look: one per 1,000.
const SWEEP_LISTINGS: usize = 1;

/// Once per `VERSION_GRACE` a writer service lists its deployment and reads the head and the served
/// manifest of each namespace that nobody writes to, and writes nothing where no maintenance is
/// due. Between two looks they cost nothing.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_reads_one_idle_namespace_once_an_hour() {
    sweep_stays_within_its_budget(1).await;
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_reads_each_of_100_idle_namespaces_once_an_hour() {
    sweep_stays_within_its_budget(100).await;
}

async fn sweep_stays_within_its_budget(idle: usize) {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    use object_store::ObjectStoreExt;
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt"]);
    let writer = Writer::start(&config, &root, address).await;
    for name in ["dense-fixture", "shop-0"] {
        let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
        assert_eq!(writer.post(WRITE_KEY, name, &body).await.0, 200);
    }
    let log = root.join("service.stderr");
    wait_until(
        "the service maintains both namespaces",
        Duration::from_secs(120),
        Duration::from_millis(100),
        || {
            let text = std::fs::read_to_string(&log).unwrap();
            if text.matches("event=maintained").count() >= 2 {
                Ok(())
            } else {
                Err(text)
            }
        },
    );
    drop(writer);
    // The look at a namespace reads nothing else of it. `put`: a local object has a tag.
    let mut of = fyrr_core::config::load(&config).unwrap().config;
    of.namespace.name = "shop-0".into();
    let (store, root_of) = fyrr_reader::storage::namespace_store(&of).unwrap();
    let published = fyrr_reader::storage::optional_head(&of).await.unwrap();
    let manifest = published.unwrap().content.unwrap().manifest;
    for object in ["head.json", &manifest] {
        let from = object_store::path::Path::from(format!("{root_of}/{object}"));
        let bytes = store.get(&from).await.unwrap().bytes().await.unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        for n in 1..idle {
            let name = format!("shop-{n}");
            let to = from.as_ref().replace("/shop-0/", &format!("/{name}/"));
            let text = text.replace_exactly("\"shop-0\"", &format!("\"{name}\""), 1);
            store.put(&to.into(), text.into()).await.unwrap();
        }
    }

    // By namespace and method: what `Seen` shows names no namespace.
    let swept = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = Seen::default();
    let hook: BoundaryHook = {
        let (swept, also) = (swept.clone(), seen.hook());
        Arc::new(move |request, body, after| {
            let line = request.lines().next().unwrap_or_default();
            let of_deployment = line.contains("LISTDIR") || line.contains("/namespaces/shop-");
            if !after && of_deployment {
                swept.lock().unwrap().push(line.to_owned());
            }
            also(request, body, after)
        })
    };
    let text = std::fs::read_to_string(&config).unwrap();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, hook);
    let mut writer = Writer::start(&service, &root, address).await;
    let take = || std::mem::take(&mut *swept.lock().unwrap());
    let assert_one_look = |requests: Vec<String>| {
        let listings = requests.iter().filter(|r| r.contains("LISTDIR")).count();
        assert_eq!(listings, SWEEP_LISTINGS, "{requests:#?}");
        assert_eq!(
            requests.len(),
            SWEEP_LISTINGS + SWEEP_NAMESPACE_READS.len() * idle,
            "{requests:#?}"
        );
        for n in 0..idle {
            for read in SWEEP_NAMESPACE_READS {
                let path = format!("/namespaces/shop-{n}/{read}");
                let reads = requests
                    .iter()
                    .filter(|r| r.starts_with("GET ") && r.contains(&path));
                assert_eq!(reads.count(), 1, "{path}");
            }
        }
    };
    // The look at the start, and a window in which there is none.
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_one_look(take());
    assert_idle_window(requests, ticks, published, 0);
    let (mark, began) = (seen.len(), std::time::Instant::now());
    fyrr_core::clock::advance(fyrr_core::limits::VERSION_GRACE).unwrap();
    let (_, _, _, _, published) = watch_idle(&mut writer.child, &seen, &log);
    let requests = seen.all(mark);
    let ticks = usize::try_from(began.elapsed().as_secs()).unwrap() + 1;
    assert_eq!(published, 0);
    let writes: Vec<_> = requests.iter().filter(|r| writes_storage(r)).collect();
    assert!(writes.is_empty(), "it wrote {writes:?}");
    assert_one_look(take());
    within(
        "idle writer with idle namespaces",
        (0, requests),
        (IDLE_TICK_BUDGET + IDLE_TICK_MANIFESTS) * ticks
            + SWEEP_LISTINGS
            + SWEEP_NAMESPACE_READS.len() * idle,
        0,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer that wrote to many namespaces costs, idle, what one namespace costs: between two looks
/// at its deployment only the configured one is read, and nothing is written.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_that_wrote_to_many_namespaces_stays_within_the_budget_of_one() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;

    let names = ["dense-fixture", "shop-a", "shop-b", "shop-c", "shop-d"];
    let texts = [
        "blue shirt",
        "red hat",
        "green coat",
        "black scarf",
        "white sock",
    ];
    embed(&root, &texts);
    let api = &writer;
    let replies = futures::future::join_all(names.iter().zip(texts).map(|(name, text)| {
        let body = json!({"upserts": [{"id": "a", "text": text}]});
        async move { api.post(WRITE_KEY, name, &body).await }
    }))
    .await;
    for reply in replies {
        assert_eq!(reply, (200, json!({"upserted": 1, "deleted": 0})));
    }

    let log = root.join("service.stderr");
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_idle_window(requests, ticks, published, 0);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// Index segments `writer maintain` allows an index before it merges them.
const SEGMENT_CAP: usize = 64;

/// The served publication, once `done` holds of it before `deadline`: a
/// service maintains in its own time, so a test waits on what it published,
/// not on how long it took.
async fn served_until(
    config: &Path,
    deadline: std::time::Instant,
    what: &str,
    done: impl Fn(&ContentManifest) -> bool,
) -> ContentManifest {
    wait_until_async(
        what,
        deadline.saturating_duration_since(std::time::Instant::now()),
        Duration::from_millis(250),
        async || {
            let (_, manifest) = super::hosts::publication(config).await;
            if done(&manifest) {
                Ok(manifest)
            } else {
                Err(manifest.sequence)
            }
        },
    )
    .await
}

/// A service that only serves keeps its namespace bounded: it maintains a
/// namespace never maintained, compacts a fragment with deletions once the
/// grace has passed, and more commits than the cap leave at most the cap of
/// segments per index, with no `writer maintain` run. Each write waits for its
/// publication, so a loaded host only slows the test.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_service_maintains_the_namespace_it_serves() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    // One deadline for the whole case, its budget in CI.
    let deadline = std::time::Instant::now() + Duration::from_secs(600);
    let (config, root) = setup_on(Backend::Local);
    assert_eq!(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        "local-storage",
        "owned by the local CI row"
    );
    let address = free_address();
    configure(&config, &address, "open = true");
    let revised = "ledger entry zero, revised";
    let texts: Vec<String> = (0..SEGMENT_CAP + 4)
        .map(|i| format!("ledger entry {i}"))
        .collect();
    let mut known: Vec<&str> = texts.iter().map(String::as_str).collect();
    known.push(revised);
    embed(&root, &known);
    let writer = Writer::start(&config, &root, address).await;
    let write = |id: usize, text: &str| {
        let body = json!({"upserts": [{"id": id.to_string(), "text": text}]});
        let writer = &writer;
        async move {
            assert_eq!(
                writer.post(WRITE_KEY, "dense-fixture", &body).await,
                (200, json!({"upserted": 1, "deleted": 0}))
            );
        }
    };
    // Two documents in one fragment. A namespace never maintained is due.
    let first = json!({"upserts": [
        {"id": "0", "text": texts[0]},
        {"id": "1", "text": texts[1]},
    ]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &first).await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    served_until(&config, deadline, "the first maintenance", |manifest| {
        manifest.maintenance_completed_at.is_some()
    })
    .await;
    // A replaced document leaves a deletion in its fragment.
    write(0, revised).await;
    let (_, manifest) = super::hosts::publication(&config).await;
    assert!(
        manifest
            .files
            .iter()
            .any(|file| file.path.starts_with("_deletions/")),
        "{:?}",
        manifest.files
    );
    // Deletions wait for `VERSION_GRACE` after the last maintenance, so
    // that steady upserts do not run it on every publication. The next
    // publication finds the grace passed.
    fyrr_core::clock::advance(Duration::from_secs(2 * 3600)).unwrap();
    write(2, &texts[2]).await;
    served_until(&config, deadline, "maintenance of a deletion", |manifest| {
        manifest
            .files
            .iter()
            .all(|file| !file.path.starts_with("_deletions/"))
    })
    .await;
    for (id, text) in texts.iter().enumerate().skip(3) {
        write(id, text).await;
    }
    served_until(
        &config,
        deadline,
        "maintenance of the segments",
        |manifest| {
            let mut segments = std::collections::BTreeMap::<&str, usize>::new();
            for index in &manifest.indexes {
                *segments.entry(&index.name).or_default() += 1;
            }
            segments.values().all(|count| *count <= SEGMENT_CAP)
        },
    )
    .await;
    drop(writer);
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(!log.contains("maintenance_failed"), "{log}");
    success(&config, &["writer", "verify"]);
    std::fs::remove_dir_all(root).unwrap();
}

/// Publications a namespace has when a sync worker is first measured, and
/// when it is measured again after its history has grown.
const HISTORY: [usize; 2] = [4, 12];
/// Reads of publication manifests by one `writer sync` run (4 measured): the
/// newest manifest, again and again. A walk of the history would read one
/// more for every publication.
const SYNC_MANIFESTS: usize = 4;

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_sync_worker_reads_no_more_manifests_as_the_history_grows() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);

    // Only the sync workers run behind the observer.
    let seen = Seen::default();
    let (worker, stop, _observer) = behind(root.join("worker.toml"), &text, seen.hook());

    let mut texts = Vec::new();
    for history in HISTORY {
        while texts.len() < history {
            texts.push((
                format!("{}.txt", texts.len()),
                format!("ledger entry {}", texts.len()),
            ));
            let shown: Vec<_> = texts
                .iter()
                .map(|(n, t)| (n.as_str(), t.as_str()))
                .collect();
            sync_texts(&config, &root, &shown);
            success(&config, &["writer", "commit"]);
        }
        // New worker processes: nothing they know survives from the last run.
        let mark = seen.len();
        let sync = run(&worker, &["writer", "sync"]);
        assert!(sync.status.success(), "{}", report(&sync));
        let manifests: Vec<_> = seen
            .all(mark)
            .into_iter()
            .filter(|request| request.starts_with("GET publications/"))
            .collect();
        within(
            &format!("sync workers, {history} publications"),
            (0, manifests),
            SYNC_MANIFESTS,
            0,
        );
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);

    // Maintenance deletes the manifests that are not retained, and only those: more
    // than the 64 deletes between two revocation boundaries.
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let publications = namespace.clone().join("publications");
    let named: Vec<_> = store.list(Some(&publications)).try_collect().await.unwrap();
    let strays: Vec<_> = (0..130)
        .map(|i| publications.clone().join(format!("pub-{i:032x}.json")))
        .collect();
    for stray in &strays {
        store.put(stray, "{}".into()).await.unwrap();
    }
    success(&config, &["writer", "maintain"]);
    for stray in &strays {
        assert!(matches!(
            store.head(stray).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    for kept in named {
        store.head(&kept.location).await.unwrap();
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// Listings of the envelope log, and reads of an envelope, of the first read of a
/// source among 128 waiting envelopes of others: its check and its preparation list
/// once each and read only envelopes of the source, the check those of its kind, twice
/// for a lost cursor, and the preparation those that wait. A permissions read that is refused because its
/// cursor is lost reads at most one of them, and after a publication neither lists
/// nor reads the log.
const FIRST_READS: [(&str, [usize; 2]); 6] = [
    ("content, nothing of its own in the log", [2, 0]),
    ("permissions, three content envelopes wait", [2, 3]),
    ("permissions, its cursor lost before a publication", [1, 1]),
    ("content, its cursor lost, three of six wait", [3, 15]),
    ("permissions, its cursor lost after a publication", [0, 0]),
    ("three kinds in one command, four envelopes wait", [3, 4]),
];

#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_first_read_of_a_source_reads_no_envelope_of_another_source() {
    let setup = setup_sized(Backend::Local, 8);
    let (worker, commit, root) =
        incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let template = incremental_source::envelopes(&worker)
        .await
        .swap_remove(0)
        .1;
    let others = (0..128).map(|n| {
        let mut envelope = template.clone();
        envelope.source_id = "other".into();
        envelope.sequence = n + 1;
        envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &envelope.namespace,
            &envelope.source_id,
            envelope.kind,
            envelope.sequence,
            envelope.rejection_generation,
            envelope.cursor.start.as_deref(),
            envelope.lease_generation,
        );
        let path = ns.clone().join("envelopes");
        let path = path.join(format!("{}.json", envelope.envelope_id));
        (path, write_contract(&envelope))
    });
    fyrr_reader::storage::test_store::seed_local_fixture(&loaded.config, others.collect()).unwrap();

    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    let observed = boundary::proxied(&worker, &proxy);
    let mut found = Vec::new();
    // `error` is what refuses the read.
    let mut sync = |kinds: &[&str], error: Option<&str>| {
        let mark = seen.len();
        let output = hosts::worker_command(&observed)
            .args(["writer", "sync", "incremental"])
            .args(kinds.iter().flat_map(|kind| ["--kind", kind]))
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            error.is_none(),
            "{}",
            report(&output)
        );
        if let Some(error) = error {
            assert!(report(&output).contains(error), "{}", report(&output));
        }
        let requests = seen.all(mark);
        let count = |part: &str| requests.iter().filter(|r| r.starts_with(part)).count();
        found.push([count("LIST envelopes"), count("GET envelopes/")]);
    };
    let content = |epoch: u64| {
        let text = format!("fixture document {epoch}");
        let content = json!([[incremental_source::doc("a", &format!("r{epoch}"), &text)]]);
        incremental_source::input(&root, json!({"epoch":epoch,"content":content}));
    };
    let permissions = |epoch: u64| {
        let readers = if epoch.is_multiple_of(2) {
            "grp:even"
        } else {
            "grp:odd"
        };
        let root_rights = json!({"id":"a","revision":format!("p{epoch}"),"readers":[readers]});
        incremental_source::input(&root, json!({"epoch":epoch,"permissions":[[root_rights]]}));
    };
    let plain = |kind| hosts::worker_sync(&worker, &["incremental", "--kind", kind]);
    let cursor = |kind| {
        ns.clone()
            .join("cursors")
            .join(format!("incremental-{kind}.json"))
    };
    let lost = async |kind| {
        let bytes = store
            .get(&cursor(kind))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        store.delete(&cursor(kind)).await.unwrap();
        bytes
    };

    content(1);
    sync(&["content"], None);
    for epoch in [2, 3] {
        content(epoch);
        plain("content");
    }
    permissions(4);
    sync(&["permissions"], None);
    for epoch in [5, 6] {
        permissions(epoch);
        plain("permissions");
    }
    let kept = lost("permissions").await;
    sync(&["permissions"], Some("permission_cursor_lost"));
    store
        .put(&cursor("permissions"), kept.into())
        .await
        .unwrap();
    incremental_source::publish(&commit);
    for epoch in [7, 8, 9] {
        content(epoch);
        plain("content");
    }
    // A content envelope of the publication is in the log, too.
    lost("content").await;
    content(10);
    sync(&["content"], None);
    let kept = lost("permissions").await;
    sync(&["permissions"], Some("permission_cursor_lost"));
    store
        .put(&cursor("permissions"), kept.into())
        .await
        .unwrap();
    incremental_source::input(&root, json!({"epoch":10}));
    sync(&["content", "permissions", "members"], None);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        found,
        FIRST_READS.map(|(_, budget)| budget),
        "[listings, reads] of {:?}",
        FIRST_READS.map(|(read, _)| read)
    );
    incremental_source::publish(&commit);
    let rows = incremental_source::rows(&worker).await;
    let revisions = fyrr_writer::apply::strings(&rows, "source_revision").unwrap();
    assert_eq!(revisions.value(0), "r10");
    std::fs::remove_dir_all(root).unwrap();
}

/// A permissions read whose batches change nothing writes the cursor three times: to
/// take its lease, with the end of the read, and to give the lease back.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_permissions_read_that_changes_nothing_writes_its_cursor_three_times() {
    let setup = setup_sized(Backend::Local, 8);
    let (worker, commit, root) =
        incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    incremental_source::publish_initial(&worker, &commit, &root);
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    incremental_source::input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    hosts::worker_sync(
        &boundary::proxied(&worker, &proxy),
        &["incremental", "--kind", "permissions"],
    );
    let mut writes = seen.all(0);
    writes.retain(|request| writes_storage(request));
    assert_eq!(writes, ["PUT cursors/incremental-permissions.json"; 3]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("cursors").join("incremental-permissions.json");
    let cursor: fyrr_core::connector::CursorState =
        fyrr_reader::storage::read_contract(store.as_ref(), &path)
            .await
            .unwrap();
    assert_eq!(cursor.cursor.as_deref(), Some("2-0"));
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
}

/// Rows per request, requests, and rows per partition of the merged-index
/// fixture below. Eight bits of a 1,024-dimension vector make a file of
/// partitions of 6,000 rows larger than the 2 MiB below which the mirror copies
/// a file whole, and partitions of 32 rows make it many of them, as 3,000,000
/// rows of 550 are.
const MERGED_REQUEST_ROWS: usize = 2000;
const MERGED_REQUESTS: usize = 3;
const MERGED_PARTITION_ROWS: usize = 32;
/// Storage requests to the files of the vector index by the first dense query
/// of a reader on an empty mirror, after `writer maintain` merged the index of
/// `MERGED_REQUESTS * MERGED_REQUEST_ROWS` rows. The two files come whole, a
/// request each, so the number does not grow with the partitions; paged, the
/// admission read every partition of the merged index in small ranged
/// requests (hundreds here, 26,000 at 3,000,000 rows). The requests for pages
/// of the data files, which vary with the order of concurrent reads, are not
/// counted.
const MERGED_COLD_DENSE_BUDGET: usize = 4;
/// The same of an HTTP reader process from its start, with its warming.
const MERGED_COLD_DENSE_HTTP_BUDGET: usize = 2;
/// The same at the start of an HTTP reader without a mirror, which its warming
/// finds out (4), and after a fetch, which opens the roots of the index.
const NO_MIRROR_START_BUDGET: usize = 20;
/// The same requests where the mirror is too small to keep the index files
/// whole: as many as main makes (1,577 to 1,641 over four runs, 1,553 to
/// 1,665 with the whole copy refused for want of room), which reads them past
/// the mirror. The count varies with the order of concurrent reads, so the
/// bound has a tenth over the greatest of main's; a whole copy or a head asked
/// for before the refusal would add to it, and the heads are asserted none.
const NO_ROOM_INDEX_REQUESTS: usize = 1800;

/// A row near one of eight directions, a little apart from its neighbors.
fn merged_vector(row: usize) -> Vec<f32> {
    (0..1024)
        .map(|d| {
            (((row % 8 + 1) * (d + 3)) as f32 * 0.37).sin()
                + 0.15 * (((row + 1) * (d + 11)) as f32 * 0.73).sin()
        })
        .collect()
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn a_cold_dense_query_on_a_merged_vector_index_stays_within_its_storage_request_budget() {
    use super::write_service::{READ_KEY, WRITE_KEY, Writer, configure, secret};
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "");
    // The index files fit the mirror whole.
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly(
            "mirror_max_bytes = 16777216",
            "mirror_max_bytes = 268435456",
            1,
        ),
    )
    .unwrap();
    let writer = Writer::start(&config, &root, address).await;
    for request in 0..MERGED_REQUESTS {
        let rows: Vec<Value> = (0..MERGED_REQUEST_ROWS)
            .map(|n| {
                let row = request * MERGED_REQUEST_ROWS + n;
                json!({"id": format!("r{row}"), "text": format!("alpha{row}"),
                       "readers": ["grp:allow", "usr:x"], "vector": merged_vector(row)})
            })
            .collect();
        let mut body = json!({"upserts": rows});
        if request == 0 {
            body["settings"] = json!({
                "dense_partition_rows": MERGED_PARTITION_ROWS,
                "dense_rq_bits": 8,
            });
        }
        assert_eq!(
            writer.post(WRITE_KEY, "dense-fixture", &body).await,
            (200, json!({"upserted": MERGED_REQUEST_ROWS, "deleted": 0}))
        );
    }
    drop(writer);
    let segments = || async {
        super::hosts::publication(&config)
            .await
            .1
            .indexes
            .iter()
            .filter(|index| index.name == "vector_idx")
            .count()
    };
    assert_eq!(segments().await, MERGED_REQUESTS, "one segment per request");
    // With the key that the HTTP reader below is asked with: the identity it
    // publishes binds the keys it has.
    let maintained = super::hosts::worker_command(&config)
        .args(["writer", "maintain"])
        .env("FYRR_TEST_READ_KEY", secret(READ_KEY))
        .output()
        .unwrap();
    assert!(maintained.status.success(), "{}", report(&maintained));
    assert_eq!(segments().await, 1, "maintenance merged the segments");

    // A reader process that opens and answers one search runs no background
    // warming, so the files it reads are those of the query and its admission.
    root.embedding.insert_both("zzprobe", merged_vector(5));
    let (_, manifest) = super::hosts::publication(&config).await;
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let uuids: Vec<_> = manifest
        .indexes
        .iter()
        .filter(|index| index.name == "vector_idx")
        .map(|index| format!("/_indices/{}/", index.uuid))
        .collect();
    // The keys the object-store diagnostics log gives the files of the vector index.
    let index_keys: Vec<String> = {
        use futures::TryStreamExt;
        store
            .list(Some(&namespace))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .filter(|object| {
                uuids
                    .iter()
                    .any(|uuid| object.location.as_ref().contains(uuid))
            })
            .map(|object| {
                fyrr_core::limits::digest(object.location.as_ref().as_bytes())
                    .trim_start_matches("sha256:")
                    .to_owned()
            })
            .collect()
    };
    assert_eq!(index_keys.len(), 2, "an index file and an auxiliary file");
    // The requests of one cold search of `config` to each file of the vector index.
    let cold = |config: &Path, name: &str| -> Vec<usize> {
        let log = root.join(format!("{name}.jsonl"));
        let search = super::hosts::worker_command(config)
            .args(["reader", "search", "zzprobe", "--limit", "10"])
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
            .output()
            .unwrap();
        assert!(search.status.success(), "{}", report(&search));
        let answer: Value = serde_json::from_slice(&search.stdout).unwrap();
        assert_eq!(answer["hits"].as_array().unwrap().len(), 10, "{answer}");
        assert_eq!(answer["hits"][0]["root_id"], "r5", "{answer}");
        let text = std::fs::read_to_string(&log).unwrap();
        let records: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|record| index_keys.iter().any(|key| record["key_sha256"] == *key))
            .collect();
        assert!(
            records.iter().all(|record| record["method"] == "GET"),
            "a head of an index file: {records:?}"
        );
        index_keys
            .iter()
            .map(|key| {
                records
                    .iter()
                    .filter(|record| record["key_sha256"] == *key)
                    .count()
            })
            .collect()
    };

    let requests = cold(&config, "cold-query");
    eprintln!(
        "budget cold dense query on a merged vector index: {requests:?} requests to its files (budget {MERGED_COLD_DENSE_BUDGET})"
    );
    assert!(
        requests.iter().all(|count| *count >= 1),
        "each file of the index is read: {requests:?}"
    );
    assert!(
        requests.iter().sum::<usize>() <= MERGED_COLD_DENSE_BUDGET,
        "the first dense query made {requests:?} storage requests to the vector index, budget {MERGED_COLD_DENSE_BUDGET}"
    );

    // A mirror too small for the index files is no worse off for the whole copy:
    // it makes no request for it and no head, and the files are read as before.
    let small = root.join("small.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &small,
        text.replace_exactly(
            "mirror_max_bytes = 268435456",
            "mirror_max_bytes = 1000000",
            1,
        )
        .replace_exactly(
            &root.join("mirror").display().to_string(),
            &root.join("mirror-small").display().to_string(),
            1,
        ),
    )
    .unwrap();
    let requests = cold(&small, "cold-query-small");
    eprintln!(
        "budget cold dense query, mirror too small: {requests:?} requests to the vector index files (bound {NO_ROOM_INDEX_REQUESTS})"
    );
    assert!(
        requests.iter().sum::<usize>() <= NO_ROOM_INDEX_REQUESTS,
        "{requests:?} requests to the vector index files, at most {NO_ROOM_INDEX_REQUESTS} as on main"
    );

    // An HTTP reader, whose warming reads the files whole too, by the time of
    // its first dense query: over a mirror it asks for each once, whether the
    // query comes at once or after the warming, and a fetch adds nothing.
    let text = std::fs::read_to_string(&config).unwrap();
    for (mirror, phase, start_budget) in [
        ("268435456", "at once", MERGED_COLD_DENSE_HTTP_BUDGET),
        ("268435456", "warm", MERGED_COLD_DENSE_HTTP_BUDGET),
        ("0", "no mirror", NO_MIRROR_START_BUDGET),
    ] {
        let seen = Seen::default();
        let text = text
            .replace_exactly("# fyrr-test-head-check = every", "", 1)
            .replace_exactly(
                "mirror_max_bytes = 268435456",
                &format!("mirror_max_bytes = {mirror}"),
                1,
            )
            .replace_exactly(
                &root.join("mirror").display().to_string(),
                &root
                    .join(format!("mirror-http-{}", phase.replace(' ', "-")))
                    .display()
                    .to_string(),
                1,
            );
        let (observed, stop, _observer) = behind(root.join("http.toml"), &text, seen.hook());
        let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
        let of_vector = || {
            seen.since(0)
                .1
                .iter()
                .filter(|read| uuids.iter().any(|uuid| read.contains(uuid)))
                .count()
        };
        let ask = async |name: &str, arguments: Value| {
            super::mcp::body(reader.call(&secret(READ_KEY), 1, name, arguments).await)
        };
        if phase != "at once" {
            let fetch = json!({"source_id": "_api", "root_id": "r5"});
            assert_eq!(ask("fetch", fetch).await["documents"][0]["root_id"], "r5");
            seen.settle();
            let requests = of_vector();
            eprintln!("budget cold HTTP start, {phase}: {requests} requests to the vector index");
            assert!(requests <= start_budget, "{phase}: {requests} at the start");
        }
        let dense = json!({"vector": merged_vector(5), "limit": 10});
        assert_eq!(ask("search", dense).await["hits"][0]["root_id"], "r5");
        seen.settle();
        let requests = of_vector();
        eprintln!("budget cold HTTP dense query, {phase}: {requests} requests to the vector index");
        assert!(
            requests
                <= if mirror == "0" {
                    NO_ROOM_INDEX_REQUESTS
                } else {
                    start_budget
                },
            "{phase}: {requests} through the first dense query"
        );
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        reader.stop().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// Storage requests, other than the version check's, of the first counts and
/// listings of a subject over `COUNTED_ROWS` rows, on an HTTP reader without a
/// mirror. They run in this order on one reader: the listings find the index
/// pages and the file metadata that the counts of the same subject left in
/// memory, but no row mask.
const COUNT_BUDGETS: [(&str, usize); 9] = [
    ("a subject's first count", 6),
    ("its first filtered count", 4),
    ("its first list_filters", 4),
    ("its first count under a filter no index answers", 6),
    ("a subject's first listing page", 7),
    ("its second listing page", 4),
    ("its next page by document key", 10),
    ("an empty page by document key", 0),
    ("an empty page past the last document", 2),
];
const COUNTED_ROWS: usize = 2000;

/// `COUNTED_ROWS` rows, half of them readable, and the configuration of an
/// observed HTTP reader of them, without a mirror and without live embeddings.
struct Counted {
    config: PathBuf,
    root: FixtureRoot,
    /// The directories of the built-in vector index.
    vector: Vec<String>,
    seen: Seen,
    stop: Arc<AtomicBool>,
    _observer: super::boundary::ProxyGuard,
}

async fn counted() -> Counted {
    use super::write_service::{WRITE_KEY, Writer, configure};
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 0", 1)
        // Text alone has no dense lane.
        .replace_exactly("reader_live = true", "reader_live = false", 1)
        // The longest interval of a reader: no check of its own during the test.
        .replace_exactly("[reader]", "[reader]\nversion_check_interval = '30s'", 1);
    std::fs::write(&config, &text).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let upserts: Vec<Value> = (0..COUNTED_ROWS)
        .map(|n| {
            json!({"id": format!("r{n}"), "text": format!("alpha{n}"), "n": n,
                   "note": format!("note{n}"), "readers": [if n % 2 == 0 {"usr:x"} else {"usr:nobody"}],
                   "vector": merged_vector(n), "image": merged_vector(n)[..8]})
        })
        .collect();
    let settings = json!({"dense_partition_rows": MERGED_PARTITION_ROWS,
                          "vectors": {"image": {"dimensions": 8}},
                          "attributes": {"n": "int", "note": "string"}});
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": upserts})
            )
            .await,
        (200, json!({"upserted": COUNTED_ROWS, "deleted": 0}))
    );
    drop(writer);
    let (_, manifest) = super::hosts::publication(&config).await;
    let vector: Vec<String> = manifest
        .indexes
        .iter()
        .filter(|index| index.name == "vector_idx")
        .map(|index| format!("/_indices/{}/", index.uuid))
        .collect();
    assert!(!vector.is_empty());

    let seen = Seen::default();
    let (config, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    Counted {
        config,
        root,
        vector,
        seen,
        stop,
        _observer,
    }
}

impl Counted {
    /// A reader process that has answered nothing yet.
    async fn reader(&self) -> super::http_reader::Reader {
        let reader = super::http_reader::Reader::start_http(&self.config, &self.root).await;
        self.seen.settle();
        reader
    }
    /// How many of `requests` are to the built-in vector index.
    fn of_vector(&self, requests: &[String]) -> usize {
        requests
            .iter()
            .filter(|read| self.vector.iter().any(|index| read.contains(index)))
            .count()
    }
}

/// A count and a listing read under the permission predicate: they build no row
/// mask, which would scan the row ids of the subject and walk every partition of
/// the vector index.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn a_count_and_a_listing_read_no_vector_index() {
    use super::write_service::{READ_KEY, secret};
    let counted = counted().await;
    let mut reader = counted.reader().await;
    let count = json!([{"op": "count"}]);
    let filter = json!({"field": "n", "op": "lt", "value": 10});
    let page = |offset: usize, after: &str| {
        json!({"order_by": [{"field": "source_id", "direction": "asc"},
                            {"field": "root_id", "direction": "asc"}],
               "filter": {"field": "root_id", "op": "gt", "value": after},
               "offset": offset, "limit": 100, "output": "metadata"})
    };
    let mut first = page(0, "");
    first.as_object_mut().unwrap().remove("filter");
    let mut second = first.clone();
    second["offset"] = json!(100);
    let counts = [
        (
            "aggregate",
            json!({"aggregations": count}),
            COUNTED_ROWS / 2,
        ),
        (
            "aggregate",
            json!({"aggregations": count, "filter": filter}),
            5,
        ),
        ("list_filters", json!({}), 0),
        (
            "aggregate",
            json!({"aggregations": count,
                   "filter": {"field": "note", "op": "contains", "value": "98"}}),
            (0..COUNTED_ROWS)
                .filter(|n| n % 2 == 0 && n.to_string().contains("98"))
                .count(),
        ),
        ("search", first, 100),
        ("search", second, 100),
        ("search", page(0, "r1178"), 100),
        ("search", page(0, "r999"), 0),
        ("search", page(100, "r99"), 0),
    ];
    for ((phase, budget), (name, arguments, expected)) in COUNT_BUDGETS.into_iter().zip(counts) {
        let mark = counted.seen.len();
        let answer = super::mcp::body(reader.call(&secret(READ_KEY), 1, name, arguments).await);
        if name == "aggregate" {
            assert_eq!(answer["groups"][0]["values"], json!([expected]), "{phase}");
        } else if name == "search" {
            assert_eq!(
                answer["hits"].as_array().unwrap().len(),
                expected,
                "{phase}"
            );
        }
        let (heads, others) = counted.seen.since(mark);
        let others: Vec<_> = others
            .into_iter()
            .filter(|read| !read.ends_with("/api-keys.json"))
            .collect();
        let of_vector = counted.of_vector(&others);
        within(phase, (heads, others), budget, 1);
        assert_eq!(of_vector, 0, "{phase} read the vector index");
    }
    counted
        .stop
        .store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(counted.root).unwrap();
}

/// The requests that open the roots of the vector index without a mirror, which
/// the first request of a generation that reads rows makes, as main does.
const ROOT_REQUESTS: usize = 6;

/// A fetch and a search that does not probe the index of the built-in vector
/// build the row mask of their subject and no partition maps, which would walk
/// every partition of that index; they open its roots only. Each is the first
/// request of a reader without a mirror, so nothing an earlier one left in
/// memory hides a read.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn only_a_dense_search_walks_the_vector_index() {
    use super::write_service::{READ_KEY, secret};
    let counted = counted().await;
    let near = merged_vector(4);
    let named = json!({"vector": near[..8], "vector_attribute": "image"});
    let first = [
        ("fetch", json!({"source_id": "_api", "root_id": "r4"})),
        ("full-text search", json!({"query": "alpha4"})),
        ("named-vector search", named),
        ("exact search", json!({"vector": near, "exact": true})),
        ("dense search", json!({"vector": near})),
    ];
    for (phase, arguments) in first {
        let mut reader = counted.reader().await;
        let mark = counted.seen.len();
        let (name, rows) = match phase {
            "fetch" => ("fetch", "documents"),
            _ => ("search", "hits"),
        };
        let answer = super::mcp::body(reader.call(&secret(READ_KEY), 1, name, arguments).await);
        assert_eq!(answer[rows][0]["root_id"], "r4", "{phase}: {answer}");
        let (_, others) = counted.seen.since(mark);
        let of_vector = counted.of_vector(&others);
        eprintln!("budget a subject's first {phase}: {of_vector} requests to the vector index");
        if phase == "dense search" {
            assert!(of_vector > ROOT_REQUESTS, "{phase}: {others:#?}");
        } else {
            // The first binding opens the roots, as main's does.
            assert_eq!(of_vector, ROOT_REQUESTS, "{phase}: {others:#?}");
        }
        reader.stop().await;
    }
    counted
        .stop
        .store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(counted.root).unwrap();
}

/// The storage requests of a writer service in each round of `rounds`: a write
/// of one row to every namespace the round names, `conditional` or not, and what
/// follows the answers. A round of none is an idle window.
async fn requests_per_round(rounds: &[&[&str]], conditional: bool) -> Vec<Vec<String>> {
    use super::write_service::{ADMIN_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let writer = Writer::start(&service, &root, address).await;
    let texts: Vec<String> = (0..rounds.len())
        .map(|i| format!("ledger entry {i}"))
        .collect();
    embed(&root, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let mut requests = Vec::new();
    for (round, names) in rounds.iter().enumerate() {
        let mark = seen.len();
        let writer = &writer;
        let replies = futures::future::join_all(names.iter().map(|name| {
            let id = round.to_string();
            let mut body = json!({"upserts": [{"id": id, "text": texts[round]}]});
            if conditional {
                // Of a document that is not there: it is met.
                body["conditions"] =
                    json!({id: {"field": "root_id", "op": "eq", "value": "other"}});
            }
            async move { writer.post(ADMIN_KEY, name, &body).await }
        }))
        .await;
        let mut applied = json!({"upserted": 1, "deleted": 0});
        if conditional {
            applied["skipped"] = 0.into();
        }
        for reply in replies {
            assert_eq!(reply, (200, applied.clone()));
        }
        // The reads that follow the answer belong to this round too.
        tokio::time::sleep(Duration::from_secs(3)).await;
        requests.push(seen.all(mark));
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
    requests
}

/// Reads of index files by a write of one row: the segments of the last two
/// publications (19 measured). Reading every older segment again would add
/// about 20 for each publication since the segments were merged.
const WRITE_INDEX_READS: usize = 20;

/// Reads of each vector segment by a commit that adds one: Lance compares the
/// type and the metric of all segments of the index, from their files.
const VECTOR_SEGMENT_READS: usize = 2;

/// A round after the first reads of the indexes only the newest segments: the older
/// ones stay in the namespace's session, but for the type and the metric of each
/// vector segment.
fn assert_rounds(requests: &[Vec<String>], namespaces: usize) {
    let reads: Vec<_> = requests
        .iter()
        .map(|requests| {
            requests
                .iter()
                .filter(|request| request.starts_with("GET dataset.lance/_indices/"))
                .count()
        })
        .collect();
    assert!(
        (2..).zip(&reads[1..]).all(|(segments, indexes)| *indexes
            <= (WRITE_INDEX_READS + VECTOR_SEGMENT_READS * segments) * namespaces),
        "GET _indices/ per round: {reads:?}"
    );
}

/// A writer service that publishes one namespace again and again reads no index
/// segment again and again, but for the type and the metric of each vector
/// segment (`VECTOR_SEGMENT_READS`).
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_publishing_writer_service_reads_the_newest_index_segments() {
    assert_rounds(
        &requests_per_round(&[&["dense-fixture"][..]; 8], false).await,
        1,
    );
}

/// The same for a service that publishes four namespaces in turn.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_service_publishing_four_namespaces_reads_the_newest_segments_of_each() {
    let names: &[&str] = &["shop-a", "shop-b", "shop-c", "shop-d"];
    assert_rounds(&requests_per_round(&[names; 5], false).await, 4);
}

/// The storage requests of one warm API write of one row by method and kind of
/// object, as measured, to the configured namespace or to another. A kind that
/// is not here, a cursor or an envelope, is not asked for. The writes are exact;
/// the reads are upper bounds, for the first of the writes that are counted, which
/// makes the third vector segment (`VECTOR_SEGMENT_READS` each; 51 other reads).
/// `GET other` is the least of three writes: 57 before the identity and the
/// served manifest were kept by digest; what a write changes still reads its
/// policy from storage.
const API_WRITE_REQUESTS: [(&str, usize); 5] = [
    ("PUT head.json", 3),
    ("PUT other", 29),
    ("GET head.json", 3),
    ("GET other", 54),
    ("HEAD other", 22),
];

/// One warm API write of one row stays within its requests, and the idle window
/// after it, which the committer's timer does not reach, makes none.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn one_api_write_stays_within_its_storage_request_budget() {
    api_write_stays_within_its_budget(false).await;
}

/// So does one with a condition: its counts cost no request.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn one_conditional_api_write_stays_within_the_same_storage_request_budget() {
    api_write_stays_within_its_budget(true).await;
}

async fn api_write_stays_within_its_budget(conditional: bool) {
    let names = ["dense-fixture", "shop-a"];
    let (one, other) = (&names[..1], &names[1..]);
    let mut rounds = requests_per_round(
        &[&names, &names, one, other, one, other, one, other, &[]],
        conditional,
    )
    .await;
    let idle = rounds.pop().unwrap();
    assert!(idle.is_empty(), "requests of an idle window: {idle:?}");
    let writes: Vec<_> = rounds[2..]
        .iter()
        .map(|requests| {
            let mut counts = std::collections::BTreeMap::new();
            for request in requests {
                let (method, path) = request.split_once(' ').unwrap();
                let kind = ["cursors/", "envelopes/", "rejections/", "head.json"]
                    .into_iter()
                    .find(|kind| path.starts_with(kind))
                    .unwrap_or("other");
                *counts.entry(format!("{method} {kind}")).or_insert(0) += 1;
            }
            counts
        })
        .collect();
    for (at, name) in names.into_iter().enumerate() {
        // A loaded host adds polls of the waiting request and lease renewals to
        // a write: the least of three counts.
        let writes: Vec<_> = writes.iter().skip(at).step_by(2).collect();
        for (kind, measured) in API_WRITE_REQUESTS {
            let least = writes.iter().map(|counts| *counts.get(kind).unwrap_or(&0));
            let least = least.min().unwrap();
            assert!(
                least == measured || (least < measured && !writes_storage(kind)),
                "a write to {name} made {least} {kind}, {measured} measured: {writes:?}"
            );
        }
        let known = |kind: &String| API_WRITE_REQUESTS.iter().any(|known| known.0 == kind);
        assert!(
            writes.iter().any(|counts| counts.keys().all(known)),
            "a write to {name} asks for other objects: {writes:?}"
        );
    }
}

/// Requests to the write API, without a published key too, read the published
/// keys once each when sent one after the other, and share a read when sent
/// together, also when their callers do not wait for the answer. A changed set
/// is taken at the next request, also while a read runs, and keys that cannot
/// be read refuse every request until they can.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn requests_to_the_write_api_read_the_published_keys_one_read_at_a_time() {
    use super::write_service::{READ_KEY, WRITE_KEY, Writer, configure, secret};
    const UNKNOWN: usize = 999;
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "open = true");
    let seen = Seen::default();
    // What a read of the keys found is delivered late while it is set.
    let slow = Arc::new(AtomicBool::new(false));
    let (observe, delay) = (seen.hook(), slow.clone());
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        let held = after
            && request.starts_with("GET ")
            && request.contains("/api-keys.json ")
            && delay.load(std::sync::atomic::Ordering::SeqCst);
        let refuse = observe(request, body, after);
        if held {
            std::thread::sleep(Duration::from_millis(1200));
        }
        refuse
    });
    let text = std::fs::read_to_string(&config).unwrap();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, hook);
    let writer = Writer::start(&service, &root, address).await;
    let row = json!({"upserts": [{"id": "a", "text": "ledger"}]});
    let reads = |mark| {
        let requests = seen.all(mark);
        let keys = requests
            .iter()
            .filter(|request| request.ends_with("/api-keys.json"));
        keys.count()
    };
    let refused = (401, json!({"error": "unauthorized"}));
    let forbidden = (403, json!({"error": "forbidden"}));
    let unavailable = (503, json!({"error": "unavailable"}));

    let mark = seen.len();
    for _ in 0..10 {
        assert_eq!(writer.post(UNKNOWN, "dense-fixture", &row).await, refused);
        assert_eq!(writer.post(READ_KEY, "any", &row).await, forbidden);
    }
    assert_eq!(reads(mark), 20, "one read per request");

    // Slow reads: callers that went away start no more of them, and those that
    // wait share one. Two are needed, and a stalled host may take some more.
    slow.store(true, std::sync::atomic::Ordering::SeqCst);
    let mark = seen.len();
    let client = reqwest::Client::new();
    let post = |patience| {
        client
            .post(format!("http://{address}/v1/namespaces/any/documents"))
            .bearer_auth(secret(UNKNOWN))
            .json(&row)
            .timeout(patience)
            .send()
    };
    for _ in 0..20 {
        let _ = post(Duration::from_millis(50)).await;
    }
    let waiting = (0..20).map(|_| post(Duration::from_secs(300)));
    for answer in futures::future::join_all(waiting).await {
        assert_eq!(answer.unwrap().status(), 401);
    }
    assert!(reads(mark) < 10, "{} reads", reads(mark));
    slow.store(false, std::sync::atomic::Ordering::SeqCst);

    // Away and back: the next answer follows.
    let loaded = fyrr_core::config::load(&config).unwrap();
    let keys = PathBuf::from(loaded.config.storage.uri.strip_prefix("file://").unwrap())
        .join("api-keys.json");
    let away = root.join("away.json");
    std::fs::rename(&keys, &away).unwrap();
    for key in [UNKNOWN, WRITE_KEY] {
        assert_eq!(writer.post(key, "Any", &row).await.0, 404);
        assert_eq!(writer.post(key, "any", &row).await, unavailable);
    }
    std::fs::rename(&away, &keys).unwrap();
    assert_eq!(
        writer.post(UNKNOWN, "any", &row).await,
        refused,
        "a failed read is not kept"
    );
    // A set without the keys, as `writer keys` publishes one.
    let mut none: Value = serde_json::from_slice(&std::fs::read(&keys).unwrap()).unwrap();
    none["keys"] = json!([]);
    let none = serde_json::to_vec(&none).unwrap();
    // A read that found the key is on its way while the key is revoked.
    slow.store(true, std::sync::atomic::Ordering::SeqCst);
    let mark = seen.len();
    let earlier = tokio::spawn(post(Duration::from_secs(300)));
    while reads(mark) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    std::fs::write(&keys, none).unwrap();
    assert_eq!(writer.post(WRITE_KEY, "any", &row).await, refused);
    assert_eq!(earlier.await.unwrap().unwrap().status(), 401);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// What `writer status` and `writer commit --receipt` read of the publication
/// chain, on a namespace with four retained publications.
/// Each manifest is named by its place in the chain, `p0` the served one.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn status_and_receipts_read_the_chain_no_more_than_main() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let seen = Seen::default();
    let (proxied, stop, _observer) = behind(root.join("proxied.toml"), &text, seen.hook());
    let mut texts = Vec::new();
    let mut ids = Vec::new();
    for i in 0..4 {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        let committed = success(&config, &["writer", "commit"]);
        ids.push(committed["envelope_ids"][0].as_str().unwrap().to_owned());
    }
    // Status walks the whole chain for its warning, so it names every manifest.
    let mut names = Vec::<String>::new();
    let mut read = |args: &[&str]| {
        let mark = seen.len();
        let out = run(&proxied, args);
        assert!(out.status.success(), "{}", super::report(&out));
        seen.all(mark)
            .into_iter()
            .filter_map(|request| {
                if let Some(path) = request.strip_prefix("GET publications/") {
                    let at = names
                        .iter()
                        .position(|name| name == path)
                        .unwrap_or_else(|| {
                            names.push(path.to_owned());
                            names.len() - 1
                        });
                    Some(format!("p{at}"))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };
    let status = read(&["writer", "status"]);
    let newest = read(&["writer", "commit", "--receipt", &ids[3]]);
    let oldest = read(&["writer", "commit", "--receipt", &ids[0]]);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    // Status: the served manifest, and the walk of the purge check.
    assert_eq!(
        [status.join(" "), newest.join(" "), oldest.join(" ")],
        ["p0 p1 p2 p3", "p0", "p0 p1 p2 p3"],
        "writer status, the newest receipt, the oldest receipt"
    );
}

/// What `writer status` reads of the publication chain and its cut when no envelope is
/// stored.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn status_without_envelopes_reads_the_chain_no_more_than_main() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut texts = Vec::new();
    for i in 0..4 {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        success(&config, &["writer", "commit"]);
    }
    // A copy has the rows of its source and none of its envelopes.
    let copy = super::namespaces::elsewhere(&config, "copy", None);
    super::namespaces::copied(&config, &copy);
    for _ in 0..2 {
        success(&copy, &["writer", "maintain"]);
    }
    for source in ["allowed", "denied"] {
        success(&config, &["writer", "source", "purge", source, "--confirm"]);
    }
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, _observer) = proxy_at_boundary(endpoint.clone(), stop.clone(), seen.hook());
    // GETs of one status: the served manifest, the most of any older one and the cut.
    let read = |config: &Path| {
        let mark = seen.len();
        let status = success(
            &super::boundary::proxied(config, &observed),
            &["writer", "status"],
        );
        assert_eq!(status["envelopes"], 0);
        assert_eq!(status["pending_envelopes"], 0);
        let requests = seen.all(mark);
        let mut manifests = std::collections::BTreeMap::<_, usize>::new();
        let mut first = None;
        for request in &requests {
            if let Some(path) = request.strip_prefix("GET publications/") {
                first.get_or_insert(path);
                *manifests.entry(path).or_default() += 1;
            }
        }
        // Status reads the served manifest first.
        let served = manifests.remove(first.unwrap()).unwrap();
        let older = manifests.into_values().max().unwrap_or(0);
        let count = |part: &str| requests.iter().filter(|r| r.starts_with(part)).count();
        [served, older, count("GET history-cut.json")]
    };
    let intact = read(&copy);
    let purged = read(&config);
    fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
    for config in [&copy, &config] {
        for _ in 0..2 {
            success(config, &["writer", "maintain"]);
        }
    }
    let trimmed = read(&copy);
    let trimmed_purged = read(&config);
    for config in [&copy, &config] {
        let loaded = fyrr_core::config::load(config).unwrap();
        let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let cut = fyrr_reader::storage::history_cut(store.as_ref(), &namespace).await;
        assert!(cut.unwrap().is_some(), "maintenance trimmed the chain");
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    // The served manifest once, then the purge check, which walks the chain
    // once.
    assert_eq!(
        [intact, purged, trimmed, trimmed_purged],
        [[1, 1, 1]; 4],
        "[served, an older one, cut] GETs: intact, purged, trimmed, trimmed and purged"
    );
}

/// A stdio reader stopped (SIGSTOP) for more than six seconds, which resumes
/// just after a version check came due, notices that it did not run: its
/// first answer comes from the publication made while it was stopped, and
/// holds the document that publication added.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_reader_stopped_past_its_check_answers_from_the_new_publication() {
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    let (config, root) = setup_on(Backend::Local);
    publish_kept(&config, &root);
    let seen = Seen::default();
    let delay = Arc::new(AtomicBool::new(false));
    let observe = seen.hook();
    let slow = delay.clone();
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        observe(request, body, after);
        if !after && request.contains("/head.json ") && slow.swap(false, Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(400));
        }
        false
    });
    let (observed, stop, _observer) = behind(
        root.join("observed.toml"),
        &checked_every(&config, "6s"),
        hook,
    );
    let mut client = super::mcp::Mcp::open(&observed);
    let first = served(&mut client).unwrap().0;
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    seen.settle();
    let mark = seen.len();
    wait_until(
        "a periodic check reads the head",
        Duration::from_secs(8),
        Duration::from_millis(5),
        || (seen.since(mark).0 > 0).then_some(()).ok_or("no head read"),
    );
    let checked = Instant::now();
    std::thread::sleep(Duration::from_millis(200));
    client.signal("STOP");
    success(&config, &["writer", "commit"]);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(first, second);
    delay.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(6300).saturating_sub(checked.elapsed()));
    let elapsed = checked.elapsed();
    client.signal("CONT");
    assert!(
        elapsed < Duration::from_millis(6650),
        "the test missed its resume window: {elapsed:?}"
    );
    let (actual, hits) = served(&mut client).unwrap();
    stop.store(true, Ordering::SeqCst);
    drop(client);
    assert_eq!(
        actual, second,
        "the first answer after a resume at {elapsed:?}, previous publication {first}"
    );
    assert!(hits.contains(EXTRA), "{hits}");
}

/// With one request at a time, a cached read that arrives while an earlier
/// strong read waits for its check answers only after it, in arrival order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_cached_read_waits_behind_an_earlier_strong_one() {
    use std::sync::atomic::Ordering;
    let (_config, root, text, namespace, key) = keyed("readers=['usr:budget']");
    let held = Arc::new(AtomicBool::new(false));
    let toggle = held.clone();
    let (gate, hook) = super::boundary::RequestGate::new(move |request, _, after| {
        !after && request.contains("/head.json ") && toggle.load(Ordering::SeqCst)
    });
    let text = text.replace_exactly("[reader]", "[reader]\nconcurrency=1", 1);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ask = |level: &str| {
        reader
            .client
            .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
            .bearer_auth(&key)
            .json(&json!({"query":"ledger","consistency":level}))
            .send()
    };
    assert_eq!(ask("cached").await.unwrap().status(), 200);
    held.store(true, Ordering::SeqCst);
    let first = tokio::spawn(ask("strong"));
    gate.entered();
    let mut second = tokio::spawn(ask("cached"));
    let early = tokio::time::timeout(Duration::from_millis(1100), &mut second)
        .await
        .ok();
    gate.release();
    assert_eq!(first.await.unwrap().unwrap().status(), 200);
    let overtook = early.is_some();
    let answered = match early {
        Some(response) => response,
        None => second.await,
    };
    assert_eq!(answered.unwrap().unwrap().status(), 200);
    stop.store(true, Ordering::SeqCst);
    reader.stop().await;
    assert!(
        !overtook,
        "the cached read answered before the strong read's check was released"
    );
}

/// A stdio reader stopped for about 1.15 s across its due check notices that
/// it did not run for a second or more: its first answer comes from the
/// publication made before the stop, which the check reads.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_reader_stopped_a_second_past_its_check_answers_from_the_new_publication() {
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    let (config, root) = setup_on(Backend::Local);
    publish_kept(&config, &root);
    let seen = Seen::default();
    let delay = Arc::new(AtomicBool::new(false));
    let observe = seen.hook();
    let slow = delay.clone();
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        observe(request, body, after);
        if !after && request.contains("/head.json ") && slow.swap(false, Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(400));
        }
        false
    });
    let (observed, stop, _observer) = behind(
        root.join("observed.toml"),
        &checked_every(&config, "6s"),
        hook,
    );
    let mut client = super::mcp::Mcp::open(&observed);
    let first = served(&mut client).unwrap().0;
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    seen.settle();
    let mark = seen.len();
    wait_until(
        "a periodic check reads the head",
        Duration::from_secs(8),
        Duration::from_millis(5),
        || (seen.since(mark).0 > 0).then_some(()).ok_or("no head read"),
    );
    let checked = Instant::now();
    // The reader runs and is idle: it reads the head again only at its next check.
    success(&config, &["writer", "commit"]);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(first, second);
    let committed = checked.elapsed();
    assert!(
        committed < Duration::from_millis(4950),
        "the test missed its commit window: {committed:?}"
    );
    assert_eq!(seen.since(mark).0, 1, "a check ran before the stop");
    delay.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(5250).saturating_sub(checked.elapsed()));
    let stopped = checked.elapsed();
    client.signal("STOP");
    std::thread::sleep(Duration::from_millis(6400).saturating_sub(checked.elapsed()));
    let resumed = checked.elapsed();
    client.signal("CONT");
    let actual = served(&mut client).unwrap().0;
    stop.store(true, Ordering::SeqCst);
    drop(client);
    assert_eq!(
        actual,
        second,
        "the first answer after a stop of {:?} ({stopped:?}..{resumed:?} after the check)",
        resumed - stopped
    );
}

/// A head read that the test holds on its first call until `release`, and
/// fails on the call `failing` a second after it came. A head read that comes
/// while the first is held, as a request's own read of the head, is not
/// counted. The second gives the scheduler, which takes a request in only
/// when it holds fewer than `concurrency`, the time to take in the ones that
/// wait: a check that failed at once could end before it took in the next one
/// on a loaded host (#399 N127).
fn held_head_reads(
    armed: Arc<AtomicBool>,
    failing: usize,
) -> (
    BoundaryHook,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::SyncSender<()>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let heads = AtomicUsize::new(0);
    let holding = AtomicBool::new(false);
    let (entered_tx, entered) = std::sync::mpsc::sync_channel::<()>(1);
    let (release, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let release_rx = Mutex::new(release_rx);
    let hook: BoundaryHook = Arc::new(move |request, _, after| {
        if after
            || !request.contains("/head.json ")
            || !armed.load(Ordering::SeqCst)
            || holding.load(Ordering::SeqCst)
        {
            return false;
        }
        let n = heads.fetch_add(1, Ordering::SeqCst) + 1;
        if n == 1 {
            holding.store(true, Ordering::SeqCst);
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(60))
                .unwrap();
            holding.store(false, Ordering::SeqCst);
        }
        if n == failing {
            std::thread::sleep(Duration::from_secs(1));
        }
        n == failing
    });
    (hook, entered, release)
}

/// The answers, in order, to reads of the `kinds` of consistency with two
/// requests at a time: the first starts a check that is held while the others
/// arrive behind it, 200 ms apart; the first check passes and the second fails.
async fn answers_around_a_held_check(kinds: &[&str]) -> Vec<u16> {
    use std::sync::atomic::Ordering;
    let (_config, root, text, namespace, key) = keyed("readers=['usr:budget']");
    let armed = Arc::new(AtomicBool::new(false));
    let (hook, entered, release) = held_head_reads(armed.clone(), 2);
    let text = text.replace_exactly("[reader]", "[reader]\nconcurrency=2", 1);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ask = |level: &str| {
        reader
            .client
            .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
            .bearer_auth(&key)
            .json(&json!({"query":"ledger","consistency":level}))
            .send()
    };
    assert_eq!(ask("cached").await.unwrap().status(), 200);
    // Warming reads the head in the background: the reads counted are the
    // requests' ones, once the reader is warm.
    wait_until_async(
        "the reader is warm",
        Duration::from_secs(120),
        Duration::from_millis(100),
        async || {
            let ready: Value = reader
                .client
                .get(format!("{}/readyz", reader.base))
                .send()
                .await
                .unwrap()
                .json()
                .await
                .unwrap();
            (ready["warm_ready"] == true).then_some(()).ok_or(ready)
        },
    )
    .await;
    armed.store(true, Ordering::SeqCst);
    let mut calls = vec![tokio::spawn(ask(kinds[0]))];
    entered.recv_timeout(Duration::from_secs(60)).unwrap();
    for kind in &kinds[1..] {
        tokio::time::sleep(Duration::from_millis(200)).await;
        calls.push(tokio::spawn(ask(kind)));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    release.send(()).unwrap();
    let mut statuses = Vec::new();
    for call in calls {
        statuses.push(call.await.unwrap().unwrap().status().as_u16());
    }
    stop.store(true, Ordering::SeqCst);
    reader.stop().await;
    statuses
}

/// Four strong reads with two requests at a time: the failed check fails the
/// two requests main holds then, and the fourth waits for the next check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_failed_check_fails_only_the_requests_main_holds() {
    let kinds = ["strong", "strong", "strong", "strong"];
    assert_eq!(
        answers_around_a_held_check(&kinds).await,
        [200, 503, 503, 200]
    );
}

/// Strong, strong, cached and strong reads with two requests at a time: main
/// holds the cached read and the fourth one when the second check fails, so
/// the cached one is answered and the strong one fails with the check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_failed_check_fails_the_strong_reads_main_holds_beside_a_cached_one() {
    let kinds = ["strong", "strong", "cached", "strong"];
    assert_eq!(
        answers_around_a_held_check(&kinds).await,
        [200, 503, 200, 503]
    );
}

/// The storage requests of one `writer maintain` of a namespace with `publications`
/// publications, by kind, of its first run and of a second, settled one.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Maintained {
    /// `GET publications/`.
    manifests: usize,
    /// The most `GET`s of one of them.
    most_of_one: usize,
    /// `LIST envelopes/`.
    envelope_listings: usize,
    /// `GET dataset.lance/_versions/`: the dataset opened, and older versions read.
    versions: usize,
    /// Every `DELETE`.
    deletes: usize,
}

fn maintain_requests(publications: usize) -> [Maintained; 2] {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut texts = Vec::new();
    for i in 0..publications {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        success(&config, &["writer", "commit"]);
    }
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, _observer) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    let proxied = super::boundary::proxied(&config, &observed);
    let run = || {
        let mark = seen.len();
        success(&proxied, &["writer", "maintain"]);
        let requests = seen.all(mark);
        let count = |part: &str| requests.iter().filter(|r| r.starts_with(part)).count();
        let mut manifests = std::collections::BTreeMap::<_, usize>::new();
        for request in &requests {
            if let Some(path) = request.strip_prefix("GET publications/") {
                *manifests.entry(path.to_owned()).or_default() += 1;
            }
        }
        Maintained {
            manifests: count("GET publications/"),
            most_of_one: manifests.into_values().max().unwrap_or(0),
            envelope_listings: count("LIST envelopes/"),
            versions: count("GET dataset.lance/_versions/"),
            deletes: count("DELETE "),
        }
    };
    let runs = [run(), run()];
    stop.store(true, Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    runs
}

/// What one `writer maintain` asks of storage at two history lengths (#756), measured
/// on main after #862, #882 and #893. Raise a figure only on purpose.
///
/// - The publication chain is read once: each further publication adds one `GET
///   publications/` (main walked it twice), and no manifest is read more than three
///   times in a run (the served one: before #893 maintenance read back each
///   manifest it wrote).
/// - The envelope listings do not grow with the history.
/// - A settled run deletes nothing, and the merge phase opens no index with one
///   segment (#882): its version reads stay at what the history costs.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_maintenance_run_reads_each_publication_once_on_storage() {
    let [short_first, short_settled] = maintain_requests(4);
    let [long_first, long_settled] = maintain_requests(12);
    let all = [short_first, short_settled, long_first, long_settled];
    for (first, settled) in [(short_first, short_settled), (long_first, long_settled)] {
        assert!(first.deletes > 0 && settled.deletes == 0, "{all:?}");
    }
    for (short, long) in [(short_first, long_first), (short_settled, long_settled)] {
        assert!(long.manifests <= short.manifests + (12 - 4), "{all:?}");
        assert_eq!(long.envelope_listings, short.envelope_listings, "{all:?}");
    }
    assert!(all.iter().all(|run| run.most_of_one <= 3), "{all:?}");
    // Measured: 25, 26, 33 and 34 manifests; 300, 94, 354 and 143 version reads.
    assert!(
        short_first.manifests <= 25 && long_settled.manifests <= 34,
        "{all:?}"
    );
    assert!(
        short_first.versions <= 300 && long_first.versions <= 354,
        "{all:?}"
    );
    assert!(
        short_settled.versions <= 94 && long_settled.versions <= 143,
        "{all:?}"
    );
}

/// `writer source purge` reads only the envelopes of the source it plans for (an
/// envelope's ID states its source), and `writer source retire` of a configured
/// source reads none (#912).
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_source_command_reads_only_the_envelopes_of_its_source_on_storage() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    success(&config, &["writer", "namespace", "create"]);
    // Envelopes of both sources, `allowed` and `denied`, wait.
    sync_texts(
        &config,
        &root,
        &[("a.txt", "ledger entry a"), ("b.txt", "ledger entry b")],
    );
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, _observer) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    let proxied = super::boundary::proxied(&config, &observed);
    let envelopes = |args: &[&str]| {
        let mark = seen.len();
        success(&proxied, args);
        seen.all(mark)
            .into_iter()
            .filter_map(|request| request.strip_prefix("GET envelopes/").map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let planned = envelopes(&["writer", "source", "purge", "denied"]);
    let retired = envelopes(&["writer", "source", "retire", "allowed"]);
    stop.store(true, Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    assert!(!planned.is_empty(), "the plan reads the source's envelopes");
    assert!(
        planned.iter().all(|path| path.starts_with("env-denied-")),
        "{planned:?}"
    );
    assert_eq!(retired, Vec::<String>::new());
}
