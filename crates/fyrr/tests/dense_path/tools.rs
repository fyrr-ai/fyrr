//! All tools through independent stdio requests over the writer's real S3 publication
//! (the `local: tools` row; `scripts/ci-rows-for-paths` selects it for this file).
use super::http_mcp::Reader;
use super::write_api::{READ_KEY, WRITE_KEY, Writer, configure, embed, secret, vector};
use super::*;
use std::collections::BTreeSet;
use std::os::unix::fs::OpenOptionsExt;
use std::process::Child;
use std::sync::atomic::{AtomicU64, Ordering};

pub(super) struct Mcp {
    child: Child,
    input: std::process::ChildStdin,
    output: std::sync::mpsc::Receiver<std::io::Result<String>>,
    next: u64,
    stderr_log: PathBuf,
}
impl Mcp {
    pub(super) fn open(config: &Path) -> Self {
        Self::open_with_env(config, &[])
    }
    /// Sends the reader process a signal by name, such as `STOP` or `CONT`.
    pub(super) fn signal(&self, name: &str) {
        let status = Command::new("kill")
            .args([format!("-{name}"), self.child.id().to_string()])
            .status()
            .unwrap();
        assert!(status.success(), "kill -{name}");
    }
    pub(super) fn open_logged(config: &Path, log: &Path) -> Self {
        Self::open_options(config, &[], Some(log))
    }
    fn open_with_env(config: &Path, env: &[(&str, &Path)]) -> Self {
        Self::open_options(config, env, None)
    }
    fn open_options(config: &Path, env: &[(&str, &Path)], log: Option<&Path>) -> Self {
        let binary = crate::common::binary();
        Self::open_binary(config, &binary, env, log)
    }
    fn open_binary(
        config: &Path,
        binary: &std::ffi::OsStr,
        env: &[(&str, &Path)],
        log: Option<&Path>,
    ) -> Self {
        static NEXT_LOG: AtomicU64 = AtomicU64::new(0);
        let stderr_log = log.map(Path::to_owned).unwrap_or_else(|| {
            crate::common::target_tmp().join(format!(
                "mcp-{}-{}.stderr",
                std::process::id(),
                NEXT_LOG.fetch_add(1, Ordering::Relaxed)
            ))
        });
        let stderr = std::fs::OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .mode(0o600)
            .open(&stderr_log)
            .unwrap();
        let mut child = Command::new(binary)
            .arg("--config")
            .arg(config)
            .args(["reader", "serve"])
            .envs(env.iter().copied())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap();
        let input = child.stdin.take().unwrap();
        let mut stdout = BufReader::new(child.stdout.take().unwrap());
        let (lines, output) = std::sync::mpsc::sync_channel(1);
        std::thread::spawn(move || {
            loop {
                let mut line = String::new();
                let result = stdout.read_line(&mut line).map(|_| line);
                let done = !matches!(&result, Ok(line) if !line.is_empty());
                if lines.send(result).is_err() || done {
                    break;
                }
            }
        });
        let mut client = Self {
            child,
            input,
            output,
            next: 0,
            stderr_log,
        };
        client.send(json!({"jsonrpc":"2.0","id":"ready","method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fyrr-tests","version":"1"}}}));
        assert_eq!(client.read()["id"], "ready");
        client.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        client
    }
    pub(super) fn send(&mut self, value: Value) {
        writeln!(self.input, "{value}").unwrap();
        self.input.flush().unwrap();
    }
    pub(super) fn read(&mut self) -> Value {
        let line = self
            .output
            .recv_timeout(std::time::Duration::from_secs(120))
            .unwrap_or_else(|error| {
                panic!(
                    "MCP response watchdog: {error}; stderr: {}",
                    std::fs::read_to_string(&self.stderr_log).unwrap_or_default()
                )
            })
            .expect("MCP response read");
        if line.is_empty() {
            let _ = self.child.kill();
            let _ = self.child.wait();
            let diagnostics = std::fs::read_to_string(&self.stderr_log).unwrap_or_default();
            panic!("MCP ended: {diagnostics}");
        }
        serde_json::from_str(&line).unwrap()
    }
    pub(super) fn pid(&self) -> u32 {
        self.child.id()
    }
    pub(super) fn call(&mut self, name: &str, args: Value) -> Value {
        self.next += 1;
        let id = self.next;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":args}}));
        let response = self.read();
        assert_eq!(response["id"], id);
        response["result"].clone()
    }
}

/// What the reader signs a cursor of the published namespace with.
async fn cursor_signature(config: &Path, payload: &str) -> String {
    let incarnation = super::coordination::publication(config).await.1.incarnation;
    let loaded = fyrr_core::config::load(config).unwrap();
    fyrr_reader::storage::hash_principal(
        &loaded.config,
        "cursor",
        &format!("fyrr-fetch-2:{incarnation}:{payload}"),
    )
    .unwrap()[7..]
        .to_owned()
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}
pub(super) fn body(result: Value) -> Value {
    assert_eq!(result["isError"], false, "{result}");
    result["structuredContent"].clone()
}
pub(super) fn error(result: Value, code: &str) {
    assert_eq!(result["isError"], true, "{result}");
    assert_eq!(result["structuredContent"]["code"], code);
    let retryable = [
        "authorization_unavailable",
        "storage_unavailable",
        "busy",
        "rate_limited",
    ]
    .contains(&code);
    assert_eq!(result["structuredContent"]["retryable"], retryable);
}
pub(super) fn fixture() -> (PathBuf, FixtureRoot, String) {
    let (config, root) = setup();
    let prefix = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let text = format!(
        "{prefix}\n[[sources]]\nid='allowed'\ntype='sentinel-docs'\npermissions='sync'\nintervals={{ permissions='30m' }}\n[sources.scope]\nfixture='{}'\n",
        root.join("documents.json").display()
    );
    std::fs::write(&config, &text).unwrap();
    let mut documents = Vec::new();
    for row in 0..8 {
        documents.push(json!({"id":format!("r{row}"),"text":format!("Résumé 👩🏽‍💻 exactneedle fixture document {row}. Final sentence."),"readers":["grp:allow"],"title":format!("label{row}"),"author":if row%2==0 {"Ada"} else {"Lin"},"project":"public-project","updated_at":format!("2026-09-{:02}T12:00:00.512000+00:00",20+row),"uri":"test://shared"}));
    }
    documents.push(json!({"id":"restricted","body_location":{"kind":"heading","label":"visible-section"},"first_text":"HIDDEN_LENGTH_AND_TEXT","text":"Résumé 👩🏽‍💻 exactneedle authorized passage.","readers":["grp:allow"],"first_readers":["grp:deny"],"title":"restricted","author":"Ada","updated_at":null}));
    documents.push(json!({"id":"denied","text":"HIDDEN_LENGTH_AND_TEXT","readers":["grp:deny"],"title":"hidden-label","author":"hidden-author","project":"hidden-project"}));
    documents.push(json!({"id":"split","note":"split metadata","text":"αβγδ exactneedle ".repeat(10000),"readers":["grp:allow"],"title":"split","author":"Ada","updated_at":null}));
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    for document in &documents {
        for text in [
            document["text"].as_str().unwrap(),
            document
                .get("first_text")
                .and_then(Value::as_str)
                .unwrap_or(document["text"].as_str().unwrap()),
        ] {
            for chunk in fyrr_writer::chunk::chunks(text) {
                root.embedding.insert_both(chunk, vector.clone());
            }
        }
    }
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&json!({"documents":documents,"cursor":"one"})).unwrap(),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    success(&config, &["writer", "commit"]);
    (config, root, text)
}
pub(super) fn sync_fixture(config: &Path) {
    let result = super::coordination::worker_command(config)
        .args(["writer", "sync", "--full"])
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        format!(
            "{} {}",
            String::from_utf8_lossy(&result.stderr),
            String::from_utf8_lossy(&result.stdout)
        )
    );
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn tools_fetch_filters_windows_and_cursors_on_storage() {
    let (config, root, text) = fixture();
    let mut client = Mcp::open(&config);
    let counts = body(client.call("list_filters", json!({})));
    assert_eq!(
        counts["projects"]["values"],
        json!([{"value":"public-project","count":8}])
    );
    assert_eq!(
        counts["source_types"]["values"],
        json!([{"value":"test.doc","count":10}])
    );
    assert!(!counts.to_string().contains("hidden-"));
    assert!(
        counts["metadata"]["telemetry"]["filter_rows_scanned"]
            .as_u64()
            .unwrap()
            > 10
    );
    assert!(counts["metadata"]["telemetry"]["stage_us"]["filter_counts"].is_number());
    eprintln!(
        "list_filters debug real-path cost: {}",
        counts["metadata"]["telemetry"]
    );
    let listing = body(client.call(
        "search",
        json!({"order":"updated_at","limit":75,"output":"metadata"}),
    ));
    let keys: Vec<_> = listing["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["root_id"].as_str().unwrap())
        .collect();
    assert_eq!(
        keys,
        vec![
            "r7",
            "r6",
            "r5",
            "r4",
            "r3",
            "r2",
            "r1",
            "r0",
            "restricted",
            "split"
        ]
    );
    assert_eq!(
        listing["hits"][0]["updated_at"],
        "2026-09-27T12:00:00.512000Z"
    );
    let filtered=body(client.call("search",json!({"query":"fixture query","authors":["Ada"],"updated_after":"2026-09-23T12:00:00Z","updated_before":"2026-09-27T00:00:00Z","attributes":[{"key":"test.label","values":["label4","label6"]}],"limit":75})));
    assert_eq!(filtered["hits"].as_array().unwrap().len(), 2);
    assert_eq!(
        filtered["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| h["root_id"].as_str().unwrap())
            .collect::<BTreeSet<_>>(),
        BTreeSet::from(["r4", "r6"])
    );
    // The same request as a filter tree, in three shapes, selects the same documents.
    let range = json!([
        {"field":"updated_at","op":"gt","value":"2026-09-23T12:00:00Z"},
        {"field":"updated_at","op":"lt","value":"2026-09-27T00:00:00Z"}
    ]);
    let ada = json!({"field":"author","op":"eq","value":"Ada"});
    let label = |value: &str| json!({"field":"attributes","op":"in","value":[format!("test.label={value}")]});
    for filter in [
        json!({"and":[ada,range[0],range[1],{"field":"attributes","op":"in","value":["test.label=label4","test.label=label6"]}]}),
        json!({"and":[ada,range[0],range[1],{"or":[label("label4"),label("label6")]}]}),
        json!({"and":[{"not":{"field":"author","op":"ne","value":"Ada"}},range[0],range[1],{"not":{"not":{"or":[label("label4"),label("label6")]}}}]}),
    ] {
        let tree = body(client.call(
            "search",
            json!({"query":"fixture query","filter":filter,"limit":75}),
        ));
        assert_eq!(
            tree["hits"]
                .as_array()
                .unwrap()
                .iter()
                .map(|h| h["root_id"].as_str().unwrap())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from(["r4", "r6"]),
            "{filter}"
        );
    }
    for filter in [
        json!({"field":"nope","op":"eq","value":1}),
        json!({"field":"author","op":"eq","value":5}),
        json!({"and":[]}),
        json!({"field":"author","op":"eq","value":"Ada","extra":1}),
    ] {
        error(
            client.call("search", json!({"query":"x","filter":filter})),
            "invalid_argument",
        );
    }
    for filters in [
        json!({"order":"updated_at","projects":["hidden-project"]}),
        json!({"order":"updated_at","authors":["unknown"]}),
        json!({"order":"updated_at","source_types":["unknown"]}),
        json!({"order":"updated_at","sources":["unknown"]}),
    ] {
        assert!(
            body(client.call("search", filters))["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    error(
        client.call("search", json!({"query":"x","authors":["é".repeat(257)]})),
        "invalid_argument",
    );
    error(
        client.call("fetch", json!({"source_id":"allowed"})),
        "invalid_argument",
    );
    error(client.call("unknown", json!({})), "invalid_argument");
    assert!(
        body(client.call("fetch", json!({"source_id":"allowed","root_id":"denied"})))["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let hit=&body(client.call("search",json!({"query":"exactneedle","sources":["allowed"],"projects":["public-project"],"exclude":[{"source_id":"allowed","root_id":"split"}]})))["hits"][0];
    let window = json!({"record_id":hit["record_id"],"revision":hit["revision"],"start":hit["excerpt"]["start"],"end":hit["excerpt"]["end"]});
    let fetched = body(client.call(
        "fetch",
        json!({"source_id":hit["source_id"],"root_id":hit["root_id"],"window":window}),
    ));
    assert_eq!(
        fetched["documents"][0]["records"][0]["text"],
        hit["excerpt"]["text"]
    );
    assert_eq!(fetched["documents"][0]["updated_at"], hit["updated_at"]);
    let restricted = body(client.call(
        "fetch",
        json!({"source_id":"allowed","root_id":"restricted"}),
    ));
    assert_eq!(
        restricted["documents"][0]["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        restricted["documents"][0]["records"][0]["record_id"],
        format!(
            "{}:0",
            digest(
                serde_json::json!(["restricted", {"kind":"heading","label":"visible-section"}])
                    .to_string()
                    .as_bytes()
            )
        )
    );
    let hidden=body(client.call("fetch",json!({"source_id":"allowed","root_id":"restricted","window":{"record_id":"restricted:0","revision":"unknown","start":400000,"end":400001}})));
    assert!(hidden["documents"].as_array().unwrap().is_empty());
    assert_eq!(hidden["document_changed"], false);
    assert!(hidden["window"].is_null());
    let page = body(client.call("fetch", json!({"uri":"  test://shared  "})));
    assert_eq!(page["documents"].as_array().unwrap().len(), 5);
    let cursor = page["next_cursor"].as_str().unwrap().to_owned();
    let mut tampered = cursor.clone();
    tampered.replace_range(0..1, if &cursor[0..1] == "0" { "1" } else { "0" });
    error(
        client.call("fetch", json!({"cursor":tampered})),
        "stale_cursor",
    );
    // Identity-only update retains the content pin and accepts the next authorized page.
    let renewed = root.join("renewed.toml");
    std::fs::write(
        &renewed,
        text.replace(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:allow\",\"grp:extra\"]",
        ),
    )
    .unwrap();
    success(&renewed, &["writer", "commit"]);
    let second = body(client.call("fetch", json!({"cursor":cursor})));
    assert_eq!(second["documents"].as_array().unwrap().len(), 3);
    let revoked_page = root.join("revoked-page.toml");
    std::fs::write(
        &revoked_page,
        text.replace(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
        ),
    )
    .unwrap();
    success(&revoked_page, &["writer", "commit"]);
    assert!(
        body(client.call("fetch", json!({"cursor":cursor})))["documents"]
            .as_array()
            .unwrap()
            .is_empty(),
        "each cursor page uses the new grants"
    );
    success(&renewed, &["writer", "commit"]);
    let split = body(client.call("fetch", json!({"source_id":"allowed","root_id":"split"})));
    let bytes: usize = split["documents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|d| d["records"].as_array().unwrap())
        .map(|r| r["text"].as_str().unwrap().len())
        .sum();
    assert!(bytes <= 65536);
    assert!(split["next_cursor"].is_string());
    assert!(split["metadata"]["omitted_bytes"].as_u64().unwrap() > 0);
    let next = body(client.call("fetch", json!({"cursor":split["next_cursor"]})));
    assert!(next["documents"][0]["records"].as_array().unwrap().len() <= 32);
    let mut joined = String::new();
    for page in [&split, &next] {
        for doc in page["documents"].as_array().unwrap() {
            for record in doc["records"].as_array().unwrap() {
                joined.push_str(record["text"].as_str().unwrap());
            }
        }
    }
    let mut next_cursor = next["next_cursor"].clone();
    let mut pages = 2;
    while next_cursor.is_string() {
        let page = body(client.call("fetch", json!({"cursor":next_cursor})));
        pages += 1;
        assert!(pages <= 16);
        for doc in page["documents"].as_array().unwrap() {
            for record in doc["records"].as_array().unwrap() {
                joined.push_str(record["text"].as_str().unwrap());
            }
        }
        next_cursor = page["next_cursor"].clone();
    }
    assert_eq!(joined, "αβγδ exactneedle ".repeat(20000));
    let bound = root.join("bounded.toml");
    std::fs::write(
        &bound,
        text.replace("nprobes = 1", "nprobes = 1\nfilter_count_max_rows = 1"),
    )
    .unwrap();
    error(
        Mcp::open(&bound).call("list_filters", json!({})),
        "scan_limit_exceeded",
    );
    let changed=body(client.call("fetch",json!({"source_id":hit["source_id"],"root_id":hit["root_id"],"window":{"record_id":hit["record_id"],"revision":"different","start":400000,"end":400001}})));
    assert_eq!(changed["document_changed"], true);
    assert!(changed["documents"].as_array().unwrap().is_empty());
    // Expiry is fixed across pages, and authentication rejects a forged payload.
    let (payload, issued) = cursor.rsplit_once('.').unwrap();
    assert_eq!(issued, cursor_signature(&config, payload).await);
    let mut expired: Value = serde_json::from_str(payload).unwrap();
    expired["expires"] = json!(0);
    let payload = expired.to_string();
    let signature = cursor_signature(&config, &payload).await;
    error(
        client.call("fetch", json!({"cursor":format!("{payload}.{signature}")})),
        "stale_cursor",
    );
    // Republish changed text, restart, then compare the old record revision and cursor.
    let mut documents: Value =
        serde_json::from_slice(&std::fs::read(root.join("documents.json")).unwrap()).unwrap();
    let changed_root = hit["root_id"].as_str().unwrap();
    let changed_text = "Changed Résumé exactneedle passage.";
    let document = documents["documents"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|d| d["id"] == changed_root)
        .unwrap();
    document["text"] = json!(changed_text);
    document["revision"] = json!("r2");
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&documents).unwrap(),
    )
    .unwrap();
    root.embedding
        .insert_both(changed_text, root.embedding.vector("fixture query"));
    let hidden_text = "HIDDEN_LENGTH_AND_TEXT ".repeat(1800);
    let restricted_doc = documents["documents"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|d| d["id"] == "restricted")
        .unwrap();
    restricted_doc["first_text"] = json!(hidden_text);
    restricted_doc["revision"] = json!("hidden-r2");
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&documents).unwrap(),
    )
    .unwrap();
    let vector = root.embedding.vector("fixture query");
    for chunk in fyrr_writer::chunk::chunks(&hidden_text) {
        root.embedding.insert_both(chunk, vector.clone());
    }
    sync_fixture(&config);
    success(&config, &["writer", "commit"]);
    let mut fresh = Mcp::open(&config);
    error(
        fresh.call("fetch", json!({"cursor":cursor})),
        "stale_cursor",
    );
    let changed = body(fresh.call(
        "fetch",
        json!({"source_id":hit["source_id"],"root_id":hit["root_id"],"window":window}),
    ));
    assert_eq!(changed["document_changed"], true);
    assert!(changed["documents"].as_array().unwrap().is_empty());
    let visible_record = &restricted["documents"][0]["records"][0];
    let visible_window=body(fresh.call("fetch",json!({"source_id":"allowed","root_id":"restricted","window":{"record_id":visible_record["record_id"],"revision":visible_record["revision"],"start":0,"end":visible_record["text"].as_str().unwrap().chars().count()}})));
    assert_eq!(visible_window["document_changed"], false);
    assert_eq!(
        visible_window["documents"][0]["records"][0], *visible_record,
        "hidden section length/change leaves the visible identity, revision and window unchanged"
    );
    // Another admitted subject cannot reuse the authenticated cursor.
    let fresh_split = body(fresh.call("fetch", json!({"source_id":"allowed","root_id":"split"})));
    let other = root.join("other.toml");
    std::fs::write(&other, text.replace("fixture-subject", "other-subject")).unwrap();
    let identity_only = success(&other, &["writer", "commit"]);
    assert_eq!(
        identity_only["publication_id"],
        fresh_split["metadata"]["publication_id"]
    );
    // The publication alone names the version, not also the Lance version of it.
    assert!(fresh_split["metadata"].get("content_version").is_none());
    error(
        Mcp::open(&other).call("fetch", json!({"cursor":fresh_split["next_cursor"]})),
        "stale_cursor",
    );
    drop(fresh);
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_every_admitted_result_and_error_rechecks_identity_on_storage() {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let (config, root, text) = fixture();
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
        ),
    )
    .unwrap();
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    for (name, args) in [
        ("fetch", json!({"source_id":"allowed","root_id":"r0"})),
        ("fetch", json!({"cursor":"invalid"})),
        ("list_filters", json!({})),
        ("aggregate", json!({"aggregations":[{"op":"count"}]})),
        ("search", json!({"order":"updated_at"})),
    ] {
        // The admission read is held while a whole `writer commit` runs; on a
        // loaded host that outlasts the default deadline of a call, which then
        // ends without the output recheck this test waits for (#399, N104).
        let mut args = args;
        args["deadline_ms"] = json!(fyrr_core::limits::mcp::MAX_DEADLINE_MS);
        success(&config, &["writer", "commit"]);
        let hold_background = Arc::new(AtomicBool::new(false));
        let (gate, background_gate) = super::corrections::RequestGate::new(|_, _, _| true);
        let background_thread = Arc::new(Mutex::new(None));
        let stop = Arc::new(AtomicBool::new(false));
        let armed = Arc::new(AtomicBool::new(false));
        let heads = Arc::new(AtomicUsize::new(0));
        let events = Arc::new(Mutex::new(Vec::new()));
        let hook: super::corrections::BoundaryHook = Arc::new({
            let (hold_background, background_thread) =
                (hold_background.clone(), background_thread.clone());
            let (armed, heads, events, revoked) = (
                armed.clone(),
                heads.clone(),
                events.clone(),
                revoked.clone(),
            );
            move |request, bytes, after| {
                if !request.starts_with("GET ") || !request.contains("/head.json ") {
                    return false;
                }
                let thread = std::thread::current().id();
                if !after && hold_background.swap(false, Ordering::SeqCst) {
                    *background_thread.lock().unwrap() = Some(thread);
                }
                if *background_thread.lock().unwrap() == Some(thread) {
                    if after {
                        background_gate(request, bytes, after);
                    }
                } else if armed.load(Ordering::SeqCst) {
                    if !after {
                        let phase = if heads.fetch_add(1, Ordering::SeqCst) == 0 {
                            "admission_start"
                        } else {
                            "output_start"
                        };
                        events.lock().unwrap().push((phase, None));
                    } else {
                        let split = bytes.windows(4).position(|v| v == b"\r\n\r\n").unwrap();
                        let head: Value = serde_json::from_slice(&bytes[split + 4..]).unwrap();
                        let admission = heads.load(Ordering::SeqCst) == 1;
                        let phase = if admission {
                            "admission_read"
                        } else {
                            "output_read"
                        };
                        events
                            .lock()
                            .unwrap()
                            .push((phase, Some(head["identity"].clone())));
                        if admission {
                            // Preserve the old admission response, but publish the
                            // real identity change before any output recheck starts.
                            success(&revoked, &["writer", "commit"]);
                            events.lock().unwrap().push(("revocation_committed", None));
                        }
                    }
                }
                false
            }
        });
        let (proxy, guard) = super::corrections::proxy_at_boundary(endpoint.clone(), stop, hook);
        let gate = gate;
        let proxied = root.join("proxy.toml");
        std::fs::write(
            &proxied,
            text.replace(&endpoint, &proxy)
                .replace("mirror_max_bytes = 16777216", "mirror_max_bytes = 0")
                .replace("[reader]", "[reader]\nversion_check_interval = '1s'"),
        )
        .unwrap();
        let mut client = Mcp::open(&proxied);
        // A global head-read countdown also counts warming/interval work.
        // Hold that checker separately so it cannot steal the request's fence.
        hold_background.store(true, Ordering::SeqCst);
        gate.entered();
        armed.store(true, Ordering::SeqCst);
        let response = client.call(name, args);
        let observed = events.lock().unwrap().clone();
        let position = |phase| {
            observed
                .iter()
                .position(|(event, _)| *event == phase)
                .unwrap()
        };
        assert_eq!(
            heads.load(Ordering::SeqCst),
            2,
            "admission and output must each recheck"
        );
        for pair in [
            ("admission_start", "admission_read"),
            ("admission_read", "revocation_committed"),
            ("revocation_committed", "output_start"),
            ("output_start", "output_read"),
        ] {
            assert!(
                position(pair.0) < position(pair.1),
                "identity phase order for {name}"
            );
        }
        let old = &observed[position("admission_read")].1;
        let new = &observed[position("output_read")].1;
        assert!(old.as_ref().is_some_and(Value::is_object));
        assert_ne!(
            old, new,
            "output must observe the published identity change"
        );
        #[allow(clippy::print_stderr)]
        {
            eprintln!(
                "identity_response_order tool={name} phases={:?} changed=true error={}",
                observed.iter().map(|(phase, _)| *phase).collect::<Vec<_>>(),
                response["isError"]
            );
        }
        error(response, "authorization_unavailable");
        drop(client);
        drop(gate);
        drop(guard);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn tools_agent_multiquery_text_and_fetch_list_on_storage() {
    let (config, root, text) = fixture();
    let mut client = Mcp::open(&config);
    let queries = ["fixture", "document 7", "authorized passage"];
    let individual: Vec<_> = queries
        .iter()
        .map(|query| {
            body(client.call(
                "search",
                json!({"query":query,"limit":4,"text_hits":1,"excerpt_chars":20}),
            ))
        })
        .collect();
    let mut expected = Vec::new();
    let mut seen = BTreeSet::new();
    for rank in 0..4 {
        for (query_index, result) in individual.iter().enumerate() {
            if let Some(hit) = result["hits"].get(rank) {
                let key = (hit["source_id"].clone(), hit["root_id"].clone());
                // JSON values are not ordered, use their canonical serialized keys.
                if seen.insert(key.0.to_string() + &key.1.to_string()) {
                    let mut hit = hit.clone();
                    hit["query_index"] = json!(query_index);
                    expected.push(hit);
                }
            }
        }
    }
    let batch = body(client.call(
        "search",
        json!({"queries":queries,"limit":4,"text_hits":1,"excerpt_chars":20}),
    ));
    assert_eq!(batch["hits"], json!(expected));
    assert_eq!(batch["metadata"]["degraded"], json!(["dense"]));
    let recent = body(client.call(
        "search",
        json!({"query":"fixture","order":"updated_at","limit":4,"text_hits":1}),
    ));
    for (rank, hit) in recent["hits"].as_array().unwrap().iter().enumerate() {
        assert_eq!(hit["excerpt"].is_object(), rank == 0);
    }
    let hit = &individual[0]["hits"][0];
    let excerpt = &hit["excerpt"];
    assert!(excerpt["text"].as_str().unwrap().chars().count() <= 20);
    let list = body(client.call("fetch",json!({"documents":[
        {"source_id":"allowed","root_id":"r7"},
        {"source_id":hit["source_id"],"root_id":hit["root_id"],"window":{
            "record_id":hit["record_id"],"revision":hit["revision"],"start":excerpt["start"],"end":excerpt["end"]}},
        {"source_id":"allowed","root_id":"r6"}
    ]})));
    assert_eq!(list["documents"][0]["root_id"], "r7");
    assert_eq!(list["documents"][1]["records"][0]["text"], excerpt["text"]);
    assert_eq!(list["documents"][1]["window"]["start"], excerpt["start"]);
    assert_eq!(list["documents"][2]["root_id"], "r6");
    assert_eq!(list["documents"][0]["document_changed"], false);
    let changed = body(client.call("fetch",json!({"documents":[
        {"source_id":"allowed","root_id":"r0","window":{"record_id":"r0:0","revision":"different","start":400000,"end":400001}},
        {"source_id":"allowed","root_id":"denied"},
        {"source_id":"allowed","root_id":"missing"},
        {"source_id":"allowed","root_id":"r1"}
    ]})));
    assert_eq!(changed["documents"].as_array().unwrap().len(), 2);
    assert_eq!(changed["documents"][0]["document_changed"], true);
    assert_eq!(changed["documents"][0]["records"], json!([]));
    assert_eq!(changed["documents"][1]["root_id"], "r1");
    assert!(!changed.to_string().contains("HIDDEN_LENGTH_AND_TEXT"));
    let mut denied = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"denied"}
        ]}),
    ));
    let mut unknown = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"missing"}
        ]}),
    ));
    denied["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("telemetry");
    unknown["metadata"]
        .as_object_mut()
        .unwrap()
        .remove("telemetry");
    assert_eq!(
        denied, unknown,
        "same fields and absence for denied and unknown documents"
    );
    // A reader whose file asks for another retrieval policy serves the
    // namespace with the policy it was created with.
    let other = root.join("other-retrieval.toml");
    std::fs::write(
        &other,
        text.replace(
            "name = \"dense-fixture\"",
            "name = \"dense-fixture\"\nretrieval = { dense_weight = 0.25, source_cap = 0 }",
        ),
    )
    .unwrap();
    let mut other_reader = Mcp::open(&other);
    let same = body(other_reader.call(
        "search",
        json!({"queries":queries,"limit":4,"text_hits":1,"excerpt_chars":20}),
    ));
    assert_eq!(same["hits"], batch["hits"]);
    drop(other_reader);
    for args in [
        json!({"query":"x","queries":["a","b"]}),
        json!({"queries":["a","b"],"limit":21}),
        json!({"query":"x","output":"metadata","text_hits":1}),
    ] {
        error(client.call("search", args), "invalid_argument");
    }
    error(client.call("fetch",json!({"documents":[{"source_id":"allowed","root_id":"r1"},{"source_id":"allowed","root_id":"r1"}]})),"invalid_argument");
    let page = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"split"},{"source_id":"allowed","root_id":"r1"}
        ]}),
    ));
    let cursor = page["next_cursor"].as_str().unwrap().to_owned();
    let initial: Value = serde_json::from_str(cursor.rsplit_once('.').unwrap().0).unwrap();
    let mut pages = vec![page];
    let mut next = json!(cursor);
    while next.is_string() {
        let page = body(client.call("fetch", json!({"cursor":next})));
        assert!(page["documents"].as_array().unwrap().len() <= 5);
        assert!(
            page["documents"]
                .as_array()
                .unwrap()
                .iter()
                .map(|d| d["records"].as_array().unwrap().len())
                .sum::<usize>()
                <= 32
        );
        assert!(
            page["documents"]
                .as_array()
                .unwrap()
                .iter()
                .flat_map(|d| d["records"].as_array().unwrap())
                .map(|r| r["text"].as_str().unwrap().len())
                .sum::<usize>()
                <= 65536
        );
        next = page["next_cursor"].clone();
        if let Some(cursor) = next.as_str() {
            let decoded: Value = serde_json::from_str(cursor.rsplit_once('.').unwrap().0).unwrap();
            for key in ["namespace", "subject", "content_version", "expires"] {
                assert_eq!(decoded[key], initial[key]);
            }
        }
        pages.push(page);
    }
    let whole = body(client.call("fetch", json!({"source_id":"allowed","root_id":"r1"})));
    assert_eq!(
        pages.last().unwrap()["documents"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["records"],
        whole["documents"][0]["records"]
    );
    let restored_split = pages
        .iter()
        .flat_map(|p| p["documents"].as_array().unwrap())
        .filter(|d| d["root_id"] == "split")
        .flat_map(|d| d["records"].as_array().unwrap())
        .map(|r| r["text"].as_str().unwrap())
        .collect::<String>();
    // Sentinel publishes a heading and a body section, both readable here.
    let expected_split = "αβγδ exactneedle ".repeat(20000);
    assert_eq!(restored_split.len(), expected_split.len());
    assert_eq!(
        digest(restored_split.as_bytes()),
        digest(expected_split.as_bytes())
    );
    let window_list = body(client.call(
        "fetch",
        json!({"documents":[
            {"source_id":"allowed","root_id":"split"},
            {"source_id":hit["source_id"],"root_id":hit["root_id"],"window":{
                "record_id":hit["record_id"],"revision":hit["revision"],
                "start":excerpt["start"],"end":excerpt["end"]}}
        ]}),
    ));
    assert!(window_list["next_cursor"].is_string());
    let mut next = window_list["next_cursor"].clone();
    let mut found_window = false;
    while next.is_string() {
        let continued = body(client.call("fetch", json!({"cursor":next})));
        for document in continued["documents"].as_array().unwrap() {
            if document["root_id"] == hit["root_id"] {
                assert_eq!(document["records"][0]["text"], excerpt["text"]);
                assert_eq!(document["window"]["start"], excerpt["start"]);
                assert_eq!(document["window"]["end"], excerpt["end"]);
                found_window = true;
            }
        }
        next = continued["next_cursor"].clone();
    }
    assert!(found_window, "continuation retains the per-document window");
    let other = root.join("other-list-subject.toml");
    std::fs::write(&other, text.replace("fixture-subject", "other-subject")).unwrap();
    let identity_only = success(&other, &["writer", "commit"]);
    assert_eq!(
        identity_only["publication_id"],
        pages[0]["metadata"]["publication_id"]
    );
    error(
        Mcp::open(&other).call("fetch", json!({"cursor":cursor})),
        "stale_cursor",
    );
    success(&config, &["writer", "commit"]);
    // Identity-only publications leave the content version and cursor valid,
    // but every remaining document is tested against the new grants.
    let revoked = root.join("list-revoked.toml");
    std::fs::write(
        &revoked,
        text.replace(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
        ),
    )
    .unwrap();
    success(&revoked, &["writer", "commit"]);
    assert_eq!(
        body(client.call("fetch", json!({"cursor":cursor})))["documents"],
        json!([])
    );
    success(&config, &["writer", "commit"]);
    let mut expired = initial;
    expired["expires"] = json!(0);
    let payload = expired.to_string();
    let signature = cursor_signature(&config, &payload).await;
    error(
        client.call("fetch", json!({"cursor":format!("{payload}.{signature}")})),
        "stale_cursor",
    );
    let mut tampered = cursor;
    tampered.replace_range(0..1, "!");
    error(
        client.call("fetch", json!({"cursor":tampered})),
        "stale_cursor",
    );
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "local storage locator index failure through MCP; scripts/ci"]
async fn tools_fetch_refuses_unreadable_locator_index_on_storage() {
    use lance::index::DatasetIndexExt;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let (config, root, text) = fixture();
    let control =
        body(Mcp::open(&config).call("fetch", json!({"source_id":"allowed","root_id":"r0"})));
    assert_eq!(control["documents"].as_array().unwrap().len(), 1);
    assert!(control.to_string().contains("fixture document 0"));
    let loaded = fyrr_core::config::load(&config).unwrap();
    let head = super::coordination::publication(&config).await.0;
    let dataset = fyrr_reader::storage::pinned(&loaded.config, &head)
        .await
        .unwrap();
    let indexes = dataset.load_indices().await.unwrap();
    let (_, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let bucket = std::env::var("FYRR_TEST_S3_BUCKET").unwrap_or_else(|_| "local".into());
    let encoded_ns = if Backend::selected() == Backend::S3 {
        ns.as_ref().replace('(', "%28").replace(')', "%29")
    } else {
        ns.to_string()
    };
    let prefixes: Vec<_> = indexes
        .iter()
        .filter(|index| index.name == "root_id_idx")
        .map(|index| {
            format!(
                "GET /{bucket}/{encoded_ns}/dataset.lance/_indices/{}/",
                index.uuid
            )
        })
        .collect();
    assert!(
        !prefixes.is_empty(),
        "fixture must have the root locator index"
    );
    let armed = Arc::new(AtomicBool::new(false));
    let enabled = armed.clone();
    let hits = Arc::new(AtomicUsize::new(0));
    let observed = hits.clone();
    let hook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        if !after
            && enabled.load(Ordering::SeqCst)
            && prefixes.iter().any(|prefix| request.starts_with(prefix))
        {
            observed.fetch_add(1, Ordering::SeqCst);
            return true;
        }
        false
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = super::corrections::proxy_at_boundary(
        endpoint.clone(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let proxied = root.join("unreadable-locator.toml");
    std::fs::write(
        &proxied,
        text.replace(&endpoint, &proxy).replace(
            &root.join("mirror").display().to_string(),
            &root.join("locator-mirror").display().to_string(),
        ),
    )
    .unwrap();
    // Armed before the reader opens: it copies the index in the background, which
    // may end before the fetch.
    armed.store(true, Ordering::SeqCst);
    let mut client = Mcp::open(&proxied);
    let result = client.call("fetch", json!({"source_id":"allowed","root_id":"r0"}));
    // Assert the public outcome first. A skipped lookup must fail here, not at
    // the baseline-only qualification that the intended index was actually read.
    error(result.clone(), "storage_unavailable");
    assert!(!result.to_string().contains("fixture document 0"));
    assert!(result["structuredContent"].get("documents").is_none());
    assert!(
        hits.load(Ordering::SeqCst) > 0,
        "baseline qualification: fetch reached the root locator index"
    );
}

/// A write-API namespace, with token positions when `positions`, and an HTTP
/// reader over it. `a` holds `alpha beta` adjacent, `b` reversed, `c` and `e`
/// apart, and `d` adjacent where the read key may not read it.
async fn phrase_fixture(positions: bool) -> (FixtureRoot, Writer, Reader) {
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "");
    if positions {
        let text = std::fs::read_to_string(&config).unwrap().replacen(
            "[namespace]\n",
            "[namespace]\nfts_positions = true\n",
            1,
        );
        std::fs::write(&config, text).unwrap();
    }
    embed(&root, &["alpha"]);
    let writer = Writer::start(&config, &root, address).await;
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
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": upserts}))
            .await,
        (200, json!({"upserted": 5, "deleted": 0}))
    );
    let reader = Reader::start_http(&config, &root).await;
    (root, writer, reader)
}

/// The `root_id`s of a `search` through `/mcp` as the read key, or its error
/// code, after asserting that the JSON `query` route answers the same.
async fn phrase_search(reader: &Reader, mut arguments: Value) -> Result<Vec<String>, String> {
    arguments["output"] = json!("metadata");
    let roots = |answer: &Value| -> Vec<String> {
        let hits = answer["hits"].as_array().unwrap();
        hits.iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect()
    };
    let key = secret(READ_KEY);
    let result = reader.call(&key, 1, "search", arguments.clone()).await;
    let mcp = match result["isError"].as_bool().unwrap() {
        false => Ok(roots(&result["structuredContent"])),
        true => Err(result["structuredContent"]["code"]
            .as_str()
            .unwrap()
            .to_owned()),
    };
    let (status, answer) = reader.post(key, "dense-fixture/query", &arguments).await;
    let query = match status {
        200 => Ok(roots(&answer)),
        _ => Err(answer["error"].as_str().unwrap().to_owned()),
    };
    assert_eq!(mcp, query, "{arguments}");
    mcp.map(|mut roots| {
        roots.sort();
        roots
    })
}

/// `search` takes the `phrase` of the JSON `query` route and answers as it
/// does, for a text and a vector ranking, on what the caller may read; a slop
/// above 0, a listing and a namespace without token positions are refused.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_search_requires_a_phrase_as_the_json_query_does_on_storage() {
    let (_root, _writer, reader) = phrase_fixture(true).await;
    let refused = Err("invalid_argument".to_owned());
    for ranking in [
        json!({"query": "alpha"}),
        json!({"vector": vector(7, 1024)}),
    ] {
        let with = |text: &str, slop: u32| {
            let mut arguments = ranking.clone();
            arguments["phrase"] = json!({"text": text, "slop": slop});
            arguments
        };
        let search = |arguments| phrase_search(&reader, arguments);
        assert_eq!(search(ranking.clone()).await.unwrap(), ["a", "b", "c", "e"]);
        assert_eq!(search(with("alpha beta", 0)).await.unwrap(), ["a"]);
        assert_eq!(search(with("beta alpha", 0)).await.unwrap(), ["b"]);
        assert!(
            search(with("beta gamma alpha", 0))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(search(with("alpha beta", 1)).await, refused);
    }
    let listing = json!({"order_by": [{"field": "root_id", "direction": "asc"}],
                         "phrase": {"text": "alpha beta"}});
    assert_eq!(phrase_search(&reader, listing).await, refused);

    let (_root, _writer, reader) = phrase_fixture(false).await;
    for ranking in [
        json!({"query": "alpha"}),
        json!({"vector": vector(0, 1024)}),
    ] {
        assert_eq!(
            phrase_search(&reader, ranking.clone()).await.unwrap().len(),
            4
        );
        let mut arguments = ranking;
        arguments["phrase"] = json!({"text": "alpha beta"});
        assert_eq!(phrase_search(&reader, arguments).await, refused);
    }
}

/// The `aggregate` tool counts as the JSON `aggregate` route does, for the
/// same key over the same publication: a root of two records counts once, a
/// document one of two keys may not read changes only the other key's counts,
/// an empty selection counts 0, and a selection past the row bound is `busy`.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_aggregate_counts_as_the_json_route_does_on_storage() {
    const ALLOW_KEY: usize = 46;
    const BOTH_KEY: usize = 47;
    let (config, root) = setup();
    let prefix = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let text = format!(
        "{prefix}\n[[sources]]\nid='allowed'\ntype='sentinel-docs'\npermissions='sync'\nintervals={{ permissions='30m' }}\n[sources.scope]\nfixture='{}'\n\
         [[identity.api_keys]]\nname='allow'\nkey={{env='FYRR_TEST_ALLOW_KEY'}}\nreaders=['grp:allow']\n\
         [[identity.api_keys]]\nname='both'\nkey={{env='FYRR_TEST_BOTH_KEY'}}\nreaders=['grp:allow','grp:deny']\n",
        root.join("documents.json").display()
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let documents: Vec<Value> = [
        ("o1", "web", "open", "grp:allow"),
        ("o2", "web", "open", "grp:allow"),
        ("c1", "web", "closed", "grp:allow"),
        ("o3", "api", "open", "grp:allow"),
        ("hidden", "web", "open", "grp:deny"),
    ]
    .into_iter()
    .map(|(id, project, status, reader)| {
        let (first, text) = (format!("heading of {id}"), format!("body of {id}"));
        for chunk in [&first, &text] {
            root.embedding.insert_both(chunk, vector.clone());
        }
        json!({"id": id, "first_text": first, "text": text, "readers": [reader],
               "title": id, "author": "Ada", "project": project, "status": status})
    })
    .collect();
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    // The writer binds each key to its readers with the key's secret.
    for command in ["keys", "commit"] {
        let output = super::coordination::host_command(&config)
            .args(["writer", command])
            .env("FYRR_TEST_ALLOW_KEY", secret(ALLOW_KEY))
            .env("FYRR_TEST_BOTH_KEY", secret(BOTH_KEY))
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    }
    let reader = Reader::start_http(&config, &root).await;
    // The groups `/mcp` answers `key`, after asserting that the JSON route answers the same.
    let groups = async |key: usize, arguments: Value| -> Value {
        let token = secret(key);
        let mcp = body(reader.call(&token, 1, "aggregate", arguments.clone()).await);
        let (status, json) = reader
            .post(&token, "dense-fixture/aggregate", &arguments)
            .await;
        assert_eq!(status, 200, "{arguments}");
        assert_eq!(mcp["groups"], json["groups"], "{arguments}");
        mcp["groups"].clone()
    };
    let count = json!([{"op": "count"}]);
    let web = json!({"field": "project", "op": "eq", "value": "web"});
    let open_web = json!({"and": [web, {"field": "status", "op": "eq", "value": "open"}]});
    for (key, open) in [(ALLOW_KEY, 2), (BOTH_KEY, 3)] {
        assert_eq!(
            groups(key, json!({"filter": open_web, "aggregations": count})).await,
            json!([{"key": [], "values": [open]}])
        );
        assert_eq!(
            groups(
                key,
                json!({"filter": web, "group_by": ["status"], "aggregations": count})
            )
            .await,
            json!([{"key": ["closed"], "values": [1]}, {"key": ["open"], "values": [open]}])
        );
        let none = json!({"field": "project", "op": "eq", "value": "none"});
        assert_eq!(
            groups(key, json!({"filter": none, "aggregations": count})).await,
            json!([{"key": [], "values": [0]}])
        );
    }
    let fetched = body(
        reader
            .call(
                &secret(ALLOW_KEY),
                2,
                "fetch",
                json!({"source_id": "allowed", "root_id": "o1"}),
            )
            .await,
    );
    assert_eq!(
        fetched["documents"][0]["records"].as_array().unwrap().len(),
        2
    );
    assert_eq!(
        groups(
            ALLOW_KEY,
            json!({"group_by": ["root_id"], "aggregations": count})
        )
        .await,
        json!([
            {"key": ["c1"], "values": [1]},
            {"key": ["o1"], "values": [1]},
            {"key": ["o2"], "values": [1]},
            {"key": ["o3"], "values": [1]},
        ])
    );
    error(
        reader
            .call(
                &secret(ALLOW_KEY),
                3,
                "aggregate",
                json!({"aggregations": []}),
            )
            .await,
        "invalid_argument",
    );

    let bound = root.join("bounded.toml");
    std::fs::write(
        &bound,
        text.replace("nprobes = 1", "nprobes = 1\nfilter_count_max_rows = 1"),
    )
    .unwrap();
    error(
        Mcp::open(&bound).call("aggregate", json!({"aggregations": count})),
        "scan_limit_exceeded",
    );
}

/// Whether a document, by number, is selected.
type Selects = fn(usize) -> bool;

/// `aggregate`, `list_filters` and a listing read under the permission
/// predicate alone: subjects that read 1, 10 and all of 100 documents, and one
/// that reads none, beside a document of a source with fixed readers, each count
/// and list exactly their own under wide and narrow filters, alone and side by
/// side; a text search between them still selects its rows, a subject whose
/// rights change reads under the new ones, and a right revoked while a count or
/// a listing reads refuses its answer.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn tools_counts_and_listings_hold_the_permission_predicate_of_each_subject_on_storage() {
    use super::corrections::{BoundaryHook, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    // A key per share of the documents, and the documents it reads. Document
    // 100 is of the source with fixed readers: no project, status or label.
    let reads: [(&str, Selects); 4] = [
        ("one", |n| n == 50),
        ("ten", |n| n % 10 == 0),
        ("all", |n| n < 100),
        ("none", |_| false),
    ];
    let variable = |name: &str| format!("FYRR_TEST_COUNT_{}", name.to_uppercase());
    let (config, root) = setup();
    let text = std::fs::read_to_string(&config).unwrap();
    let prefix = text.split("[[sources]]").next().unwrap().replace(
        "stdio_readers = [\"grp:allow\"]",
        "stdio_readers = [\"grp:ten\"]",
    );
    let mut text = format!(
        "{prefix}\n[[sources]]\nid='allowed'\ntype='sentinel-docs'\npermissions='sync'\nintervals={{ permissions='30m' }}\n[sources.scope]\nfixture='{}'\n\
         [[sources]]\nid='fixed'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:ten']\n[sources.scope]\npaths=['{}']\n",
        root.join("documents.json").display(),
        root.join("fixed").display()
    );
    std::fs::create_dir(root.join("fixed")).unwrap();
    std::fs::write(root.join("fixed/one.txt"), "fixture document 0").unwrap();
    for (name, _) in reads {
        text += &format!(
            "[[identity.api_keys]]\nname='{name}'\nkey={{env='{}'}}\nreaders=['grp:{name}']\n",
            variable(name)
        );
    }
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    let documents: Vec<Value> = (0..100)
        .map(|n| {
            let body = format!("body of {n}");
            root.embedding.insert_both(&body, vector.clone());
            let readers: Vec<String> = reads
                .iter()
                .filter(|(_, holds)| holds(n))
                .map(|(name, _)| format!("grp:{name}"))
                .collect();
            json!({"id": format!("d{n:02}"), "text": body, "readers": readers, "title": "t",
                   "author": "Ada", "updated_at": format!("2026-09-{:02}T12:00:00+00:00", 10 + n % 3),
                   "project": (n % 5 != 0).then_some("web"),
                   "status": if n % 4 == 0 {"open"} else {"closed"},
                   "labels": if n % 2 == 0 {vec!["even"]} else {vec![]}})
        })
        .collect();
    std::fs::write(
        root.join("documents.json"),
        serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    let key = |name: &str| secret(60 + reads.iter().position(|(key, _)| *key == name).unwrap());
    let writer = {
        let keys = reads.map(|(name, _)| (variable(name), key(name)));
        move |config: &Path, command: &str| {
            let output = super::coordination::host_command(config)
                .args(["writer", command])
                .envs(keys.clone())
                .output()
                .unwrap();
            assert!(output.status.success(), "{}", report(&output));
        }
    };
    writer(&config, "keys");
    writer(&config, "commit");

    // The key `all` keeps no right in `revoked`, which the writer publishes
    // when the armed observer sees a count or a listing read the rows.
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace("readers=['grp:all']", "readers=['grp:none']"),
    )
    .unwrap();
    let armed = Arc::new(AtomicBool::new(false));
    let hook: BoundaryHook = {
        let (armed, revoked, writer) = (armed.clone(), revoked.clone(), writer.clone());
        Arc::new(move |request, _, after| {
            if !after
                && request.starts_with("GET ")
                && request.contains("/dataset.lance/data/")
                && armed.swap(false, Ordering::SeqCst)
            {
                writer(&revoked, "commit");
                // Two version check intervals, after which every head read is newer.
                std::thread::sleep(std::time::Duration::from_secs(3));
            }
            false
        })
    };
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, observer) = proxy_at_boundary(endpoint.clone(), Arc::default(), hook);
    let proxied = root.join("proxied.toml");
    std::fs::write(
        &proxied,
        text.replace(&endpoint, &proxy)
            .replace("mirror_max_bytes = 16777216", "mirror_max_bytes = 0")
            .replace("[reader]", "[reader]\nversion_check_interval = '1s'"),
    )
    .unwrap();
    let reader = Reader::start_appended(&proxied, &root, |address, base| {
        format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nuser_requests_per_minute=100000\n")
    })
    .await;
    let count = json!([{"op": "count"}]);
    let by =
        |field: &str, op: &str, value: Value| json!({"field": field, "op": op, "value": value});
    // Every filter and the documents it selects; a null matches no comparison.
    let filters: [(Value, Selects); 9] = [
        (Value::Null, |_| true),
        (by("status", "eq", json!("open")), |n| n % 4 == 0 && n < 100),
        (by("status", "ne", json!("open")), |n| n % 4 != 0),
        (by("project", "eq", Value::Null), |n| n % 5 == 0),
        (by("project", "ne", json!("api")), |n| n % 5 != 0),
        (json!({"not": by("project", "eq", json!("web"))}), |_| false),
        (by("labels", "contains", json!("even")), |n| {
            n % 2 == 0 && n < 100
        }),
        (by("labels", "contains_none", json!(["even"])), |n| {
            n % 2 != 0 || n == 100
        }),
        (by("root_id", "eq", json!("d50")), |n| n == 50),
    ];
    let counted = async |name: &str, filter: &Value| -> Value {
        let mut arguments = json!({"aggregations": count});
        if !filter.is_null() {
            arguments["filter"] = filter.clone();
        }
        body(reader.call(&key(name), 1, "aggregate", arguments).await)["groups"][0]["values"][0]
            .clone()
    };
    for (filter, selects) in &filters {
        for (name, holds) in reads {
            let expected = (0..=100).filter(|n| holds(*n) && selects(*n)).count();
            assert_eq!(counted(name, filter).await, expected, "{name} {filter}");
        }
    }
    for (name, holds) in reads {
        let listed = body(reader.call(&key(name), 2, "list_filters", json!({})).await);
        let web = (0..=100).filter(|n| holds(*n) && n % 5 != 0).count();
        let expected = if web == 0 {
            json!([])
        } else {
            json!([{"value": "web", "count": web}])
        };
        assert_eq!(listed["projects"]["values"], expected, "{name}");
        // The rows of a `search` are still those of its caller.
        let searched = body(
            reader
                .call(
                    &key(name),
                    3,
                    "search",
                    json!({"order": "updated_at", "limit": 75, "output": "metadata"}),
                )
                .await,
        );
        let expected = (0..=100).filter(|n| holds(*n)).count().min(75);
        assert_eq!(
            searched["hits"].as_array().unwrap().len(),
            expected,
            "{name}"
        );
    }
    for _ in 0..8 {
        let (all, ten, one, none) = tokio::join!(
            counted("all", &Value::Null),
            counted("ten", &Value::Null),
            counted("one", &Value::Null),
            counted("none", &Value::Null),
        );
        assert_eq!([all, ten, one, none], [100, 11, 1, 0].map(Value::from));
    }

    // A listing names only its caller's documents, in order and page by page,
    // ties on the document key; a document has several rows. Document 100 has no
    // time and is last.
    let listed = async |name: &str, arguments: Value| -> Value {
        let mut arguments = arguments;
        arguments["output"] = json!("metadata");
        body(reader.call(&key(name), 5, "search", arguments).await)
    };
    let roots = |answer: &Value| -> Vec<String> {
        let hits = answer["hits"].as_array().unwrap().iter();
        hits.map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect()
    };
    let asc = |field: &str| json!({"field": field, "direction": "asc"});
    let by_key = json!([asc("source_id"), asc("root_id")]);
    let document = |n: usize| match n {
        100 => "one.txt".to_owned(),
        n => format!("d{n:02}"),
    };
    for (filter, selects) in &filters {
        for (name, holds) in reads {
            let mut expected: Vec<_> = (0..=100).filter(|n| holds(*n) && selects(*n)).collect();
            for (order, rank) in [
                (
                    json!({"order": "updated_at"}),
                    (|n| match n {
                        100 => (4, 100),
                        n => (3 - n % 3, n),
                    }) as fn(usize) -> (usize, usize),
                ),
                (json!({"order_by": [asc("root_id")]}), |n| (0, n)),
                (json!({"order_by": by_key}), |n| (0, n)),
            ] {
                expected.sort_by_key(|n| rank(*n));
                let expected: Vec<_> = expected.iter().map(|n| document(*n)).collect();
                let (mut paged, mut offset) = (Vec::new(), 0);
                loop {
                    let mut arguments = order.clone();
                    if !filter.is_null() {
                        arguments["filter"] = filter.clone();
                    }
                    arguments["limit"] = json!(40);
                    arguments["offset"] = json!(offset);
                    let answer = listed(name, arguments).await;
                    let page = roots(&answer);
                    if page.is_empty() {
                        // An empty page reports no work, whoever asks.
                        assert_eq!(
                            answer["metadata"]["telemetry"],
                            json!(fyrr_core::mcp::Telemetry::default()),
                            "{answer}"
                        );
                        break;
                    }
                    offset += page.len();
                    paged.extend(page);
                }
                assert_eq!(paged, expected, "{name} {filter} {order}");
            }
        }
    }
    let exported = async |name: &str| -> Vec<String> {
        let (mut seen, mut last) = (Vec::new(), Value::Null);
        loop {
            let mut arguments = json!({"order_by": by_key, "limit": 30});
            if !last.is_null() {
                let (source, root) = (&last["source_id"], &last["root_id"]);
                arguments["filter"] = json!({"or": [
                    by("source_id", "gt", source.clone()),
                    {"and": [by("source_id", "eq", source.clone()), by("root_id", "gt", root.clone())]},
                ]});
            }
            let answer = listed(name, arguments).await;
            let Some(end) = answer["hits"].as_array().unwrap().last() else {
                return seen;
            };
            last = end.clone();
            seen.extend(roots(&answer));
        }
    };
    for _ in 0..4 {
        let (all, ten, one, none) = tokio::join!(
            exported("all"),
            exported("ten"),
            exported("one"),
            exported("none")
        );
        for (seen, (name, holds)) in [one, ten, all, none].into_iter().zip(reads) {
            let expected: Vec<_> = (0..=100).filter(|n| holds(*n)).map(document).collect();
            assert_eq!(seen, expected, "{name}");
        }
    }

    // Over stdio a reader keeps the mask of its subject between requests; a
    // count or a listing under new rights leaves the next search to build the
    // new one.
    let mut client = Mcp::open(&config);
    let mut ask = |name: &str| -> Option<usize> {
        let response = match name {
            "aggregate" => client.call(name, json!({"aggregations": count})),
            "listing" => client.call(
                "search",
                json!({"order": "updated_at", "output": "metadata"}),
            ),
            _ => client.call(
                name,
                json!({"query": "body document", "limit": 50, "output": "metadata"}),
            ),
        };
        if response["isError"] == true {
            error(response, "authorization_unavailable");
            return None;
        }
        let answer = body(response);
        Some(match name {
            "aggregate" => {
                usize::try_from(answer["groups"][0]["values"][0].as_u64().unwrap()).unwrap()
            }
            _ => answer["hits"].as_array().unwrap().len(),
        })
    };
    assert_eq!(ask("aggregate"), Some(11));
    assert_eq!(ask("listing"), Some(11));
    assert_eq!(ask("search"), Some(11));
    let fewer = root.join("fewer.toml");
    std::fs::write(
        &fewer,
        text.replace(
            "stdio_readers = [\"grp:ten\"]",
            "stdio_readers = [\"grp:one\"]",
        ),
    )
    .unwrap();
    writer(&fewer, "commit");
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while ask("aggregate") != Some(1) {
        assert!(
            std::time::Instant::now() < until,
            "the rights never changed"
        );
    }
    assert_eq!(ask("listing"), Some(1));
    assert_eq!(ask("search"), Some(1));
    assert_eq!(ask("listing"), Some(1));
    assert_eq!(ask("aggregate"), Some(1));
    drop(client);

    let second = json!({"order_by": by_key, "offset": 40, "limit": 40, "deadline_ms": 120_000});
    assert_eq!(roots(&listed("all", second.clone()).await).len(), 40);
    armed.store(true, Ordering::SeqCst);
    error(
        reader.call(&key("all"), 6, "search", second.clone()).await,
        "authorization_unavailable",
    );
    assert!(!armed.load(Ordering::SeqCst), "the listing read no row");
    // The next page is read under the new rights, as is a page read again.
    for offset in [0, 40, 80] {
        let mut page = second.clone();
        page["offset"] = json!(offset);
        assert!(roots(&listed("all", page).await).is_empty(), "{offset}");
    }
    writer(&config, "commit");
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while counted("all", &Value::Null).await != 100 {
        assert!(
            std::time::Instant::now() < until,
            "the rights never returned"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    armed.store(true, Ordering::SeqCst);
    let refused = reqwest::Client::new()
        .post(format!(
            "{}/v1/namespaces/dense-fixture/aggregate",
            reader.base
        ))
        .bearer_auth(key("all"))
        .json(&json!({"aggregations": count, "deadline_ms": 120_000}))
        .send()
        .await
        .unwrap();
    assert!(!armed.load(Ordering::SeqCst), "the count read no row");
    let status = refused.status();
    let refused: Value = refused.json().await.unwrap();
    assert_eq!(
        refused,
        json!({"error": "authorization_unavailable"}),
        "{status}"
    );
    drop(reader);
    drop(observer);
}

/// Near words follow the caller's grant through `rebuild_admission`: the
/// reader's own test runs on two fixed sources, `docs` with `zezra` and
/// `abfyrr-state-x` with sixty earlier words one edit from `zebra`, as a key
/// granted both and as one granted `docs` alone.
#[tokio::test]
#[ignore = "real executable, reader libtest and local storage; scripts/ci"]
async fn tools_fuzzy_checks_follow_the_grant_on_storage() {
    const FULL_KEY: usize = 48;
    const PARTIAL_KEY: usize = 49;
    let (config, root) = setup();
    let prefix = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let source = |id: &str, readers: &str, fixture: &Path| {
        format!(
            "[[sources]]\nid='{id}'\ntype='sentinel-docs'\npermissions='fixed'\nreaders=[{readers}]\n[sources.scope]\nfixture='{}'\n",
            fixture.display()
        )
    };
    let (docs, other) = (root.join("docs.json"), root.join("other.json"));
    std::fs::write(
        &config,
        format!(
            "{prefix}\n{}{}[[identity.api_keys]]\nname='full'\nkey={{env='FYRR_TEST_FULL_KEY'}}\nreaders=['grp:docs','grp:other']\n\
             [[identity.api_keys]]\nname='partial'\nkey={{env='FYRR_TEST_PARTIAL_KEY'}}\nreaders=['grp:docs']\n",
            source("docs", "'grp:docs'", &docs),
            source("abfyrr-state-x", "'grp:other'", &other),
        ),
    )
    .unwrap();
    // Sixty words one edit from `zebra`, its first letter kept, that sort before `zezra`.
    let mut words = Vec::new();
    for position in 1..5 {
        for letter in 'a'..='y' {
            let mut word: Vec<char> = "zebra".chars().collect();
            word[position] = letter;
            let word: String = word.into_iter().collect();
            if word != "zebra" && word.as_str() < "zezra" && !words.contains(&word) {
                words.push(word);
            }
        }
    }
    words.truncate(60);
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("zebra", vector.clone());
    for (path, grant, texts) in [
        (&docs, "grp:docs", vec!["zezra".to_owned()]),
        (&other, "grp:other", words),
    ] {
        let documents: Vec<Value> = texts
            .iter()
            .map(|text| {
                root.embedding.insert_both(text, vector.clone());
                json!({"id": text, "text": text, "title": text, "author": "Ada", "readers": [grant]})
            })
            .collect();
        std::fs::write(
            path,
            serde_json::to_vec(&json!({"documents": documents, "cursor": "one"})).unwrap(),
        )
        .unwrap();
    }
    success(&config, &["writer", "namespace", "create"]);
    sync_fixture(&config);
    for command in ["keys", "commit"] {
        let output = super::coordination::host_command(&config)
            .args(["writer", command])
            .env("FYRR_TEST_FULL_KEY", secret(FULL_KEY))
            .env("FYRR_TEST_PARTIAL_KEY", secret(PARTIAL_KEY))
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    }
    let output = Command::new(std::env::var_os("FYRR_ROUTING_TEST_BINARY").unwrap())
        .args([
            "search::fts_partition_tests::fuzzy_checks_follow_the_grant_on_storage",
            "--exact",
            "--ignored",
            "--nocapture",
        ])
        .env("FYRR_TEST_FUZZY_CONFIG", &config)
        .env("FYRR_TEST_FUZZY_FULL", secret(FULL_KEY))
        .env("FYRR_TEST_FUZZY_PARTIAL", secret(PARTIAL_KEY))
        .output()
        .unwrap();
    let (stdout, stderr) = (
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed; 0 failed"), "{stdout}");
}
