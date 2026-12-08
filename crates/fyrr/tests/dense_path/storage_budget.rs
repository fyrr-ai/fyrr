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

#[path = "storage_budget/idle_writer.rs"]
mod idle_writer;
#[path = "storage_budget/prewarm.rs"]
mod prewarm;
#[path = "storage_budget/reader_requests.rs"]
mod reader_requests;
#[path = "storage_budget/vector_index_reads.rs"]
mod vector_index_reads;
#[path = "storage_budget/version_checks.rs"]
mod version_checks;
#[path = "storage_budget/writer_commands.rs"]
mod writer_commands;
#[path = "storage_budget/writer_service.rs"]
mod writer_service;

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
