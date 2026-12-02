//! Owned synthetic connector APIs: process lifetime, handshake and control.

use super::coordination::{command, committer_host, worker_command, worker_sync};
use super::incremental::publish;
use super::*;

/// The permission keys of a connector's `[[sources]]` entry.
pub(super) const FIXED: &str = "permissions='fixed'\nreaders=['grp:allow']";
pub(super) const SYNC: &str = "permissions='sync'\nintervals={ permissions='15m', members='15m' }";

pub(super) struct Server {
    child: std::process::Child,
    pub endpoint: String,
    pub connection: Value,
    http: reqwest::Client,
}

impl Server {
    pub fn start(script: &str) -> Self {
        let checkout = common::repo();
        let child = Command::new(checkout.join("connectors/.venv/bin/python"))
            .arg(checkout.join("connectors/tests").join(script))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("synthetic connector API; run scripts/doctor");
        // Own the child before parsing so a failed handshake also terminates it.
        let mut server = Self {
            child,
            endpoint: String::new(),
            connection: Value::Null,
            http: reqwest::Client::builder().no_proxy().build().unwrap(),
        };
        let mut line = String::new();
        BufReader::new(server.child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        server.connection = serde_json::from_str(&line).expect("synthetic API connection line");
        server.endpoint = server.connection["endpoint"].as_str().unwrap().into();
        server
    }

    pub fn call(&self, operation: &str, arguments: Value) -> Value {
        let output = Command::new("curl")
            .args([
                "-fsS",
                "--noproxy",
                "*",
                "-X",
                "POST",
                "-H",
                "Content-Type: application/json",
                "-d",
            ])
            .arg(arguments.to_string())
            .arg(format!("{}/fake/{operation}", self.endpoint))
            .output()
            .expect("synthetic API control");
        assert!(
            output.status.success(),
            "synthetic API {operation}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let body: Value = serde_json::from_slice(&output.stdout).unwrap();
        body.get("result").expect("synthetic API result").clone()
    }

    pub async fn call_async(&self, operation: &str, arguments: Value) -> Value {
        let response = self
            .http
            .post(format!("{}/fake/{operation}", self.endpoint))
            .json(&arguments)
            .send()
            .await
            .unwrap();
        let status = response.status();
        let body: Value = response.json().await.unwrap();
        assert!(status.is_success(), "synthetic API {operation}: {body}");
        body.get("result").expect("synthetic API result").clone()
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// The published dense fixture plus the connector source `source`; the worker's
/// and the committer's configuration. The dense baseline uses normal batching,
/// then both hosts take documents of at most 64 bytes and `rows_per_envelope`.
pub(super) fn connector_fixture(
    source: &str,
    rows_per_envelope: usize,
) -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, root) = setup();
    let append = |path: &Path, extra: &str| {
        let text = std::fs::read_to_string(path).unwrap();
        std::fs::write(path, format!("{text}\n{extra}\n")).unwrap();
    };
    append(&worker, source);
    command(&worker, &["writer", "namespace", "create"]);
    worker_sync(&worker, &["allowed", "denied", "--full"]);
    let commit = committer_host(&worker, &root);
    publish(&commit);
    for path in [&worker, &commit] {
        append(
            path,
            &format!(
                "[writer]\ndocument_max_bytes='64B'\n# fyrr-test-group-rows = {rows_per_envelope}"
            ),
        );
    }
    (worker, commit, root)
}

/// `fyrr writer sync` of the source `id`, with its credential in the environment.
pub(super) fn sync(worker: &Path, id: &str, credential: (&str, &str), args: &[&str]) -> Output {
    worker_command(worker)
        .env(credential.0, credential.1)
        .args(["writer", "sync", id])
        .args(args)
        .output()
        .unwrap()
}

/// The report of a `sync` that succeeded.
#[track_caller]
pub(super) fn synced(output: &Output) -> Value {
    assert!(output.status.success(), "{}", report(output));
    serde_json::from_slice(&output.stdout).expect("single JSON result")
}

/// The statistics of `kind` in a sync report.
#[track_caller]
pub(super) fn kind_stats<'a>(report: &'a Value, kind: &str) -> &'a Value {
    let kinds = report["kinds"].as_array().expect("report kinds");
    let found = kinds.iter().find(|item| item["kind"] == kind);
    &found.unwrap_or_else(|| panic!("no {kind} in {report}"))["stats"]
}
