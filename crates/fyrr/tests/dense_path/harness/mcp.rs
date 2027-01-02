//! An MCP stdio session with a reader, and the fixtures it reads.
use super::*;
use std::os::unix::fs::OpenOptionsExt;
use std::process::Child;
use std::sync::atomic::{AtomicU64, Ordering};

pub(crate) struct Mcp {
    child: Child,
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
        Self::spawn(
            Command::new(crate::common::binary())
                .arg("--config")
                .arg(config)
                .args(["reader", "serve"])
                .envs(env.iter().copied()),
            log,
        )
    }
    pub(crate) fn spawn(command: &mut Command, log: Option<&Path>) -> Self {
        let mut client = Self::connect(command, log);
        client.initialize("2025-03-26");
        client
    }
    pub(crate) fn initialize(&mut self, version: &str) -> Value {
        self.send(json!({"jsonrpc":"2.0","id":"ready","method":"initialize","params":{"protocolVersion":version,"capabilities":{},"clientInfo":{"name":"fyrr-tests","version":"1"}}}));
        let mut ready = self.read();
        assert_eq!(ready["id"], "ready");
        assert_eq!(ready["result"]["protocolVersion"], version);
        self.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        ready["result"].take()
    }
    pub(crate) fn connect(command: &mut Command, log: Option<&Path>) -> Self {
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
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(stderr))
            .spawn()
            .unwrap();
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
        Self {
            child,
            output,
            next: 0,
            stderr_log,
        }
    }
    pub(crate) fn send(&mut self, value: Value) {
        let input = self.child.stdin.as_mut().unwrap();
        writeln!(input, "{value}").unwrap();
        input.flush().unwrap();
    }
    pub(crate) fn read(&mut self) -> Value {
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
    pub(super) fn finish(mut self, signal: bool) {
        use std::time::Duration;
        if signal {
            self.signal("TERM");
        } else {
            self.child.stdin.take();
        }
        let status = wait_until(
            "MCP exit",
            Duration::from_secs(30),
            Duration::from_millis(50),
            || self.child.try_wait().unwrap().ok_or("still running"),
        );
        assert!(status.success(), "{status}");
    }
    pub(super) fn pid(&self) -> u32 {
        self.child.id()
    }
    pub(crate) fn call(&mut self, name: &str, args: Value) -> Value {
        self.next += 1;
        let id = self.next;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":"tools/call","params":{"name":name,"arguments":args}}));
        let response = self.read();
        assert_eq!(response["id"], id);
        response["result"].clone()
    }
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
    documents[1]["author"] = json!("é".repeat(512));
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
    let result = super::hosts::worker_command(config)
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
