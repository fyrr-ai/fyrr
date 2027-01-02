//! Provider-boundary compatibility through the real worker executable and local storage.
#![cfg(feature = "writer")]

use crate::common;

use common::{ReplaceExactly, Sandbox, embedding::Provider, wait_until};
use serde_json::json;
use std::path::{Path, PathBuf};

struct Fixture {
    sandbox: Sandbox,
    config: PathBuf,
    _embedding: Provider,
}

impl Fixture {
    fn new(provider: &str, mode: &str) -> Self {
        let sandbox = Sandbox::new("writer-provider");
        let embedding = Provider::start("BAAI/bge-m3", false);
        let documents = sandbox.input(
            "documents.json",
            &json!({"documents":[{"text":"fixture"}]}).to_string(),
        );
        let config = sandbox.input("fyrr.toml", &format!(
            "[namespace]\nname='driver-fixture'\n[storage]\nuri='file://{}'\n[embedding]\nendpoint='{}'\napi_key={{env='FYRR_TEST_SECRET'}}\nlocal_cache='{}'\nspend={{limit_microusd=1000,max_call_microusd=1}}\n[identity]\nstdio_user='fixture'\nhashing_key={{env='FYRR_TEST_SECRET'}}\nencryption_key={{env='FYRR_TEST_ENCRYPTION_KEY'}}\n[writer.commit]\ngroup_max_bytes='16MiB'\n[[sources]]\nid='fixture'\ntype='{provider}'\npermissions='fixed'\nreaders=['grp:fixture']\n[sources.settings]\nmode='{mode}'\n[sources.scope]\nfixture='{}'\n",
            sandbox.output().join("storage").display(), embedding.endpoint,
            sandbox.output().join("embeddings").display(), documents.display()
        ));
        let fixture = Self {
            sandbox,
            config,
            _embedding: embedding,
        };
        let output = fixture.run(&["writer", "namespace", "create"]);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        fixture
    }

    fn run(&self, args: &[&str]) -> std::process::Output {
        self.sandbox.configured(&self.config, args, &[])
    }

    fn failure_file(&self) -> PathBuf {
        self.sandbox
            .written_files()
            .into_iter()
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .as_encoded_bytes()
                    .starts_with(b"failure-")
            })
            .unwrap()
    }

    fn last_failure(&self) -> serde_json::Value {
        let status = self.run(&["writer", "status", "--sources", "--json"]);
        assert!(status.status.success(), "{:?}", common::text(&status));
        let report: serde_json::Value = serde_json::from_slice(&status.stdout).unwrap();
        report["sources"]["fixture"]["last_failure"].clone()
    }
}

#[test]
#[ignore = "real sync, commit and search on local storage; scripts/ci"]
fn embedding_refusals_isolate_documents_on_storage() {
    use std::sync::atomic::Ordering::SeqCst;
    let sandbox = Sandbox::new("embedding-refusals");
    let provider = Provider::start("BAAI/bge-m3", false);
    let limit = &provider.state.max_input_bytes;
    let notes = sandbox.output().join("my notes");
    std::fs::create_dir(&notes).unwrap();
    let config = sandbox.input("fyrr.toml", &format!(
        "[namespace]\nname='notes'\n[storage]\nuri='file://{}'\n[embedding]\nendpoint='{}'\nreader_live=true\napi_key={{env='FYRR_TEST_SECRET'}}\nspend={{limit_microusd=100,max_call_microusd=1}}\n[identity]\nstdio_user='fixture'\nstdio_readers=['grp:fixture']\nhashing_key={{env='FYRR_IDENTITY_KEY'}}\n[[sources]]\nid='notes'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:fixture']\n[sources.scope]\npaths=['{}']\n",
        sandbox.output().join("storage").display(), provider.endpoint, notes.display()
    ));
    let run = |args: &[&str]| {
        let out = sandbox.configured(&config, args, &[]);
        let (stdout, stderr) = common::text(&out);
        assert!(out.status.success(), "{args:?} {stdout} {stderr}");
        if args[0] == "writer" {
            for marker in ["private.txt", "PRIVATE_TEXT"] {
                assert!(!stdout.contains(marker) && !stderr.contains(marker));
            }
        }
        serde_json::from_slice::<serde_json::Value>(&out.stdout).unwrap()
    };
    let sync = &["writer", "sync"];
    let commit = &["writer", "commit"];
    run(&["writer", "namespace", "create"]);
    let failure =
        || run(&["writer", "status", "--sources"])["sources"]["notes"]["last_failure"].clone();
    assert!(failure().is_null());
    let original = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        original.replace("[[sources]]", "[[sources]]\nrow_error=2"),
    )
    .unwrap();
    limit.store(32, SeqCst);
    std::fs::write(notes.join("edit.txt"), "first").unwrap();
    std::fs::write(notes.join("private.txt"), "PRIVATE_TEXT".repeat(450)).unwrap();
    assert_eq!(run(sync)["stats"]["embedding_text_refused"], 1);
    run(commit);
    std::fs::write(notes.join("edit.txt"), "before").unwrap();
    std::fs::write(notes.join("gone.txt"), "gone").unwrap();
    assert_eq!(run(sync)["stats"]["embedding_text_refused"], 1);
    run(commit);
    std::fs::write(notes.join("private.txt"), "previous").unwrap();
    let out = sandbox.configured(&config, sync, &[]);
    let error: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(error["error"], "source_row_limit");
    assert_eq!(error["paid_calls"], 0);
    let failed = failure();
    assert_eq!(failed["code"], "source_row_limit", "{failed}");
    assert!(failed["cause"].is_null() && failed["retry_at"].is_null());
    assert!(
        failed["at"]
            .as_str()
            .unwrap()
            .parse::<chrono::DateTime<chrono::Utc>>()
            .is_ok()
    );
    std::fs::write(&config, original).unwrap();
    run(sync);
    assert!(failure().is_null());
    run(commit);
    std::fs::remove_file(notes.join("gone.txt")).unwrap();
    std::fs::write(notes.join("private.txt"), "PRIVATE_TEXT".repeat(500)).unwrap();
    std::fs::write(notes.join("edit.txt"), "after").unwrap();
    std::fs::write(notes.join("new.txt"), "new").unwrap();
    let before = provider.calls();
    let report = run(sync);
    assert_eq!(report["stats"]["embedding_text_refused"], 1);
    assert_eq!(report["stats"]["quarantined"], 1);
    assert_eq!(
        report["stats"]["quarantine_entries"],
        json!({"embedding_text_refused": 1})
    );
    assert_eq!(report["reserved_microusd"], provider.calls() - before);
    run(commit);
    assert_eq!(
        run(&["writer", "status"])["quarantine"]["embedding_text_refused"],
        3,
        "the two scans at the row limit and this scan"
    );
    let hits = run(&["reader", "search", "previous new after"]);
    let hits = hits["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 3);
    for text in ["previous", "after", "new"] {
        assert!(
            hits.iter().any(|hit| hit.to_string().contains(text)),
            "{hits:?}"
        );
    }
    let again = run(sync);
    assert_eq!(again["stats"]["embedding_text_refused"], 1);
    assert_eq!(again["paid_calls"], 0);
    run(commit);
    std::fs::write(notes.join("private.txt"), "PRIVATE_TEXT".repeat(501)).unwrap();
    let only = run(sync);
    assert_eq!(only["stats"]["upserts"], 1);
    assert_eq!(only["stats"]["embedding_text_refused"], 1);
    assert!(only["paid_calls"].as_u64().unwrap() > 0);
    run(commit);
    limit.store(8192, SeqCst);
    // The first record ends two bytes short of 16 KiB. Its midpoint
    // falls inside the first Hebrew character.
    let left = "ა".repeat(2730);
    let right = "א".repeat(4096);
    let mut vector = vec![0.0; 1024];
    vector[0] = 1.0;
    provider.insert_both(&left, vector.clone());
    vector[0] = 0.0;
    vector[1] = 1.0;
    provider.insert_both(&right, vector.clone());
    vector[0] = 1.0;
    provider.insert_both("meaning", vector);
    std::fs::write(
        notes.join("private.txt"),
        format!("{left}{right}ა אבג word"),
    )
    .unwrap();
    run(sync);
    run(commit);
    for (query, record) in [("meaning", "private.txt:0"), ("word", "private.txt:1")] {
        assert_eq!(
            run(&["reader", "search", query])["hits"][0]["record_id"],
            record
        );
    }
    // The service refuses a text of only white space. None reaches it: not as
    // the first or a middle chunk, nor as half of a chunk over its limit.
    let gap = "\n".repeat(35_000);
    std::fs::write(notes.join("gaps.txt"), format!("brew{gap}tea")).unwrap();
    std::fs::write(notes.join("late.txt"), format!("\u{feff}{gap}late")).unwrap();
    let gaps = run(sync);
    assert_eq!(gaps["stats"]["upserts"], 2);
    assert_eq!(gaps["stats"]["quarantined"], 0);
    run(commit);
    for (query, record) in [("tea", "gaps.txt:2"), ("late", "late.txt:2")] {
        assert_eq!(
            run(&["reader", "search", query])["hits"][0]["record_id"],
            record
        );
    }
    limit.store(1, SeqCst);
    std::fs::write(notes.join("new.txt"), "different").unwrap();
    let out = sandbox.configured(&config, sync, &[]);
    assert!(!out.status.success());
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["error"], "embedding_provider_refused");
    assert_eq!(report["paid_calls"], 2);
}

#[test]
#[ignore = "real worker and RustFS; scripts/ci"]
fn prepared_errors_preserve_batch_invalid_and_provider_failure_on_storage() {
    // The connector's own code is on stderr, and only when it is a listed one.
    let shown = "error: source fixture: content: provider_failure: github_rate_wait_budget";
    for (provider, mode, code, stderr) in [
        ("sentinel-review", "text-huge", "batch_invalid", ""),
        ("sentinel-failing", "raise", "provider_failure", ""),
        ("sentinel-failing", "raise-code", "provider_failure", shown),
    ] {
        let fixture = Fixture::new(provider, mode);
        let output = fixture.run(&["writer", "sync", "--kind", "content"]);
        assert_eq!(
            output.status.code(),
            Some(1),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let expected = format!(
            "{{\"kind\":\"content\",\"error\":\"{code}\",\"paid_calls\":0,\"provider_calls\":1,\"reserved_microusd\":1,\"source_id\":\"fixture\",\"failed\":true,\"kinds\":[{{\"kind\":\"content\",\"error\":\"{code}\",\"paid_calls\":0,\"provider_calls\":1,\"reserved_microusd\":1}}]}}\n"
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout),
            expected,
            "{provider}/{mode}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let errors = String::from_utf8_lossy(&output.stderr);
        let errors: Vec<_> = (errors.lines())
            .filter(|line| !line.starts_with("warning: "))
            .collect();
        assert_eq!(errors.join("\n"), stderr, "{mode}");
    }
}

#[tokio::test]
#[ignore = "real committer lease and RustFS; scripts/ci"]
async fn committer_busy_remains_closed_on_storage() {
    let fixture = Fixture::new("sentinel-failing", "raise");
    let loaded = fyrr_core::config::load(Path::new(&fixture.config)).unwrap();
    let lease = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config)
        .await
        .unwrap();
    let output = fixture.run(&["writer", "commit"]);
    lease.release().await.unwrap();
    assert_eq!(output.status.code(), Some(75));
    assert!(output.stdout.is_empty());
    assert!(String::from_utf8_lossy(&output.stderr).ends_with("error: committer_busy\n"));
}

#[tokio::test]
#[ignore = "real worker timeout, durable envelopes and cached vectors; scripts/ci"]
async fn prepared_timeout_names_flag_and_rerun_preserves_durable_work_on_storage() {
    use futures::TryStreamExt;
    use fyrr_core::connector::CursorState;
    use fyrr_storage::{namespace_store, read_contract};
    use std::time::Duration;

    let fixture = Fixture::new("sentinel-review", "timeout-resume");
    let output = fixture.run(&[
        "writer",
        "sync",
        "--full",
        "--kind",
        "content",
        "--timeout",
        // The provider yields one batch and then sleeps for 60 s. The batch
        // must be durable before the timeout fires; a worker start on a
        // loaded machine has taken more than 5 s.
        "30s",
    ]);
    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("timeout after 30000ms; increase --timeout"),
        "{stderr}"
    );
    assert!(output.stdout.is_empty());
    let config = fyrr_core::config::load(&fixture.config).unwrap().config;
    let (store, root) = namespace_store(&config).unwrap();
    let cursor: CursorState = read_contract(
        store.as_ref(),
        &root.clone().join("cursors").join("fixture-content.json"),
    )
    .await
    .unwrap();
    assert_eq!(cursor.cursor.as_deref(), Some("done"));
    let before: Vec<_> = store
        .list(Some(&root.clone().join("envelopes")))
        .try_collect()
        .await
        .unwrap();
    assert!(
        !before.is_empty(),
        "the timed-out worker left durable prepared work"
    );
    let requests = fixture._embedding.state.requests.lock().unwrap().len();
    assert!(requests > 0);
    let remaining = (cursor.lease.unwrap().expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
    let stored: serde_json::Value =
        serde_json::from_slice(&std::fs::read(fixture.failure_file()).unwrap()).unwrap();
    assert_eq!(stored["kind"], "content", "{stored}");
    assert_eq!(fixture.last_failure()["code"], "timed_out");
    let resumed = fixture.run(&["writer", "sync", "--kind", "content"]);
    assert!(
        resumed.status.success(),
        "{}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    assert!(fixture.last_failure().is_null());
    assert_eq!(
        fixture._embedding.state.requests.lock().unwrap().len(),
        requests
    );
    let after: Vec<_> = store
        .list(Some(&root.clone().join("envelopes")))
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        before.len(),
        after.len(),
        "resuming an advanced cursor does not duplicate envelopes"
    );
    // Force a replay from the beginning: existing vectors remain reusable.
    let text = std::fs::read_to_string(&fixture.config)
        .unwrap()
        .replace_exactly("mode='timeout-resume'", "mode='resume'", 1);
    std::fs::write(&fixture.config, text).unwrap();
    let replayed = fixture.run(&["writer", "sync", "--full", "--kind", "content"]);
    assert!(
        replayed.status.success(),
        "{}",
        String::from_utf8_lossy(&replayed.stderr)
    );
    assert_eq!(
        fixture._embedding.state.requests.lock().unwrap().len(),
        requests
    );
    let committed = fixture.run(&["writer", "commit"]);
    assert!(
        committed.status.success(),
        "{}",
        String::from_utf8_lossy(&committed.stderr)
    );
    let verified = fixture.run(&["writer", "verify"]);
    assert!(
        verified.status.success(),
        "{}",
        String::from_utf8_lossy(&verified.stderr)
    );
}

/// A failed worker as the service logged it: the service's clock at the
/// failure, when the service retries the source, the source, the closed
/// code its worker reported and why its provider host did not start, if that
/// was the failure.
struct Failure {
    at: chrono::DateTime<chrono::Utc>,
    retry_at: chrono::DateTime<chrono::Utc>,
    source: String,
    code: String,
    cause: Option<String>,
}

/// The service's failed workers so far, in the order it logged them. A line
/// without its end is still being written.
fn failures(log: &Path) -> Vec<Failure> {
    let field = |line: &str, key: &str| {
        let value = line
            .split_whitespace()
            .find_map(|field| field.strip_prefix(key))
            .unwrap_or_else(|| panic!("no {key} in {line:?}"));
        value.to_owned()
    };
    let time = |line: &str, key: &str| {
        chrono::DateTime::parse_from_rfc3339(&field(line, key))
            .unwrap()
            .with_timezone(&chrono::Utc)
    };
    std::fs::read_to_string(log)
        .unwrap()
        .split_inclusive('\n')
        .filter(|line| line.contains("writer_service event=worker_failed ") && line.ends_with('\n'))
        .map(|line| Failure {
            at: time(line, "at="),
            retry_at: time(line, "retry_at="),
            source: field(line, "source="),
            code: field(line, "code="),
            cause: line
                .split_whitespace()
                .find_map(|field| field.strip_prefix("cause="))
                .map(str::to_owned),
        })
        .collect()
}

/// Waits until `count` workers have failed, and returns the last of them.
fn wait_for_failures(log: &Path, count: usize) -> Failure {
    wait_until(&format!("worker {count} fails"), REAL_TIME, POLL, || {
        failures(log)
            .into_iter()
            .nth(count - 1)
            .ok_or_else(|| std::fs::read_to_string(log).unwrap())
    })
}

/// Moves the test clock to `time`, unless real time already passed it.
fn advance_to(time: chrono::DateTime<chrono::Utc>) {
    let step = (time - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    fyrr_core::clock::advance(step).unwrap();
}

/// Checks that failed worker `count` schedules its retry exactly `delay`
/// seconds later, and moves the test clock there.
fn hold_until_retry(count: usize, failure: &Failure, delay: i64) {
    assert_eq!(
        failure.retry_at - failure.at,
        chrono::TimeDelta::seconds(delay),
        "worker {count} retries after {delay} s"
    );
    // A retry that comes 10 s early or more gets 3 s of real time to fail. Its
    // logged time shows it, so a longer stop here does not fail a correct one.
    advance_to(failure.retry_at - chrono::TimeDelta::seconds(10));
    std::thread::sleep(std::time::Duration::from_secs(3));
    advance_to(failure.retry_at);
}

/// Holds failed worker `count` until its retry, and returns the retry's
/// failure. It must come at the retry time or up to 12 s later: the test may
/// stop for 10 s, and the worker runs for a moment.
fn retried_after(log: &Path, count: usize, failure: &Failure, delay: i64) -> Failure {
    hold_until_retry(count, failure, delay);
    let retry = wait_for_failures(log, count + 1);
    let late = retry.at - failure.retry_at;
    assert!(
        (chrono::TimeDelta::zero()..=chrono::TimeDelta::seconds(12)).contains(&late),
        "worker {} failed {late} after its retry at {}",
        count + 1,
        failure.retry_at
    );
    retry
}

/// The source's cursor of `kind` in the namespace's storage, once a worker has
/// saved one.
fn saved_cursor(storage: &Path, kind: &str) -> Option<serde_json::Value> {
    let cursor = format!("cursors/fixture-{kind}.json");
    let mut stack = vec![storage.to_owned()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(dir).unwrap().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.ends_with(&cursor) {
                return Some(serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap());
            }
        }
    }
    None
}

/// How long, in real time, a test waits for a worker, and how often it looks.
const REAL_TIME: std::time::Duration = std::time::Duration::from_secs(120);
const POLL: std::time::Duration = std::time::Duration::from_millis(200);

/// A running writer service, stopped when dropped, also when a check fails.
struct Service(std::process::Child);
impl Drop for Service {
    fn drop(&mut self) {
        // SIGTERM lets the service stop its workers.
        let _ = std::process::Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status();
        let _ = self.0.wait();
    }
}

/// The service's commits that published so far.
fn publications(log: &Path) -> usize {
    std::fs::read_to_string(log)
        .unwrap()
        .matches("writer_service event=published")
        .count()
}

#[test]
#[ignore = "real service, workers and local storage; scripts/ci"]
fn a_failing_source_is_retried_with_growing_delays_and_a_success_resets_them() {
    let fixture = Fixture::new("sentinel-failing", "heal-once");
    // A healthy source of the namespace, whose changes publish a new head.
    let docs = |revision: &str| {
        fixture.sandbox.input(
            "docs.json",
            &json!({"cursor": revision, "documents": [{
                "id": "doc", "title": "doc", "author": "author", "revision": revision,
                "text": format!("text {revision}"), "readers": ["grp:fixture"],
            }]})
            .to_string(),
        )
    };
    let docs_path = docs("r1");
    let text = std::fs::read_to_string(&fixture.config)
        .unwrap()
        .replace_exactly(
            "[sources.settings]",
            "[sources.intervals]\ncontent='10m'\nreconcile='10m'\n[sources.settings]",
            1,
        )
        .replace_exactly("[[sources]]", "coalescing_timer='1s'\n[[sources]]", 1)
        + &format!(
            "[[sources]]\nid='other'\ntype='sentinel-docs'\npermissions='fixed'\nreaders=['grp:fixture']\n[sources.settings]\n[sources.scope]\nfixture='{}'\n",
            docs_path.display()
        );
    std::fs::write(&fixture.config, text).unwrap();
    // Publish and maintain the namespace first, so the service finds nothing
    // to publish at its start.
    for args in [
        &["writer", "sync", "other"][..],
        &["writer", "commit"][..],
        &["writer", "maintain"][..],
    ] {
        let output = fixture.run(args);
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }
    let log = fixture.sandbox.output().join("service.log");
    let _service = Service(
        fixture
            .sandbox
            .configured_command(&fixture.config, ["writer", "serve", "--jobs", "1"])
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    // The first worker starts at once and fails. The service logs when it
    // retries each failure: 60 s later, then 120 s, then 240 s.
    let failed = wait_for_failures(&log, 1);
    // The source and the code its worker reported, as every failure logs them.
    assert_eq!(
        (failed.source.as_str(), failed.code.as_str()),
        ("fixture", "provider_failure")
    );
    let failed = retried_after(&log, 1, &failed, 60);
    // Another source publishes a new head while the failing one waits: that
    // does not make it due, so no worker fails before the retry the service
    // logged, which `retried_after` checks.
    let published = publications(&log);
    docs("r2");
    let output = fixture.run(&["writer", "sync", "other", "--full"]);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    wait_until("the other source publishes", REAL_TIME, POLL, || {
        let now = publications(&log);
        (now > published).then_some(()).ok_or(now)
    });
    std::thread::sleep(std::time::Duration::from_secs(3));
    assert_eq!(failures(&log).len(), 2, "a new head made the source due");
    let failed = retried_after(&log, 2, &failed, 120);
    // The source recovers for one worker only: the provider succeeds in the
    // run that removes this file, and fails in every other.
    fixture.sandbox.input("heal", "");
    hold_until_retry(3, &failed, 240);
    let storage = fixture.sandbox.output().join("storage");
    let cursor = || saved_cursor(&storage, "content").unwrap_or_default();
    wait_until("the recovered source runs", REAL_TIME, POLL, || {
        let saved = cursor();
        (saved["cursor"] == "printed").then_some(()).ok_or(saved)
    });
    // The cursor moves with each page, before the worker records the read as
    // complete. A clock step past the lease's expiry in between would lose
    // the lease and fail the read, so the clock moves only after the release.
    wait_until("the recovered read ends", REAL_TIME, POLL, || {
        let expires: chrono::DateTime<chrono::Utc> =
            serde_json::from_value(cursor()["lease"]["expires_at"].clone()).unwrap();
        (expires <= fyrr_core::clock::now())
            .then_some(())
            .ok_or(expires)
    });
    assert_eq!(failures(&log).len(), 3, "a recovered source failed");
    let read_at: chrono::DateTime<chrono::Utc> =
        serde_json::from_value(cursor()["updated_at"].clone()).unwrap();
    assert!(
        read_at >= failed.retry_at,
        "the source recovered at {read_at}, before its retry at {}",
        failed.retry_at
    );
    // The success reset the delay: when the source fails again after its
    // interval, the retry waits 60 s, not 480 s, and grows from there.
    fyrr_core::clock::advance(std::time::Duration::from_secs(11 * 60)).unwrap();
    let failed = wait_for_failures(&log, 4);
    let failed = retried_after(&log, 4, &failed, 60);
    retried_after(&log, 5, &failed, 120);
    let failures = failures(&log);
    assert!(
        failures
            .iter()
            .all(|failure| failure.source == "fixture" && failure.code == "provider_failure"),
        "{:?}",
        failures
            .iter()
            .map(|failure| (&failure.source, &failure.code))
            .collect::<Vec<_>>()
    );
}

/// A worker that ends without a report in a source's content leaves the
/// permissions, which come after it, unread: a worker of their own reads them,
/// for `writer sync` at once and in the service when it retries the source.
#[test]
#[ignore = "real service, workers and local storage; scripts/ci"]
fn permissions_are_read_when_the_worker_ends_in_the_content() {
    let fixture = Fixture::new("sentinel-review", "kill-worker");
    let text = std::fs::read_to_string(&fixture.config)
        .unwrap()
        .replace_exactly(
            "permissions='fixed'\nreaders=['grp:fixture']",
            "permissions='sync'\nintervals={ permissions='15m' }",
            1,
        );
    std::fs::write(&fixture.config, text).unwrap();
    let output = fixture.run(&["writer", "sync"]);
    assert_eq!(output.status.code(), Some(1));
    assert_eq!(
        String::from_utf8_lossy(&output.stderr),
        "error: worker_failure\n"
    );
    let printed = String::from_utf8_lossy(&output.stdout);
    let report: serde_json::Value = serde_json::from_str(&printed).expect(&printed);
    assert_eq!(report["kinds"].as_array().unwrap().len(), 1, "{printed}");
    assert_eq!(report["kinds"][0]["kind"], "permissions");
    assert_eq!(report["kinds"][0]["stats"]["cursor_advanced"], true);

    let permissions = fixture.run(&["writer", "sync", "--kind", "permissions"]);
    assert!(
        permissions.status.success(),
        "{:?}",
        common::text(&permissions)
    );
    assert_eq!(fixture.last_failure()["code"], "worker_failure");

    // In the service that worker is killed too, once: the whole source waits
    // for the lease of its read.
    fyrr_core::clock::advance(std::time::Duration::from_secs(16 * 60)).unwrap();
    fixture.sandbox.input("kill", "");
    let log = fixture.sandbox.output().join("service.log");
    let _service = Service(
        fixture
            .sandbox
            .configured_command(&fixture.config, ["writer", "serve", "--jobs", "1"])
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    let content = wait_for_failures(&log, 1);
    assert_eq!(content.code, "worker_failure");
    let rights = retried_after(&log, 1, &content, 60);
    let content = retried_after(&log, 2, &rights, 60);
    hold_until_retry(3, &content, 120);
    let storage = fixture.sandbox.output().join("storage");
    wait_until("the permissions are read", REAL_TIME, POLL, || {
        let saved = saved_cursor(&storage, "permissions").unwrap_or_default();
        let at: chrono::DateTime<chrono::Utc> =
            serde_json::from_value(saved["updated_at"].clone()).unwrap();
        (at >= content.retry_at).then_some(()).ok_or(saved)
    });
    // Then the whole source, at once.
    let content = wait_for_failures(&log, 4);
    assert_eq!(
        content.retry_at - content.at,
        chrono::TimeDelta::seconds(240)
    );
}

/// A worker whose provider host cannot start logs why. The service starts with
/// the connectors' Python, which is gone when the failed source is retried.
#[test]
#[ignore = "real service, workers and local storage; scripts/ci"]
fn a_worker_whose_python_is_gone_logs_why_its_host_did_not_start() {
    let fixture = Fixture::new("sentinel-failing", "raise-code");
    let venv = fixture.sandbox.output().join("venv");
    std::os::unix::fs::symlink(common::repo().join("connectors/.venv"), &venv).unwrap();
    let log = fixture.sandbox.output().join("service.log");
    let service = Service(
        fixture
            .sandbox
            .configured_command(&fixture.config, ["writer", "serve", "--jobs", "1"])
            .env("VIRTUAL_ENV", &venv)
            .stdout(std::process::Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
    );
    let failed = wait_for_failures(&log, 1);
    assert_eq!(
        (failed.code.as_str(), failed.cause.as_deref()),
        ("provider_failure", Some("github_rate_wait_budget"))
    );
    std::fs::remove_file(&venv).unwrap();
    hold_until_retry(1, &failed, 60);
    let failed = wait_for_failures(&log, 2);
    // The local diagnostic is written off the scheduler thread.
    let reported = wait_until("status sees the retry", REAL_TIME, POLL, || {
        let latest = fixture.last_failure();
        (latest["at"] == json!(failed.at))
            .then(|| latest.clone())
            .ok_or(latest)
    });
    assert_eq!(
        reported,
        json!({"code":failed.code, "cause":failed.cause, "at":failed.at, "retry_at":failed.retry_at})
    );
    assert_eq!(
        (
            failed.source.as_str(),
            failed.code.as_str(),
            failed.cause.as_deref()
        ),
        ("fixture", "provider_invalid", Some("python_unavailable"))
    );

    drop(service);
    let path = fixture.failure_file();
    let corrupt = std::fs::read_to_string(&path).unwrap().replace_exactly(
        "python_unavailable",
        "python_unavailablf",
        1,
    );
    std::fs::write(path, corrupt).unwrap();
    let failure = fixture.last_failure();
    assert_eq!(failure["code"], "provider_invalid");
    assert!(failure["cause"].is_null(), "{failure}");
}
