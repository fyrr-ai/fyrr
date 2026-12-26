//! The provider host: the stored revisions it asks the worker for, from
//! published rows and from waiting envelopes that may change or be gone while
//! it reads, and the batches it prepares.
use super::*;

fn linear_fixture() -> (synthetic::Server, PathBuf, FixtureRoot) {
    let api = synthetic::Server::start("test_linear.py");
    let (worker, root) = setup_sized(Backend::Local, 0);
    let mut config = std::fs::read_to_string(&worker).unwrap();
    config.push_str(&format!(
        "\n[[sources]]\nid='linear'\ntype='linear'\n{}\n[sources.settings]\n\
         api_key={{env='FYRR_LINEAR_TEST'}}\napi_endpoint='{}'\n\
         [[sources.settings.profiles]]\nuser_id='alice'\napi_key={{env='FYRR_LINEAR_USER'}}\n\
         [sources.scope]\nteam_ids=['ENG']\n",
        synthetic::SYNC,
        api.endpoint
    ));
    std::fs::write(&worker, config).unwrap();
    command(&worker, &["writer", "namespace", "create"]);
    (api, worker, root)
}

fn linear_sync(worker: &Path, kind: &str) -> Command {
    let mut command = worker_command(worker);
    command
        .env("FYRR_LINEAR_TEST", "synthetic")
        .env("FYRR_LINEAR_USER", "personal")
        .args(["writer", "sync", "linear", "--kind", kind]);
    command
}

fn park_linear(
    api: &synthetic::Server,
    worker: &Path,
    kind: &str,
    count: usize,
) -> std::process::Child {
    api.call("hold", json!({}));
    let mut scan = linear_sync(worker, kind)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    wait_until(
        "Linear team lookup",
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(25),
        || {
            assert!(scan.try_wait().unwrap().is_none());
            (api.call("parked", json!({})) == count)
                .then_some(())
                .ok_or("running")
        },
    );
    scan
}

fn reads_linear_issue(worker: &Path) -> bool {
    let issue = "linear:issue:44444444-4444-4444-8444-444444444444";
    let request = json!({"source_id": "linear", "root_id": issue});
    let result = mcp::Mcp::open(worker).call("fetch", request);
    !mcp::body(result)["documents"]
        .as_array()
        .unwrap()
        .is_empty()
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_linear_rechecks_concurrent_first_reads_on_storage() {
    let (api, worker, root) = linear_fixture();
    let commit = committer_host(&worker, &root);
    // Keep an unrelated publication so the reader can fetch even on an empty scan.
    std::fs::write(root.join("sources/seed.txt"), "fixture document 0").unwrap();
    worker_sync(&worker, &["allowed"]);
    publish(&commit);
    directory::link_account(&worker, "linear", "profile:linear:alice").await;
    root.embedding.insert_both(
        "ENG-8 Replacement",
        root.embedding.vector("fixture document 0"),
    );

    let content = park_linear(&api, &worker, "content", 1);
    let permissions = park_linear(&api, &worker, "permissions", 2);
    synthetic::synced(&linear_sync(&worker, "members").output().unwrap());
    publish(&commit);
    api.call("reassign", json!({}));
    api.call("release", json!({}));
    let first = [content, permissions].map(|scan| scan.wait_with_output().unwrap());
    publish(&commit);
    let published = source_roots(&worker, "linear").await;
    let retry = ["content", "permissions"].map(|kind| linear_sync(&worker, kind).output().unwrap());
    publish(&commit);
    assert!(!reads_linear_issue(&worker));
    assert!(published.is_empty() && source_roots(&worker, "linear").await.is_empty());
    for output in first.into_iter().chain(retry) {
        let text = report(&output);
        assert_eq!(output.status.code(), Some(1), "{text}");
        assert!(text.contains("linear_team_ids_invalid"), "{text}");
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_linear_renews_rights_while_content_is_busy_on_storage() {
    let (api, worker, root) = linear_fixture();
    let commit = committer_host(&worker, &root);
    root.embedding
        .insert_both("ENG-8 Hledání", root.embedding.vector("fixture document 0"));
    api.call("grant", json!({}));
    let sync = |kind| linear_sync(&worker, kind).output().unwrap();
    for kind in ["content", "permissions", "members"] {
        synthetic::synced(&sync(kind));
    }
    publish(&commit);
    directory::link_account(&worker, "linear", "profile:linear:alice").await;
    assert!(reads_linear_issue(&worker));

    // Add a key and park the content worker before it has saved the binding.
    let config = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(&worker, config.replace("['ENG']", "['ENG','OPS']")).unwrap();
    api.call("revoke", json!({}));
    let content = park_linear(&api, &worker, "content", 1);
    api.call("reassign", json!({}));
    let conflict = sync("members");
    api.call("reassign", json!({"enabled":false}));
    let permissions = sync("permissions");
    let killed = Command::new("pkill")
        .args(["-KILL", "-P", &content.id().to_string()])
        .status()
        .unwrap();
    assert!(killed.success());
    assert!(!content.wait_with_output().unwrap().status.success());
    // The dead worker still owns its lease. Do not advance the clock.
    let members = sync("members");
    assert!(report(&conflict).contains("linear_team_ids_invalid"));
    assert_eq!(api.call("reads", json!({})), 0);
    synthetic::synced(&permissions);
    synthetic::synced(&members);
    publish(&commit);
    assert!(!reads_linear_issue(&worker));

    // A first listing can use the binding already durable on the busy cursor.
    std::fs::write(&worker, config).unwrap();
    synthetic::synced(&sync("reconcile"));
}

/// A team without issues has no document revision to pin its key. Each kind
/// must consult the binding another kind saved before requesting issues.
#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn incremental_linear_keeps_empty_team_bindings_across_kinds_on_storage() {
    for (first, later) in [
        ("reconcile", &["content"][..]),
        ("content", &["reconcile", "permissions", "members"][..]),
    ] {
        let (api, worker, root) = linear_fixture();
        let sync = |kind| linear_sync(&worker, kind).output().unwrap();
        synthetic::synced(&sync(first));
        publish(&committer_host(&worker, &root));
        api.call("reassign", json!({}));
        for kind in later {
            let output = sync(kind);
            let text = report(&output);
            assert_eq!(
                api.call("reads", json!({})),
                0,
                "{first} then {kind}: {text}"
            );
            assert_eq!(output.status.code(), Some(1), "{text}");
            assert!(text.contains("linear_team_ids_invalid"), "{text}");
        }
    }
}

/// A non-content batch is a header with no rows and may be as large as the
/// configured envelope: one members part (at most 256 users and groups) whose
/// groups list a thousand members each is a header of over 2 MiB, which both
/// the dry run and a prepared run, in real workers with the real Python host,
/// accept.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_large_members_snapshot_passes_dry_run_and_a_prepared_run_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let users: Vec<Value> = (0..50)
        .map(|n| {
            json!({
                "id": format!("user-{n:06}"),
                "email": format!("person.number.{n:06}@example.test"),
                "active": true,
            })
        })
        .collect();
    let groups: Vec<Value> = (0..150)
        .map(|group| {
            let members: Vec<String> = (0..1000)
                .map(|member| format!("usr:user-{:06}", group * 1000 + member))
                .collect();
            json!({"id": format!("group-{group:03}"), "members": members})
        })
        .collect();
    let part = json!({"users": users, "groups": groups, "last": true});
    assert!(
        part.to_string().len() > 2 << 20,
        "the header must exceed 2 MiB"
    );
    input(&root, json!({"epoch": 3, "members": [part]}));

    let dry = super::hosts::worker_command(&worker)
        .args([
            "writer",
            "sync",
            "--dry-run",
            "incremental",
            "--kind",
            "members",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&dry.stdout);
    assert!(
        dry.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert!(stdout.contains("users=50 groups=150"), "{stdout}");

    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let pending = envelopes(&worker).await;
    assert!(pending.iter().any(|(_, e)| matches!(
        &e.payload,
        EnvelopePayload::Members(p) if p.last
    )));
}

/// A prepared content run's provider asks the worker for stored revisions, in a
/// real worker with the real Python host, through both callbacks, and gets
/// answers: the second sync sees the revisions the first stored and published.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_provider_receives_stored_revisions_through_the_host_on_storage() {
    let (worker, commit, root) = fixture();
    let seen = || -> Value {
        serde_json::from_str(&std::fs::read_to_string(root.join("revisions-seen.json")).unwrap())
            .unwrap()
    };
    // More roots than one lookup message holds: the SDK splits the lookup, and
    // each part must stay within what the worker takes.
    let mut asked = vec![json!("a"), json!("b"), json!("missing")];
    asked.extend((0..257).map(|n| json!(format!("missing-{n}"))));
    let asked = Value::Array(asked);
    input(
        &root,
        json!({"epoch":1,"record_revisions":asked,"content":[[
            doc("a","r1","fixture document 0"),doc("b","r1","fixture document 1")
        ]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    assert_eq!(seen(), json!({"lookup": {}, "next": []}));
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"record_revisions":asked,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let second = seen();
    assert_eq!(second["lookup"], json!({"a": "r1", "b": "r1"}));
    let mut pages = second["next"].as_array().unwrap().clone();
    pages.sort_by_key(ToString::to_string);
    assert_eq!(pages, [json!(["a", "r1"]), json!(["b", "r1"])]);
}

/// A provider that catches a failed host revision callback still fails its read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_caught_revision_failure_fails_the_read_on_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let mut outcomes = Vec::new();
    for kind in [SyncKind::Permissions, SyncKind::Members] {
        for callback in ["lookup", "next"] {
            let (worker, commit, root) = fixture();
            publish_initial(&worker, &commit, &root);
            input(
                &root,
                json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
            );
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            let staged = envelopes(&worker).await.len();
            input(&root, json!({"epoch":3,"catch_revision_failure":callback}));
            let marker = root.join("revision-callback");
            let marker_hook = marker.clone();
            let faults = Arc::new(AtomicUsize::new(0));
            let hook_faults = faults.clone();
            // Arm only when the provider calls the revision view, after admission
            // and recovery reads. The view reads the published rows, and a pending
            // content envelope that the kind's scan did not keep.
            let hook: super::boundary::BoundaryHook = Arc::new(move |request, _, after| {
                if !after
                    && (request.starts_with("GET ") || request.starts_with("HEAD "))
                    && (request.contains("/envelopes/") || request.contains("/data/"))
                    && marker_hook.exists()
                {
                    hook_faults.fetch_add(1, Ordering::SeqCst);
                    true
                } else {
                    false
                }
            });
            let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
            let (proxy, guard) = super::boundary::proxy_at_boundary(
                endpoint.clone(),
                Arc::new(AtomicBool::new(false)),
                hook,
            );
            let proxied = root.join("callback-fault.toml");
            std::fs::write(
                &proxied,
                std::fs::read_to_string(&worker)
                    .unwrap()
                    .replace_exactly(&endpoint, &proxy, 1),
            )
            .unwrap();
            let output = super::hosts::worker_command(&proxied)
                .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
                .output()
                .unwrap();
            drop(guard);
            assert!(
                faults.load(Ordering::SeqCst) > 0,
                "fault was not exercised: {kind:?}/{callback}"
            );
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), "caught");
            let report: Value = serde_json::from_slice(&output.stdout).unwrap();
            let unstaged = envelopes(&worker).await.len() == staged;
            publish(&commit);
            outcomes.push(json!({"kind":kind,"callback":callback,"failed":!output.status.success(),"error":report["kinds"][0]["error"],"unstaged":unstaged}));
            // The failed view must not poison a later complete read.
            input(&root, json!({"epoch":4}));
            worker_sync(&worker, &["incremental", "--kind", kind.as_str()]);
            publish(&commit);
        }
    }
    for outcome in outcomes {
        assert_eq!(outcome["failed"], true, "{outcome}");
        assert_eq!(outcome["error"], "storage_unavailable", "{outcome}");
        assert_eq!(outcome["unstaged"], true, "{outcome}");
    }
}

/// A provider that asks for more roots than allowed, catches the refusal and
/// finishes still fails its read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_caught_refused_revision_request_fails_the_read_on_storage() {
    for kind in [SyncKind::Permissions, SyncKind::Members] {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        let staged = envelopes(&worker).await.len();
        input(
            &root,
            json!({"epoch":3,"catch_revision_failure":"lookup_many"}),
        );
        let output = super::hosts::worker_command(&worker)
            .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
            .output()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("revision-callback")).unwrap(),
            "caught",
            "{kind:?}"
        );
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(!output.status.success(), "{kind:?}: {report}");
        assert_eq!(report["kinds"][0]["error"], "host_callback_failed");
        assert_eq!(envelopes(&worker).await.len(), staged, "{kind:?}");
    }
}

/// A prepared content batch through the provider boundary: documents of many
/// sections with their own vectors and documents too large to keep. The rows
/// are prepared once checked, the large ones quarantined, the cursor moves on
/// and the rest is published with the vectors the source gave.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_batch_of_sections_with_vectors_and_oversized_documents_on_storage() {
    let (worker, commit, root) = fixture();
    let text = std::fs::read_to_string(&worker).unwrap();
    let text = text.replace_exactly(
        "[reader]",
        "[writer]\ndocument_max_bytes='64KiB'\n[reader]",
        1,
    );
    std::fs::write(&worker, text).unwrap();
    let (kept, sections) = (24, 8);
    let mut docs: Vec<Value> = (0..kept)
        .map(|d| {
            let texts: Vec<String> = (0..sections)
                .map(|s| format!("document {d} section {s}"))
                .collect();
            let vectors: Vec<Vec<f32>> = (0..sections)
                .map(|s| {
                    (0..1024)
                        .map(|i| (((d * sections + s) * 1024 + i) as f32).sin())
                        .collect()
                })
                .collect();
            let readers: Vec<[&str; 1]> = (0..sections).map(|_| ["grp:group"]).collect();
            json!({"id": format!("m{d}"), "revision": "r1", "texts": texts,
                   "vectors": vectors, "section_readers": readers})
        })
        .collect();
    docs.extend((0..2).map(|d| doc(&format!("q{d}"), "r1", &"x".repeat(70 * 1024))));
    input(&root, json!({"epoch":5,"content":[docs]}));
    // The same batch must fail before staging or acknowledging any vectors.
    let keywords = root.join("keywords.toml");
    let text = crate::common::without_embedding(&std::fs::read_to_string(&worker).unwrap());
    std::fs::write(
        &keywords,
        text.replace_exactly("dense-fixture", "keywords", 1),
    )
    .unwrap();
    command(&keywords, &["writer", "namespace", "create"]);
    let refused = worker_command(&keywords)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(1), "{}", report(&refused));
    let failure: Value = serde_json::from_slice(&refused.stdout).unwrap();
    assert_eq!(failure["error"], "namespace_has_no_vectors");
    assert!(String::from_utf8_lossy(&refused.stderr).contains("[embedding]"));
    assert!(
        cursor_of(&keywords, SyncKind::Content)
            .await
            .cursor
            .is_none()
    );
    assert!(envelopes(&keywords).await.is_empty());

    let output = super::hosts::worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    let stats = &result["kinds"][0]["stats"];
    assert_eq!(stats["upserts"], kept + 2, "{result}");
    assert_eq!(stats["sections"], kept * sections + 2, "{result}");
    assert_eq!(stats["quarantined"], 2, "{result}");
    assert_eq!(stats["cursor_advanced"], true, "{result}");
    // The vectors are the sections' own: none of them is embedded.
    assert_eq!(result["kinds"][0]["cache_misses"], 0, "{result}");
    assert_eq!(result["kinds"][0]["paid_calls"], 0, "{result}");
    publish(&commit);
    let served = source_roots(&commit, "incremental").await;
    for d in 0..kept {
        assert!(served.contains(&format!("m{d}")), "m{d}: {served:?}");
    }
    assert!(!served.iter().any(|id| id.starts_with('q')), "{served:?}");
}

/// Waits until the provider of the running worker `child` stops at its gate.
async fn gate_ready(root: &Path, child: &mut std::process::Child) {
    let ready = root.join("gate-ready");
    wait_until_async(
        "the provider stops at its gate",
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(25),
        async || {
            if ready.exists() {
                return Ok(());
            }
            match child.try_wait().unwrap() {
                Some(exit) => panic!("the worker ended early: {exit}"),
                None => Err("running"),
            }
        },
    )
    .await;
}

/// A content envelope that an earlier kind of the worker listed, and that is
/// gone when a later kind's provider asks for the revisions, is read from
/// storage as it is without the index: the read fails, nothing of it is handed
/// over, and the later kind's cursor moves to no position.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_gone_before_a_later_kind_reads_it_fails_that_kind_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    input(
        &root,
        json!({"epoch":2,"gate":"members","gate_revisions":["pending"],"content":[],
            "members":[{"users":[{"id":"u","email":"a@example.test","active":true}],"groups":[]}]}),
    );
    // The content kind lists the envelope; the members kind does not list.
    let mut child = worker_command(&worker)
        .args([
            "writer",
            "sync",
            "incremental",
            "--kind",
            "content",
            "--kind",
            "members",
            "--full",
        ])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate_ready(&root, &mut child).await;
    let (store, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    store.delete(&path).await.unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{report}");
    let members = report["kinds"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["kind"] == "members")
        .unwrap();
    assert_eq!(members["error"], "storage_unavailable", "{report}");
    assert!(!root.join("revisions-seen.json").exists(), "{report}");
    // The members read never completed: its cursor names no position.
    assert_eq!(cursor_of(&worker, SyncKind::Members).await.cursor, None);
}

/// A content envelope that this kind's scan listed, and that is gone when its
/// provider asks for the revisions, fails the read as its read from storage
/// does: nothing of it is handed over, and the next read, which no longer
/// lists it, asks the provider for that content again.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_gone_before_its_kind_reads_it_fails_that_kind_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let before = cursor_of(&worker, SyncKind::Content).await;
    input(
        &root,
        json!({"epoch":2,"gate":"content","gate_revisions":["pending"],"content":[]}),
    );
    let mut child = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate_ready(&root, &mut child).await;
    let (store, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    store.delete(&path).await.unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{report}");
    assert_eq!(
        report["kinds"][0]["error"], "storage_unavailable",
        "{report}"
    );
    assert!(!root.join("revisions-seen.json").exists(), "{report}");
    assert_eq!(
        cursor_of(&worker, SyncKind::Content).await.last,
        before.last
    );
}

/// The pending revisions read an envelope where they read it before: one that
/// is gone after the revisions were looked up, and before the next ones are
/// read, fails the read as it does without the index.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_gone_before_the_next_revisions_fails_that_kind_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let before = cursor_of(&worker, SyncKind::Content).await;
    input(
        &root,
        json!({"epoch":2,"gate_between":"content","gate_revisions":["pending"],"content":[]}),
    );
    let mut child = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate_ready(&root, &mut child).await;
    let (store, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    store.delete(&path).await.unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{report}");
    assert_eq!(
        report["kinds"][0]["error"], "storage_unavailable",
        "{report}"
    );
    assert!(!root.join("revisions-seen.json").exists(), "{report}");
    assert_eq!(
        cursor_of(&worker, SyncKind::Content).await.last,
        before.last
    );
}

/// With a row limit, the row budget reads the pending envelopes before the
/// provider starts. One replaced under its key after that, before the provider
/// looks its revisions up, is seen in its new version by the lookup and by the
/// next revisions alike, as it is without the index.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_replaced_after_the_row_budget_is_seen_as_replaced_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let text = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(
        &worker,
        text.replace_exactly("id='incremental'\n", "id='incremental'\nrow_error=100\n", 1),
    )
    .unwrap();
    input(
        &root,
        json!({"epoch":2,"gate":"content","gate_revisions":["pending"],"content":[]}),
    );
    let mut child = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate_ready(&root, &mut child).await;
    // The same envelope, its document at r3: another object under the key.
    let (store, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    let mut envelope: Value =
        serde_json::from_slice(&store.get(&path).await.unwrap().bytes().await.unwrap()).unwrap();
    for document in envelope["payload"]["documents"].as_array_mut().unwrap() {
        if document["root_id"] == "pending" {
            document["source_revision"] = json!("r3");
        }
    }
    store
        .put(&path, serde_json::to_vec(&envelope).unwrap().into())
        .await
        .unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(output.status.success(), "{report}");
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    assert_eq!(
        seen,
        json!({"lookup": {"pending": "r3"}, "next": [["pending", "r3"]]}),
        "{report}"
    );
}

/// With a row limit, the revisions are looked up (r2); then the pending envelope
/// is replaced under its key (r3), and deleted right after storage first
/// answers for it while the next revisions are read. That one answer is the
/// envelope's read, as without the index: the next revisions show r3, and the
/// read succeeds.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_replaced_then_gone_after_its_next_read_is_seen_as_read_on_storage()
{
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let text = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(
        &worker,
        text.replace_exactly("id='incremental'\n", "id='incremental'\nrow_error=100\n", 1),
    )
    .unwrap();
    input(
        &root,
        json!({"epoch":2,"gate_between":"content","gate_revisions":["pending"],"content":[]}),
    );
    let (retiring, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    let go = root.join("gate-go");
    let retiring_key = path.clone();
    let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = fired.clone();
    let hook: super::boundary::BoundaryHook = std::sync::Arc::new(move |request, _, after| {
        if after
            && go.exists()
            && request.contains(retiring_key.as_ref())
            && (request.starts_with("GET ") || request.starts_with("HEAD "))
            && !observed.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(retiring.delete(&retiring_key)).unwrap();
        }
        false
    });
    let (endpoint, _proxy) = super::boundary::proxy_at_boundary(
        "local-storage".into(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let proxied = super::boundary::proxied(&worker, &endpoint);
    let mut child = worker_command(&proxied)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate_ready(&root, &mut child).await;
    // The same envelope, its document at r3: another object under the key.
    let (store, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    let mut envelope: Value =
        serde_json::from_slice(&store.get(&path).await.unwrap().bytes().await.unwrap()).unwrap();
    for document in envelope["payload"]["documents"].as_array_mut().unwrap() {
        if document["root_id"] == "pending" {
            document["source_revision"] = json!("r3");
        }
    }
    store
        .put(&path, serde_json::to_vec(&envelope).unwrap().into())
        .await
        .unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
    assert!(output.status.success(), "{report}");
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    assert_eq!(
        seen,
        json!({"lookup": {"pending": "r2"}, "next": [["pending", "r3"]]}),
        "{report}"
    );
}

/// On S3, the waiting envelopes a content kind listed are read where they were
/// read before, each in one GET, and none in any other request: as many as
/// without the index (the scan, the row budget with a row limit, the summary
/// and the next revisions, once each). Every GET but the scan's carries the
/// listing's e-tag, and S3 answers it with 304.
#[tokio::test]
#[ignore = "real CLI and real S3; scripts/ci"]
async fn incremental_waiting_envelopes_are_read_conditionally_on_real_s3() {
    let (worker, _commit, root) = fixture_on(Backend::S3);
    for epoch in 1..=3u64 {
        input(
            &root,
            json!({"epoch":epoch,"content":[[doc(&format!("d{epoch}"),"r1",&format!("fixture document {epoch}"))]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
    }
    let waiting: BTreeSet<String> = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .map(|(path, _)| {
            fyrr_core::limits::digest(path.as_ref().as_bytes())
                .trim_start_matches("sha256:")
                .to_owned()
        })
        .collect();
    let k = waiting.len();
    assert_eq!(k, 3);
    let text = std::fs::read_to_string(&worker).unwrap();
    for (epoch, limit, reads) in [(10u64, None, 3), (11, Some(1000), 4)] {
        let config = root.join(format!("s3-reads-{epoch}.toml"));
        std::fs::write(
            &config,
            match limit {
                Some(limit) => text.replace_exactly(
                    "id='incremental'\n",
                    &format!("id='incremental'\nrow_error={limit}\n"),
                    1,
                ),
                None => text.clone(),
            },
        )
        .unwrap();
        input(
            &root,
            json!({"epoch":epoch,"record_revisions":["d1"],"content":[]}),
        );
        let log = root.join(format!("s3-reads-{epoch}.jsonl"));
        let output = worker_command(&config)
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
            .args(["writer", "sync", "incremental", "--kind", "content"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let records: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|r: &Value| waiting.contains(r["key_sha256"].as_str().unwrap()))
            .collect();
        let count = |method: &str, code: Option<&str>| {
            records
                .iter()
                .filter(|r| r["method"] == method && code.is_none_or(|c| r["error_code"] == c))
                .count()
        };
        let limit = format!("{limit:?}");
        assert_eq!(
            count("GET", None),
            reads * k,
            "GETs, row limit {limit}: {records:?}"
        );
        assert_eq!(
            count("HEAD", None),
            0,
            "HEADs, row limit {limit}: {records:?}"
        );
        assert_eq!(
            count("GET", Some("not_modified")),
            (reads - 1) * k,
            "304 answers, row limit {limit}: {records:?}"
        );
    }
}

/// On S3, an envelope that changes between the listing that shows it and the
/// read of it, then goes back to its first bytes, is seen as it is when its
/// revisions are asked for, as without the index: the kept body is the one its
/// read returned, so the e-tag the later GET asks with is that read's, which
/// the restored object no longer has.
///
/// Storage keeps the first bytes throughout. The proxy answers every plain GET
/// of the envelope (the reads that fill the index) with the changed bytes and
/// an e-tag of their own, as storage answers a read made while the object was
/// changed; the conditional GETs reach RustFS, which compares the e-tag they
/// ask with against the restored object. What is answered is decided per
/// request, on the proxy thread that carries it, so neither the order of the
/// worker's concurrent requests nor their timing plays a part.
#[tokio::test]
#[ignore = "real CLI and real S3; scripts/ci"]
async fn incremental_an_envelope_changed_and_restored_around_its_read_is_seen_restored_on_real_s3()
{
    use std::cell::Cell;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let (worker, _commit, root) = fixture_on(Backend::S3);
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let (store, _) =
        fyrr_storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config).unwrap();
    let original = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut changed: Value = serde_json::from_slice(&original).unwrap();
    for document in changed["payload"]["documents"].as_array_mut().unwrap() {
        if document["root_id"] == "pending" {
            document["source_revision"] = json!("r2x");
        }
    }
    let changed = serde_json::to_vec(&changed).unwrap();
    input(
        &root,
        json!({"epoch":2,"record_revisions":["pending"],"content":[]}),
    );
    thread_local! {
        /// Whether the request this proxy thread carries is a plain GET of the
        /// envelope.
        static PLAIN: Cell<bool> = const { Cell::new(false) };
    }
    // The request names the key percent-encoded: its file name is plain.
    let key = format!("/{}", path.filename().unwrap());
    let is_envelope = {
        let key = key.clone();
        move |request: &str| request.starts_with("GET ") && request.contains(&key)
    };
    let (plain, conditional) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (hook_plain, hook_conditional) = (plain.clone(), conditional.clone());
    let hook_is_envelope = is_envelope.clone();
    // Before a GET is sent: its headers say whether it asks with an e-tag.
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, headers, after| {
        if !after && hook_is_envelope(request) {
            let asks = String::from_utf8_lossy(headers)
                .to_ascii_lowercase()
                .contains("\r\nif-none-match:");
            if asks {
                hook_conditional.fetch_add(1, Ordering::SeqCst);
            } else {
                hook_plain.fetch_add(1, Ordering::SeqCst);
            }
            PLAIN.with(|plain| plain.set(!asks));
        }
        false
    });
    // Once it is answered, on the same thread: a plain read gets the changed
    // bytes, under an e-tag the restored object does not have.
    let transform: super::boundary::ResponseTransform = Arc::new(move |request, response| {
        if !is_envelope(request) || !PLAIN.with(|plain| plain.replace(false)) {
            return;
        }
        let text = String::from_utf8_lossy(response).into_owned();
        let (head, _) = text.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        let mut rewritten = String::new();
        for line in head.split("\r\n") {
            let name = line
                .split(':')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            match name.as_str() {
                "content-length" => {
                    rewritten.push_str(&format!("content-length: {}\r\n", changed.len()));
                }
                "etag" => rewritten.push_str("etag: \"changed-while-read\"\r\n"),
                _ => {
                    rewritten.push_str(line);
                    rewritten.push_str("\r\n");
                }
            }
        }
        rewritten.push_str("\r\n");
        let mut bytes = rewritten.into_bytes();
        bytes.extend_from_slice(&changed);
        *response = bytes;
    });
    let (endpoint, _proxy) = super::boundary::proxy_transform(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        transform,
        Some(hook),
    );
    let proxied = super::boundary::proxied(&worker, &endpoint);
    let output = worker_command(&proxied)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    // The index was filled from a changed read, and the revisions were asked
    // for with an e-tag: else the case shows nothing.
    assert!(plain.load(Ordering::SeqCst) >= 1);
    assert!(conditional.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        original,
        "storage keeps the first bytes"
    );
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    assert_eq!(
        seen,
        json!({"lookup": {"pending": "r2"}, "next": [["pending", "r2"]]})
    );
}
