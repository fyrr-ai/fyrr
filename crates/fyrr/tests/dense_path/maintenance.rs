//! Maintenance lifecycle proofs through independent CLI hosts and owned RustFS.
use super::coordination::{command, host_command, publication, worker_sync};
use super::corrections::proxied;
use super::incremental::{
    doc, envelopes, fixture, fixture_on, input, publish, publish_initial, rows, source_rows,
};
use super::*;
use object_store::ObjectStoreExt;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

#[path = "maintenance/idle.rs"]
mod idle;
#[path = "maintenance/turns.rs"]
mod turns;

pub(super) fn reader_config(worker: &Path, root: &Path, mode: &str) -> PathBuf {
    let host = root.join(format!("reader-{mode}"));
    std::fs::create_dir(&host).unwrap();
    let config = host.join("fyrr.toml");
    // `interval` is the shipped behavior; the others are test-only switches.
    let hook = if mode == "interval" {
        String::new()
    } else {
        format!("# fyrr-test-version-check = {mode}\n")
    };
    let text = std::fs::read_to_string(worker)
        .unwrap()
        .replace(
            "[reader]",
            &format!("{hook}[reader]\nversion_check_interval='100ms'\n"),
        )
        .replace(
            &root.join("mirror").display().to_string(),
            &host.join("mirror").display().to_string(),
        )
        .replace(
            &root.join("sources").display().to_string(),
            &host.join("no-worker-files").display().to_string(),
        )
        .replace(
            &root.join("input.json").display().to_string(),
            &host.join("no-worker-input").display().to_string(),
        );
    std::fs::write(&config, text).unwrap();
    config
}
fn replacement(id: &str, revision: &str, prior: &str, text: &str) -> Value {
    let mut value = doc(id, revision, text);
    value["expected_prior_revision"] = json!(prior);
    value
}
fn readable(result: &Value) -> bool {
    result["structuredContent"]["documents"]
        .as_array()
        .is_some_and(|d| !d.is_empty())
}

fn fetch(client: &mut tools::Mcp, root: &str) -> Value {
    client.call("fetch", json!({"source_id":"incremental","root_id":root}))
}

#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn maintenance_pending_revoke_purge_and_verify_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    std::fs::remove_file(root.join("sources/0.txt")).unwrap();
    worker_sync(&worker, &["allowed"]);
    publish(&commit);
    let (_, before) = publication(&commit).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let ds = fyrr_reader::storage::open_version(
        &fyrr_reader::storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        before.lance_version,
        None,
    )
    .await
    .unwrap();
    assert!(
        ds.manifest()
            .fragments
            .iter()
            .any(|f| f.deletion_file.is_some()),
        "fixture needs a partial-fragment delete; metadata={:?}",
        ds.manifest()
            .fragments
            .iter()
            .map(|f| (
                f.id,
                f.physical_rows,
                f.deletion_file.as_ref().map(|d| d.num_deleted_rows)
            ))
            .collect::<Vec<_>>()
    );
    let old_files: Vec<_> = ds
        .manifest()
        .fragments
        .iter()
        .flat_map(|f| f.files.iter().map(|f| format!("data/{}", f.path)))
        .collect();
    input(
        &root,
        json!({"epoch":2,"content":[[replacement("a","r2","r1","fixture document 2")]],"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    // Queue another revoke while a native maintenance transaction is already in flight.
    let versions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fired = Arc::new(AtomicBool::new(false));
    let observed = fired.clone();
    let writer_host = worker.clone();
    let input_root = root.to_path_buf();
    let hook: corrections::BoundaryHook = Arc::new(move |request, _, after| {
        if after
            && request.starts_with("PUT ")
            && request.contains("/_versions/")
            && versions.fetch_add(1, Ordering::SeqCst) >= 2
            && !observed.swap(true, Ordering::SeqCst)
        {
            input(
                &input_root,
                json!({"epoch":3,"permissions":[[{"id":"b","revision":"p3","readers":[]}]]}),
            );
            worker_sync(&writer_host, &["incremental", "--kind", "permissions"]);
        }
        false
    });
    let stop = Arc::new(AtomicBool::new(false));
    let (endpoint, thread) = corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        stop.clone(),
        hook,
    );
    let mut guard = thread;
    guard.resume = Arc::new(AtomicBool::new(true));
    let fault = proxied(&commit, &endpoint);
    let maintained = command(&fault, &["writer", "maintain"]);
    assert!(
        fired.load(Ordering::SeqCst),
        "mid-step revoke was actually queued"
    );
    drop(guard);
    assert!(
        maintained["compaction_steps"].as_u64().unwrap() > 0,
        "{maintained}"
    );
    let (head, after) = publication(&commit).await;
    assert!(after.sequence > before.sequence);
    let pending = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap();
    assert!(
        pending
            .iter()
            .any(|e| e.kind == fyrr_core::connector::SyncKind::Content),
        "maintenance must not drain content backlog"
    );
    assert!(
        !pending
            .iter()
            .any(|e| e.kind == fyrr_core::connector::SyncKind::Permissions)
    );
    let ds = fyrr_reader::storage::open_version(
        &fyrr_reader::storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        after.lance_version,
        None,
    )
    .await
    .unwrap();
    assert!(
        ds.manifest()
            .fragments
            .iter()
            .all(|f| f.deletion_file.is_none())
    );
    let rows = ds
        .scan()
        .filter("source_id = 'incremental' AND root_id = 'a'")
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    assert_eq!(
        rows.num_rows(),
        0,
        "revoked text is physically absent from the current version"
    );
    assert!(
        old_files
            .iter()
            .any(|p| !after.files.iter().any(|f| f.path == *p)),
        "compacted files are absent from the new inventory"
    );
    command(&commit, &["writer", "verify"]);
    let reader = reader_config(&worker, &root, "interval");
    let mut mcp = tools::Mcp::open(&reader);
    assert!(!readable(&fetch(&mut mcp, "a")));
    assert!(!readable(&fetch(&mut mcp, "b")));
    let healthy = mcp.call(
        "search",
        json!({"order":"updated_at","sources":["allowed"],"limit":10}),
    );
    assert_eq!(healthy["isError"], false, "{healthy}");
    assert!(
        !healthy["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    publish(&commit);
    assert_eq!(
        incremental::rows(&worker).await.num_rows(),
        0,
        "pending content doesn't refill purged revoked text"
    );
}

/// #884: another process whose clock is ahead takes the lease while a `writer maintain`
/// deletes old files, and publishes. The maintaining run has not noticed: its lease looks
/// live by its own clock. Before it deletes a publication manifest it reads the head in
/// storage, ends with `lease_lost`, and the new head's manifest stays; on main it deleted
/// that manifest and every command then failed with `storage_unavailable`.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_that_missed_a_takeover_keeps_the_new_head_manifest_on_storage() {
    use super::corrections::{RequestGate, proxy_at_boundary};
    use std::os::unix::fs::PermissionsExt;
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"content":[[replacement("a","r2","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    // Pending for the other process to publish.
    input(
        &root,
        json!({"epoch":3,"content":[[replacement("a","r3","r2","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (gate, hook) = RequestGate::new(|request, _, after| {
        after && request.starts_with("DELETE ") && request.contains("dataset.lance/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) =
        proxy_at_boundary(endpoint.clone(), Arc::new(AtomicBool::new(false)), hook);
    let lagging = commit.with_file_name("lagging.toml");
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&lagging, text.replace(&endpoint, &proxy)).unwrap();
    let maintaining = host_command(&lagging)
        .args(["writer", "maintain"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    // The other process's clock is past the maintaining run's lease.
    let shared = std::env::var_os("FYRR_TEST_CLOCK_FILE").unwrap();
    let offset: i64 = std::fs::read_to_string(shared)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let ahead = commit.with_file_name("clock-ahead");
    let skew = i64::try_from(fyrr_core::limits::LEASE_TTL.as_millis()).unwrap() + 1000;
    std::fs::write(&ahead, (offset + skew).to_string()).unwrap();
    std::fs::set_permissions(&ahead, std::fs::Permissions::from_mode(0o600)).unwrap();
    let taken = host_command(&commit)
        .args(["writer", "commit"])
        .env("FYRR_TEST_CLOCK_FILE", &ahead)
        .output()
        .unwrap();
    assert!(taken.status.success(), "{}", report(&taken));
    let (head, published) = publication(&commit).await;
    gate.release();
    let maintained = maintaining.wait_with_output().unwrap();
    assert!(!maintained.status.success(), "{}", report(&maintained));
    assert!(
        String::from_utf8_lossy(&maintained.stderr).contains("lease_lost"),
        "{}",
        report(&maintained)
    );
    // The head and its manifest are as the other process published them.
    assert_eq!(publication(&commit).await, (head, published));
    let status = run(&commit, &["writer", "status"]);
    assert!(status.status.success(), "{}", report(&status));
}

/// A namespace of connector sources is not restored: a sync or a copy
/// recovers it. The refusal writes nothing, not even the lease, and so does
/// the refusal of a copy whose configuration lists no source.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_restore_refuses_a_namespace_of_connector_sources_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let (_, first) = publication(&commit).await;
    input(
        &root,
        json!({"epoch":2,"content":[[replacement("a","r2","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    // A copy of a connector namespace, in a configuration that lists no source.
    let (local, _local_root) = setup_on(Backend::Local);
    command(&local, &["writer", "namespace", "create"]);
    let synced = run(&local, &["writer", "sync"]);
    assert!(synced.status.success(), "{}", report(&synced));
    publish(&local);
    let copy = super::namespace_copy::elsewhere(&local, "copy", None);
    let text = std::fs::read_to_string(&copy).unwrap();
    std::fs::write(&copy, &text[..text.find("[[sources]]").unwrap()]).unwrap();
    super::namespace_copy::copied(&local, &copy);
    let copied = publication(&copy).await.1.publication_id;
    let refused = async |config: &Path, target: &str| {
        let head = publication(config).await.0;
        let output = host_command(config)
            .args(["writer", "restore", target])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("restore_unsupported"), "{stderr}");
        assert_eq!(publication(config).await.0, head);
    };
    refused(&commit, &first.publication_id).await;
    refused(&copy, &copied).await;
    // Its cursors lost, in a configuration that lists no source.
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursors: Vec<_> =
        futures::TryStreamExt::try_collect(store.list(Some(&ns.clone().join("cursors"))))
            .await
            .unwrap();
    assert!(!cursors.is_empty());
    for cursor in cursors {
        store.delete(&cursor.location).await.unwrap();
    }
    let bare = commit.with_file_name("bare.toml");
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&bare, &text[..text.find("[[sources]]").unwrap()]).unwrap();
    refused(&bare, &first.publication_id).await;
}

/// A head whose publication manifest is gone (#884) stops every command;
/// `writer restore --missing-head` publishes the head's version again, in a namespace of
/// connector sources too, after the newest publication still in storage and with a
/// sequence above the missing one; the next commit takes the envelope of the missing one
/// again and skips it, as the version holds it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_restore_publishes_again_past_a_missing_head_manifest_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let (_, first) = publication(&commit).await;
    input(
        &root,
        json!({"epoch":2,"content":[[replacement("a","r2","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let (head, missing) = publication(&commit).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let manifest = &head.content.as_ref().unwrap().manifest;
    store
        .delete(&object_store::path::Path::from(format!("{ns}/{manifest}")))
        .await
        .unwrap();
    let status = run(&commit, &["writer", "status"]);
    assert!(!status.status.success());
    assert!(
        String::from_utf8_lossy(&status.stderr).contains("storage_unavailable"),
        "{}",
        report(&status)
    );

    let restored = command(&commit, &["writer", "restore", "--missing-head"]);
    assert_eq!(restored["restored"], true, "{restored}");
    assert_eq!(restored["after_publication"], first.publication_id.as_str());
    assert_eq!(
        restored["missing_publication"],
        missing.publication_id.as_str()
    );
    let (now, published) = publication(&commit).await;
    assert!(
        published.sequence > missing.sequence,
        "{}",
        published.sequence
    );
    // The version the missing publication held, no older one.
    assert_eq!(published.lance_version, missing.lance_version);
    assert_eq!(
        now.content.as_ref().unwrap().lance_version,
        missing.lance_version
    );
    assert_eq!(
        published.previous_publication_id.as_deref(),
        Some(first.publication_id.as_str())
    );
    // What only the missing publication took, the next commit takes again.
    assert!(
        !published
            .envelope_ids
            .iter()
            .any(|id| missing.envelope_ids.contains(id))
    );
    publish(&commit);
    let (_, again) = publication(&commit).await;
    assert!(
        missing
            .envelope_ids
            .iter()
            .all(|id| again.envelope_ids.contains(id)),
        "{:?} {:?}",
        missing.envelope_ids,
        again.envelope_ids
    );
    assert_eq!(command(&commit, &["writer", "verify"])["verified"], true);
    // A head whose manifest is there is left as it is.
    let head = publication(&commit).await.0;
    assert_eq!(
        command(&commit, &["writer", "restore", "--missing-head"])["restored"],
        false
    );
    assert_eq!(publication(&commit).await.0, head);
    assert_ne!(now, head);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_crash_boundaries_on_storage() {
    // Distinct storage boundaries of a native maintenance operation.
    let cases = [
        ("/_versions/", false),
        ("/publications/", false),
        ("/head.json", true),
    ];
    for (boundary, after) in cases {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        input(
            &root,
            json!({"epoch":2,"content":[[replacement("a","r2","r1","fixture document 2")]],"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
        );
        worker_sync(
            &worker,
            &["incremental", "--kind", "content", "--kind", "permissions"],
        );
        publish(&commit);
        let before = publication(&commit).await.1;
        let fired = Arc::new(AtomicBool::new(false));
        let resume = Arc::new(AtomicBool::new(false));
        let observed = fired.clone();
        let release = resume.clone();
        let minimum = before.sequence;
        let hook: corrections::BoundaryHook = Arc::new(move |request, body, response| {
            let content_change = boundary != "/head.json"
                || serde_json::from_slice::<Value>(body).is_ok_and(|v| {
                    v["content"]["sequence"]
                        .as_u64()
                        .is_some_and(|s| s > minimum)
                });
            let selected = request.starts_with("PUT ")
                && request.contains(boundary)
                && content_change
                && response == after
                && !observed.swap(true, Ordering::SeqCst);
            if selected {
                while !release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            selected
        });
        let stop = Arc::new(AtomicBool::new(false));
        let (endpoint, thread) = corrections::proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            stop.clone(),
            hook,
        );
        let mut guard = thread;
        guard.resume = resume.clone();
        let config = proxied(&commit, &endpoint);
        let args = ["writer", "maintain"];
        let mut process =
            coordination::CommitProcess::spawn_command(&config, &args, resume.clone());
        let started = Instant::now();
        while !fired.load(Ordering::SeqCst) {
            assert!(
                started.elapsed() < Duration::from_secs(90),
                "boundary {boundary}/{after} was not reached"
            );
            if process.child().try_wait().unwrap().is_some() {
                let output = process.finish();
                panic!(
                    "maintain {boundary}/{after} exited before boundary: status={}, stdout={}, stderr={}",
                    output.status,
                    String::from_utf8_lossy(&output.stdout),
                    String::from_utf8_lossy(&output.stderr),
                );
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        process.child().kill().unwrap();
        assert!(!process.finish().status.success());
        resume.store(true, Ordering::SeqCst);
        drop(guard);
        let (head, failed) = publication(&commit).await;
        assert_eq!(
            failed.sequence > before.sequence,
            boundary == "/head.json" && after
        );
        let remaining = (head.lease.unwrap().expires_at - fyrr_core::clock::now())
            .to_std()
            .unwrap_or_default();
        // The crashed holder is gone; advance its persisted lease deadline.
        fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
        // A different host recovers any orphan, then does the requested work.
        command(&commit, &args);
        assert_eq!(command(&commit, &["writer", "verify"])["verified"], true);
        let config = reader_config(&worker, &root, "interval");
        let mut mcp = tools::Mcp::open(&config);
        assert!(readable(&fetch(&mut mcp, "a")));
        assert!(
            !readable(&fetch(&mut mcp, "b")),
            "current revoke survives {boundary}/{after}"
        );
        let fixed = mcp.call(
            "search",
            json!({"order":"updated_at","sources":["allowed"],"limit":10}),
        );
        assert!(
            !fixed["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
}

async fn retirement_fixture() -> (PathBuf, PathBuf, FixtureRoot) {
    retirement_fixture_on(Backend::selected()).await
}

/// The incremental fixture with its two documents published and readable.
async fn retirement_fixture_on(backend: Backend) -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = fixture_on(backend);
    publish_initial(&worker, &commit, &root);
    assert_eq!(rows(&worker).await.num_rows(), 2);
    (worker, commit, root)
}

/// Every row the namespace holds of the source: content and state markers.
async fn held_rows(config: &Path) -> usize {
    source_rows(config, "incremental").await.num_rows()
        + source_rows(config, &fyrr_writer::apply::state_source("incremental"))
            .await
            .num_rows()
}

/// Retiring a source fences its further commits.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_retired_source_commits_are_fenced_on_storage() {
    let (worker, commit, root) = retirement_fixture().await;
    // An envelope that is pending when the source is retired.
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let pending = envelopes(&worker)
        .await
        .into_iter()
        .find_map(|(_, envelope)| match &envelope.payload {
            fyrr_core::envelope::EnvelopePayload::Content(payload)
                if envelope.source_id == "incremental"
                    && payload.documents.iter().any(|d| d.root_id == "c") =>
            {
                Some(envelope.envelope_id.clone())
            }
            _ => None,
        })
        .unwrap();

    let warned = |status: &Value| {
        status["warnings"]
            .as_array()
            .unwrap()
            .contains(&json!("retired_source_configured"))
    };
    assert!(!warned(&command(&commit, &["writer", "status"])));
    let retired = command(&commit, &["writer", "source", "retire", "incremental"]);
    assert_eq!(
        retired,
        json!({"source_id":"incremental","retired":true,"changed":true})
    );
    // The configuration still names the retired source: status says so.
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["retired_sources_configured"], json!(["incremental"]));
    assert!(warned(&status));
    let again = command(&commit, &["writer", "source", "retire", "incremental"]);
    assert_eq!(again["changed"], false, "retiring twice changes nothing");

    publish(&commit);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let taken = fyrr_writer::commit::taken(&loaded.config, &head)
        .await
        .unwrap();
    assert!(
        taken.open_rejections.contains(&pending),
        "the pending envelope is rejected"
    );
    assert_eq!(
        rows(&worker).await.num_rows(),
        2,
        "nothing of it was applied"
    );
    let refused = super::coordination::worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stdout).contains("source_retired"),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    // The other sources still sync and commit.
    let before = source_rows(&worker, "allowed").await.num_rows();
    std::fs::write(root.join("sources").join("new.txt"), "fixture document 9").unwrap();
    worker_sync(&worker, &["allowed"]);
    publish(&commit);
    assert_eq!(source_rows(&worker, "allowed").await.num_rows(), before + 1);
    // A mistyped ID takes no retirement entry.
    let unknown = host_command(&commit)
        .args(["writer", "source", "retire", "no-such-source"])
        .output()
        .unwrap();
    assert!(!unknown.status.success());
    assert!(String::from_utf8_lossy(&unknown.stderr).contains("source_unknown"));
}

/// The sources and directory whose snapshots the published identity is built from.
async fn identity_inputs(config: &Path) -> std::collections::BTreeSet<String> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(config).await.0;
    let identity: fyrr_core::identity::IdentityArtifact = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{namespace}/{}", head.identity.object)),
    )
    .await
    .unwrap();
    identity
        .inputs
        .into_iter()
        .flatten()
        .map(|input| input.id)
        .collect()
}

fn envelopes_of_incremental(
    all: Vec<(
        object_store::path::Path,
        fyrr_core::envelope::PreparedEnvelope,
    )>,
) -> usize {
    all.into_iter()
        .filter(|(_, envelope)| envelope.source_id == "incremental")
        .count()
}

/// Recovery starts from the serving head after an interrupted native delete.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_purge_killed_before_its_head_publication_converges_on_storage() {
    let (worker, commit, _root) = retirement_fixture().await;
    let before_version = publication(&worker).await.1.lance_version;
    let before_rows = held_rows(&worker).await;
    let stop = Arc::new(AtomicBool::new(false));
    let fired = Arc::new(AtomicBool::new(false));
    let resume = Arc::new(AtomicBool::new(false));
    let (hook_fired, hook_resume) = (fired.clone(), resume.clone());
    // The native delete has committed, but its head CAS has not reached S3.
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, body, response| {
        let publication = !response
            && request.starts_with("PUT ")
            && request.contains("/head.json ")
            && serde_json::from_slice::<Value>(body).is_ok_and(|head| {
                head["content"]["lance_version"]
                    .as_u64()
                    .is_some_and(|v| v > before_version)
            });
        let selected = publication && !hook_fired.swap(true, Ordering::SeqCst);
        if selected {
            while !hook_resume.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        selected
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, mut guard) =
        super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    guard.resume = resume.clone();
    let faulty = commit.parent().unwrap().join("fault.toml");
    // The crash victim uses the default TTL so it reaches the intended boundary.
    std::fs::write(
        &faulty,
        std::fs::read_to_string(&commit)
            .unwrap()
            .replace(&endpoint, &proxy),
    )
    .unwrap();
    let mut purge = super::coordination::CommitProcess::spawn_command(
        &faulty,
        &["writer", "source", "purge", "incremental", "--confirm"],
        resume.clone(),
    );
    let began = Instant::now();
    while !fired.load(Ordering::SeqCst) {
        assert!(
            began.elapsed() < Duration::from_secs(120),
            "native publication not reached"
        );
        if purge.child().try_wait().unwrap().is_some() {
            let ended = purge.finish();
            panic!(
                "the purge ended before publishing its native delete: {} {}",
                String::from_utf8_lossy(&ended.stdout),
                String::from_utf8_lossy(&ended.stderr)
            );
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    purge.child().kill().unwrap();
    assert!(!purge.finish().status.success());
    resume.store(true, Ordering::SeqCst);
    stop.store(true, Ordering::SeqCst);
    drop(guard);

    assert_eq!(
        held_rows(&worker).await,
        before_rows,
        "the serving head still pins the rows before the unpublished native delete"
    );
    assert!(
        envelopes_of_incremental(envelopes(&worker).await) > 0,
        "the cleanup had not happened"
    );
    assert!(!readable(&fetch(&mut tools::Mcp::open(&worker), "a")));
    // Wait for the recorded lease, including any renewal before the crash.
    let head = publication(&commit).await.0;
    let remaining = (head.lease.unwrap().expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    // The killed purge holder must expire before recovery takes ownership.
    fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
    let again = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(again["purged"], true);
    assert_eq!(again["rows"], before_rows);
    assert_eq!(held_rows(&worker).await, 0);
    assert_eq!(envelopes_of_incremental(envelopes(&worker).await), 0);
    assert!(!identity_inputs(&worker).await.contains("incremental"));
    command(&commit, &["writer", "verify"]);
}

#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror_on_real_s3() {
    maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror(Backend::S3).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror_on_local_storage() {
    maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror(Backend::Local).await;
}

async fn maintenance_reader_switch_keeps_inflight_pin_and_evicts_old_mirror(backend: Backend) {
    let (worker, commit, root) = fixture_on(backend);
    publish_initial(&worker, &commit, &root);
    let (old_head, old) = publication(&commit).await;
    let config = reader_config(&worker, &root, "held");
    input(
        &root,
        json!({"epoch":2,"content":[[replacement("a","r2","r1","fixture document 2"),replacement("b","r2","r1","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let (latest_head, latest) = publication(&commit).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut obsolete_hashes = std::collections::BTreeSet::new();
    for file in &old.files {
        if file.path.starts_with("data/") && !latest.files.iter().any(|f| f.path == file.path) {
            let bytes = store
                .get(&object_store::path::Path::from(format!(
                    "{ns}/dataset.lance/{}",
                    file.path
                )))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            obsolete_hashes.insert(digest(&bytes));
        }
    }
    let publications = root.join("mirror-publications.json");
    // The child uses the dispatcher completion hook to hold exactly the old
    // foreground pin; background S3 checks cannot steal that boundary.
    std::fs::write(
        &publications,
        serde_json::to_vec(&json!({
            "old": old_head, "latest": latest_head, "obsolete_hashes": obsolete_hashes
        }))
        .unwrap(),
    )
    .unwrap();
    let output = Command::new(
        std::env::var_os("FYRR_ROUTING_TEST_BINARY")
            .expect("reader libtest built for the real-S3 mirror proof"),
    )
    .arg("serve::tests::generations::generation_inflight_pin_and_mirror_eviction_on_real_s3")
    .args(["--exact", "--ignored", "--nocapture"])
    .env("FYRR_TEST_MIRROR_CONFIG", &config)
    .env("FYRR_TEST_MIRROR_PUBLICATIONS", &publications)
    .output()
    .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    std::fs::write(root.join("mirror-proof.log"), format!("{stdout}\n{stderr}")).unwrap();
    assert!(output.status.success(), "{stdout}\n{stderr}");
    assert!(stdout.contains("1 passed; 0 failed"));
}

/// Rewrite only test-clock observations. Preserve the real fixture's objects and payload bytes.
fn age_observations(request: &str, response: &mut Vec<u8>, expired: Option<&str>) {
    if !request.starts_with("GET ") {
        return;
    }
    super::corrections::rewrite_ok_body(response, |body| {
        let mut changed = false;
        if request.contains("/publications/") && !request.contains("list-type=") {
            if let Ok(mut value) = serde_json::from_slice::<Value>(body) {
                value["committed_at"] =
                    json!((fyrr_core::clock::now() - chrono::Duration::hours(25)).to_rfc3339());
                *body = serde_json::to_vec(&value).unwrap();
                changed = true;
            }
        } else if expired.is_some_and(|id| request.contains(id)) {
            if let Ok(mut value) = serde_json::from_slice::<Value>(body) {
                value["created_at"] =
                    json!((fyrr_core::clock::now() - chrono::Duration::days(4)).to_rfc3339());
                *body = serde_json::to_vec(&value).unwrap();
                changed = true;
            }
        } else if request.contains("list-type=")
            && let Ok(mut objects) = serde_json::from_slice::<
                Vec<fyrr_reader::storage::test_store::boundary::Metadata>,
            >(body)
        {
            for object in &mut objects {
                object.last_modified = "2010-01-01T00:00:00Z".parse().unwrap();
            }
            *body = serde_json::to_vec(&objects).unwrap();
            changed = true;
        } else if request.contains("list-type=")
            && let Ok(mut text) = String::from_utf8(body.clone())
        {
            let mut from = 0;
            while let Some(start) = text[from..].find("<LastModified>") {
                let start = from + start + 14;
                let end = text[start..].find("</LastModified>").unwrap() + start;
                text.replace_range(start..end, "2010-01-01T00:00:00Z");
                from = start + 20;
                changed = true;
            }
            *body = text.into_bytes();
        }
        changed
    });
}

/// Documents of a `sync` source whose readers one permission read takes away.
const DENIED: usize = 20;

/// The publications and index segments of `config`'s namespace now.
async fn published(config: &Path) -> (u64, usize) {
    use lance::index::DatasetIndexExt;
    let (_, manifest) = publication(config).await;
    let loaded = fyrr_core::config::load(config).unwrap();
    let ds = fyrr_reader::storage::open_version(
        &fyrr_reader::storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        manifest.lance_version,
        None,
    )
    .await
    .unwrap();
    (manifest.sequence, ds.load_indices().await.unwrap().len())
}

/// The rows of the roots `ids` in the version `config` serves, of whatever source: the
/// root, its source, whether its state says its content was purged, and its revision.
async fn rows_of(config: &Path, ids: &[String]) -> Vec<(String, String, bool, Option<String>)> {
    let (head, _) = publication(config).await;
    let loaded = fyrr_core::config::load(config).unwrap();
    let ds = fyrr_reader::storage::open_version(
        &fyrr_reader::storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        head.content.unwrap().lance_version,
        None,
    )
    .await
    .unwrap();
    let roots: Vec<_> = ids.iter().map(|id| fyrr_reader::storage::sql(id)).collect();
    let batch = ds
        .scan()
        .filter(&format!("root_id IN ({})", roots.join(",")))
        .unwrap()
        .try_into_batch()
        .await
        .unwrap();
    let roots = super::incremental::roots(&batch);
    let sources = fyrr_writer::apply::strings(&batch, "source_id").unwrap();
    let mut rows: Vec<_> = (0..batch.num_rows())
        .map(|row| {
            let state = fyrr_writer::apply::state(&batch, row).unwrap();
            let source = sources.value(row).to_owned();
            (
                roots[row].clone(),
                source,
                state.content_purged,
                state.revision,
            )
        })
        .collect();
    rows.sort();
    rows
}

/// The documents of the source `incremental` and whether each was purged, in order.
async fn purged_documents(worker: &Path) -> Vec<(String, bool)> {
    let batch = source_rows(worker, "incremental").await;
    let roots = super::incremental::roots(&batch);
    let mut documents: Vec<_> = (0..batch.num_rows())
        .map(|row| {
            let state = fyrr_writer::apply::state(&batch, row).unwrap();
            (roots[row].clone(), state.content_purged)
        })
        .collect();
    documents.sort();
    documents
}

/// Publishes `DENIED` documents of the `sync` source `incremental` readable by a group,
/// then a permission read that takes their readers away. Their IDs.
fn deny(worker: &Path, commit: &Path, root: &Path) -> Vec<String> {
    let ids: Vec<String> = (0..DENIED).map(|n| format!("denied-{n:02}")).collect();
    let granted = |readers: Value| -> Vec<Value> {
        ids.iter()
            .map(|id| json!({"id": id, "revision": format!("p-{readers}"), "readers": readers}))
            .collect()
    };
    let members = json!([{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]);
    let content: Vec<Value> = (ids.iter().enumerate())
        .map(|(n, id)| doc(id, "r1", &format!("fixture document {n}")))
        .collect();
    input(
        root,
        json!({"epoch":1,"content":[content],"permissions":[granted(json!(["grp:group"]))],"members":members}),
    );
    worker_sync(
        worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    publish(commit);
    input(root, json!({"epoch":2,"permissions":[granted(json!([]))]}));
    worker_sync(worker, &["incremental", "--kind", "permissions"]);
    publish(commit);
    ids
}

/// One permission read takes the readers of `DENIED` documents of a `sync` source
/// away; one `writer maintain` purges them in one publication.
#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn maintenance_purges_the_denied_documents_of_a_source_on_storage() {
    let (worker, commit, root) = fixture();
    let ids = deny(&worker, &commit, &root);
    let before = published(&commit).await;
    let others = || async {
        source_rows(&worker, "allowed").await.num_rows()
            + source_rows(&worker, "denied").await.num_rows()
    };
    let kept = others().await;
    let denied = purged_documents(&worker).await;
    assert_eq!(denied.len(), DENIED, "{denied:?}");
    let maintained = command(&commit, &["writer", "maintain"]);
    let after = published(&commit).await;
    // As on main, no row of a denied document is served after the run, each leaves its
    // state marker at the revision it had, and the other sources keep theirs.
    assert_eq!(purged_documents(&worker).await, [], "{maintained}");
    let state_source = fyrr_writer::apply::state_source("incremental");
    let markers: Vec<_> = (ids.iter())
        .map(|id| {
            (
                id.clone(),
                state_source.clone(),
                true,
                Some("r1".to_owned()),
            )
        })
        .collect();
    assert_eq!(rows_of(&commit, &ids).await, markers);
    assert_eq!(others().await, kept);
    // The rest of the run publishes a compaction step or an index merge each; the
    // purge publishes once (20 times, once per document, before).
    let steps = maintained["compaction_steps"].as_u64().unwrap()
        + maintained["index_merge_steps"].as_u64().unwrap();
    assert!(
        after.0 - before.0 - steps <= 2,
        "{} publications: {maintained}",
        after.0 - before.0
    );
    assert!(
        after.1 <= before.1,
        "index segments {before:?} -> {after:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Another process takes the grant of a document away between two turns of one
/// maintenance run, after a turn whose scan found nothing to purge: the next turn
/// purges it, and the same grant given again with no new content serves nothing of it,
/// as on main.
#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn maintenance_purges_a_grant_removed_between_its_turns_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // A second publication of content, so that the run compacts.
    input(
        &root,
        json!({"epoch":2,"content":[[replacement("b","r2","r1","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let (slow, revoked) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (host, input_root, committer) = (worker.clone(), root.to_path_buf(), commit.clone());
    let (delayed, fired) = (slow.clone(), revoked.clone());
    let hook: corrections::BoundaryHook = Arc::new(move |request, body, after| {
        // The run's first data write outlasts a turn: the turn ends after its step.
        if !after
            && request.starts_with("PUT ")
            && request.contains("/dataset.lance/data/")
            && !delayed.swap(true, Ordering::SeqCst)
        {
            std::thread::sleep(Duration::from_secs(11));
        }
        // As the run gives the lease back, another process takes the grant of `a` away.
        if after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && String::from_utf8_lossy(body).contains("1970-01-01")
            && !fired.swap(true, Ordering::SeqCst)
        {
            input(
                &input_root,
                json!({"epoch":3,"permissions":[[{"id":"a","revision":"p3","readers":[]}]]}),
            );
            worker_sync(&host, &["incremental", "--kind", "permissions"]);
            publish(&committer);
        }
        false
    });
    let (endpoint, mut guard) = corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    guard.resume = Arc::new(AtomicBool::new(true));
    let maintained = command(&proxied(&commit, &endpoint), &["writer", "maintain"]);
    drop(guard);
    assert!(slow.load(Ordering::SeqCst), "the first turn compacted");
    assert!(revoked.load(Ordering::SeqCst), "{maintained}");
    // The same grant again, with no new content.
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"a","revision":"p4","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let reader = reader_config(&worker, &root, "interval");
    let mut mcp = tools::Mcp::open(&reader);
    assert!(!readable(&fetch(&mut mcp, "a")), "{maintained}");
    assert!(readable(&fetch(&mut mcp, "b")));
}

/// `commit::TURN` and a margin.
const PAST_A_TURN: Duration = Duration::from_millis(10_500);

/// Every row the namespace holds of `incremental`, content and state markers.
async fn held(config: &Path) -> Vec<Value> {
    let mut all = Vec::new();
    let marker = fyrr_writer::apply::state_source("incremental");
    for (kind, source) in [("content", "incremental"), ("state", marker.as_str())] {
        let batch = source_rows(config, source).await;
        let roots = super::incremental::roots(&batch);
        for (row, root) in roots.iter().enumerate() {
            let state = fyrr_writer::apply::state(&batch, row).unwrap();
            all.push(json!({
                "kind": kind,
                "root": root,
                "state": serde_json::to_value(&state).unwrap(),
            }));
        }
    }
    all.sort_by_key(Value::to_string);
    all
}

fn of<'a>(rows: &'a [Value], root: &str, kind: &str) -> Vec<&'a Value> {
    rows.iter()
        .filter(|row| row["root"] == root && row["kind"] == kind)
        .collect()
}

fn markers(rows: &[Value]) -> usize {
    rows.iter()
        .filter(|row| row["kind"] == "state" && row["state"]["content_purged"] == true)
        .count()
}

fn proxy(hook: corrections::BoundaryHook) -> (String, corrections::ProxyGuard) {
    let (endpoint, mut guard) = corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    guard.resume = Arc::new(AtomicBool::new(true));
    (endpoint, guard)
}

/// The fixture with `a` and `b` readable and a fragment with a deletion, so that a run
/// has a compaction step.
fn compactable() -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    std::fs::remove_file(root.join("sources/0.txt")).unwrap();
    worker_sync(&worker, &["allowed"]);
    publish(&commit);
    (worker, commit, root)
}

/// One `writer maintain` whose first compaction step is held past a turn, so that its
/// turn ends after that step; `denies` runs once the turn gave its lease back, before the
/// next one. As on main, nothing of `denied` is left or served after the run but its
/// state marker.
async fn denied_between_turns(
    prepare: impl Fn(&Path, &Path, &Path),
    denies: impl Fn(&Path, &Path, &Path) + Send + Sync + 'static,
    denied: &str,
) {
    use std::sync::atomic::AtomicUsize;
    let (worker, commit, root) = compactable();
    prepare(&worker, &commit, &root);
    let stage = Arc::new(AtomicUsize::new(0));
    let seen = stage.clone();
    let (host, direct, inputs) = (worker.clone(), commit.clone(), root.to_path_buf());
    let hook: corrections::BoundaryHook = Arc::new(move |request, body, after| {
        if !after || !request.starts_with("PUT ") {
            return false;
        }
        let released = || String::from_utf8_lossy(body).contains("1970-01-01T00:00:00");
        if request.contains("/_versions/")
            && seen
                .compare_exchange(0, 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            std::thread::sleep(PAST_A_TURN);
        } else if request.contains("/head.json ")
            && released()
            && seen
                .compare_exchange(1, 2, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            denies(&host, &direct, &inputs);
        }
        false
    });
    let (endpoint, guard) = proxy(hook);
    let output = run(&proxied(&commit, &endpoint), &["writer", "maintain"]);
    drop(guard);
    assert!(output.status.success(), "{}", report(&output));
    assert_eq!(
        stage.load(Ordering::SeqCst),
        2,
        "the denial was published between two turns of the run"
    );
    let after = held(&worker).await;
    let reader = reader_config(&worker, &root, "interval");
    assert!(!readable(&fetch(&mut tools::Mcp::open(&reader), denied)));
    assert_eq!(of(&after, denied, "content").len(), 0, "{after:?}");
    assert_eq!(of(&after, denied, "state").len(), 1, "{after:?}");
    assert_eq!(markers(&after), 1, "{after:?}");
    std::fs::remove_dir_all(root).unwrap();
}

/// Another process publishes a permission read that takes the readers of `a` away, between
/// two turns of one `writer maintain`: the next turn purges `a`.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_purges_permissions_of_another_process_between_two_turns_on_storage() {
    denied_between_turns(
        |_, _, _| {},
        |worker, commit, root| {
            input(
                root,
                json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
            );
            worker_sync(worker, &["incremental", "--kind", "permissions"]);
            publish(commit);
        },
        "a",
    )
    .await;
}

/// Another process publishes the content of a document that nobody may read, between two
/// turns of one `writer maintain`: a content group, no authorization group. The next turn
/// purges it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_purges_content_of_another_process_between_two_turns_on_storage() {
    denied_between_turns(
        |worker, commit, root| {
            input(
                root,
                json!({"epoch":2,"permissions":[[{"id":"c","revision":"p1","readers":[]}]]}),
            );
            worker_sync(worker, &["incremental", "--kind", "permissions"]);
            publish(commit);
        },
        |worker, commit, root| {
            input(
                root,
                json!({"epoch":3,"content":[[doc("c","r1","fixture document 5")]]}),
            );
            worker_sync(worker, &["incremental", "--kind", "content"]);
            publish(commit);
        },
        "c",
    )
    .await;
}

/// A purge step that runs out of time is tried again with half as many documents, and
/// each attempt is a step: past a turn, the run gives its lease back between attempts, as
/// it did between purges of one document. The first two attempts never write their rows;
/// the next two commit their native versions and run out of time before their head; then
/// the purge publishes, and every document leaves its marker.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_a_purge_step_out_of_time_halves_its_documents_on_storage() {
    use std::sync::atomic::AtomicUsize;
    const STEP: Duration = Duration::from_secs(6);
    let (worker, commit, root) = fixture();
    deny(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit).unwrap();
    assert!(!text.contains("[writer.maintenance]"), "{text}");
    std::fs::write(
        &commit,
        text + "\n[writer.maintenance]\nstep_max_duration='6s'\n",
    )
    .unwrap();
    let data = Arc::new(AtomicUsize::new(0));
    let armed = Arc::new(AtomicBool::new(false));
    // The data writes there were when the run first gave its lease back.
    let released = Arc::new(AtomicUsize::new(usize::MAX));
    let (seen, arm, given) = (data.clone(), armed.clone(), released.clone());
    let hook: corrections::BoundaryHook = Arc::new(move |request, body, after| {
        if !request.starts_with("PUT ") {
            return false;
        }
        if !after && request.contains("/data/") {
            return match seen.fetch_add(1, Ordering::SeqCst) {
                0 | 1 => {
                    std::thread::sleep(STEP + Duration::from_millis(500));
                    true
                }
                2 | 3 => {
                    arm.store(true, Ordering::SeqCst);
                    false
                }
                _ => false,
            };
        }
        if after && request.contains("/_versions/") && arm.swap(false, Ordering::SeqCst) {
            std::thread::sleep(STEP + Duration::from_millis(500));
        }
        if after
            && request.contains("/head.json ")
            && String::from_utf8_lossy(body).contains("1970-01-01T00:00:00")
        {
            let _ = given.compare_exchange(
                usize::MAX,
                seen.load(Ordering::SeqCst),
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        }
        false
    });
    let (endpoint, guard) = proxy(hook);
    let output = run(&proxied(&commit, &endpoint), &["writer", "maintain"]);
    drop(guard);
    assert!(output.status.success(), "{}", report(&output));
    assert!(
        released.load(Ordering::SeqCst) <= 2,
        "the lease was first given back after {} data writes",
        released.load(Ordering::SeqCst)
    );
    let after = held(&worker).await;
    assert_eq!(markers(&after), DENIED, "{after:?}");
    assert_eq!(after.len(), DENIED, "{after:?}");
    let verified = run(&commit, &["writer", "verify"]);
    assert!(verified.status.success(), "{}", report(&verified));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn maintenance_purge_window_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let old = publication(&commit).await.1;
    let old_files: Vec<_> = old
        .files
        .iter()
        .filter(|f| f.path.starts_with("data/") || f.path.starts_with("_indices/"))
        .map(|f| f.path.clone())
        .collect();
    input(
        &root,
        json!({"epoch":2,"content":[[{"delete":true,"id":"b","revision":"r2"}]],"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    publish(&commit);
    command(&commit, &["writer", "maintain"]);
    let current = publication(&commit).await.1;
    let removed: Vec<_> = old_files
        .into_iter()
        .filter(|p| !current.files.iter().any(|f| &f.path == p))
        .collect();
    assert!(!removed.is_empty());
    let stop = Arc::new(AtomicBool::new(false));
    let transform: corrections::ResponseTransform =
        Arc::new(|request, response| age_observations(request, response, None));
    let (endpoint, thread) = corrections::proxy_transform(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        stop.clone(),
        transform,
        None,
    );
    let mut guard = thread;
    guard.resume = Arc::new(AtomicBool::new(true));
    let config = proxied(&commit, &endpoint);
    command(&config, &["writer", "maintain"]);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    // Payloads are removed before manifests so partial cleanup never loses the
    // native verification proof. Continue the bounded cleanup until it drains.
    let old_manifest = old
        .files
        .iter()
        .find(|f| f.path.starts_with("_versions/"))
        .unwrap();
    for _ in 0..10 {
        if matches!(
            store
                .head(&object_store::path::Path::from(format!(
                    "{ns}/dataset.lance/{}",
                    old_manifest.path
                )))
                .await,
            Err(object_store::Error::NotFound { .. })
        ) {
            break;
        }
        command(&config, &["writer", "maintain"]);
    }
    assert!(
        matches!(
            store
                .head(&object_store::path::Path::from(format!(
                    "{ns}/dataset.lance/{}",
                    old_manifest.path
                )))
                .await,
            Err(object_store::Error::NotFound { .. })
        ),
        "expired native manifest remains"
    );
    for path in &removed {
        assert!(
            matches!(
                store
                    .head(&object_store::path::Path::from(format!(
                        "{ns}/dataset.lance/{path}"
                    )))
                    .await,
                Err(object_store::Error::NotFound { .. })
            ),
            "retired payload remains: {path}"
        );
    }
    assert_eq!(command(&commit, &["writer", "verify"])["verified"], true);
    let config = reader_config(&worker, &root, "held");
    let mut mcp = tools::Mcp::open(&config);
    assert!(!readable(&fetch(&mut mcp, "a")));
    assert!(!readable(&fetch(&mut mcp, "b")));
    let healthy = mcp.call(
        "search",
        json!({"order":"updated_at","sources":["allowed"],"limit":10}),
    );
    assert!(
        !healthy["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(mcp);
    drop(guard);
}

/// Objects the namespace holds under one control prefix.
async fn control_objects(config: &Path, prefix: &str) -> usize {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .list(Some(&namespace.join(prefix)))
        .try_collect::<Vec<_>>()
        .await
        .unwrap()
        .len()
}

/// One round of the history: new content and a new member, so the publication
/// is a publication of its own.
fn history_round(worker: &Path, root: &Path, round: u64) {
    let mut users = vec![
        json!({"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}),
    ];
    users.extend((2..=round).map(|n| json!({"id":format!("u{n}"),"email":format!("u{n}@example.test"),"email_verification":"verified_corporate","active":true})));
    input(
        root,
        json!({"epoch":round,
            "content":[[replacement("a", &format!("r{round}"), &format!("r{}", round - 1), &format!("fixture document {round}"))]],
            "members":[{"users":users,"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(
        worker,
        &["incremental", "--kind", "content", "--kind", "members"],
    );
}

#[tokio::test]
#[ignore = "real CLI and storage; scripts/ci"]
async fn maintenance_deletes_history_outside_the_purge_window_on_storage() {
    use futures::TryStreamExt;
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for round in 2..=10 {
        history_round(&worker, &root, round);
        publish(&commit);
    }
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let (head, _) = publication(&commit).await;
    let chain = fyrr_reader::storage::manifest_chain(
        store.clone(),
        namespace.clone(),
        head.content.as_ref().map(|p| p.manifest.clone()),
    )
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
    assert!(chain.len() >= 10, "{} publications", chain.len());
    let oldest = chain
        .iter()
        .rev()
        .find_map(|m| m.envelope_ids.first().cloned())
        .unwrap();
    let pending = command(&commit, &["writer", "status"])["pending_envelopes"].clone();
    // A manifest lost inside the window is not where the history ends:
    // maintenance refuses and deletes nothing.
    let lost = chain[3].publication_id.clone();
    let path =
        |id: &str| object_store::path::Path::from(format!("{namespace}/publications/{id}.json"));
    let bytes = store
        .get(&path(&lost))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    store.delete(&path(&lost)).await.unwrap();
    let envelopes = control_objects(&commit, "envelopes").await;
    let refused = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert_eq!(control_objects(&commit, "envelopes").await, envelopes);
    assert!(String::from_utf8_lossy(&refused.stderr).contains("publication_invalid"));
    // `writer status` reads no older manifest but for the warning.
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], pending);
    assert_eq!(
        status["warnings"],
        json!(["physical_purge_deadline_at_risk"])
    );
    for manifest in chain.iter().filter(|m| m.publication_id != lost) {
        store.head(&path(&manifest.publication_id)).await.unwrap();
    }
    store.put(&path(&lost), bytes.into()).await.unwrap();
    // Inside the window no publication is deleted, and every receipt is there.
    let identities = control_objects(&commit, "identity").await;
    assert!(identities >= 10, "{identities} identity generations");
    command(&commit, &["writer", "maintain"]);
    assert!(control_objects(&commit, "publications").await >= 10);
    // Only what precedes the first publication may go: every generation a
    // publication names is there.
    for manifest in &chain {
        for pointer in [&manifest.policy, &manifest.identity] {
            store
                .head(&object_store::path::Path::from(format!(
                    "{namespace}/{}",
                    pointer.object
                )))
                .await
                .unwrap();
        }
    }
    assert!(
        command(&commit, &["writer", "commit", "--receipt", &oldest])["publication_id"].is_string()
    );

    // Past the window, but not past the age the envelopes are kept for.
    fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
    command(&commit, &["writer", "maintain"]);
    command(&commit, &["writer", "maintain"]);
    // Every maintenance step publishes, so those manifests are retained.
    let (head, _) = publication(&commit).await;
    let kept = fyrr_reader::storage::manifest_chain(
        store.clone(),
        namespace.clone(),
        head.content.as_ref().map(|p| p.manifest.clone()),
    )
    .try_collect::<Vec<_>>()
    .await
    .unwrap();
    let publications = control_objects(&commit, "publications").await;
    assert_eq!(kept.len(), publications, "unreachable manifests remain");
    // Past the window only the cut stays, kept for the grace after its
    // retirement: the history before it, the original publications
    // included, is gone.
    let window = chrono::Duration::hours(24);
    let outside: Vec<_> = kept
        .iter()
        .filter(|m| fyrr_core::clock::now() - m.committed_at >= window)
        .map(|m| m.publication_id.clone())
        .collect();
    assert_eq!(outside.len(), 1, "{outside:?}");
    for old in &chain {
        assert!(
            !kept.iter().any(|m| m.publication_id == old.publication_id),
            "{} remains",
            old.publication_id
        );
    }
    assert_eq!(control_objects(&commit, "evidence").await, 0);
    // The policy and identity generations the head and every retained
    // publication name are there, as a reader holding one of them needs; the
    // older ones are gone, and a second run deletes nothing more.
    for pointer in kept
        .iter()
        .flat_map(|m| [&m.policy, &m.identity])
        .chain([&head.policy, &head.identity])
    {
        store
            .head(&object_store::path::Path::from(format!(
                "{namespace}/{}",
                pointer.object
            )))
            .await
            .unwrap();
    }
    let generations = [
        control_objects(&commit, "policy").await,
        control_objects(&commit, "identity").await,
    ];
    assert!(generations[1] < identities, "{generations:?} generations");
    assert!(
        generations.iter().all(|count| *count <= kept.len()),
        "{generations:?} generations for {} retained publications",
        kept.len()
    );
    // A key that is not the writer's own name for a generation is never
    // taken for one, whatever it holds.
    let backup = object_store::path::Path::from(format!("{namespace}/identity/1-backup.json"));
    let bytes = store
        .get(&object_store::path::Path::from(format!(
            "{namespace}/{}",
            head.identity.object
        )))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    store.put(&backup, bytes.into()).await.unwrap();
    command(&commit, &["writer", "maintain"]);
    store.head(&backup).await.unwrap();
    assert_eq!(
        [
            control_objects(&commit, "policy").await,
            control_objects(&commit, "identity").await - 1
        ],
        generations
    );
    // Retained publications keep their receipts; what the deleted part took is
    // expired; an envelope never taken is unpublished.
    for id in kept.iter().flat_map(|m| &m.envelope_ids) {
        assert!(
            command(&commit, &["writer", "commit", "--receipt", id])["publication_id"].is_string()
        );
    }
    for (id, code) in [
        (oldest.as_str(), "receipt_expired"),
        (
            "env-docs-content-0000000000000001-00000000-00000000000000000000000000000000",
            "receipt_unpublished",
        ),
    ] {
        let answer = host_command(&commit)
            .args(["writer", "commit", "--receipt", id])
            .output()
            .unwrap();
        let stderr = String::from_utf8_lossy(&answer.stderr);
        assert!(
            !answer.status.success() && stderr.contains(code),
            "{stderr}"
        );
    }
    // The envelopes still in the log are still known to have been applied.
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        pending
    );

    // The window moved on: the cut moves to the oldest manifest it keeps.
    fyrr_core::clock::advance(Duration::from_secs(2 * 3600)).unwrap();
    command(&commit, &["writer", "maintain"]);
    assert!(matches!(
        store.head(&path(&outside[0])).await,
        Err(object_store::Error::NotFound { .. })
    ));
    // A longer window than the history left is no lost manifest: the walks end
    // at the cut.
    let mut text = std::fs::read_to_string(&commit).unwrap();
    text.push_str("\n[writer]\npurge_window='7d'\n");
    text.parse::<toml::Table>().expect("one [writer] table");
    std::fs::write(&commit, text).unwrap();
    command(&commit, &["writer", "maintain"]);
    command(&commit, &["writer", "status"]);

    // A fresh writer works from what is left.
    history_round(&worker, &root, 11);
    publish(&commit);
    assert_eq!(command(&commit, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Clustered unit-scale test vectors: 64 centers, each row a small
/// deterministic offset from its cluster's center.
fn clustered(cluster: usize, noise: usize) -> Vec<f32> {
    (0..1024)
        .map(|d| {
            (((cluster + 1) * (d + 3)) as f32 * 0.37).sin()
                + 0.15 * (((noise + 1) * (d + 11)) as f32 * 0.73).sin()
        })
        .collect()
}

fn cosine(a: &[f32], b: &[f32]) -> f32 {
    let dot: f32 = a.iter().zip(b).map(|(x, y)| x * y).sum();
    let norm = |v: &[f32]| v.iter().map(|x| x * x).sum::<f32>().sqrt();
    dot / (norm(a) * norm(b))
}

/// A namespace published at 64 rows and grown to 6,400 gets a vector index of
/// partitions near the target size once `writer maintain` has merged the
/// segments its commits appended, and a probe of eight still finds the
/// neighbors. Index builds are held to two threads.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn maintenance_repartitions_the_vector_index_of_a_growing_namespace_on_storage() {
    use lance::index::DatasetIndexExt;
    const PARTITION_ROWS: usize = 32;
    const FINAL_ROWS: usize = 6400;
    const PROBES: usize = 8;
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .replace("nprobes = 1", &format!("nprobes = {PROBES}"))
        .replace(
            "[namespace]\n",
            &format!("[namespace]\ndense_partition_rows = {PARTITION_ROWS}\n"),
        );
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}\n[writer]\nthreads = 2\n\n[[sources]]\nid = \"docs\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:allow\"]\n[sources.scope]\npaths = [\"{}\"]\n",
            sources.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let mut vectors = Vec::new();
    for (from, to) in [(0, 64), (64, 1000), (1000, 3000), (3000, FINAL_ROWS)] {
        for row in from..to {
            let text = format!("vec doc {row}");
            std::fs::write(sources.join(format!("{row}.txt")), &text).unwrap();
            let vector = clustered(row % 64, row);
            root.embedding.insert_both(&text, vector.clone());
            vectors.push(vector);
        }
        success(&config, &["writer", "sync"]);
        success(&config, &["writer", "commit"]);
    }
    // The manifest's count of the vector index segments, in publication order.
    let recorded = || async {
        publication(&config)
            .await
            .1
            .indexes
            .into_iter()
            .filter(|index| index.name == "vector_idx")
            .map(|index| index.partitions)
            .collect::<Vec<_>>()
    };
    let lance_counts = |stats: &Value| {
        let segments = stats["indices"].as_array().unwrap();
        let count = |segment: &Value| Some(segment["num_partitions"].as_u64().unwrap() as u32);
        segments.iter().map(count).collect::<Vec<_>>()
    };
    let stats = || async {
        let loaded = fyrr_core::config::load(&config).unwrap();
        let (head, _) = publication(&config).await;
        let dataset = fyrr_reader::storage::pinned(&loaded.config, &head)
            .await
            .unwrap();
        assert_eq!(dataset.count_rows(None).await.unwrap(), FINAL_ROWS);
        serde_json::from_str::<Value>(&dataset.index_statistics("vector_idx").await.unwrap())
            .unwrap()
    };
    // Appended commits keep the partitions of the first publication.
    let before = stats().await;
    assert_eq!(before["indices"][0]["num_partitions"], 2, "{before}");
    assert_eq!(recorded().await, lance_counts(&before), "{before}");

    success(&config, &["writer", "maintain"]);
    let after = stats().await;
    let segments = after["indices"].as_array().unwrap();
    assert_eq!(segments.len(), 1, "one segment is published: {after}");
    let sizes: Vec<usize> = segments[0]["partitions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["size"].as_u64().unwrap() as usize)
        .collect();
    let centroids: Vec<Vec<f32>> = segments[0]["centroids"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            c.as_array()
                .unwrap()
                .iter()
                .map(|x| x.as_f64().unwrap() as f32)
                .collect()
        })
        .collect();
    assert_eq!(sizes.iter().sum::<usize>(), FINAL_ROWS);
    // The publication records the count of the model maintenance trained.
    assert_eq!(recorded().await, lance_counts(&after), "{after}");
    assert_eq!(recorded().await, [Some(sizes.len() as u32)], "{after}");
    assert!(
        sizes.len() >= FINAL_ROWS.div_ceil(4 * PARTITION_ROWS),
        "{} partitions: {sizes:?}",
        sizes.len()
    );

    let mut client = tools::Mcp::open(&config);
    let (mut recall, mut read) = (0.0, 0);
    let queries = 20;
    for k in 0..queries {
        let query = clustered(k * 3 % 64, 100_000 + k);
        let text = format!("zzprobe {k}");
        root.embedding.insert_both(&text, query.clone());
        let mut exact: Vec<_> = (0..FINAL_ROWS).collect();
        exact.sort_by(|&a, &b| cosine(&query, &vectors[b]).total_cmp(&cosine(&query, &vectors[a])));
        let result = tools::body(client.call("search", json!({"query": text, "limit": 10})));
        let found: Vec<usize> = result["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| {
                let hit = hit.to_string();
                let rest = hit.split("vec doc ").nth(1).expect(&hit);
                rest.chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
                    .parse()
                    .unwrap()
            })
            .collect();
        recall += found.iter().filter(|row| exact[..10].contains(row)).count() as f64 / 10.0;
        // Rows in the partitions the probe visits: the nearest centroids.
        let mut nearest: Vec<_> = (0..sizes.len()).collect();
        nearest.sort_by(|&a, &b| {
            cosine(&query, &centroids[b]).total_cmp(&cosine(&query, &centroids[a]))
        });
        read += nearest[..PROBES].iter().map(|&p| sizes[p]).sum::<usize>();
    }
    let recall = recall / queries as f64;
    let read = read as f64 / (queries * FINAL_ROWS) as f64;
    assert!(recall >= 0.90, "recall@10 {recall}, partitions {sizes:?}");
    assert!(read <= 0.10, "rows read {read}, partitions {sizes:?}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// The rows of each vector segment at `version` of the head's dataset, in
/// publication order; the head's own version without one.
async fn vector_segment_rows(config: &Path, version: Option<u64>) -> Vec<usize> {
    use lance::index::DatasetIndexExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (head, _) = publication(config).await;
    let mut dataset = fyrr_reader::storage::pinned(&loaded.config, &head)
        .await
        .unwrap();
    if let Some(version) = version {
        dataset = dataset.checkout_version(version).await.unwrap();
    }
    let stats: Value =
        serde_json::from_str(&dataset.index_statistics("vector_idx").await.unwrap()).unwrap();
    stats["indices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|segment| {
            segment["partitions"]
                .as_array()
                .unwrap()
                .iter()
                .map(|p| p["size"].as_u64().unwrap() as usize)
                .sum::<usize>()
        })
        .collect()
}

/// Four writes of 100 rows of 32-row partitions have models of 4 partitions.
/// A run stopped after its first step trains one of 12 into the newest
/// segment. Rewriting that write's 100 rows deletes the segment's only
/// fragment, and Lance drops the segment with the model in the same commit:
/// the rewritten rows follow the model of 4, and the next run trains the model
/// of 12 again and brings every segment to it.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn maintenance_trains_again_a_model_whose_segment_lost_its_rows_on_storage() {
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .replace("[namespace]\n", "[namespace]\ndense_partition_rows = 32\n");
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}\n[writer]\nthreads = 2\n\n[writer.maintenance]\nstep_max_duration = \"10m\"\n\n[[sources]]\nid = \"docs\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:allow\"]\n[sources.scope]\npaths = [\"{}\"]\n",
            sources.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let write = |rows: std::ops::Range<usize>, version: &str| {
        for row in rows {
            let text = format!("model doc {row} {version}");
            std::fs::write(sources.join(format!("{row}.txt")), &text).unwrap();
            root.embedding.insert_both(&text, clustered(row % 64, row));
        }
        success(&config, &["writer", "sync"]);
        success(&config, &["writer", "commit"]);
    };
    for first in [0, 100, 200, 300] {
        write(first..first + 100, "a");
    }
    assert_eq!(vector_partitions(&config).await, [Some(4); 4]);
    let output = run_with(
        &config,
        &["writer", "maintain"],
        &[("FYRR_TEST_VECTOR_STEPS", "1")],
    );
    assert!(output.status.success(), "{}", report(&output));
    assert_eq!(
        vector_partitions(&config).await,
        [Some(4), Some(4), Some(4), Some(12)]
    );
    write(300..400, "b");
    assert_eq!(vector_partitions(&config).await, [Some(4); 4]);
    let output = run(&config, &["writer", "maintain"]);
    assert!(output.status.success(), "{}", report(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("index_model=trained"), "{stderr}");
    let partitions = vector_partitions(&config).await;
    assert_eq!(partitions, vec![Some(12); partitions.len()]);
    let mut client = tools::Mcp::open(&config);
    let found = tools::body(client.call("search", json!({"query": "model doc 377 b", "limit": 3})));
    assert!(found.to_string().contains("model doc 377 b"), "{found}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A first write of 100 rows of 32-row partitions has a model of 4, and 1,500
/// more rows written before the next run ask for 50: more than the 20 that
/// `FYRR_TEST_MODEL_PARTITIONS` (debug builds) lets a step train, as a model of
/// 1,024 dimensions stops at the most whose training fits a step. `writer
/// maintain` grows the model to those 20 partitions instead of keeping the 4 of
/// the first write. The next run compacts every fragment the index answers
/// for, and the model keeps its 20 partitions, not the 50 of the rows. A query
/// still finds its row.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn maintenance_grows_a_model_the_rows_outgrew_to_the_largest_that_fits_on_storage() {
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .replace("[namespace]\n", "[namespace]\ndense_partition_rows = 32\n");
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}\n[writer]\nthreads = 2\n\n[writer.maintenance]\nstep_max_duration = \"10m\"\n\n[[sources]]\nid = \"docs\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:allow\"]\n[sources.scope]\npaths = [\"{}\"]\n",
            sources.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    for rows in [0..100, 100..1600] {
        for row in rows {
            let text = format!("outgrown doc {row}");
            std::fs::write(sources.join(format!("{row}.txt")), &text).unwrap();
            root.embedding.insert_both(&text, clustered(row % 64, row));
        }
        success(&config, &["writer", "sync"]);
        success(&config, &["writer", "commit"]);
    }
    assert_eq!(vector_partitions(&config).await, [Some(4); 2]);
    let output = run_with(
        &config,
        &["writer", "maintain"],
        &[("FYRR_TEST_MODEL_PARTITIONS", "20")],
    );
    assert!(output.status.success(), "{}", report(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("index_model=trained index=vector_idx partitions=20 "),
        "{stderr}"
    );
    let partitions = vector_partitions(&config).await;
    assert_eq!(partitions, vec![Some(20); partitions.len()]);
    let output = run_with(
        &config,
        &["writer", "maintain"],
        &[("FYRR_TEST_MODEL_PARTITIONS", "20")],
    );
    assert!(output.status.success(), "{}", report(&output));
    assert_eq!(fragments(&config).await.len(), 1);
    assert_eq!(vector_partitions(&config).await, [Some(20)]);
    let query = "zzprobe 1234";
    root.embedding
        .insert_both(query, clustered(1234 % 64, 1234));
    let mut client = tools::Mcp::open(&config);
    let hits = tools::body(client.call("search", json!({"query": query, "limit": 3})));
    assert!(hits.to_string().contains("outgrown doc 1234\""), "{hits}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A vector attribute that few rows hold: 64 rows of 32-row partitions with an
/// `image` give its index a model of 2, and four writes of 400 more rows, of
/// which a quarter have one, ask for 14 by its 464 vectors but for 52 by the
/// 1,664 rows. `writer maintain` grows the model by the vectors, to 14. The
/// next run compacts every fragment the index answers for, and the model keeps
/// its 14 partitions, not the 52 of the rows. A query of the attribute finds
/// its row.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_grows_the_model_of_a_sparse_vector_attribute_on_storage() {
    use super::write_api::{WRITE_KEY, Writer, configure, run_when_free, vector};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance runs when the test asks for it.
    let text = std::fs::read_to_string(&config).unwrap().replacen(
        "[namespace]\n",
        "[namespace]\ndense_partition_rows = 32\n",
        1,
    );
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let row = |n: usize| {
        let mut row =
            json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": vector(n, 1024)});
        if n < 64 || n.is_multiple_of(4) {
            row["image"] = json!(vector(n + 5000, 16));
        }
        row
    };
    let settings = json!({"vectors": {"image": {"dimensions": 16}}});
    let writes = (0..4).map(|write| (json!({}), 64 + 400 * write..464 + 400 * write));
    for (settings, rows) in std::iter::once((settings, 0..64)).chain(writes) {
        let body = json!({"settings": settings, "upserts": rows.map(row).collect::<Vec<_>>()});
        let (status, answer) = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(status, 200, "{answer}");
    }
    let image = || async {
        publication(&config)
            .await
            .1
            .indexes
            .into_iter()
            .filter(|index| index.name == "vec_image_idx")
            .map(|index| index.partitions)
            .collect::<Vec<_>>()
    };
    assert_eq!(image().await, [Some(2); 5]);
    run_when_free(&config, &["writer", "maintain"]).await;
    let partitions = image().await;
    assert_eq!(partitions, vec![Some(14); partitions.len()]);
    run_when_free(&config, &["writer", "maintain"]).await;
    drop(writer);
    assert_eq!(fragments(&config).await.len(), 1);
    assert_eq!(image().await, [Some(14)]);
    let mut client = tools::Mcp::open(&config);
    let found = tools::body(client.call(
        "search",
        json!({"vector": vector(200 + 5000, 16), "vector_attribute": "image", "limit": 3, "output": "metadata"}),
    ));
    assert_eq!(found["hits"][0]["root_id"], "r200", "{found}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A vector attribute of 64 rows of 32-row partitions has a model of 2. Then
/// 1,200 rows without one are written, and 59 of the 64 are written again
/// without one: 5 vectors in 1,264 rows. A compaction that rewrites every
/// fragment the index answers for leaves none of its segments answering for a
/// row; the rows are encoded against the model it has, not against one Lance
/// would train for the rows, 39 partitions of 5 vectors, which fails every
/// later run.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_compacts_a_sparse_vector_attribute_whole_on_storage() {
    use super::write_api::{WRITE_KEY, Writer, configure, run_when_free, vector};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance runs when the test asks for it.
    let text = std::fs::read_to_string(&config).unwrap().replacen(
        "[namespace]\n",
        "[namespace]\ndense_partition_rows = 32\n",
        1,
    );
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let row = |n: usize, image: bool| {
        let mut row =
            json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": vector(n, 1024)});
        if image {
            row["image"] = json!(vector(n + 5000, 16));
        }
        row
    };
    let first = json!({
        "settings": {"vectors": {"image": {"dimensions": 16}}},
        "upserts": (0..64).map(|n| row(n, true)).collect::<Vec<_>>(),
    });
    let again = json!({"upserts": (5..64).map(|n| row(n, false)).collect::<Vec<_>>()});
    let writes = (0..3).map(|write| {
        let rows = 64 + 400 * write..464 + 400 * write;
        json!({"upserts": rows.map(|n| row(n, false)).collect::<Vec<_>>()})
    });
    for body in [first, again].into_iter().chain(writes) {
        let (status, answer) = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(status, 200, "{answer}");
    }
    let image = || async {
        publication(&config)
            .await
            .1
            .indexes
            .into_iter()
            .filter(|index| index.name == "vec_image_idx")
            .map(|index| index.partitions)
            .collect::<Vec<_>>()
    };
    for _ in 0..3 {
        run_when_free(&config, &["writer", "maintain"]).await;
    }
    drop(writer);
    assert_eq!(fragments(&config).await.len(), 1);
    assert_eq!(image().await, [Some(2)]);
    let mut client = tools::Mcp::open(&config);
    let found = tools::body(client.call(
        "search",
        json!({"vector": vector(3 + 5000, 16), "vector_attribute": "image", "limit": 3, "output": "metadata"}),
    ));
    assert_eq!(found["hits"][0]["root_id"], "r3", "{found}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer of 32-row partitions whose maintenance runs when a test asks for it.
async fn sparse_writer() -> (PathBuf, FixtureRoot, super::write_api::Writer) {
    use super::write_api::{Writer, configure};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap().replacen(
        "[namespace]\n",
        "[namespace]\ndense_partition_rows = 32\n",
        1,
    );
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let writer = Writer::start(&config, &root, address).await;
    (config, root, writer)
}

/// Row `n` of a sparse writer, with an `image` or without.
fn sparse_row(n: usize, image: bool) -> Value {
    use super::write_api::vector;
    let mut row =
        json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": vector(n, 1024)});
    if image {
        row["image"] = json!(vector(n + 5000, 16));
    }
    row
}

/// The writes of 64 rows that each have an `image`, and of `then`, are
/// answered, the namespace is maintained, and a query of the attribute finds
/// row `found`.
async fn sparse_writes(then: Value, found: usize) {
    use super::write_api::{WRITE_KEY, run_when_free, vector};
    let (config, root, writer) = sparse_writer().await;
    let first = json!({
        "settings": {"vectors": {"image": {"dimensions": 16}}},
        "upserts": (0..64).map(|n| sparse_row(n, true)).collect::<Vec<_>>(),
    });
    for body in [first, then] {
        let (status, answer) = writer.post(WRITE_KEY, "dense-fixture", &body).await;
        assert_eq!(status, 200, "{answer}");
    }
    let (status, answer) = writer
        .post(
            WRITE_KEY,
            "dense-fixture",
            &json!({"upserts": [sparse_row(found, true)]}),
        )
        .await;
    assert_eq!(status, 200, "{answer}");
    run_when_free(&config, &["writer", "maintain"]).await;
    drop(writer);
    let mut client = tools::Mcp::open(&config);
    let hits = tools::body(client.call(
        "search",
        json!({"vector": vector(found + 5000, 16), "vector_attribute": "image", "limit": 3, "output": "metadata"}),
    ));
    assert_eq!(hits["hits"][0]["root_id"], format!("r{found}"), "{hits}");
    drop(client);
    std::fs::remove_dir_all(root).unwrap();
}

/// A write that deletes every row of the namespace, of which every row has an
/// `image`, is answered, and so are the writes after it.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn a_write_that_deletes_every_row_of_a_vector_attribute_publishes_on_storage() {
    let deletes: Vec<_> = (0..64).map(|n| format!("r{n}")).collect();
    sparse_writes(json!({"deletes": deletes}), 70).await;
}

/// One write deletes the 64 rows of the model of an `image` index and adds 400
/// rows, 2 with an `image`: fewer vectors than Lance's model for the rows has
/// partitions. It is answered, and so are the writes after it.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn a_write_that_replaces_every_row_of_a_sparse_vector_attribute_publishes_on_storage() {
    let deletes: Vec<_> = (0..64).map(|n| format!("r{n}")).collect();
    let upserts: Vec<_> = (100..500).map(|n| sparse_row(n, n < 102)).collect();
    sparse_writes(json!({"deletes": deletes, "upserts": upserts}), 600).await;
}

/// 66 writes of 10 rows leave 66 vector segments, more than `writer serve`
/// lets an index keep before it maintains it. With `FYRR_TEST_STEP_ROWS = 15`
/// (debug builds) no step can copy two of them into one: `writer maintain`
/// merges none, and the `writer serve` that follows finds no maintenance due,
/// so its ticks write nothing.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_crowded_index_that_no_step_can_merge_makes_no_writes_on_storage() {
    const COMMITS: usize = 66;
    const COMMIT_ROWS: usize = 10;
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    // A commit of exactly the rows of a group keeps its fragment out of compaction.
    std::fs::write(
        &config,
        format!(
            "{text}\n[writer]\nthreads = 2\n# fyrr-test-group-rows = {COMMIT_ROWS}\n\n[writer.commit]\ncoalescing_timer = \"1s\"\n\n[writer.maintenance]\nstep_max_duration = \"10m\"\n\n[[sources]]\nid = \"docs\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:allow\"]\n[sources.scope]\npaths = [\"{}\"]\n",
            sources.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    for row in 0..COMMITS * COMMIT_ROWS {
        let text = format!("crowd doc {row}");
        std::fs::write(sources.join(format!("{row}.txt")), &text).unwrap();
        root.embedding.insert_both(&text, clustered(row % 64, row));
        if (row + 1) % COMMIT_ROWS == 0 {
            success(&config, &["writer", "sync"]);
            success(&config, &["writer", "commit"]);
        }
    }
    // A run deletes as many files as a group has rows, and the last one is complete.
    for left in (0..10).rev() {
        let output = run_with(
            &config,
            &["writer", "maintain"],
            &[("FYRR_TEST_STEP_ROWS", "15")],
        );
        assert!(output.status.success(), "{}", report(&output));
        let manifest = publication(&config).await.1;
        if manifest.maintenance_completed_at.is_some() {
            break;
        }
        assert!(left > 0, "{}", report(&output));
    }
    assert_eq!(
        vector_segment_rows(&config, None).await,
        [COMMIT_ROWS; COMMITS]
    );
    let version = publication(&config).await.1.lance_version;

    let log = root.join("service.log");
    let mut service = Command::new(crate::common::binary())
        .arg("--config")
        .arg(&config)
        .args(["writer", "serve", "--jobs", "1"])
        .env("FYRR_TEST_STEP_ROWS", "15")
        .env(
            "VIRTUAL_ENV",
            crate::common::repo().join("connectors/.venv"),
        )
        .stdout(Stdio::null())
        .stderr(std::fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let events = |event: &str| {
        std::fs::read_to_string(&log)
            .unwrap()
            .matches(&format!("writer_service event={event}"))
            .count()
    };
    let deadline = Instant::now() + Duration::from_secs(120);
    while events("idle") < 5 {
        assert!(Instant::now() < deadline, "the service did not tick");
        std::thread::sleep(Duration::from_millis(250));
    }
    let _ = Command::new("kill")
        .args(["-TERM", &service.id().to_string()])
        .status();
    let _ = service.wait();
    assert_eq!(events("published"), 0);
    assert_eq!(events("maintained"), 0);
    assert_eq!(publication(&config).await.1.lance_version, version);
    std::fs::remove_dir_all(root).unwrap();
}

/// The partitions of each vector segment, in publication order.
async fn vector_partitions(config: &Path) -> Vec<Option<u32>> {
    publication(config)
        .await
        .1
        .indexes
        .into_iter()
        .filter(|index| index.name == "vector_idx")
        .map(|index| index.partitions)
        .collect()
}

/// The rows of each `train` and `encode` step that `writer maintain` reported.
fn encoded_rows(stderr: &str, kind: &str) -> Vec<u64> {
    stderr
        .lines()
        .filter(|line| line.contains(&format!("index_merge=done kind={kind} ")))
        .map(|line| {
            line.split_whitespace()
                .find_map(|word| word.strip_prefix("rows="))
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

/// A namespace of 24 writes of 500 rows has 24 vector segments of the model
/// of the first write. With `FYRR_TEST_STEP_ROWS = 4800` (debug builds), so
/// that no step depends on how fast the host is, `writer maintain` joins the two
/// fragments of each write, those of four writes in a step of 2,000 rows with one
/// vector segment, trains a
/// model of 21 partitions for the 12,000 rows and encodes the newest segment
/// against it, at most 2,400 rows in the step that trains, then the oldest
/// segments in steps of at most 4,800 rows, and copies neighbors into segments
/// of at most 4,800.
/// No version has more segments than the one before, and a later write follows
/// the new model. 22 more writes ask for 42 partitions. A run that stops after
/// two steps of at most 2,400 rows leaves segments of both models, and the one
/// of 4,000 rows answers for the fragments the second step did not reach. In
/// that state a query finds rows of every segment, a write follows the newest
/// model, and a deleted row is compacted away; the next run encodes the rest
/// in steps of at most 2,400 rows, and the namespace answers like before.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn maintenance_grows_the_vector_model_in_bounded_steps_on_storage() {
    const COMMITS: usize = 24;
    const COMMIT_ROWS: usize = 500;
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .next()
        .unwrap()
        .to_owned();
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir_all(&sources).unwrap();
    // A commit of exactly the rows of a group keeps its fragment out of compaction.
    std::fs::write(
        &config,
        format!(
            "{text}\n[writer]\nthreads = 2\n# fyrr-test-group-rows = {COMMIT_ROWS}\n\n[writer.maintenance]\nstep_max_duration = \"10m\"\n\n[[sources]]\nid = \"docs\"\ntype = \"local-files\"\npermissions = \"fixed\"\nreaders = [\"grp:allow\"]\n[sources.scope]\npaths = [\"{}\"]\n",
            sources.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let write = |rows: std::ops::Range<usize>| {
        for row in rows {
            let text = format!("seg doc {row}");
            std::fs::write(sources.join(format!("{row}.txt")), &text).unwrap();
            root.embedding.insert_both(&text, clustered(row % 64, row));
            if (row + 1) % COMMIT_ROWS == 0 {
                success(&config, &["writer", "sync"]);
                success(&config, &["writer", "commit"]);
            }
        }
    };
    let maintain = |env: &[(&str, &str)]| {
        let output = run_with(&config, &["writer", "maintain"], env);
        assert!(output.status.success(), "{}", report(&output));
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!stderr.contains("index_merge=skipped"), "{stderr}");
        stderr
    };
    let found = |query: &str| {
        let mut client = tools::Mcp::open(&config);
        let found = tools::body(client.call("search", json!({"query": query, "limit": 3})));
        found.to_string().contains(query)
    };
    write(0..COMMITS * COMMIT_ROWS);
    assert_eq!(
        vector_segment_rows(&config, None).await,
        vec![COMMIT_ROWS; COMMITS]
    );
    let first = publication(&config).await.1.lance_version + 1;

    let stderr = maintain(&[("FYRR_TEST_STEP_ROWS", "4800")]);
    assert!(stderr.contains("index_model=trained"), "{stderr}");
    assert!(
        encoded_rows(&stderr, "train")
            .iter()
            .all(|&rows| rows <= 2_400),
        "{stderr}"
    );
    assert!(
        encoded_rows(&stderr, "encode")
            .iter()
            .all(|&rows| rows <= 4_800),
        "{stderr}"
    );
    assert_eq!(
        vector_segment_rows(&config, None).await,
        [8 * COMMIT_ROWS; 3]
    );
    assert_eq!(vector_partitions(&config).await, [Some(21); 3]);
    // No step added a segment: every version a step published has at most as many as before.
    let last = publication(&config).await.1.lance_version;
    let mut count = COMMITS;
    for version in first..=last {
        let rows = vector_segment_rows(&config, Some(version)).await;
        assert!(rows.len() <= count, "{version}: {rows:?}");
        count = rows.len();
    }
    // The manifest records a pair only for a crowded index (above 64 segments).
    assert!(publication(&config).await.1.merge_pair_rows.is_empty());
    // A later write is encoded against the grown model, not the one of the first write.
    write(COMMITS * COMMIT_ROWS..(COMMITS + 1) * COMMIT_ROWS);
    assert_eq!(vector_partitions(&config).await, [Some(21); 4]);

    // Rows that ask for 42 partitions; a run of two vector steps of at most 2,400 rows.
    write((COMMITS + 1) * COMMIT_ROWS..47 * COMMIT_ROWS);
    let stderr = maintain(&[
        ("FYRR_TEST_STEP_ROWS", "2400"),
        ("FYRR_TEST_VECTOR_STEPS", "2"),
    ]);
    assert_eq!(encoded_rows(&stderr, "train"), [500], "{stderr}");
    assert_eq!(encoded_rows(&stderr, "encode"), [2_000], "{stderr}");
    let partitions = vector_partitions(&config).await;
    assert!(
        partitions.contains(&Some(21)) && partitions.contains(&Some(42)),
        "{partitions:?}"
    );
    // A row the second step encoded, one the large segment still answers for, and one of a
    // later write of the old model.
    for query in ["seg doc 77", "seg doc 9001", "seg doc 20000"] {
        assert!(found(query), "{query}: {partitions:?}");
    }
    // The same rows by their vectors alone: no text matches the query, only the dense lane.
    for row in [77, 9001, 20000] {
        let query = format!("zzprobe {row}");
        root.embedding.insert_both(&query, clustered(row % 64, row));
        let mut client = tools::Mcp::open(&config);
        let hits = tools::body(client.call("search", json!({"query": query, "limit": 3})));
        assert!(
            hits.to_string().contains(&format!("seg doc {row}\"")),
            "{row}: {hits}"
        );
    }
    write(47 * COMMIT_ROWS..48 * COMMIT_ROWS);
    assert_eq!(vector_partitions(&config).await.last(), Some(&Some(42)));
    // A replaced document leaves a deletion in a fragment of the old model: compacted away.
    std::fs::remove_file(sources.join("9001.txt")).unwrap();
    success(&config, &["writer", "sync"]);
    success(&config, &["writer", "commit"]);

    let stderr = maintain(&[("FYRR_TEST_STEP_ROWS", "2400")]);
    assert!(!stderr.contains("index_model=trained"), "{stderr}");
    assert!(
        encoded_rows(&stderr, "encode")
            .iter()
            .all(|&rows| rows <= 2_400),
        "{stderr}"
    );
    let partitions = vector_partitions(&config).await;
    assert_eq!(partitions, vec![Some(42); partitions.len()]);
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    assert!(found("seg doc 77"));
    assert!(!found("seg doc 9001"));
    std::fs::remove_dir_all(root).unwrap();
}

/// What Lance would compact in the served version: the fragments of each task that
/// joins some, with no limit and no fragment left out.
async fn joinable(config: &Path) -> Vec<usize> {
    let options = lance::dataset::optimize::CompactionOptions {
        defer_index_remap: true,
        ..Default::default()
    };
    lance::dataset::optimize::plan_compaction(&served(config).await, &options)
        .await
        .unwrap()
        .tasks
        .iter()
        .map(|task| task.fragments.len())
        .filter(|&fragments| fragments > 1)
        .collect()
}

async fn served(config: &Path) -> lance::Dataset {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (head, _) = publication(config).await;
    fyrr_reader::storage::pinned(&loaded.config, &head)
        .await
        .unwrap()
}

/// The rows of each fragment of the served version, and whether some are deleted.
async fn fragments(config: &Path) -> Vec<(usize, bool)> {
    let dataset = served(config).await;
    dataset
        .manifest()
        .fragments
        .iter()
        .map(|f| (f.physical_rows.unwrap(), f.deletion_file.is_some()))
        .collect()
}

/// A namespace written over HTTP with one single-row publication for each row of `bodies`.
async fn written(config: &Path, root: &Path, bodies: impl Iterator<Item = Value>) {
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let text = std::fs::read_to_string(config).unwrap();
    if text.contains("[[sources]]") {
        super::write_api::configure(config, &address, "open = true");
        // Maintenance runs when the test asks for it.
        let text = std::fs::read_to_string(config).unwrap();
        std::fs::write(config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    } else {
        let listen = text
            .lines()
            .find(|line| line.starts_with("listen="))
            .unwrap();
        std::fs::write(config, text.replace(listen, &format!("listen='{address}'"))).unwrap();
    }
    let writer = super::write_api::Writer::start(config, root, address).await;
    for body in bodies {
        let (status, answer) = writer
            .post(super::write_api::WRITE_KEY, "dense-fixture", &body)
            .await;
        assert_eq!(status, 200, "{answer}");
    }
}

/// 40 single-row publications, six of three rows and a delete of one row of each of those six.
/// The same segments of every index answer for neighbors only once a run has merged
/// the indexes, and Lance joins no others: the first run rewrites the six fragments
/// with deletions in one step and joins what that step wrote. The second run joins all
/// 46 of one row in one step, so that it makes at most one publication per index and
/// three more. The rows and the answers of the dense, full-text and filtered queries
/// stay the same.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn maintenance_joins_a_run_of_neighbors_in_one_step_on_storage() {
    use super::write_api::vector;
    // Publications of one row: 40 upserts and six deletes, which leave a state row each.
    const SINGLE: usize = 46;
    let (config, root) = setup_sized(Backend::Local, 0);
    let row = |id: String, n: usize| {
        json!({
            "id": id, "text": format!("common needle{n}"), "vector": vector(n, 1024),
            "n": n, "word": if n.is_multiple_of(2) { "even" } else { "odd" },
        })
    };
    let settings = json!({
        "attributes": {"n": "int", "word": "string"},
        "attribute_indexes": {"word": {"full_text": true}},
    });
    let single = (0..40).map(|n| {
        let mut body = json!({"upserts": [row(format!("s{n}"), n)]});
        if n == 0 {
            body["settings"] = settings.clone();
        }
        body
    });
    let three = (0..6).map(|t| {
        let rows: Vec<_> = (0..3)
            .map(|n| row(format!("t{t}-{n}"), 100 + 10 * t + n))
            .collect();
        json!({ "upserts": rows })
    });
    let deletes = (0..6).map(|t| json!({"deletes": [format!("t{t}-1")]}));
    written(&config, &root, single.chain(three).chain(deletes)).await;
    let answers = async || {
        let reader = super::http_mcp::Reader::start_appended(&config, &root, |address, base| {
            format!("\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\n")
        })
        .await;
        let mut answers = Vec::new();
        for body in [
            json!({"vector": vector(7, 1024)}),
            json!({"vector": vector(121, 1024)}),
            json!({"query": "needle23", "vector": vector(5, 1024)}),
            json!({"vector": vector(7, 1024), "contains": [{"attribute": "word", "all": "odd"}]}),
            json!({"vector": vector(7, 1024), "filter": {"field": "n", "op": "gte", "value": 30}}),
            json!({"vector": vector(7, 1024), "filter": {"field": "n", "op": "in", "value": [3, 102, 111]}}),
        ] {
            let mut body = body;
            body["limit"] = json!(10);
            body["fields"] = json!({"scores": true});
            let (status, answer) = super::write_api_query::ask(&reader, body).await;
            assert_eq!(status, 200, "{answer}");
            let hits = answer["hits"].as_array().unwrap();
            answers.push(
                hits.iter()
                    .map(|hit| (hit["root_id"].to_string(), hit["lexical_score"].is_number()))
                    .collect::<Vec<_>>(),
            );
        }
        answers
    };
    let ids = async || {
        let rows = served(&config).await.scan().try_into_batch().await.unwrap();
        let column = rows.column_by_name("root_id").unwrap();
        let column = arrow_array::cast::AsArray::as_string::<i32>(column);
        let mut ids: Vec<_> = column.iter().map(|id| id.unwrap().to_owned()).collect();
        ids.sort_unstable();
        ids
    };
    let maintain = async || {
        let before = publication(&config).await.1.sequence;
        // The run binds the key of the queries again, as the writer that serves does.
        let key = super::write_api::secret(super::write_api::READ_KEY);
        let env = [("FYRR_TEST_READ_KEY", key.as_str())];
        let output = run_with(&config, &["writer", "maintain"], &env);
        assert!(output.status.success(), "{}", report(&output));
        let done: Value = serde_json::from_slice(&output.stdout).unwrap();
        let published = publication(&config).await.1.sequence - before;
        assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
        (done["compaction_steps"].as_u64().unwrap(), published)
    };
    let (rows, before) = (ids().await, answers().await);
    assert_eq!(rows.len(), SINGLE + 6 * 2);
    assert_eq!(before[0].len(), 10);
    assert_eq!(before[2].iter().filter(|(_, lexical)| *lexical).count(), 1);
    assert_eq!(before[5].len(), 2, "{:?}", before[5]);
    let written_fragments = fragments(&config).await;
    assert_eq!(written_fragments.len(), SINGLE + 6);
    assert_eq!(
        written_fragments
            .iter()
            .filter(|(_, deleted)| *deleted)
            .count(),
        6
    );
    // Lance joins no two of them: each publication has its own segment of every index.
    assert_eq!(joinable(&config).await, Vec::<usize>::new());

    assert_eq!(maintain().await.0, 2);
    let mut shape = vec![(1, false); SINGLE];
    shape.push((12, false));
    assert_eq!(fragments(&config).await, shape);
    assert_eq!(
        (ids().await, answers().await),
        (rows.clone(), before.clone())
    );
    // The run merged every index, so that one segment of each answers for all of them.
    assert_eq!(joinable(&config).await, [SINGLE + 1]);

    // A deletion in the joined fragment, by a publication that joins nothing yet.
    let more = std::iter::once(json!({"deletes": ["t0-0"]}));
    written(&config, &root, more).await;
    let (rows, before) = (ids().await, answers().await);
    let (steps, published) = maintain().await;
    assert_eq!(steps, 2);
    let indexes: std::collections::BTreeSet<_> = publication(&config)
        .await
        .1
        .indexes
        .into_iter()
        .map(|index| index.name)
        .collect();
    assert!(
        published <= indexes.len() as u64 + 3,
        "{published} publications"
    );
    let mut shape = fragments(&config).await;
    shape.sort_unstable();
    assert_eq!(shape, [(1, false), (11, false), (SINGLE, false)]);
    assert_eq!((ids().await, answers().await), (rows, before));
    std::fs::remove_dir_all(root).unwrap();
}

/// A step joins no more than fits its budget: with `FYRR_TEST_STEP_ROWS = 20` (debug
/// builds) that is 10 rows, so 32 single-row publications become three fragments of 10
/// rows and one of two, in four steps.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_joins_no_more_than_the_budget_of_a_step_on_storage() {
    use super::write_api::vector;
    let (config, root) = setup_sized(Backend::Local, 0);
    let single = |n: usize| json!({"upserts": [{"id": format!("s{n}"), "text": "row", "vector": vector(n, 1024)}]});
    written(&config, &root, (0..32).map(single)).await;
    success(&config, &["writer", "maintain"]);
    assert_eq!(fragments(&config).await, [(1, false); 32]);
    assert_eq!(joinable(&config).await, [32]);
    let env = [("FYRR_TEST_STEP_ROWS", "20")];
    let output = run_with(&config, &["writer", "maintain"], &env);
    assert!(output.status.success(), "{}", report(&output));
    let done: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(done["compaction_steps"], 4, "{done}");
    assert_eq!(
        fragments(&config).await,
        [(10, false), (10, false), (10, false), (2, false)]
    );
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A row of a multi-vector attribute holds a list, and a step copies each of its vectors: 12
/// single-row publications of 256 vectors each leave 12 segments of `vec_parts_idx`, 3,072
/// vectors in all. With `FYRR_TEST_STEP_ROWS = 3000` (debug builds) a step copies at most 3,000
/// vectors, so no segment that `writer maintain` leaves holds more, though the 12 rows would
/// fit.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_copies_no_more_vectors_than_the_budget_of_a_step_on_storage() {
    use super::write_api::vector;
    const INDEX: &str = "vec_parts_idx";
    let (config, root) = setup_sized(Backend::Local, 0);
    let single = |n: usize| {
        let parts: Vec<_> = (0..256).map(|j| vector(n * 256 + j, 16)).collect();
        let row = json!({"id": format!("s{n}"), "text": "row", "vector": vector(n, 1024), "parts": parts});
        let settings = json!({"vectors": {"parts": {"dimensions": 16, "multi": true}}});
        if n == 0 {
            json!({"settings": settings, "upserts": [row]})
        } else {
            json!({"upserts": [row]})
        }
    };
    written(&config, &root, (0..12).map(single)).await;
    assert_eq!(segments(&config).await[INDEX], 12);
    let output = run_with(
        &config,
        &["writer", "maintain"],
        &[("FYRR_TEST_STEP_ROWS", "3000")],
    );
    assert!(output.status.success(), "{}", report(&output));
    let vectors = segment_vectors(&config, INDEX).await;
    assert_eq!(vectors.iter().sum::<u64>(), 12 * 256, "{vectors:?}");
    assert!(vectors.len() < 12, "no step copied: {vectors:?}");
    assert!(vectors.iter().all(|&v| v <= 3000), "{vectors:?}");
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A copy step packs neighbors by their vectors, not by rows at the mean of the index: a row of
/// 3,000 vectors of `parts` does not keep its two neighbors of 64 apart. With
/// `FYRR_TEST_STEP_ROWS = 1500` (debug builds) the two are copied into one segment, and the
/// long one stays alone.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_copies_short_lists_beside_a_long_one_on_storage() {
    use super::write_api::vector;
    const INDEX: &str = "vec_parts_idx";
    let (config, root) = setup_sized(Backend::Local, 0);
    // Vectors of zeros and ones keep a row's body under the 1 MiB of a row.
    let axis = |at: usize| -> Vec<u8> { (0..16).map(|d| u8::from(d == at % 16)).collect() };
    let single = |(n, length): (usize, usize)| {
        let parts: Vec<_> = (0..length).map(|j| axis(n + j)).collect();
        let row = json!({"id": format!("s{n}"), "text": "row", "vector": vector(n, 1024), "parts": parts});
        let settings = json!({"vectors": {"parts": {"dimensions": 16, "multi": true}}});
        if n == 0 {
            json!({"settings": settings, "upserts": [row]})
        } else {
            json!({"upserts": [row]})
        }
    };
    written(
        &config,
        &root,
        [3000, 64, 64].into_iter().enumerate().map(single),
    )
    .await;
    assert_eq!(segment_vectors(&config, INDEX).await, [3000, 64, 64]);
    let output = run_with(
        &config,
        &["writer", "maintain"],
        &[("FYRR_TEST_STEP_ROWS", "1500")],
    );
    assert!(output.status.success(), "{}", report(&output));
    let mut vectors = segment_vectors(&config, INDEX).await;
    vectors.sort_unstable();
    assert_eq!(vectors, [128, 3000]);
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// The vectors each segment of the vector index `index` holds, in the order of the manifest.
async fn segment_vectors(config: &Path, index: &str) -> Vec<u64> {
    let dataset = served(config).await;
    let stats = lance::index::DatasetIndexExt::index_statistics(&dataset, index).await;
    let stats: Value = serde_json::from_str(&stats.unwrap()).unwrap();
    stats["indices"]
        .as_array()
        .unwrap()
        .iter()
        .map(|segment| {
            let partitions = segment["partitions"].as_array().unwrap();
            partitions.iter().map(|p| p["size"].as_u64().unwrap()).sum()
        })
        .collect()
}

/// `writer maintain` with steps of `rows` rows (debug builds), and what it logged. It binds the
/// key of the queries again, as the writer that serves does.
async fn maintained(config: &Path, rows: &str) -> String {
    let key = super::write_api::secret(super::write_api::READ_KEY);
    let env = [
        ("FYRR_TEST_STEP_ROWS", rows),
        ("FYRR_TEST_READ_KEY", key.as_str()),
    ];
    let output = run_with(config, &["writer", "maintain"], &env);
    assert!(output.status.success(), "{}", report(&output));
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
    assert!(!stderr.contains("index_merge=skipped"), "{stderr}");
    assert_eq!(command(config, &["writer", "verify"])["verified"], true);
    stderr
}

/// The segments of each index.
async fn segments(config: &Path) -> std::collections::BTreeMap<String, usize> {
    let mut segments = std::collections::BTreeMap::new();
    for index in publication(config).await.1.indexes {
        *segments.entry(index.name).or_default() += 1;
    }
    segments
}

/// The documents and BM25 scores that the reader answers each of `queries` with, best first.
async fn scores(config: &Path, root: &Path, queries: &[Value]) -> Vec<Vec<(String, f64)>> {
    let reader = super::http_mcp::Reader::start_http(config, root).await;
    let mut all = Vec::new();
    for query in queries {
        let mut body = query.clone();
        body["limit"] = json!(50);
        body["fields"] = json!({"scores": true});
        // The scores are the point, not the time: a loaded host may pass the default 10 s.
        body["deadline_ms"] = json!(60_000);
        let (status, answer) = super::write_api_query::ask(&reader, body).await;
        assert_eq!(status, 200, "{answer}");
        let hits = answer["hits"].as_array().unwrap().iter();
        let hits = hits.map(|hit| {
            let score = hit["lexical_score"].as_f64().unwrap();
            (hit["root_id"].as_str().unwrap().to_owned(), score)
        });
        let hits: Vec<_> = hits.collect();
        assert!(!hits.is_empty(), "{query}");
        all.push(hits);
    }
    all
}

/// A row whose text holds words of one row, of every third and of all, and that is as long as
/// `n` says.
fn worded(n: usize) -> Value {
    let third = ["red", "green", "blue"][n % 3];
    json!({
        "id": format!("s{n}"),
        "text": format!("common needle{n} {third}{}", " filler".repeat(n % 5)),
        "word": format!("common word{n}"),
        "vector": super::write_api::vector(n, 1024),
    })
}

fn worded_queries() -> [Value; 4] {
    [
        json!({"query": "common needle7"}),
        json!({"query": "red filler"}),
        json!({"query": "needle3 green needle9"}),
        json!({"query": "word5 common", "query_attributes": [{"attribute": "word", "weight": 1.0}]}),
    ]
}

/// Single-row publications, the first of which asks for a full-text index of an attribute.
fn worded_singles() -> impl Iterator<Item = Value> {
    (0..32).map(|n| {
        let mut body = json!({"upserts": [worded(n)]});
        if n == 0 {
            body["settings"] = json!({
                "attributes": {"word": "string"},
                "attribute_indexes": {"word": {"full_text": true}},
            });
        }
        body
    })
}

/// A step merges no more of a full-text index than fits its budget: with
/// `FYRR_TEST_STEP_ROWS = 20` (debug builds) the 32 segments of 32 single-row publications
/// become one of 20 rows and one of 12, in two steps, also those of an attribute. Each other
/// scalar index is merged in one step. A run whose steps 32 rows fit leaves one segment, after
/// a compaction, too. Documents and scores stay the same.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn maintenance_merges_no_more_text_than_the_budget_of_a_step_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    written(&config, &root, worded_singles()).await;
    let written = segments(&config).await;
    assert!(written.values().all(|&n| n == 32), "{written:?}");
    let before = scores(&config, &root, &worded_queries()).await;
    let stderr = maintained(&config, "20").await;
    let tiers = stderr
        .matches("index_merge=done kind=tier rows=20 ")
        .count();
    assert_eq!(tiers, 2, "{stderr}");
    let tiered = segments(&config).await;
    for (name, &count) in &tiered {
        let bounded = ["fts_idx", "attrfts_word_idx", "vector_idx"].contains(&name.as_str());
        assert_eq!(count, if bounded { 2 } else { 1 }, "{tiered:?}");
    }
    assert!(tiered.contains_key("attr_word_idx"), "{tiered:?}");
    assert_eq!(scores(&config, &root, &worded_queries()).await, before);
    let stderr = maintained(&config, "64").await;
    assert!(stderr.contains("compaction=done"), "{stderr}");
    assert!(!stderr.contains("kind=tier"), "{stderr}");
    let whole = segments(&config).await;
    assert!(whole.values().all(|&n| n == 1), "{whole:?}");
    assert_eq!(scores(&config, &root, &worded_queries()).await, before);
    std::fs::remove_dir_all(root).unwrap();
}

/// A segment that no other fits next to is merged with none, so it would count the documents of
/// rows that are gone in the statistics of BM25 for as long as it lives. A step of its own
/// rewrites it: the scores are those of a merge of the whole index.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn maintenance_scores_as_one_merge_after_rows_of_a_full_segment_are_gone_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let pair = |n: usize| {
        let mut body = json!({"upserts": [worded(2 * n), worded(2 * n + 1)]});
        if n == 0 {
            body["settings"] = json!({"attributes": {"word": "string"},
                                      "attribute_indexes": {"word": {"full_text": true}}});
        }
        body
    };
    written(&config, &root, (0..6).map(pair)).await;
    // Segments of four rows, two fragments each.
    maintained(&config, "5").await;
    assert_eq!(segments(&config).await["fts_idx"], 3);
    // All of one fragment, and two rows that say so.
    let deletes = std::iter::once(json!({"deletes": ["s0", "s1"]}));
    written(&config, &root, deletes).await;
    let queries = worded_queries();
    let stale = scores(&config, &root, &queries).await;
    let stderr = maintained(&config, "5").await;
    // The two full-text indexes.
    let rewritten = stderr
        .matches("index_merge=done kind=merge rows=2 ")
        .count();
    assert_eq!(rewritten, 2, "{stderr}");
    assert_eq!(segments(&config).await["fts_idx"], 4);
    // Nothing is left to do.
    let stderr = maintained(&config, "5").await;
    assert!(!stderr.contains("index_merge=done"), "{stderr}");
    // The same of the second segment, which then fits next to the first: it is merged with it,
    // and not rewritten as well.
    let deletes = std::iter::once(json!({"deletes": ["s4", "s5"]}));
    written(&config, &root, deletes).await;
    let stderr = maintained(&config, "5").await;
    for kind in ["tier", "merge"] {
        let steps = format!("index_merge=done kind={kind} rows=4 ");
        assert_eq!(stderr.matches(&steps).count(), 2, "{stderr}");
    }
    assert_eq!(segments(&config).await["fts_idx"], 3);
    let tiered = scores(&config, &root, &queries).await;
    maintained(&config, "64").await;
    assert_eq!(segments(&config).await["fts_idx"], 1);
    assert_eq!(scores(&config, &root, &queries).await, tiered);
    assert_ne!(stale, tiered);
    std::fs::remove_dir_all(root).unwrap();
}

/// A run that Lance packs by the rows that are left can read far more than a step: here two
/// segments of four rows, of which one row each is left, before another run of two single rows.
/// With the files priced by their bytes (`FYRR_TEST_TEXT_ROW_BYTES`, debug builds) that run
/// waits, and the steps rewrite its stale segments first. The scores end as those of one merge.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn maintenance_rewrites_stale_text_before_a_run_whose_files_pass_a_step_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let single = |n: usize| {
        let mut row = worded(n);
        row.as_object_mut().unwrap().remove("word");
        json!({ "upserts": [row] })
    };
    written(&config, &root, (0..16).map(single)).await;
    maintained(&config, "4").await;
    assert_eq!(segments(&config).await["fts_idx"], 4);
    let gone = ["s0", "s1", "s2", "s4", "s5", "s6"];
    written(&config, &root, std::iter::once(json!({ "deletes": gone }))).await;
    written(&config, &root, (16..18).map(single)).await;
    let indexes = lance::index::DatasetIndexExt::load_indices(&served(&config).await)
        .await
        .unwrap();
    let text = indexes.iter().filter(|segment| segment.name == "fts_idx");
    let files = text.map(|segment| segment.files.iter().flatten().map(|f| f.size_bytes).sum());
    let largest: u64 = files.max().unwrap();
    // A segment of four rows costs two of the three rows of a step, and the run of the first
    // two about four, while it holds two rows that are left.
    let row = (largest / 2).to_string();
    let key = super::write_api::secret(super::write_api::READ_KEY);
    let env = [
        ("FYRR_TEST_STEP_ROWS", "3"),
        ("FYRR_TEST_TEXT_ROW_BYTES", row.as_str()),
        ("FYRR_TEST_READ_KEY", key.as_str()),
    ];
    let output = run_with(&config, &["writer", "maintain"], &env);
    assert!(output.status.success(), "{}", report(&output));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("index_merge=skipped"), "{stderr}");
    // The other indexes merge all rows in one step, and the vector one copies.
    let all = format!(
        "rows={} ",
        served(&config).await.count_rows(None).await.unwrap()
    );
    let mut steps = stderr.lines().filter(|line| {
        line.contains("index_merge=done") && !line.contains("kind=copy") && !line.contains(&all)
    });
    assert!(steps.next().unwrap().contains(" rows=1 "), "{stderr}");
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    let tiered = scores(&config, &root, &worded_queries()[..3]).await;
    maintained(&config, "64").await;
    assert_eq!(segments(&config).await["fts_idx"], 1);
    assert_eq!(scores(&config, &root, &worded_queries()[..3]).await, tiered);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer killed in the second of two tiers, before each write of it: the first one stands and
/// is served, and the next process, which takes the lease over, merges the rest. Documents and
/// scores stay the same throughout.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn maintenance_killed_between_two_tiers_of_text_converges_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let mut rows = 0;
    for boundary in [
        "_tokens.lance",
        "/_versions/",
        "/publications/",
        "/head.json",
    ] {
        let full = rows / 3;
        let single = |n: usize| {
            let mut row = worded(n);
            row.as_object_mut().unwrap().remove("word");
            json!({ "upserts": [row] })
        };
        written(&config, &root, (rows..rows + 6).map(single)).await;
        rows += 6;
        let queries = &worded_queries()[1..2];
        let before = scores(&config, &root, queries).await;
        assert_eq!(segments(&config).await["fts_idx"], full + 6);

        let fired = Arc::new(AtomicBool::new(false));
        let resume = Arc::new(AtomicBool::new(false));
        let (observed, release) = (fired.clone(), resume.clone());
        let tiers = std::sync::atomic::AtomicUsize::new(0);
        let published = std::sync::atomic::AtomicU64::new(0);
        let hook: corrections::BoundaryHook = Arc::new(move |request, body, response| {
            if response || !request.starts_with("PUT ") {
                return false;
            }
            // A publication, and no renewal of the lease.
            let head = request.contains("/head.json").then(|| {
                let head: Value = serde_json::from_slice(body).unwrap_or_default();
                head["content"]["sequence"].as_u64().unwrap_or_default()
            });
            let advances = head
                .is_none_or(|sequence| published.fetch_max(sequence, Ordering::SeqCst) < sequence);
            // Each tier writes the words of its one partition.
            let text = request.contains("_tokens.lance");
            let second =
                tiers.fetch_add(usize::from(text), Ordering::SeqCst) + usize::from(text) >= 2;
            let selected = second
                && advances
                && request.contains(boundary)
                && !observed.swap(true, Ordering::SeqCst);
            while selected && !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            selected
        });
        let (endpoint, mut guard) = corrections::proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            hook,
        );
        guard.resume = resume.clone();
        let mut maintain = host_command(&proxied(&config, &endpoint));
        maintain
            .args(["writer", "maintain"])
            .env("FYRR_TEST_STEP_ROWS", "3")
            .env(
                "FYRR_TEST_READ_KEY",
                super::write_api::secret(super::write_api::READ_KEY),
            );
        let mut process = coordination::CommitProcess::from_command(maintain, resume.clone());
        let began = Instant::now();
        while !fired.load(Ordering::SeqCst) {
            assert!(
                began.elapsed() < Duration::from_secs(90)
                    && process.child().try_wait().unwrap().is_none(),
                "boundary {boundary} was not reached"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        process.child().kill().unwrap();
        let output = process.finish();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(stderr.matches("kind=tier rows=3 ").count(), 1, "{stderr}");
        resume.store(true, Ordering::SeqCst);
        drop(guard);
        assert_eq!(segments(&config).await["fts_idx"], full + 4, "{boundary}");
        assert_eq!(scores(&config, &root, queries).await, before, "{boundary}");
        let lease = publication(&config).await.0.lease.unwrap();
        let remaining = (lease.expires_at - fyrr_core::clock::now())
            .to_std()
            .unwrap_or_default();
        fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
        let stderr = maintained(&config, "3").await;
        assert!(!stderr.contains("kind=tier"), "{boundary}: {stderr}");
        assert_eq!(segments(&config).await["fts_idx"], full + 2, "{boundary}");
        assert_eq!(scores(&config, &root, queries).await, before, "{boundary}");
    }
    let dataset = served(&config).await;
    for n in 0..rows {
        let one = dataset.count_rows(Some(format!("root_id = 's{n}'"))).await;
        assert_eq!(one.unwrap(), 1, "s{n}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer killed before each write of a step that joins many fragments, its rewrite, its
/// index segments, its manifest and its head, and between the two groups of a step that
/// rewrites two fragments with deletions: the served version stays, the next run recovers
/// and compacts, and no row is lost or doubled.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_killed_while_it_joins_neighbors_converges_on_storage() {
    use super::write_api::vector;
    let (config, root) = setup_sized(Backend::Local, 0);
    let mut rows = 0;
    let cases = [
        ("/_versions/", 0),
        // The write between them leaves the same state as this one.
        ("/_versions/", 2),
        ("/publications/", 0),
        ("/head.json", 0),
        ("/data/", 1),
    ];
    for (boundary, nth) in cases {
        let single = |n: usize| json!({"upserts": [{"id": format!("s{n}"), "text": "row", "vector": vector(n, 1024)}]});
        written(&config, &root, (rows..rows + 4).map(single)).await;
        rows += 4;
        // Merges the indexes, so that the next run joins all fragments.
        success(&config, &["writer", "maintain"]);
        let deletions = boundary == "/data/";
        if deletions {
            let two = (0..2).map(|t| {
                let rows = (0..2).map(|n| {
                    json!({"id": format!("t{t}-{n}"), "text": "row", "vector": vector(n, 1024)})
                });
                json!({"upserts": rows.collect::<Vec<_>>()})
            });
            let deletes = (0..2).map(|t| json!({"deletes": [format!("t{t}-0")]}));
            written(&config, &root, two.chain(deletes)).await;
        } else {
            assert_eq!(joinable(&config).await, [fragments(&config).await.len()]);
        }
        let before = publication(&config).await.1.sequence;
        let shape = fragments(&config).await;
        assert!(shape.len() >= 4, "{shape:?}");

        let fired = Arc::new(AtomicBool::new(false));
        let resume = Arc::new(AtomicBool::new(false));
        let (observed, release) = (fired.clone(), resume.clone());
        let seen = std::sync::atomic::AtomicUsize::new(0);
        let hook: corrections::BoundaryHook = Arc::new(move |request, body, response| {
            let content = boundary != "/head.json"
                || serde_json::from_slice::<Value>(body).is_ok_and(|head| {
                    head["content"]["sequence"]
                        .as_u64()
                        .is_some_and(|s| s > before)
                });
            let selected = !response
                && request.starts_with("PUT ")
                && request.contains(boundary)
                && content
                && seen.fetch_add(1, Ordering::SeqCst) == nth
                && !observed.swap(true, Ordering::SeqCst);
            while selected && !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            selected
        });
        let (endpoint, mut guard) = corrections::proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            hook,
        );
        guard.resume = resume.clone();
        let faulty = proxied(&config, &endpoint);
        let args = ["writer", "maintain"];
        let mut process =
            coordination::CommitProcess::spawn_command(&faulty, &args, resume.clone());
        let began = Instant::now();
        while !fired.load(Ordering::SeqCst) {
            assert!(
                began.elapsed() < Duration::from_secs(90)
                    && process.child().try_wait().unwrap().is_none(),
                "boundary {boundary} {nth} was not reached"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        process.child().kill().unwrap();
        assert!(!process.finish().status.success());
        resume.store(true, Ordering::SeqCst);
        drop(guard);
        let (head, after) = publication(&config).await;
        assert_eq!(after.sequence, before, "{boundary} {nth}");
        assert_eq!(fragments(&config).await, shape, "{boundary} {nth}");
        let remaining = (head.lease.unwrap().expires_at - fyrr_core::clock::now())
            .to_std()
            .unwrap_or_default();
        fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
        command(&config, &args);
        let shape = fragments(&config).await;
        if deletions {
            assert!(shape.iter().all(|(_, deleted)| !deleted), "{shape:?}");
        } else {
            assert_eq!(shape, [(rows, false)], "{boundary} {nth}");
        }
        let dataset = served(&config).await;
        for n in 0..rows {
            let one = dataset.count_rows(Some(format!("root_id = 's{n}'"))).await;
            assert_eq!(one.unwrap(), 1, "{boundary} {nth}: s{n}");
        }
        for kept in ["t0-1", "t1-1"].iter().filter(|_| deletions) {
            let one = dataset
                .count_rows(Some(format!("root_id = '{kept}'")))
                .await;
            assert_eq!(one.unwrap(), 1, "{boundary} {nth}: {kept}");
        }
        assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A wide step that runs out of time does not end the run: six fragments with a deletion
/// each are rewritten in one step, whose second data file never lands within the step. The
/// run goes on with one fragment a step, as many as it takes, and reaches its end.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_goes_on_narrow_after_a_wide_step_ran_out_of_time_on_storage() {
    use super::write_api::vector;
    let (config, root) = setup_sized(Backend::Local, 0);
    let three = (0..6).map(|t| {
        let rows = (0..3)
            .map(|n| json!({"id": format!("t{t}-{n}"), "text": "row", "vector": vector(n, 1024)}));
        json!({"upserts": rows.collect::<Vec<_>>()})
    });
    let deletes = (0..6).map(|t| json!({"deletes": [format!("t{t}-1")]}));
    written(&config, &root, three.chain(deletes)).await;
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text + "[writer.maintenance]\nstep_max_duration='10s'\n",
    )
    .unwrap();
    assert_eq!(publication(&config).await.1.maintenance_completed_at, None);

    // The second data file is held until the run writes a third, after the step's deadline,
    // or has ended.
    let data = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let resume = Arc::new(AtomicBool::new(false));
    let (seen, release) = (data.clone(), resume.clone());
    let hook: corrections::BoundaryHook = Arc::new(move |request, _, response| {
        if response || !request.starts_with("PUT ") || !request.contains("/data/") {
            return false;
        }
        match seen.fetch_add(1, Ordering::SeqCst) {
            0 => false,
            1 => {
                while !release.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
                true
            }
            _ => {
                release.store(true, Ordering::SeqCst);
                false
            }
        }
    });
    let (endpoint, mut guard) = corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    guard.resume = resume.clone();
    let output = run(&proxied(&config, &endpoint), &["writer", "maintain"]);
    resume.store(true, Ordering::SeqCst);
    drop(guard);
    assert!(output.status.success(), "{}", report(&output));
    let done: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(done["compaction_steps"], 6, "{done}");
    // Two files of the wide step, one of each narrow one.
    assert_eq!(data.load(Ordering::SeqCst), 8);
    let shape = fragments(&config).await;
    assert!(shape.iter().all(|(_, deleted)| !deleted), "{shape:?}");
    assert!(
        publication(&config)
            .await
            .1
            .maintenance_completed_at
            .is_some()
    );
    assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A join that no step can finish does not keep a run from its end. Of three fragments only
/// the second and the third, of one publication, can be joined, and the file they are joined in
/// is not written within a step: the run joins nothing, merges the indexes and completes. The
/// next run, of another process, gets no further with a wide step of all three, which the same
/// segments answer for by then, and joins the first two.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_completes_without_a_join_that_runs_out_of_time_on_storage() {
    use super::write_api::{self, WRITE_KEY, vector};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    write_api::configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text + "[writer.serve]\nmaintenance=false\n[writer.maintenance]\nstep_max_duration='5s'\n",
    )
    .unwrap();
    let batch = |rows: std::ops::Range<usize>| {
        let row = |n| json!({"id": format!("s{n}"), "text": "row", "vector": vector(n, 1024)});
        json!({"upserts": rows.map(row).collect::<Vec<_>>()})
    };
    let writer = write_api::Writer::start(&config, &root, address).await;
    let (a, b, c) = (batch(0..6), batch(6..10), batch(10..14));
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &a).await.0, 200);
    // Both wait for the lease, so that one publication takes them.
    let lease = write_api::held_lease(&config).await;
    let before = write_api::objects(&config, "dataset.lance/data").len();
    let (b, c, ()) = tokio::join!(
        writer.post(WRITE_KEY, "dense-fixture", &b),
        writer.post(WRITE_KEY, "dense-fixture", &c),
        async {
            write_api::enqueued(&writer, &config, before, 2).await;
            lease.release().await.unwrap();
        }
    );
    assert_eq!((b.0, c.0), (200, 200));
    drop(writer);
    assert_eq!(
        fragments(&config).await,
        [(6, false), (4, false), (4, false)]
    );
    assert_eq!(joinable(&config).await, [2]);
    let mut completed = publication(&config).await.1.maintenance_completed_at;
    assert_eq!(completed, None);
    // The steps of a run that do not finish: a wide one and a pair, then a wide one only.
    for (tries, shape) in [
        (2, vec![(6, false), (4, false), (4, false)]),
        (1, vec![(4, false), (10, false)]),
    ] {
        // The data file of each of these steps is held until the run writes one that is not, an
        // index file after them, or has ended.
        let files = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let resume = Arc::new(AtomicBool::new(false));
        let (count, release) = (files.clone(), resume.clone());
        let hook: corrections::BoundaryHook = Arc::new(move |request, _, response| {
            if response || !request.starts_with("PUT ") {
                return false;
            }
            let held = request.contains("/data/") && count.fetch_add(1, Ordering::SeqCst) < tries;
            if !held && request.contains("/_indices/") {
                release.store(true, Ordering::SeqCst);
            }
            while held && !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
            held
        });
        let (endpoint, mut guard) = corrections::proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            hook,
        );
        guard.resume = resume.clone();
        let output = run(&proxied(&config, &endpoint), &["writer", "maintain"]);
        resume.store(true, Ordering::SeqCst);
        drop(guard);
        assert!(output.status.success(), "{}", report(&output));
        assert!(files.load(Ordering::SeqCst) >= tries);
        assert_eq!(fragments(&config).await, shape);
        let manifest = publication(&config).await.1;
        let names: std::collections::BTreeSet<_> =
            manifest.indexes.iter().map(|index| &index.name).collect();
        assert_eq!(names.len(), manifest.indexes.len(), "one segment of each");
        assert!(manifest.maintenance_completed_at > completed);
        completed = manifest.maintenance_completed_at;
        let dataset = served(&config).await;
        for n in 0..14 {
            let one = dataset.count_rows(Some(format!("root_id = 's{n}'"))).await;
            assert_eq!(one.unwrap(), 1, "s{n}");
        }
        assert_eq!(command(&config, &["writer", "verify"])["verified"], true);
        if tries == 2 {
            // The cleanup of the first run has files to remove.
            let done: Value = serde_json::from_slice(&output.stdout).unwrap();
            assert!(done["deleted_files"].as_u64().unwrap() > 0, "{done}");
        }
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// An applied members snapshot stored again under another name is still the
/// applied one: maintenance does not take it as pending.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_ignores_an_alias_of_an_applied_member_snapshot() {
    let (worker, commit, root) =
        incremental::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8));
    publish_initial(&worker, &commit, &root);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == fyrr_core::connector::SyncKind::Members)
        .unwrap();
    let config = fyrr_core::config::load(&worker).unwrap().config;
    let (store, namespace) = fyrr_reader::storage::namespace_store(&config).unwrap();
    let alias = namespace
        .join("envelopes")
        .join("env-ffffffffffffffffffffffffffffffff.json");
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.put(&alias, bytes.into()).await.unwrap();
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
    let output = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "writer maintain: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Maintenance drains authorization at every boundary, but reads a pending
/// content envelope only at the first one, beside the envelope cleanups and
/// the version cleanup, which read every envelope: 4 GETs, as before #455.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_reads_a_pending_content_envelope_a_bounded_number_of_times() {
    let (worker, commit, root) =
        incremental::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8));
    input(
        &root,
        json!({"epoch":1, "content":[[doc("a","r1","fixture document 1")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (_, pending) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| {
            e.source_id == "incremental" && e.kind == fyrr_core::connector::SyncKind::Content
        })
        .unwrap();
    let gets = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observed = gets.clone();
    let name = format!("/envelopes/{}.json", pending.envelope_id);
    let hook: corrections::BoundaryHook = Arc::new(move |request, _, after| {
        if !after && request.starts_with("GET ") && request.contains(&name) {
            observed.fetch_add(1, Ordering::SeqCst);
        }
        false
    });
    let (endpoint, _proxy) = corrections::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    command(&proxied(&commit, &endpoint), &["writer", "maintain"]);
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        1
    );
    let gets = gets.load(Ordering::SeqCst);
    assert!(gets <= 4, "{gets} GETs of the one pending content envelope");
    std::fs::remove_dir_all(root).unwrap();
}

/// A revision conflict is rejected, never applied: it has no receipt while the
/// manifest is retained, and nothing tells once maintenance deleted it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_a_receipt_of_a_revision_conflict_is_unpublished_then_expired() {
    let (worker, commit, root) =
        incremental::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8));
    input(
        &root,
        json!({"epoch":1,"content":[[replacement("a","r2","absent","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let (_, manifest) = publication(&commit).await;
    let id = manifest
        .open_rejections
        .first()
        .expect("the writer rejected the conflict");
    assert!(!manifest.envelope_ids.contains(id));
    let fails_with = |error: &str| {
        let output = host_command(&commit)
            .args(["writer", "commit", "--receipt", id])
            .output()
            .unwrap();
        !output.status.success() && String::from_utf8_lossy(&output.stderr).contains(error)
    };
    assert!(
        fails_with("receipt_unpublished"),
        "while the manifest is retained"
    );
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, ns) = fyrr_reader::storage::namespace_store(&config).unwrap();
    let path = ns
        .join("publications")
        .join(format!("{}.json", manifest.publication_id));
    input(
        &root,
        json!({"epoch":2,"content":[[doc("b","r1","fixture document 1")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    command(&commit, &["writer", "maintain"]);
    fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
    command(&commit, &["writer", "maintain"]);
    command(&commit, &["writer", "maintain"]);
    assert!(matches!(
        store.head(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
    assert!(fails_with("receipt_expired"), "after retention");
    std::fs::remove_dir_all(root).unwrap();
}

/// A retained manifest that is missing is no error of `writer status`, which warns,
/// also when the purge warning is due anyway; `writer maintain` refuses it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_status_warns_of_a_missing_retained_manifest_near_the_purge_window() {
    let (worker, commit, root) =
        incremental::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8));
    let (_, prior) = publication(&commit).await;
    input(
        &root,
        json!({"epoch":1, "content":[[doc("a","r1","fixture document 1")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let (_, current) = publication(&commit).await;
    assert_eq!(
        current.previous_publication_id.as_ref(),
        Some(&prior.publication_id)
    );
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, ns) = fyrr_reader::storage::namespace_store(&config).unwrap();
    store
        .delete(
            &ns.join("publications")
                .join(format!("{}.json", prior.publication_id)),
        )
        .await
        .unwrap();
    let warns = || {
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["pending_envelopes"], 0, "{status}");
        assert_eq!(
            status["warnings"],
            json!(["physical_purge_deadline_at_risk"]),
            "{status}"
        );
    };
    warns();
    let window = config.writer.purge_window.as_duration();
    fyrr_core::clock::advance(window - fyrr_core::limits::VERSION_GRACE / 2).unwrap();
    warns();
    let maintain = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&maintain.stderr).contains("publication_invalid"));
    std::fs::remove_dir_all(root).unwrap();
}

/// On a namespace with a short history, status and a retained receipt read the
/// publications as often as main at most.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_status_and_a_receipt_read_no_more_publications_than_main() {
    let (worker, commit, root) =
        incremental::fixture_host_at(8, true, "dense-fixture", setup_sized(Backend::Local, 8));
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 1")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let (_, manifest) = publication(&commit).await;
    let id = manifest.envelope_ids.first().unwrap();
    let reads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = reads.clone();
    let hook: corrections::BoundaryHook = Arc::new(move |request, _, after| {
        if !after && request.starts_with("GET ") {
            observed.lock().unwrap().push(request.to_owned());
        }
        false
    });
    let (endpoint, _proxy) = corrections::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let observed = proxied(&commit, &endpoint);
    // The GETs of publications since the last call.
    let count = || {
        let reads = std::mem::take(&mut *reads.lock().unwrap());
        reads
            .iter()
            .filter(|read| read.contains("/publications/"))
            .count()
    };
    assert_eq!(
        command(&observed, &["writer", "status"])["pending_envelopes"],
        0
    );
    let status = count();
    let receipt = command(&observed, &["writer", "commit", "--receipt", id]);
    assert_eq!(receipt["publication_id"], manifest.publication_id);
    let receipt = count();
    std::fs::remove_dir_all(root).unwrap();
    // Main: 7 and 1.
    assert!(
        status <= 7 && receipt == 1,
        "writer status {status}, receipt {receipt}"
    );
}
