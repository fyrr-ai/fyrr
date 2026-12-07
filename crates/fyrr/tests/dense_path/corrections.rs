//! Durability, ACL revision and private-mirror regressions on RustFS.
use super::boundary::{BoundaryHook, HeadReads, ProxyGuard, RequestGate, proxy, proxy_at_boundary};
use super::*;
#[path = "corrections/local.rs"]
mod local;
use std::collections::BTreeSet;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[test]
#[ignore = "proxy guard invariant included in scripts/ci correction durability selection"]
fn correction_durability_proxy_guard_preserves_panics() {
    let guard = || ProxyGuard {
        wake: None,
        stop: Arc::new(AtomicBool::new(false)),
        resume: Arc::new(AtomicBool::new(false)),
        thread: Some(std::thread::spawn(|| panic!("proxy panic"))),
    };
    let proxy_panic = std::panic::catch_unwind(|| drop(guard())).unwrap_err();
    assert_eq!(proxy_panic.downcast_ref::<&str>(), Some(&"proxy panic"));
    let caller_panic = std::panic::catch_unwind(|| {
        let _guard = guard();
        panic!("caller panic");
    })
    .unwrap_err();
    assert_eq!(caller_panic.downcast_ref::<&str>(), Some(&"caller panic"));
}

/// The content envelopes in the log, whether a cursor confirmed them or not.
async fn stored_content(
    store: &dyn object_store::ObjectStore,
    namespace: &object_store::path::Path,
) -> Vec<fyrr_core::envelope::PreparedEnvelope> {
    let listed = store
        .list_with_delimiter(Some(&namespace.clone().join("envelopes")))
        .await
        .unwrap();
    let mut stored: Vec<fyrr_core::envelope::PreparedEnvelope> = Vec::new();
    for object in listed.objects {
        stored.push(
            fyrr_reader::storage::read_contract(store, &object.location)
                .await
                .unwrap(),
        );
    }
    stored.retain(|e| e.kind == fyrr_core::connector::SyncKind::Content);
    stored
}

async fn all_pending(
    config: &fyrr_core::config::Config,
) -> Vec<fyrr_core::envelope::PreparedEnvelope> {
    let head = fyrr_reader::storage::optional_head(config)
        .await
        .unwrap()
        .unwrap();
    fyrr_writer::commit::pending(config, &head).await.unwrap()
}

async fn pending_content(
    config: &fyrr_core::config::Config,
) -> Vec<fyrr_core::envelope::PreparedEnvelope> {
    let mut pending = all_pending(config).await;
    pending.retain(|e| e.kind == fyrr_core::connector::SyncKind::Content);
    pending
}

fn ids(envelopes: &[fyrr_core::envelope::PreparedEnvelope]) -> BTreeSet<String> {
    envelopes.iter().map(|e| e.envelope_id.clone()).collect()
}

/// The envelopes the publications name as applied.
async fn published_envelopes(
    store: &dyn object_store::ObjectStore,
    namespace: &object_store::path::Path,
) -> BTreeSet<String> {
    let listed = store
        .list_with_delimiter(Some(&namespace.clone().join("publications")))
        .await
        .unwrap();
    let mut applied = BTreeSet::new();
    for object in listed.objects {
        let manifest: fyrr_core::publication::ContentManifest =
            fyrr_reader::storage::read_contract(store, &object.location)
                .await
                .unwrap();
        applied.extend(manifest.envelope_ids);
    }
    applied
}

/// The content envelopes the publications name as applied.
async fn published_content(
    store: &dyn object_store::ObjectStore,
    namespace: &object_store::path::Path,
) -> BTreeSet<String> {
    let applied = published_envelopes(store, namespace).await;
    let content = ids(&stored_content(store, namespace).await);
    applied.intersection(&content).cloned().collect()
}

async fn pending_listings(
    config: &fyrr_core::config::Config,
) -> Vec<fyrr_core::envelope::PreparedEnvelope> {
    let mut pending = all_pending(config).await;
    pending.retain(|e| e.kind == fyrr_core::connector::SyncKind::Reconcile);
    pending
}

fn root_ids(envelope: &fyrr_core::envelope::PreparedEnvelope) -> Vec<&str> {
    let fyrr_core::envelope::EnvelopePayload::Content(payload) = &envelope.payload else {
        panic!("content envelope expected");
    };
    payload
        .documents
        .iter()
        .map(|d| d.root_id.as_str())
        .collect()
}

fn served(config: &std::path::Path) -> Vec<String> {
    let found = success(
        config,
        &[
            "reader",
            "search",
            "fixture query",
            "--output",
            "content",
            "--limit",
            "75",
        ],
    );
    let mut served: Vec<_> = found["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["content"].as_str().unwrap().to_owned())
        .collect();
    served.sort();
    served
}

#[tokio::test]
#[ignore = "real executable and RustFS fixture; scripts/ci"]
async fn correction_durability_acl_and_private_mirror_on_storage() {
    let (config, root) = setup();
    let original = std::fs::read_to_string(&config).unwrap();
    let text = original
        .split("[[sources]]")
        .take(2)
        .collect::<Vec<_>>()
        .join("[[sources]]");
    // The committer takes all that waits in one group. The worker has one document
    // per page: the first read takes two.
    let commit = root.join("commit.toml");
    std::fs::write(&commit, &text).unwrap();
    let text = format!("{text}\n# fyrr-test-group-rows = 1\n");
    std::fs::write(&config, &text).unwrap();
    let sources = root.join("sources");
    // This directory was created solely by setup in this test.
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir(&sources).unwrap();
    let file = sources.join("0.txt");
    let second = sources.join("1.txt");
    std::fs::write(&file, "fixture document 1").unwrap();
    std::fs::write(&second, "fixture document 2").unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace_exactly("stdio_readers = [\"grp:allow\"]", "stdio_readers = []", 1),
    )
    .unwrap();
    let reject = Arc::new(AtomicBool::new(true));
    let revoke = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let (proxy_endpoint, thread) = proxy(
        endpoint.clone(),
        reject.clone(),
        revoke.clone(),
        revoked.clone(),
        stop.clone(),
        None,
        None,
    );
    let proxied = root.join("proxy.toml");
    std::fs::write(
        &proxied,
        text.replace_exactly(&endpoint, &proxy_endpoint, 1),
    )
    .unwrap();
    let failed = run(&proxied, &["writer", "sync"]);
    assert!(
        !failed.status.success(),
        "cursor PUT must fail after envelope durability"
    );
    assert!(String::from_utf8_lossy(&failed.stdout).contains("sync_lease_lost"));
    assert!(!String::from_utf8_lossy(&failed.stdout).contains("batch_rejected"));
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, path) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let stored = stored_content(store.as_ref(), &path).await;
    assert_eq!(stored.len(), 1, "envelope PUT succeeded");
    let unconfirmed = &stored[0].envelope_id;
    assert!(
        pending_content(&loaded.config).await.is_empty(),
        "no cursor write confirmed the envelope"
    );
    let cursor_path = path.clone().join("cursors").join("allowed-content.json");
    let cursor = cursor_state(store.as_ref(), &cursor_path).await;
    assert_eq!(
        cursor.sequence, 0,
        "the lease exists, but no cursor progress was saved"
    );
    assert_eq!(cursor.cursor, None);
    reject.store(false, Ordering::Relaxed);
    // The document changed between the attempts.
    std::fs::write(&file, "fixture document 0").unwrap();
    let resumed = run(&config, &["writer", "sync"]);
    assert!(resumed.status.success(), "{}", report(&resumed));
    assert!(
        String::from_utf8_lossy(&resumed.stdout).contains("\"upserts\":2"),
        "the unconfirmed page is read again, then the next one"
    );
    let confirmed = pending_content(&loaded.config).await;
    assert_eq!(confirmed.len(), 2);
    assert_eq!(confirmed[0].sequence, 1);
    assert_eq!(root_ids(&confirmed[0]), ["0.txt"]);
    assert_eq!(confirmed[1].sequence, 2);
    assert_eq!(root_ids(&confirmed[1]), ["1.txt"]);
    let mut unconfirmed = BTreeSet::from([unconfirmed.clone()]);
    // A -> B -> A before one publication must contain only the final A. The
    // first read of B is not confirmed, and keeps what was confirmed before it.
    std::fs::write(&second, "fixture document 3").unwrap();
    reject.store(true, Ordering::Relaxed);
    let failed = run(&proxied, &["writer", "sync"]);
    assert!(!failed.status.success());
    assert!(String::from_utf8_lossy(&failed.stdout).contains("sync_lease_lost"));
    assert_eq!(
        ids(&pending_content(&loaded.config).await),
        ids(&confirmed),
        "a failed cursor write keeps the envelopes confirmed before it"
    );
    unconfirmed.extend(
        ids(&stored_content(store.as_ref(), &path).await)
            .difference(&ids(&confirmed))
            .cloned(),
    );
    assert_eq!(unconfirmed.len(), 2);
    reject.store(false, Ordering::Relaxed);
    synced(&config);
    std::fs::write(&second, "fixture document 2").unwrap();
    synced(&config);
    let confirmed = ids(&pending_content(&loaded.config).await);
    assert_eq!(confirmed.len(), 4);
    assert!(confirmed.is_disjoint(&unconfirmed));
    assert_eq!(
        ids(&stored_content(store.as_ref(), &path).await),
        &confirmed | &unconfirmed,
        "a later read deletes no unconfirmed envelope"
    );
    success(&commit, &["writer", "commit"]);
    assert_eq!(
        published_content(store.as_ref(), &path).await,
        confirmed,
        "the publication applied exactly the confirmed envelopes"
    );
    assert_eq!(
        served(&config),
        ["fixture document 0", "fixture document 2"],
        "the content of the last reads, each document once"
    );
    // Every confirmed envelope counts for the next read, not only the newest:
    // the restored revision is the published one, with a change pending.
    std::fs::write(&file, "fixture document 1").unwrap();
    success(&config, &["writer", "sync"]);
    std::fs::remove_file(&second).unwrap();
    success(&config, &["writer", "sync"]);
    std::fs::write(&file, "fixture document 0").unwrap();
    let restored = run(&config, &["writer", "sync"]);
    assert!(restored.status.success(), "{}", report(&restored));
    assert!(String::from_utf8_lossy(&restored.stdout).contains("\"upserts\":1"));
    success(&commit, &["writer", "commit"]);
    assert_eq!(served(&config), ["fixture document 0"]);
    // A full read whose cursor write failed resets nothing: the next read
    // starts at the cursor that is stored, and its page takes the sequence.
    let before_reset = cursor_state(store.as_ref(), &cursor_path).await;
    assert!(before_reset.cursor.is_some());
    std::fs::write(&file, "fixture document 1").unwrap();
    reject.store(true, Ordering::Relaxed);
    assert!(
        !run(&proxied, &["writer", "sync", "--full"])
            .status
            .success()
    );
    let retained = cursor_state(store.as_ref(), &cursor_path).await;
    assert_eq!(retained.sequence, before_reset.sequence);
    assert_eq!(retained.cursor, before_reset.cursor);
    assert_eq!(
        retained.rejection_generation,
        before_reset.rejection_generation
    );
    assert!(retained.lease.as_ref().unwrap().epoch > before_reset.lease.as_ref().unwrap().epoch);
    reject.store(false, Ordering::Relaxed);
    let restarted = run(&config, &["writer", "sync"]);
    assert!(restarted.status.success(), "{}", report(&restarted));
    assert!(String::from_utf8_lossy(&restarted.stdout).contains("\"upserts\":1"));
    let recovered = cursor_state(store.as_ref(), &cursor_path).await;
    assert_eq!(recovered.sequence, before_reset.sequence + 1);
    std::fs::write(&file, "fixture document 0").unwrap();
    synced(&config);
    let pending = pending_content(&loaded.config).await;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].sequence, before_reset.sequence + 1);
    assert_eq!(pending[0].cursor.start, before_reset.cursor);
    assert_eq!(pending[1].sequence, before_reset.sequence + 2);
    assert_eq!(pending[1].cursor.start, recovered.cursor);
    let fyrr_core::envelope::EnvelopePayload::Content(restored) = &pending[1].payload else {
        panic!("content envelope expected");
    };
    assert_eq!(
        restored.documents[0].records, 1,
        "published A with pending B needs materialized A, not presence"
    );
    let fyrr_core::envelope::EnvelopePayload::Content(replacement) = &pending[0].payload else {
        panic!("content envelope expected");
    };
    assert_eq!(
        restored.documents[0].expected_prior_revision, replacement.documents[0].source_revision,
        "restored A follows the durable pending B revision"
    );
    success(&commit, &["writer", "commit"]);
    let latest = success(
        &config,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    assert_eq!(latest["hits"].as_array().unwrap().len(), 1);
    assert_eq!(latest["hits"][0]["content"], "fixture document 0");
    // Cron may commit before the failed sync is restarted. The commit leaves
    // the unconfirmed envelope out, and the restarted sync reads its page again.
    let before_applied = cursor_state(store.as_ref(), &cursor_path).await;
    std::fs::write(&file, "fixture document 1").unwrap();
    reject.store(true, Ordering::Relaxed);
    assert!(!run(&proxied, &["writer", "sync"]).status.success());
    let published = published_content(store.as_ref(), &path).await;
    success(&commit, &["writer", "commit"]);
    assert_eq!(published_content(store.as_ref(), &path).await, published);
    let latest = success(
        &config,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    assert_eq!(latest["hits"].as_array().unwrap().len(), 1);
    assert_eq!(latest["hits"][0]["content"], "fixture document 0");
    let retained = cursor_state(store.as_ref(), &cursor_path).await;
    assert_eq!(retained.sequence, before_applied.sequence);
    assert_eq!(retained.cursor, before_applied.cursor);
    assert_eq!(
        retained.rejection_generation,
        before_applied.rejection_generation
    );
    reject.store(false, Ordering::Relaxed);
    let restarted = run(&config, &["writer", "sync"]);
    assert!(restarted.status.success(), "{}", report(&restarted));
    assert!(String::from_utf8_lossy(&restarted.stdout).contains("\"upserts\":1"));
    let recovered = cursor_state(store.as_ref(), &cursor_path).await;
    assert_eq!(recovered.sequence, before_applied.sequence + 1);
    std::fs::write(&file, "fixture document 0").unwrap();
    success(&config, &["writer", "sync"]);
    let pending = all_pending(&loaded.config).await;
    assert_eq!(pending.len(), 2);
    assert_eq!(pending[0].sequence, before_applied.sequence + 1);
    assert_eq!(pending[0].cursor.start, before_applied.cursor);
    assert_eq!(pending[1].sequence, before_applied.sequence + 2);
    assert_eq!(pending[1].cursor.start, recovered.cursor);
    success(&commit, &["writer", "commit"]);
    let latest = success(
        &config,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    assert_eq!(latest["hits"].as_array().unwrap().len(), 1);
    assert_eq!(latest["hits"][0]["content"], "fixture document 0");
    // Establish B, then A -> delete -> A before the next single commit.
    std::fs::write(&file, "fixture document 1").unwrap();
    synced(&config);
    success(&commit, &["writer", "commit"]);
    std::fs::write(&file, "fixture document 0").unwrap();
    synced(&config);
    std::fs::remove_file(&file).unwrap();
    synced(&config);
    std::fs::write(&file, "fixture document 0").unwrap();
    synced(&config);
    assert_eq!(pending_content(&loaded.config).await.len(), 3);
    let sequence = async || {
        fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap()
            .content
            .unwrap()
            .sequence
    };
    let before = sequence().await;
    success(&commit, &["writer", "commit"]);
    assert_eq!(
        sequence().await,
        before + 1,
        "A, delete and A are one group"
    );
    assert!(pending_content(&loaded.config).await.is_empty());
    assert_eq!(
        success(
            &config,
            &["reader", "search", "fixture query", "--limit", "75"]
        )["hits"]
            .as_array()
            .unwrap()
            .len(),
        1,
        "A->delete->A logical uniqueness"
    );

    // Revoke between admission/embedding and the error recheck. A cache miss
    // must become authorization_unavailable in this still-running MCP process.
    let mut child = Command::new(crate::common::binary())
        .arg("--config")
        .arg(&proxied)
        .args(["reader", "serve"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","id":0,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fyrr-tests","version":"1"}}})
    )
    .unwrap();
    output.read_line(&mut line).unwrap();
    writeln!(
        input,
        "{}",
        json!({"jsonrpc":"2.0","method":"notifications/initialized"})
    )
    .unwrap();
    revoke.store(2, Ordering::Relaxed);
    writeln!(input,"{}",json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"cache miss"}}})).unwrap();
    line.clear();
    output.read_line(&mut line).unwrap();
    assert!(line.contains("authorization_unavailable"), "{line}");
    assert!(!line.contains("embedding_unavailable"));
    drop(input);
    assert!(child.wait().unwrap().success());
    stop.store(true, Ordering::Relaxed);
    drop(thread);

    // Only the configured reader token changed; text did not. Every file is
    // republished, and the new principal can read it while the old is refused.
    let changed = root.join("changed-token.toml");
    let changed_text = text
        .replace_exactly("fixture-subject", "new-subject", 1)
        .replace_exactly("grp:allow", "grp:new", 2);
    std::fs::write(&changed, &changed_text).unwrap();
    let update = run(&changed, &["writer", "sync", "--full"]);
    assert!(update.status.success(), "{}", report(&update));
    assert!(String::from_utf8_lossy(&update.stdout).contains("\"upserts\":1"));
    assert!(
        String::from_utf8_lossy(&update.stdout).contains("\"cache_misses\":0,\"paid_calls\":0")
    );
    success(&changed, &["writer", "commit"]);
    assert_eq!(
        success(
            &changed,
            &["reader", "search", "fixture query", "--output", "content"]
        )["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let denied = run(
        &config,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    assert!(!denied.status.success());
    assert!(String::from_utf8_lossy(&denied.stderr).contains("authorization_unavailable"));
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let dataset = fyrr_reader::storage::open_version(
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
    assert_eq!(
        dataset
            .count_rows(Some("root_id = '0.txt'".into()))
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        dataset.count_rows(None).await.unwrap(),
        2,
        "the document and the tombstone of 1.txt"
    );
    let new_token = fyrr_reader::storage::hash_principal(&loaded.config, "tok", "grp:new").unwrap();
    assert_eq!(
        dataset
            .count_rows(Some(format!("array_has(readers, '{}')", new_token)))
            .await
            .unwrap(),
        1
    );

    use std::os::unix::fs::{PermissionsExt, symlink};
    // Simulate interrupted mirror renames. A fresh real reader must remove
    // every owned partial and fetch the immutable bytes again from RustFS.
    let mut abandoned = Vec::new();
    for directory in std::fs::read_dir(root.join("mirror")).unwrap() {
        for entry in std::fs::read_dir(directory.unwrap().path()).unwrap() {
            let blob = entry.unwrap().path();
            if blob.extension().is_some_and(|e| e == "blob") {
                let partial = blob.with_extension("partial");
                std::fs::rename(&blob, &partial).unwrap();
                std::fs::write(&partial, b"interrupted write").unwrap();
                abandoned.push(partial);
            }
        }
    }
    assert!(!abandoned.is_empty());
    let hydrated = success(
        &changed,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    assert_eq!(hydrated["hits"][0]["content"], "fixture document 0");
    // Only this reader's endpoint/namespace directory is opened at restart.
    let mirror_directory = root.join("mirror").join(fyrr_reader::embedding::digest(
        format!(
            "{}:{}",
            loaded.config.storage.endpoint.as_deref().unwrap_or(""),
            fyrr_reader::storage::dataset_uri(&loaded.config)
        )
        .as_bytes(),
    ));
    for partial in abandoned
        .iter()
        .filter(|p| p.parent() == Some(mirror_directory.as_path()))
    {
        assert!(!partial.exists(), "startup removes abandoned partials");
    }
    let mut files = 0;
    for entry in std::fs::read_dir(&mirror_directory).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let metadata = std::fs::symlink_metadata(&path).unwrap();
        assert!(metadata.is_file() && !metadata.file_type().is_symlink());
        assert_eq!(metadata.permissions().mode() & 0o777, 0o600);
        let extension = path.extension().and_then(|s| s.to_str());
        assert!(
            entry.file_name() == "mirror.lock"
                || matches!(extension, Some("blob" | "checksum" | "lease"))
        );
        files += usize::from(extension == Some("blob"));
    }
    assert!(files > 0, "read-through restored private Lance files");
    let unsafe_mirror = root.join("unsafe-mirror");
    std::fs::create_dir(&unsafe_mirror).unwrap();
    std::fs::set_permissions(&unsafe_mirror, std::fs::Permissions::from_mode(0o755)).unwrap();
    let unsafe_config = root.join("unsafe.toml");
    std::fs::write(
        &unsafe_config,
        changed_text.replace_exactly(
            &root.join("mirror").display().to_string(),
            &unsafe_mirror.display().to_string(),
            1,
        ),
    )
    .unwrap();
    assert!(
        !run(&unsafe_config, &["reader", "check"]).status.success(),
        "public mirror refused"
    );
    let linked = root.join("linked-mirror");
    symlink(&unsafe_mirror, &linked).unwrap();
    std::fs::write(
        &unsafe_config,
        changed_text.replace_exactly(
            &root.join("mirror").display().to_string(),
            &linked.display().to_string(),
            1,
        ),
    )
    .unwrap();
    assert!(
        !run(&unsafe_config, &["reader", "check"]).status.success(),
        "symlink mirror refused"
    );
    // A listing counts once its cursor confirmed it: a cursor put back as it was
    // before two listings that nothing published confirms none of them, and the
    // listing read after it neither follows them nor counts them.
    let listing_path = path.clone().join("cursors").join("allowed-reconcile.json");
    success(&commit, &["writer", "commit"]);
    let stale_listing = cursor_state(store.as_ref(), &listing_path).await;
    let listed = served(&config);
    let list = ["writer", "sync", "--kind", "reconcile"];
    for _ in 0..2 {
        let listed = run(&changed, &list);
        assert!(listed.status.success(), "{}", report(&listed));
    }
    let lost = pending_listings(&loaded.config).await;
    assert_eq!(lost.len(), 2);
    store
        .put(
            &listing_path,
            fyrr_core::write_contract(&stale_listing).into(),
        )
        .await
        .unwrap();
    assert!(pending_listings(&loaded.config).await.is_empty());
    // The cursor takes a lease generation the first lost listing has: that read
    // meets its ID and fails, and the next one takes another generation.
    let met = run(&changed, &list);
    assert!(!met.status.success());
    assert!(String::from_utf8_lossy(&met.stdout).contains("immutable_object_conflict"));
    let resumed = run(&changed, &list);
    assert!(resumed.status.success(), "{}", report(&resumed));
    let pending = pending_listings(&loaded.config).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].sequence, stale_listing.sequence + 1);
    assert_eq!(
        pending[0].previous,
        stale_listing.last.as_ref().map(|last| last.id.clone())
    );
    assert!(ids(&pending).is_disjoint(&ids(&lost)));

    // An envelope at an old sequence that no cursor confirmed is none of it.
    let mut duplicate = lost[0].clone();
    duplicate.rejection_generation += 1;
    duplicate.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &duplicate.namespace,
        &duplicate.source_id,
        duplicate.kind,
        duplicate.sequence,
        duplicate.rejection_generation,
        duplicate.cursor.start.as_deref(),
        duplicate.lease_generation,
    );
    fyrr_writer::prepare::put_immutable(
        store.as_ref(),
        &path
            .clone()
            .join("envelopes")
            .join(format!("{}.json", duplicate.envelope_id)),
        &duplicate,
    )
    .await
    .unwrap();
    let again = run(&changed, &list);
    assert!(again.status.success(), "{}", report(&again));
    let expected: BTreeSet<_> = ids(&pending_listings(&loaded.config).await);
    assert_eq!(expected.len(), 2);
    success(&commit, &["writer", "commit"]);
    let applied = published_envelopes(store.as_ref(), &path).await;
    assert!(expected.is_subset(&applied));
    assert!(applied.is_disjoint(&ids(&lost)));
    assert!(!applied.contains(&duplicate.envelope_id));
    assert_eq!(served(&config), listed, "no listing deleted a document");
}

#[track_caller]
fn synced(config: &Path) {
    let output = run(config, &["writer", "sync"]);
    assert!(output.status.success(), "{}", report(&output));
}

async fn cursor_state(
    store: &dyn object_store::ObjectStore,
    path: &object_store::path::Path,
) -> fyrr_core::connector::CursorState {
    fyrr_reader::storage::read_contract(store, path)
        .await
        .unwrap()
}

/// A published one-document namespace whose configuration is what `edit` makes of
/// the fixture's, its text, and the configuration that revokes the reader.
fn revocable(edit: impl Fn(String) -> String) -> (PathBuf, FixtureRoot, String, PathBuf) {
    let (config, root) = setup();
    let text = std::fs::read_to_string(&config).unwrap();
    let text = edit(
        text.split("[[sources]]")
            .take(2)
            .collect::<Vec<_>>()
            .join("[[sources]]"),
    );
    std::fs::write(&config, &text).unwrap();
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir(&sources).unwrap();
    std::fs::write(sources.join("0.txt"), "fixture document 0").unwrap();
    success(&config, &["writer", "namespace", "create"]);
    synced(&config);
    success(&config, &["writer", "commit"]);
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
    (config, root, text, revoked)
}

#[test]
#[ignore = "final authorization on real executable/local-storage; scripts/ci"]
fn correction_inflight_identity_change_on_storage() {
    let (config, root, text, revoked) = revocable(|text| text);
    let revoke = Arc::new(AtomicUsize::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let armed = revoke.clone();
    let hook: BoundaryHook = Arc::new(move |request, _, after| {
        if !after && request.starts_with("AUTHORIZE ") && armed.swap(0, Ordering::SeqCst) != 0 {
            success(&revoked, &["writer", "commit"]);
        }
        false
    });
    let (proxied_endpoint, thread) = proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let proxied = root.join("proxy.toml");
    std::fs::write(
        &proxied,
        text.replace_exactly(&endpoint, &proxied_endpoint, 1),
    )
    .unwrap();
    let mut child = Command::new(crate::common::binary())
        .arg("--config")
        .arg(&proxied)
        .args(["reader", "serve"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let request = json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":"fixture query"}}});
    initialize_stdio(&mut input, &mut output);
    let mut line = String::new();
    writeln!(input, "{request}").unwrap();
    output.read_line(&mut line).unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap()["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // Publish only after this request completes retrieval, before its final live check.
    // Background warm preparation can read the head but cannot consume this boundary.
    revoke.store(1, Ordering::SeqCst);
    writeln!(input, "{request}").unwrap();
    line.clear();
    output.read_line(&mut line).unwrap();
    assert_eq!(revoke.load(Ordering::SeqCst), 0, "revocation hook fired");
    assert!(line.contains("authorization_unavailable"), "{line}");
    writeln!(input, "{request}").unwrap();
    line.clear();
    output.read_line(&mut line).unwrap();
    let following: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(following["result"]["isError"], false);
    assert_eq!(
        following["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    // A no-op commit during final refresh changes nothing served and succeeds.
    revoke.store(1, Ordering::SeqCst);
    writeln!(input, "{request}").unwrap();
    line.clear();
    output.read_line(&mut line).unwrap();
    assert_eq!(revoke.load(Ordering::SeqCst), 0, "no-op commit hook fired");
    assert_eq!(
        serde_json::from_str::<Value>(&line).unwrap()["result"]["isError"],
        false
    );
    drop(input);
    assert!(child.wait().unwrap().success());
    success(&config, &["writer", "commit"]);
    let arguments = ["reader", "search", "dense-only query"];
    // The CLI uses the same semantic output boundary.
    revoke.store(1, Ordering::SeqCst);
    let refused = run(&proxied, &arguments);
    assert_eq!(
        revoke.load(Ordering::SeqCst),
        0,
        "CLI revocation hook fired"
    );
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("authorization_unavailable"));
    assert!(refused.stdout.is_empty(), "no stale CLI result is printed");
    assert!(
        success(&proxied, &arguments)["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    stop.store(true, Ordering::Relaxed);
    drop(thread);
}

// The mirror is deliberately too small to retain immutable files, ensuring a
// real retrieval read reaches the proxy after the admission head read.
fn retrieval_error_during_identity_change(query: Option<&str>) {
    let (_, root, text, revoked) = revocable(|text| {
        text.replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 1", 1)
    });
    let heads = Arc::new(HeadReads::default());
    let failures = Arc::new(Mutex::new(0));
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxied_endpoint, thread) = proxy(
        endpoint.clone(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
        revoked,
        stop.clone(),
        Some((heads.clone(), failures.clone())),
        None,
    );
    let proxied = root.join("proxy.toml");
    std::fs::write(
        &proxied,
        text.replace_exactly(&endpoint, &proxied_endpoint, 1),
    )
    .unwrap();
    let response = if let Some(query) = query {
        let mut child = Command::new(crate::common::binary())
            .arg("--config")
            .arg(&proxied)
            .args(["reader", "serve"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap());
        initialize_stdio(&mut input, &mut output);
        writeln!(input, "{}", json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"search","arguments":{"query":query}}})).unwrap();
        let mut line = String::new();
        output.read_line(&mut line).unwrap();
        drop(input);
        assert!(child.wait().unwrap().success());
        line
    } else {
        let output = run(&proxied, &["reader", "search", "dense-only query"]);
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
        String::from_utf8(output.stderr).unwrap()
    };
    stop.store(true, Ordering::Relaxed);
    drop(thread);
    assert!(
        *failures.lock().unwrap() > 0,
        "retrieval must fail after admission"
    );
    assert_eq!(
        heads.started(),
        4,
        "open, its confirmation, admission and final current-head reads are required"
    );
    assert!(response.contains("authorization_unavailable"), "{response}");
    assert!(
        !response.contains("storage_unavailable"),
        "the retrieval error must be suppressed"
    );
}

#[test]
#[ignore = "retrieval errors and identity changes on real MCP/RustFS; scripts/ci"]
fn retrieval_error_revocation_cases() {
    for query in [Some("fixture query"), Some("fixture document"), None] {
        retrieval_error_during_identity_change(query);
    }
}

#[test]
#[ignore = "real S3 endpoint identity in the private mirror; scripts/ci"]
fn mirror_endpoint_isolation_on_real_s3() {
    let (config, root) = setup_on(Backend::S3);
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .split("[[sources]]")
        .take(2)
        .collect::<Vec<_>>()
        .join("[[sources]]");
    std::fs::write(&config, &text).unwrap();
    let sources = root.join("sources");
    std::fs::remove_dir_all(&sources).unwrap();
    std::fs::create_dir(&sources).unwrap();
    std::fs::write(sources.join("0.txt"), "fixture document 0").unwrap();
    success(&config, &["writer", "namespace", "create"]);
    {
        let output = run(&config, &["writer", "sync", "--full"]);
        assert!(output.status.success(), "{}", report(&output));
    }
    success(&config, &["writer", "commit"]);
    success(
        &config,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    // Same namespace and bucket at another endpoint gets a different cache.
    let before = std::fs::read_dir(root.join("mirror")).unwrap().count();
    let alternate = root.join("alternate.toml");
    std::fs::write(
        &alternate,
        text.replace_exactly("127.0.0.1", "localhost", 2),
    )
    .unwrap();
    success(
        &alternate,
        &["reader", "search", "fixture query", "--output", "content"],
    );
    assert_eq!(
        std::fs::read_dir(root.join("mirror")).unwrap().count(),
        before + 1,
        "endpoint isolates mirror keys"
    );
}
