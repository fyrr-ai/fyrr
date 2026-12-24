//! Errors that the real executable names on its way out, each caused by the
//! least that causes it.
use super::hosts::publication;
use super::namespaces::{copy, elsewhere, storage_of};
use super::write_service::{WRITE_KEY, Writer, configure, embed};
use super::*;
use fyrr_core::envelope::PreparedEnvelope;
use std::sync::{Arc, atomic::AtomicBool};

fn refuses(config: &Path, args: &[&str], code: &str) {
    let output = run(config, args);
    assert!(
        !output.status.success(),
        "{args:?} {code}: {}",
        report(&output)
    );
    assert!(
        report(&output).contains(code),
        "{args:?} {code}: {}",
        report(&output)
    );
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn commands_name_a_missing_namespace_or_source_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    // Nothing was created yet.
    for args in [["writer", "status"], ["reader", "check"]] {
        refuses(
            &config,
            &args,
            "error: namespace_unavailable\nCheck namespace.name",
        );
    }
    success(&config, &["writer", "namespace", "create"]);
    // Storage that refuses the read does not say that the namespace is missing.
    let (fault, guard) = refusing(&config, "GET", "head.json");
    refuses(&fault, &["reader", "check"], "error: storage_unavailable");
    drop(guard);
    // A source the configuration does not name, and an ID that is not one.
    refuses(
        &config,
        &["writer", "sync", "no-such-source"],
        "source_invalid",
    );
    refuses(
        &config,
        &["writer", "source", "retire", " padded "],
        "source_invalid",
    );
    refuses(
        &config,
        &["writer", "source", "retire", "no-such-source"],
        "source_unknown",
    );
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// The configuration of `config` behind a storage that refuses every `method`
/// request whose path holds `part`, and the guard that keeps that storage up.
fn refusing(config: &Path, method: &str, part: &'static str) -> (PathBuf, boundary::ProxyGuard) {
    let method = format!("{method} ");
    let hook: boundary::BoundaryHook = std::sync::Arc::new(move |request, _, after| {
        !after && request.starts_with(&method) && request.contains(part)
    });
    let (endpoint, guard) = boundary::proxy_at_boundary(
        "local-storage".into(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    (boundary::proxied(config, &endpoint), guard)
}

fn synced(config: &Path) {
    let output = run(config, &["writer", "sync"]);
    assert!(output.status.success(), "{}", report(&output));
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn a_commit_names_the_native_write_that_storage_refuses_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    success(&config, &["writer", "namespace", "create"]);
    synced(&config);
    let (fault, guard) = refusing(&config, "PUT", "dataset.lance/_indices/");
    refuses(&fault, &["writer", "commit"], "index_build_failed");
    drop(guard);
    success(&config, &["writer", "commit"]);
    std::fs::write(root.join("sources/0.txt"), "fixture document 1").unwrap();
    std::fs::remove_file(root.join("sources/2.txt")).unwrap();
    synced(&config);
    // In the order the commit reaches them; each attempt fails before its
    // Lance commit, so the next one starts the same work again.
    for (method, part, code) in [
        ("GET", "dataset.lance/_indices/", "changed_row_scan_failed"),
        ("PUT", "dataset.lance/data/", "fragment_write_failed"),
        ("PUT", "dataset.lance/_deletions/", "delete_stage_failed"),
        (
            "PUT",
            "dataset.lance/_transactions/",
            "native_update_failed",
        ),
    ] {
        let (fault, _guard) = refusing(&config, method, part);
        refuses(&fault, &["writer", "commit"], code);
    }
    let committed = success(&config, &["writer", "commit"]);
    assert_eq!(committed["envelope_ids"].as_array().unwrap().len(), 2);
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn maintenance_names_the_native_step_that_storage_refuses_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    success(&config, &["writer", "namespace", "create"]);
    synced(&config);
    success(&config, &["writer", "commit"]);
    // One document edited and one removed: their rows are deleted, and the
    // maintenance rewrites those first.
    std::fs::write(root.join("sources/0.txt"), "fixture document 1").unwrap();
    std::fs::remove_file(root.join("sources/2.txt")).unwrap();
    synced(&config);
    success(&config, &["writer", "commit"]);
    for (method, part, code) in [
        ("PUT", "dataset.lance/data/", "compaction_failed"),
        (
            "PUT",
            "dataset.lance/_transactions/",
            "compaction_commit_failed",
        ),
    ] {
        let (fault, _guard) = refusing(&config, method, part);
        refuses(&fault, &["writer", "maintain"], code);
    }
    let (fault, guard) = refusing(&config, "GET", "dataset.lance/data/");
    refuses(&fault, &["writer", "verify"], "verification_failed");
    drop(guard);
    // The cleanup plan comes last, after the run compacted and merged.
    let (fault, guard) = refusing(&config, "GET", "dataset.lance/_refs/branches/");
    refuses(&fault, &["writer", "maintain"], "version_cleanup_failed");
    drop(guard);
    // A Lance branch of a version that the cleanup would remove.
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let mut dataset = lance::Dataset::open(&fyrr_storage::dataset_uri(&loaded))
        .await
        .unwrap();
    let oldest = dataset.versions().await.unwrap()[0].version;
    dataset.create_branch("held", oldest, None).await.unwrap();
    refuses(
        &config,
        &["writer", "maintain"],
        "cleanup_branch_unavailable",
    );
    // A publication that only adds a document gives every index a second
    // segment. With no fragment small enough to join, the merges come first.
    std::fs::write(root.join("sources/8.txt"), "fixture document 8").unwrap();
    synced(&config);
    success(&config, &["writer", "commit"]);
    let (fault, _guard) = refusing(&config, "PUT", "dataset.lance/_indices/");
    let unjoined = fault.with_file_name("unjoined.toml");
    let text = std::fs::read_to_string(&fault).unwrap();
    std::fs::write(&unjoined, text + "\n# fyrr-test-group-rows = 1\n").unwrap();
    refuses(&unjoined, &["writer", "maintain"], "index_merge_failed");
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn a_search_names_a_budget_it_cannot_meet_and_rows_that_fail_their_revision_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    success(&config, &["writer", "namespace", "create"]);
    synced(&config);
    success(&config, &["writer", "commit"]);
    // One letter of a stored text changed in place: the text no longer has the
    // revision its row names. Update the manifest's file digest so the mirror's
    // whole-file page-tree verification (#105) accepts the file and row-level
    // revision verification reports `publication_rows_invalid`.
    let namespace = storage_of(&config).join("namespaces/dense-fixture");
    let head: fyrr_core::publication::ServingHead =
        fyrr_core::parse_contract(&std::fs::read(namespace.join("head.json")).unwrap()).unwrap();
    let manifest_path = namespace.join(&head.content.as_ref().unwrap().manifest);
    let mut manifest: fyrr_core::publication::ContentManifest =
        fyrr_core::parse_contract(&std::fs::read(&manifest_path).unwrap()).unwrap();
    let (needle, mut changed) = (b"fixture document 4", 0);
    for file in &mut manifest.files {
        let path = namespace.join("dataset.lance").join(&file.path);
        let mut bytes = std::fs::read(&path).unwrap();
        if let Some(at) = bytes.windows(needle.len()).position(|w| w == needle) {
            bytes[at + needle.len() - 1] = b'Z';
            file.digest = fyrr_core::pages::digest(&bytes);
            std::fs::write(&path, bytes).unwrap();
            changed += 1;
        }
    }
    assert!(changed > 0);
    std::fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
    refuses(
        &config,
        &["reader", "search", "fixture query"],
        "publication_rows_invalid",
    );
    // What the request headroom and the subject cache leave of 300 MiB holds
    // no generation's warm claims and native cache.
    let small = config.with_file_name("small.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.replace_exactly("[reader]", "[reader]\nmemory_max_bytes = \"300MiB\"", 1);
    std::fs::write(&small, text).unwrap();
    refuses(
        &small,
        &["reader", "search", "fixture query"],
        "preparation_budget_impossible",
    );
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn the_writer_names_a_worker_it_cannot_start_and_a_metrics_address_in_use_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    success(&config, &["writer", "namespace", "create"]);
    // One worker at a time, from a copy of the executable that is gone once
    // the first worker reads the head: the second cannot start.
    let copy = root.join("fyrr");
    std::fs::copy(crate::common::binary(), &copy).unwrap();
    let (gate, hook) =
        boundary::RequestGate::new(|request, _, after| !after && request.contains("head.json"));
    let (endpoint, guard) = boundary::proxy_at_boundary(
        "local-storage".into(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let fault = boundary::proxied(&config, &endpoint);
    let repo = crate::common::repo();
    let sync = Command::new(&copy)
        .arg("--config")
        .arg(&fault)
        .args(["writer", "sync", "--jobs", "1"])
        .env("VIRTUAL_ENV", repo.join("connectors/.venv"))
        .env("PYTHONPATH", repo.join("crates/fyrr/tests/providers"))
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    std::fs::remove_file(&copy).unwrap();
    gate.release();
    let output = sync.wait_with_output().unwrap();
    assert!(!output.status.success(), "{}", report(&output));
    assert!(
        report(&output).contains("worker_failure"),
        "{}",
        report(&output)
    );
    drop(gate);
    drop(guard);
    // Without sources, the service binds its metrics address first.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let serve = config.with_file_name("serve.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.split("[[sources]]").next().unwrap().to_owned();
    let address = taken.local_addr().unwrap();
    std::fs::write(
        &serve,
        text + &format!("[writer.serve]\nmetrics_listen = \"{address}\"\n"),
    )
    .unwrap();
    let process = super::hosts::CommitProcess::spawn_command(
        &serve,
        &["writer", "serve"],
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
    );
    let output = process.finish_bounded();
    assert!(!output.status.success(), "{}", report(&output));
    assert!(
        report(&output).contains("metrics_listen_unavailable"),
        "{}",
        report(&output)
    );
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn writer_commands_name_a_refused_argument_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    refuses(
        &config,
        &["writer", "serve", "--timeout", "0s"],
        "config_invalid",
    );
    success(&config, &["writer", "namespace", "create"]);
    refuses(
        &config,
        &["writer", "restore", "pub-not-a-publication"],
        "publication_id_invalid",
    );
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// An envelope that names another namespace is not committed to this one.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn writer_commit_names_an_envelope_of_another_namespace_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    success(&config, &["writer", "namespace", "create"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let mut envelope: PreparedEnvelope = parse_contract(include_bytes!(
        "../../../../fixtures/contracts/prepared-envelope/content.json"
    ))
    .unwrap();
    envelope.namespace = "other".into();
    // The ID is derived from the namespace, too.
    envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &envelope.namespace,
        &envelope.source_id,
        envelope.kind,
        envelope.sequence,
        envelope.rejection_generation,
        envelope.cursor.start.as_deref(),
        envelope.lease_generation,
    );
    let path = format!("envelopes/{}.json", envelope.envelope_id);
    store
        .put(
            &object_store::path::Path::from(format!("{namespace}/{path}")),
            write_contract(&envelope).into(),
        )
        .await
        .unwrap();
    refuses(&config, &["writer", "commit"], "envelope_namespace_invalid");
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A source deleted and created again while a copy reads it is another
/// namespace: the copy is refused and writes no head.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn a_copy_whose_source_changes_meanwhile_is_refused_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    success(&config, &["writer", "namespace", "create"]);
    // `writer sync` prints a line for each source.
    let synced = run(&config, &["writer", "sync"]);
    assert!(synced.status.success(), "{}", report(&synced));
    success(&config, &["writer", "commit"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    // The copy lists the source's cursors after it read the source's head.
    let (gate, hook) = super::boundary::RequestGate::new(|request, _, after| {
        !after && request.contains("prefix=") && request.contains("/cursors/")
    });
    let (endpoint, proxy) = super::boundary::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    // Drop the gate before the proxy, including on assertion failure.
    let listing = gate;
    let fault = super::boundary::proxied(&config, &endpoint);
    let to = elsewhere(&config, "copy", None);
    let copying = {
        let to = to.clone();
        std::thread::spawn(move || copy(&fault, &to))
    };
    listing.entered();
    let path = namespace.clone().join("head.json");
    let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut head: ServingHead = parse_contract(&stored).unwrap();
    head.incarnation = if head.incarnation == "0".repeat(32) {
        "1".repeat(32)
    } else {
        "0".repeat(32)
    };
    store
        .put(&path, write_contract(&head).into())
        .await
        .unwrap();
    listing.release();
    let output = copying.join().unwrap();
    assert!(!output.status.success(), "{}", report(&output));
    assert!(
        report(&output).contains("copy_source_changed"),
        "{}",
        report(&output)
    );
    assert!(
        !storage_of(&to)
            .join("namespaces/dense-fixture/head.json")
            .exists(),
        "a refused copy writes no head"
    );
    drop(listing);
    drop(proxy);
    std::fs::remove_dir_all(storage_of(&to)).ok();
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A restore whose native commit storage refuses names it, and publishes
/// nothing.
#[tokio::test]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn a_restore_whose_native_commit_is_refused_is_named_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "");
    embed(&root, &["alpha", "beta"]);
    let writer = Writer::start(&config, &root, address).await;
    let mut published = Vec::new();
    for text in ["alpha", "beta"] {
        let body = json!({"upserts": [{"id": text, "text": text, "readers": ["grp:allow"]}]});
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
        published.push(publication(&config).await.1.publication_id);
    }
    drop(writer);
    assert_ne!(published[0], published[1]);
    // Storage refuses the first write to the table: the restore's own.
    let (gate, hook) = super::boundary::RequestGate::rejecting(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("dataset.lance/")
    });
    let (endpoint, proxy) = super::boundary::proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let refusal = gate;
    let fault = super::boundary::proxied(&config, &endpoint);
    let restoring = {
        let target = published[0].clone();
        std::thread::spawn(move || run(&fault, &["writer", "restore", &target]))
    };
    refusal.entered();
    refusal.release();
    let output = restoring.join().unwrap();
    assert!(!output.status.success(), "{}", report(&output));
    assert!(
        report(&output).contains("restore_commit_failed"),
        "{}",
        report(&output)
    );
    assert_eq!(publication(&config).await.1.publication_id, published[1]);
    drop(refusal);
    drop(proxy);
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A provider that passed the check of a sync and fails when its source's
/// worker loads it, or no longer matches its source there, as one replaced in
/// between does, is named.
#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn a_provider_that_fails_in_its_sync_worker_is_named_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let fixture = root.join("documents.json");
    std::fs::write(&fixture, r#"{"documents": [], "cursor": "one"}"#).unwrap();
    let text = std::fs::read_to_string(&config).unwrap();
    let mut sources = String::new();
    for (id, provider) in [
        ("replaced", "sentinel-replaced"),
        ("reshaped", "sentinel-reshaped"),
    ] {
        sources += &format!(
            "\n[[sources]]\nid='{id}'\ntype='{provider}'\npermissions='fixed'\n\
             readers=['grp:allow']\n[sources.scope]\nfixture='{}'\n",
            fixture.display()
        );
    }
    std::fs::write(&config, format!("{text}{sources}")).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    refuses(&config, &["writer", "sync", "replaced"], "provider_invalid");
    refuses(&config, &["writer", "sync", "reshaped"], "provider_invalid");
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn first_run_hints_name_the_setting_without_printing_private_values_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 1);
    let text = std::fs::read_to_string(&config).unwrap();
    let folder = root.join("private složka");
    let source = format!(
        "\n[[sources]]\nid='notes'\ntype='local-files'\npermissions='fixed'\nreaders=['grp:allow']\n\
         [sources.scope]\npaths=['{}']\ninclude=['**/*.md']\n",
        folder.display()
    );
    std::fs::write(&config, format!("{text}{source}")).unwrap();
    success(&config, &["writer", "namespace", "create"]);
    let check = |output: Output, exit, expected: &[&str]| {
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert_eq!(output.status.code(), Some(exit), "{}", report(&output));
        for part in expected {
            assert!(stderr.contains(part), "missing {part}: {stderr}");
        }
        for private in ["private", "fixture-subject", "grp:allow"] {
            assert!(!stderr.contains(private), "{stderr}");
        }
        stderr.into_owned()
    };
    for dry in [false, true] {
        let mut args = vec!["writer", "sync", "notes"];
        if dry {
            args.push("--dry-run");
        }
        let output = run(&config, &args);
        assert!(!String::from_utf8_lossy(&output.stdout).contains("not_found"));
        let stderr = check(output, 1, &["scope.paths", "not found"]);
        assert_eq!(stderr.matches("scope.paths").count(), 1);
        assert!(!stderr.contains("matched no files"));
    }
    std::fs::create_dir(&folder).unwrap();
    std::fs::write(folder.join("private.txt"), "fixture document 0").unwrap();
    for args in [
        &["writer", "sync", "notes", "--dry-run"][..],
        &["writer", "sync", "notes"],
    ] {
        check(
            run(&config, args),
            0,
            &[
                "notes",
                "matched no files",
                "scope.include",
                "scope.exclude",
            ],
        );
    }
    success(&config, &["writer", "commit"]);
    let search = ["reader", "search", "private query"];
    check(
        run(&config, &search),
        1,
        &["publication_unavailable", "writer sync", "writer commit"],
    );
    let stderr = check(run(&config, &["writer", "sync", "allowed"]), 0, &[]);
    assert!(!stderr.contains("matched no files"));
    success(&config, &["writer", "commit"]);
    check(
        run_with(&config, &search, &[("FYRR_TEST_SECRET", "")]),
        1,
        &[
            "authorization_unavailable",
            "identity.hashing_key",
            "FYRR_TEST_SECRET",
        ],
    );
    std::fs::write(
        &config,
        text.replace(&root.embedding.endpoint, "http://localhost:9/private"),
    )
    .unwrap();
    let output = run_with(
        &config,
        &["writer", "sync", "allowed", "--full"],
        &[("container", "podman")],
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("embedding_provider_unavailable"));
    check(output, 1, &["embedding.endpoint", "container itself"]);
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
