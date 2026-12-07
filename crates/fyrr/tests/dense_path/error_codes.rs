//! Errors that the real executable names on its way out, each caused by the
//! least that causes it.
use super::namespaces::storage_of;
use super::*;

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
fn writer_commands_name_a_missing_namespace_or_source_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 8);
    // Nothing was created yet.
    refuses(&config, &["writer", "status"], "namespace_unavailable");
    success(&config, &["writer", "namespace", "create"]);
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
    let mut dataset = lance::Dataset::open(&fyrr_reader::storage::dataset_uri(&loaded))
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
    // revision its row names.
    let (needle, mut changed) = (b"fixture document 4", 0);
    let mut directories = vec![storage_of(&config)];
    while let Some(directory) = directories.pop() {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                directories.push(path);
                continue;
            }
            let mut bytes = std::fs::read(&path).unwrap();
            if let Some(at) = bytes.windows(needle.len()).position(|w| w == needle) {
                bytes[at + needle.len() - 1] = b'Z';
                std::fs::write(&path, bytes).unwrap();
                changed += 1;
            }
        }
    }
    assert!(changed > 0);
    refuses(
        &config,
        &["reader", "search", "fixture query"],
        "publication_rows_invalid",
    );
    // What the request headroom and the subject cache leave of 300 MiB holds
    // no generation's warm claims and native cache.
    let small = config.with_file_name("small.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.replace("[reader]", "[reader]\nmemory_max_bytes = \"300MiB\"");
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
