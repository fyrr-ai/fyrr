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
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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
/// worker loads it, as one replaced in between does, is named.
#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn a_provider_that_fails_in_its_sync_worker_is_named_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let fixture = root.join("documents.json");
    std::fs::write(&fixture, r#"{"documents": [], "cursor": "one"}"#).unwrap();
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}\n[[sources]]\nid='replaced'\ntype='sentinel-replaced'\npermissions='fixed'\n\
             readers=['grp:allow']\n[sources.scope]\nfixture='{}'\n",
            fixture.display()
        ),
    )
    .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    refuses(&config, &["writer", "sync", "replaced"], "provider_invalid");
    std::fs::remove_dir_all(storage_of(&config)).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}
