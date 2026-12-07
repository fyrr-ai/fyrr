//! Errors that the real executable names on its way out, each caused by the
//! least that causes it.
use super::namespaces::{copy, elsewhere, storage_of};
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
