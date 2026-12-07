//! Operation events from the actual local store, adapted to existing boundary assertions.
use super::*;

#[tokio::test]
#[ignore = "real CLI operation boundaries on local storage; scripts/ci"]
async fn local_operation_boundaries_preserve_durability_and_release_killed_writers() {
    use object_store::{PutMode, PutOptions};
    let (config, root) = setup_on(Backend::Local);
    let original = std::fs::read_to_string(&config).unwrap();
    let (gate, hook) = RequestGate::rejecting(|request, _, after| {
        after && request.starts_with("PUT ") && request.contains("/head.json ")
    });
    let (proxy, controller) = proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let observed = root.join("observed.toml");
    std::fs::write(
        &observed,
        original.replace_exactly("local-storage", &proxy, 1),
    )
    .unwrap();
    let gate = gate;
    let child = super::super::hosts::CommitProcess::spawn_command(
        &observed,
        &["writer", "namespace", "create"],
        controller.resume.clone(),
    );
    let written = gate.entered();
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = namespace.join("head.json");
    // This process is uninstrumented and the child is still at the after-write
    // gate. Reading and retrying prove that the actual durable lock was released.
    let saved = store.get(&path).await.unwrap();
    let version = saved.meta.e_tag.clone();
    assert_eq!(saved.bytes().await.unwrap().as_ref(), written);
    assert!(matches!(
        store
            .put_opts(
                &path,
                written.clone().into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..Default::default()
                }
            )
            .await,
        Err(object_store::Error::AlreadyExists { .. })
    ));
    gate.release();
    assert!(
        !child.finish_bounded().status.success(),
        "lost response must remain a reported failure"
    );
    assert_eq!(store.head(&path).await.unwrap().e_tag, version);
    drop(gate);
    drop(controller);

    // A commit with nothing to commit never takes the lease: give it a document.
    super::super::mirror::sync_texts(&config, &root, &[("kept.txt", "kept text")]);
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/head.json ")
    });
    let (proxy, controller) = proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    std::fs::write(
        &observed,
        original.replace_exactly("local-storage", &proxy, 1),
    )
    .unwrap();
    let gate = gate;
    let mut child = super::super::hosts::CommitProcess::spawn_command(
        &observed,
        &["writer", "commit"],
        controller.resume.clone(),
    );
    gate.entered();
    child.child().kill().unwrap();
    assert!(!child.finish_bounded().status.success());
    gate.release();
    drop(gate);
    drop(controller);
    let saved = store.get(&path).await.unwrap();
    assert_eq!(saved.meta.e_tag, version);
    assert_eq!(saved.bytes().await.unwrap().as_ref(), written);
    success(&config, &["writer", "commit"]);
}

#[tokio::test]
#[ignore = "native local Lance reads through the real mirror; scripts/ci"]
async fn local_native_observer_preserves_warm_mirror_reads() {
    let (worker, commit, root) = super::super::incremental_source::fixture_on(Backend::Local);
    super::super::incremental_source::initial(&root);
    super::super::hosts::worker_sync(
        &worker,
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
    super::super::incremental_source::publish(&commit);
    let native = Arc::new(Mutex::new(Vec::new()));
    let count = native.clone();
    let hook: BoundaryHook = Arc::new(move |request, _, after| {
        if !after && request.starts_with("GET ") && request.contains("/dataset.lance/") {
            count.lock().unwrap().push(request.to_owned());
        }
        false
    });
    let (proxy, controller) = proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let config = root.join("observed-reader.toml");
    std::fs::write(
        &config,
        std::fs::read_to_string(&worker)
            .unwrap()
            .replace_exactly("local-storage", &proxy, 1),
    )
    .unwrap();
    let mut reader = super::super::mcp::Mcp::open(&config);
    let first = reader.call("search", json!({"query":"fixture query","limit":10}));
    let first = super::super::mcp::body(first);
    assert!(!first["hits"].as_array().unwrap().is_empty());
    let initial = native.lock().unwrap().clone();
    assert!(
        !initial.is_empty(),
        "the observer must see actual native backing reads"
    );
    let second =
        super::super::mcp::body(reader.call("search", json!({"query":"fixture query","limit":10})));
    assert_eq!(second["hits"], first["hits"]);
    // Scope the assertion to this request, as the existing mirror proofs do.
    // The independent version checker can still open native index metadata.
    assert_eq!(
        second["metadata"]["telemetry"]["s3_requests"],
        2,
        "warm query must perform only its two authority reads; native observations: {:?}",
        &native.lock().unwrap()[initial.len()..],
    );
    // Background version checks may still be emitting native observations.
    // Mark teardown before Mcp::drop kills their process mid-frame.
    controller.stop.store(true, Ordering::SeqCst);
    drop(reader);
    drop(controller);
}

#[tokio::test]
#[ignore = "genuine bulk fixture files and subsequent LocalStore CAS; scripts/ci"]
async fn bulk_fixture_versions_remain_private_and_support_later_cas() {
    use object_store::{PutMode, PutOptions, UpdateVersion};
    use std::os::unix::fs::PermissionsExt;
    let (config, _root) = setup_on(Backend::Local);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let a = namespace.clone().join("fixture").join("a.json");
    let b = namespace.join("fixture").join("b.json");
    fyrr_reader::storage::test_store::seed_local_fixture(
        &loaded.config,
        vec![
            (a.clone(), b"first".to_vec()),
            (b.clone(), b"second".to_vec()),
        ],
    )
    .unwrap();
    let first = store.get(&a).await.unwrap();
    let original = first.meta.e_tag.clone();
    assert_eq!(first.bytes().await.unwrap().as_ref(), b"first");
    let second = store.get(&b).await.unwrap();
    let other = second.meta.e_tag.clone();
    assert_ne!(original, other);
    assert_eq!(second.bytes().await.unwrap().as_ref(), b"second");
    let Some(fyrr_core::config::StorageBackend::Local { root }) = loaded.config.storage.backend()
    else {
        unreachable!();
    };
    let directory = root.join("namespaces/dense-fixture/fixture");
    assert_eq!(
        std::fs::metadata(&directory).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for name in ["a.json", "b.json"] {
        assert_eq!(
            std::fs::metadata(directory.join(name))
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }
    let changed = store
        .put_opts(
            &a,
            b"changed".to_vec().into(),
            PutOptions {
                mode: PutMode::Update(UpdateVersion {
                    e_tag: original.clone(),
                    version: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_ne!(changed.e_tag, original);
    assert_ne!(changed.e_tag, other);
    assert!(matches!(
        store
            .put_opts(
                &a,
                b"stale".to_vec().into(),
                PutOptions {
                    mode: PutMode::Update(UpdateVersion {
                        e_tag: original,
                        version: None
                    }),
                    ..Default::default()
                }
            )
            .await,
        Err(object_store::Error::Precondition { .. })
    ));
    store.delete(&b).await.unwrap();
    let recreated = store
        .put_opts(
            &b,
            b"second".to_vec().into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_ne!(
        recreated.e_tag, other,
        "normal puts must not reuse a reserved version"
    );
    assert_eq!(
        store.get(&a).await.unwrap().bytes().await.unwrap().as_ref(),
        b"changed"
    );
}
