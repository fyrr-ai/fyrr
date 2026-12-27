use super::*;

#[tokio::test]
#[ignore = "real publications supplied by the dense_path mirror fixture"]
async fn generation_inflight_pin_and_mirror_eviction_on_real_s3() {
    async fn fetch(service: &McpService, root: &str) -> oneshot::Receiver<CallToolResult> {
        let args = json!({"source_id":"incremental", "root_id":root, "deadline_ms":300000});
        call(
            service,
            ToolCall::Fetch(serde_json::from_value(args).unwrap()),
        )
        .await
    }
    async fn call(service: &McpService, request: ToolCall) -> oneshot::Receiver<CallToolResult> {
        let (reply, response) = oneshot::channel();
        let now = Instant::now();
        service
            .sender
            .send(Job {
                request,
                reply: Reply::Mcp(reply, 0, service.max_response_bytes),
                access: RequestAccess::Stdio,
                response_claims: ResponseClaims::reserved(service),
                strong: false,
                early: None,
                queued: Arc::new(std::sync::atomic::AtomicBool::new(true)),
                timing: RequestTiming {
                    arrived: now,
                    deadline: now + Duration::from_secs(300),
                    cancelled: CancellationToken::new(),
                },
            })
            .await
            .unwrap();
        tool_results(response)
    }

    use object_store::ObjectStoreExt;
    let config = fyrr_core::config::load(std::path::Path::new(
        &std::env::var("FYRR_TEST_MIRROR_CONFIG").unwrap(),
    ))
    .unwrap()
    .config;
    let bundle: Value = serde_json::from_slice(
        &std::fs::read(std::env::var("FYRR_TEST_MIRROR_PUBLICATIONS").unwrap()).unwrap(),
    )
    .unwrap();
    let old: fyrr_core::publication::ServingHead =
        serde_json::from_value(bundle["old"].clone()).unwrap();
    let latest: fyrr_core::publication::ServingHead =
        serde_json::from_value(bundle["latest"].clone()).unwrap();
    let hashes: std::collections::BTreeSet<String> =
        serde_json::from_value(bundle["obsolete_hashes"].clone()).unwrap();
    let (store, root) = fyrr_storage::namespace_store(&config).unwrap();
    let head_path = root.join("head.json");
    // Only this fixture's mutable head is rewound; immutable objects stay intact.
    store
        .put(&head_path, fyrr_core::write_contract(&old).into())
        .await
        .unwrap();
    let reader = PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    let old_pin = reader.generation.publication.mirror_pin.clone();
    let service = start(reader).await.unwrap();

    for root in ["a", "b"] {
        let result = fetch(&service, root).await.await.unwrap();
        assert_ne!(result.is_error, Some(true));
        assert!(
            !result.structured_content.unwrap()["documents"]
                .as_array()
                .unwrap()
                .is_empty()
        );
    }
    // Initial warming must finish before holding the old foreground pins.
    while service.publication().await["warm_ready"] != true {
        tokio::task::yield_now().await;
    }
    let old_blobs: Vec<_> = std::fs::read_dir(config.reader.mirror_path.as_deref().unwrap())
        .unwrap()
        .flat_map(|dir| std::fs::read_dir(dir.unwrap().path()).unwrap())
        .filter_map(|entry| {
            let path = entry.unwrap().path();
            path.is_file()
                .then(|| std::fs::read(&path).unwrap())
                .filter(|bytes| hashes.contains(&crate::embedding::digest(bytes)))
                .map(|_| path)
        })
        .collect();
    assert!(!old_blobs.is_empty(), "old content is physically cached");
    hooks.completion.enabled.store(true, Ordering::SeqCst);
    let mut held = fetch(&service, "a").await;
    hooks.completion.entered.notified().await;
    assert!(
        matches!(
            held.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ),
        "old response is held on its generation pin"
    );
    let mut second = fetch(&service, "a").await;
    hooks.completion.entered.notified().await;
    // Future requests pass the gate while the old responses stay held.
    hooks.completion.enabled.store(false, Ordering::SeqCst);
    // A report describes the pinned publication and has the same age limit.
    // It waits at a gate of its own, so each release reaches one request.
    hooks.building_answer.enabled.store(true, Ordering::SeqCst);
    let report = call(&service, ToolCall::Report).await;
    hooks.building_answer.entered.notified().await;
    store
        .put(&head_path, fyrr_core::write_contract(&latest).into())
        .await
        .unwrap();
    service.refresh().await.unwrap();
    assert_eq!(
        service.publication().await["publication_id"],
        latest.content.as_ref().unwrap().publication_id
    );
    let current = fetch(&service, "b").await.await.unwrap();
    assert_ne!(current.is_error, Some(true));
    let current = current.structured_content.unwrap();
    assert!(!current["documents"].as_array().unwrap().is_empty());
    assert_eq!(
        current["metadata"]["publication_id"],
        latest.content.as_ref().unwrap().publication_id
    );
    assert!(
        old_blobs.iter().all(|path| path.exists()),
        "held old pin protects every obsolete blob"
    );
    // Serve well into the window. Leave room for real time spent publishing
    // the fixture, since the test clock advances on top of wall time.
    let window = config.writer.purge_window.as_duration();
    let remaining_window = window / 16;
    fyrr_core::clock::advance(window - remaining_window).unwrap();
    service.refresh().await.unwrap();
    hooks.completion.release.add_permits(1);
    let (previous, remaining) = tokio::select! {
        first = &mut held => (first.unwrap(), second),
        next = &mut second => (next.unwrap(), held),
    };
    assert_ne!(previous.is_error, Some(true));
    let previous = previous.structured_content.unwrap();
    assert!(!previous["documents"].as_array().unwrap().is_empty());
    assert_eq!(
        previous["metadata"]["publication_id"],
        old.content.as_ref().unwrap().publication_id
    );
    // A pin protects the files but cannot extend permission to serve the old
    // version. Keep the latest head fresh across the wall clock advance.
    assert!(old_pin.retired() && !old_pin.expired());
    fyrr_core::clock::advance(remaining_window).unwrap();
    service.refresh().await.unwrap();
    for (pending, gate, report_held) in [
        (remaining, &hooks.completion, true),
        (report, &hooks.building_answer, false),
    ] {
        gate.release.add_permits(1);
        let expired = pending.await.unwrap();
        assert_eq!(expired.is_error, Some(true));
        assert_eq!(
            expired.structured_content.unwrap()["code"],
            "storage_unavailable"
        );
        assert!(old_pin.expired());
        // An expired pin still protects the files of a request in flight.
        assert!(
            !report_held || old_blobs.iter().all(|path| path.exists()),
            "the held report keeps the old files after the refusal"
        );
    }
    // Observe automatic deletion itself; no elapsed-time bound or manual eviction.
    while old_blobs.iter().any(|path| path.exists()) {
        tokio::task::yield_now().await;
    }
    assert!(old_blobs.iter().all(|path| !path.exists()));
    let current = fetch(&service, "a").await.await.unwrap();
    assert_ne!(current.is_error, Some(true));
    assert_eq!(
        current.structured_content.unwrap()["metadata"]["publication_id"],
        latest.content.as_ref().unwrap().publication_id
    );
}
