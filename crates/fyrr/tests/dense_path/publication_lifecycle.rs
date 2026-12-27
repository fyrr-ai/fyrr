//! Publication lifecycle through separate CLI hosts and the owned RustFS.
use super::hosts::{host_command, publication, worker_sync};
use super::incremental_source::{fixture, fixture_host, input, publish};
use super::*;
use lance::index::{DatasetIndexExt, DatasetIndexInternalExt};

fn doc(id: &str, revision: &str, text: &str) -> Value {
    let mut value = super::incremental_source::doc(id, revision, text);
    value["readers"] = json!(["grp:allow"]);
    value["revision_order"] = json!(revision.trim_start_matches("r").parse::<u64>().unwrap());
    value
}

// Compare logical rows across native versions independently of index layout.
async fn audit(config: &Path, before: u64, after: u64) -> Value {
    use futures::TryStreamExt;
    use std::collections::BTreeMap;
    let loaded = fyrr_core::config::load(config).unwrap();
    let mut versions = Vec::new();
    for version in [before, after] {
        let dataset = fyrr_storage::open_version(
            &fyrr_storage::dataset_uri(&loaded.config),
            loaded
                .config
                .storage
                .object_store_options(&fyrr_core::config::ProcessEnvironment)
                .unwrap(),
            version,
            None,
        )
        .await
        .unwrap();
        let mut stream = dataset.scan().try_into_stream().await.unwrap();
        let mut rows = BTreeMap::new();
        while let Some(batch) = stream.try_next().await.unwrap() {
            for i in 0..batch.num_rows() {
                let string = |name| {
                    fyrr_writer::apply::strings(&batch, name)
                        .unwrap()
                        .value(i)
                        .to_owned()
                };
                let key = (string("source_id"), string("root_id"), string("record_id"));
                let metadata: Value = serde_json::from_str(&string("metadata_json")).unwrap();
                let content = (
                    string("source_revision"),
                    string("searchable_text"),
                    metadata.clone(),
                );
                let mut readers = fyrr_writer::apply::tokens(&batch, i).unwrap();
                readers.sort_unstable();
                readers.dedup();
                assert!(
                    rows.insert(
                        key,
                        (content, (readers, metadata["_fyrr"]["permission"].clone()))
                    )
                    .is_none(),
                    "duplicate logical row"
                );
            }
        }
        versions.push(rows);
    }
    let before = &versions[0];
    let after = &versions[1];
    let missing = before
        .keys()
        .filter(|key| !after.contains_key(*key))
        .count();
    let added = after
        .keys()
        .filter(|key| !before.contains_key(*key))
        .count();
    let mut content = 0;
    let mut grants = 0;
    for (key, (old_content, old_grants)) in before {
        if let Some((new_content, new_grants)) = after.get(key) {
            content += usize::from(old_content != new_content);
            grants += usize::from(old_grants != new_grants);
        }
    }
    json!({"status":if missing + added + content + grants == 0 {"PASS"} else {"FAIL"},
        "missing_rows":missing,"content_revision_or_state_changes":content,"grant_changes":grants})
}

#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn broad_audit_detects_content_grant_and_key_changes_on_storage() {
    let (worker, commit, root) = fixture();
    super::incremental_source::initial(&root);
    worker_sync(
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
    publish(&commit);
    // Establish a baseline after the fixture's initially denied content is purged.
    success(&commit, &["writer", "maintain"]);
    let before = publication(&commit).await.1.lance_version;
    success(&commit, &["writer", "maintain"]);
    let compacted = publication(&commit).await.1.lance_version;
    assert_eq!(audit(&commit, before, compacted).await["status"], "PASS");

    input(
        &root,
        json!({"epoch":2,"content":[[super::incremental_source::doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let changed = publication(&commit).await.1.lance_version;
    let content = audit(&commit, compacted, changed).await;
    assert_eq!(content["status"], "FAIL");
    assert!(
        content["content_revision_or_state_changes"]
            .as_u64()
            .unwrap()
            > 0
    );

    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let revoked = publication(&commit).await.1.lance_version;
    let grants = audit(&commit, changed, revoked).await;
    assert_eq!(grants["status"], "FAIL");
    assert!(grants["grant_changes"].as_u64().unwrap() > 0);

    input(
        &root,
        json!({"epoch":4,"content":[[{"id":"b","revision":"r2","delete":true}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    success(&commit, &["writer", "maintain"]);
    let removed = publication(&commit).await.1.lance_version;
    let keys = audit(&commit, revoked, removed).await;
    assert_eq!(keys["status"], "FAIL");
    assert!(keys["missing_rows"].as_u64().unwrap() > 0);
}

#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn committer_indexes_and_stale_prepared_acl_on_storage() {
    {
        let (config, commit, root) = fixture_host(768, false);
        // The first publication adds the attribute columns and builds every
        // index, one line each; a group after it appends to them (#1094).
        assert_groups(&timed_commit(&commit), &first_group());
        let original = publication(&commit).await.1;
        let layout = original.stats.documents.as_ref().unwrap();
        // Both local file sources contain the same root IDs, with real file URIs.
        assert!(layout.one_record_per_document);
        assert!(layout.single_source.is_none());
        assert!(!layout.uri_is_root);
        // A tick with nothing to commit reads the receipt of what is served.
        assert_eq!(timed_commit(&commit), ["idle_check", "receipt"]);
        // A changed identity alone is published by a group that commits no data.
        let text = std::fs::read_to_string(&commit).unwrap();
        let readers = "stdio_readers = [\"grp:allow\"]";
        let other = "stdio_readers = [\"grp:allow\", \"grp:deny\"]";
        std::fs::write(&commit, text.replace_exactly(readers, other, 1)).unwrap();
        assert_eq!(
            timed_commit(&commit),
            [
                "idle_check",
                "pending",
                "envelopes",
                "grants",
                "data_commit",
                "receipt"
            ]
        );
        std::fs::write(&commit, text).unwrap();
        publish(&commit);
        worker_sync(
            &config,
            &["incremental", "--kind", "permissions", "--kind", "members"],
        );
        publish(&commit);
        let mut two = doc("b", "r1", "fixture document 2");
        two["texts"] = json!(["fixture document 2", "fixture document 3"]);
        two["section_readers"] = json!([false, false]);
        input(
            &root,
            json!({"epoch":1,"content":[[doc("a","r1","fixture document 1"),two]]}),
        );
        worker_sync(&config, &["incremental", "--kind", "content"]);
        // A later publication times every step of its groups, in order, the
        // read-back and the index append included, after the idle check and
        // before the receipt (#1094).
        assert_groups(&timed_commit(&commit), &LATER_GROUP);
        success(&commit, &["writer", "verify"]);
        let mut client = super::mcp::Mcp::open(&config);
        let result = client.call("fetch", json!({"source_id":"incremental","root_id":"a"}));
        assert_eq!(result["isError"], false);
        assert_eq!(
            result["structuredContent"]["documents"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        {
            input(
                &root,
                json!({"epoch":2,"content":[[doc("a","r2","fixture document 3")]]}),
            );
            worker_sync(&config, &["incremental", "--kind", "content"]);
            // Authorization publishes first, invalidating prepared base and ACLs.
            input(
                &root,
                json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
            );
            worker_sync(&config, &["incremental", "--kind", "permissions"]);
            assert_groups(&timed_commit(&commit), &LATER_GROUP);
            success(&commit, &["writer", "verify"]);
            let mut client = super::mcp::Mcp::open(&config);
            let result = client.call("fetch", json!({"source_id":"incremental","root_id":"a"}));
            assert!(
                result["structuredContent"]["documents"]
                    .as_array()
                    .is_none_or(|d| d.is_empty()),
                "{result}"
            );
        }
        let loaded = fyrr_core::config::load(&commit).unwrap();
        let (_, manifest) = publication(&commit).await;
        // A later single-record update and a revocation cannot restore the
        // guarantee invalidated by b, which still has two records.
        let layout = manifest.document_layout();
        assert!(!layout.one_record_per_document);
        assert!(layout.single_source.is_none());
        assert!(!layout.uri_is_root);
        let ds = fyrr_storage::open_version(
            &fyrr_storage::dataset_uri(&loaded.config),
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
        let indexes = ds.load_indices().await.unwrap();
        for name in [
            "vector_idx",
            "readers_idx",
            "record_id_idx",
            "root_id_idx",
            "source_id_idx",
            "source_uri_idx",
            "source_type_idx",
            "project_idx",
            "author_idx",
            "updated_at_idx",
            "attributes_idx",
            "fts_idx",
        ] {
            assert!(indexes.iter().any(|i| i.name == name), "missing {name}");
            let mut coverage = std::collections::BTreeSet::new();
            for index in indexes.iter().filter(|i| i.name == name) {
                let column = if name == "fts_idx" {
                    "searchable_text"
                } else {
                    name.trim_end_matches("_idx")
                };
                ds.open_generic_index(
                    column,
                    &index.uuid,
                    &lance_index::metrics::NoOpMetricsCollector,
                )
                .await
                .unwrap();
                coverage.extend(index.fragment_bitmap.iter().flat_map(|b| b.iter()));
            }
            assert!(
                ds.manifest
                    .fragments
                    .iter()
                    .all(|f| coverage.contains(&(f.id as u32))),
                "incomplete {name}"
            );
        }
    }
}

#[tokio::test]
#[ignore = "real CLI service timer and RustFS; scripts/ci"]
async fn serve_timer_disabled_committer_on_storage() {
    use super::hosts::CommitProcess;
    use std::io::{BufRead, BufReader};
    use std::sync::{Arc, atomic::AtomicBool, mpsc};
    use std::time::{Duration, Instant};
    // The documented default. The services below use 2 s to keep the case
    // quick, a period no shorter constant in the service can stand in for.
    let default = fyrr_core::config::CommitConfig::default().coalescing_timer;
    assert_eq!(default.as_duration(), Duration::from_secs(60));
    let period = Duration::from_secs(2);
    let (config, commit, root) = fixture();
    let initial = publication(&commit).await.0.content.unwrap();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 1")]]}),
    );
    worker_sync(&config, &["incremental", "--kind", "content"]);
    // Each completed head read and the body of each head write. Without sources
    // or an admin listener, only the committer touches the head: no head watch
    // runs for workers the service does not have.
    let (sender, events) = mpsc::channel::<(Instant, Option<Vec<u8>>)>();
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, body, after| {
        let write = !after && request.starts_with("PUT ");
        if request.contains("/head.json ") && (write || (after && request.starts_with("GET "))) {
            let _ = sender.send((Instant::now(), write.then(|| body.to_vec())));
        }
        false
    });
    let next = |deadline: Instant| {
        events
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .expect("the service stopped touching the head")
    };
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let (proxy, _guard) = super::boundary::proxy_at_boundary(endpoint.clone(), stop, hook);
    // No source polling is needed for this timer proof; the backlog lives only in storage.
    let mut text = std::fs::read_to_string(&commit).unwrap();
    text.truncate(text.find("[[sources]]").unwrap());
    let text = text.replace_exactly(&endpoint, &proxy, 1)
        + "\n[writer.commit]\ncoalescing_timer='2s'\n[writer.serve]\ncommitter=false\n";
    let service = root.join("committer-host/service.toml");
    std::fs::write(&service, &text).unwrap();
    // The service, its log, and when it reported that its committer timer started.
    let serve = || {
        let mut process = CommitProcess::spawn_command(
            &service,
            &["writer", "serve"],
            Arc::new(AtomicBool::new(true)),
        );
        let stderr = BufReader::new(process.child().stderr.take().unwrap());
        let (sender, started) = mpsc::channel();
        let log = std::thread::spawn(move || {
            let mut lines = Vec::new();
            for line in stderr.lines().map_while(Result::ok) {
                if line == "writer_service event=started" {
                    let _ = sender.send(Instant::now());
                }
                lines.push(line);
            }
            lines
        });
        let started = started
            .recv_timeout(Duration::from_secs(60))
            .expect("the service did not start");
        (process, log, started)
    };
    let terminate = |mut process: CommitProcess, log: std::thread::JoinHandle<Vec<_>>| {
        Command::new("kill")
            .args(["-TERM", &process.child().id().to_string()])
            .status()
            .unwrap();
        let result = process.finish_bounded();
        assert!(
            result.status.success(),
            "{}",
            log.join().unwrap().join("\n")
        );
    };
    let (process, log, started) = serve();
    // An enabled committer starts its first round one period after its timer
    // started. Watch the head for two periods after that.
    let until = started + period * 3;
    let mut writes = Vec::new();
    while let Ok((_, write)) = events.recv_timeout(until.saturating_duration_since(Instant::now()))
    {
        writes.extend(write);
    }
    terminate(process, log);
    // Shutdown waits for a round in progress, and a round with a backlog writes the head.
    writes.extend(events.try_iter().filter_map(|(_, write)| write));
    assert!(writes.is_empty(), "a disabled committer wrote the head");
    assert_eq!(
        publication(&commit).await.0.content.unwrap().publication_id,
        initial.publication_id
    );
    std::fs::write(
        &service,
        text.replace_exactly("committer=false", "committer=true", 1),
    )
    .unwrap();
    let (process, log, started) = serve();
    let deadline = Instant::now() + Duration::from_secs(60);
    let published = loop {
        if let (at, Some(body)) = next(deadline)
            && serde_json::from_slice::<Value>(&body)
                .is_ok_and(|head| head["content"]["sequence"].as_u64() > Some(initial.sequence))
        {
            break at;
        }
    };
    terminate(process, log);
    // The first round waits one period after the timer started. A quarter of it
    // allows for the test seeing that line late.
    assert!(
        published - started >= period * 3 / 4,
        "published before the timer"
    );
    assert_ne!(
        publication(&commit).await.0.content.unwrap().publication_id,
        initial.publication_id
    );
    publish(&commit);
}

#[tokio::test]
#[ignore = "real CLI service worker isolation and RustFS; scripts/ci"]
async fn serve_isolates_failed_providers_while_publishing_on_storage() {
    use std::sync::{Arc, atomic::AtomicBool};
    let (worker, commit, root) = fixture();
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    let mut text = std::fs::read_to_string(&worker).unwrap();
    text.push_str("\n[writer.commit]\ncoalescing_timer='1s'\n");
    for (id, mode) in [("hanger", "hang"), ("crasher", "crash")] {
        let host = root.join(id);
        std::fs::create_dir(&host).unwrap();
        input(&host, json!({"mode":mode}));
        text.push_str(&format!("\n[[sources]]\nid='{id}'\ntype='incremental-test'\npermissions='fixed'\nreaders=['grp:allow']\n[sources.scope]\nfixture='{}'\n", host.join("input.json").display()));
    }
    let service = root.join("service.toml");
    std::fs::write(&service, text).unwrap();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("healthy","r1","fixture document 1")]]}),
    );
    let mut command = super::hosts::worker_command(&service);
    // The default worker timeout keeps the hanging provider hung while the healthy one publishes.
    command.args(["writer", "serve", "--jobs", "5"]);
    let mut process =
        super::hosts::CommitProcess::from_command(command, Arc::new(AtomicBool::new(true)));
    wait_until_async(
        "the hanging provider is entered and the healthy one published",
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(100),
        async || {
            let entered = root.join("hanger/entered").exists();
            let roots =
                super::incremental_source::roots(&super::incremental_source::rows(&commit).await);
            if entered && roots.contains(&"healthy".to_owned()) {
                Ok(())
            } else {
                Err((entered, roots))
            }
        },
    )
    .await;
    Command::new("kill")
        .args(["-TERM", &process.child().id().to_string()])
        .status()
        .unwrap();
    let result = process.finish();
    assert!(result.status.success(), "{}", report(&result));
    success(&commit, &["writer", "verify"]);
}

#[tokio::test]
#[ignore = "real CLI continuously refilled backlog, SIGTERM and RustFS; scripts/ci"]
async fn delta_shutdown_finishes_only_current_group_on_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    };
    use std::time::Duration;
    let (worker, commit, root) = fixture();
    let text = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(
        &worker,
        format!("{text}\n# fyrr-test-group-rows = 1\n[writer.commit]\ncoalescing_timer='1s'\n"),
    )
    .unwrap();
    input(
        &root,
        json!({"epoch":1,"content":(0..10).map(|i| vec![doc(&format!("queued-{i}"), "r1", "fixture document 1")]).collect::<Vec<_>>()}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let before = publication(&commit).await.0.content.unwrap().sequence;
    let fired = Arc::new(AtomicBool::new(false));
    let resume = Arc::new(AtomicBool::new(false));
    let observed = fired.clone();
    let release = resume.clone();
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, body, after| {
        let selected = !after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body).is_ok_and(|v| {
                v["content"]["sequence"]
                    .as_u64()
                    .is_some_and(|s| s > before)
            })
            && !observed.swap(true, Ordering::SeqCst);
        if selected {
            while !release.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        false // Pause only; forward the current group publication normally.
    });
    let proxy_stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, thread) =
        super::boundary::proxy_at_boundary(endpoint.clone(), proxy_stop.clone(), hook);
    let mut _guard = thread;
    _guard.resume = resume.clone();
    let service = root.join("committer-host/shutdown.toml");
    let mut text = std::fs::read_to_string(&commit).unwrap();
    text.truncate(text.find("[[sources]]").unwrap());
    std::fs::write(
        &service,
        format!(
            "{}\n# fyrr-test-group-rows = 1\n[writer.commit]\ncoalescing_timer='1s'\n",
            text.replace_exactly(&endpoint, &proxy, 1)
        ),
    )
    .unwrap();
    let mut process =
        super::hosts::CommitProcess::spawn_command(&service, &["writer", "serve"], resume.clone());
    wait_until_async(
        "the first group reaches publication",
        Duration::from_secs(30),
        Duration::from_millis(20),
        async || {
            if fired.load(Ordering::SeqCst) {
                return Ok(());
            }
            process
                .child()
                .try_wait()
                .unwrap()
                .map_or(Err("running"), |exit| panic!("the service exited: {exit}"))
        },
    )
    .await;
    // The source keeps appending envelopes from its own host while publication is blocked.
    struct Refiller {
        stop: Arc<AtomicBool>,
        task: Option<std::thread::JoinHandle<()>>,
    }
    impl Drop for Refiller {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            if let Some(task) = self.task.take() {
                task.join().unwrap();
            }
        }
    }
    let stop = Arc::new(AtomicBool::new(false));
    let count = Arc::new(AtomicU64::new(0));
    let stopped = stop.clone();
    let counted = count.clone();
    let worker_host = worker.clone();
    let worker_root = root.to_path_buf();
    let _refiller = Refiller {
        stop,
        task: Some(std::thread::spawn(move || {
            let mut n = 2;
            while !stopped.load(Ordering::SeqCst) {
                input(
                    &worker_root,
                    json!({"epoch":n,"content":[[doc(&format!("refilled-{n}"), "r1", "fixture document 1")]]}),
                );
                worker_sync(
                    &worker_host,
                    &["incremental", "--kind", "content", "--timeout", "30s"],
                );
                counted.fetch_add(1, Ordering::SeqCst);
                n += 1;
            }
        })),
    };
    wait_until_async(
        "the backlog is refilled twice",
        Duration::from_secs(45),
        Duration::from_millis(20),
        async || {
            let refills = count.load(Ordering::SeqCst);
            (refills >= 2).then_some(()).ok_or(refills)
        },
    )
    .await;
    Command::new("kill")
        .args(["-TERM", &process.child().id().to_string()])
        .status()
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        process.child().try_wait().unwrap().is_none(),
        "current group was abandoned"
    );
    resume.store(true, Ordering::SeqCst);
    wait_until_async(
        "shutdown ends without draining the continuously refilled backlog",
        Duration::from_secs(20),
        Duration::from_millis(20),
        async || process.child().try_wait().unwrap().ok_or("running"),
    )
    .await;
    assert!(process.finish().status.success());
    let head = publication(&commit).await.0;
    assert_eq!(
        head.content.unwrap().sequence,
        before + 1,
        "shutdown may publish only the current group"
    );
    assert!(
        head.lease
            .is_none_or(|lease| lease.expires_at <= fyrr_core::clock::now()),
        "shutdown must release the namespace lease"
    );
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let takeover = fyrr_writer::lease::LeaseGuard::acquire(&loaded.config)
        .await
        .unwrap();
    takeover.release().await.unwrap();
    assert!(
        !fyrr_writer::commit::pending(&loaded.config, &publication(&commit).await.0)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
#[ignore = "real CLI service and local storage; scripts/ci"]
async fn serve_runs_a_source_again_when_a_rejection_is_published_on_storage() {
    use super::incremental_source::{envelopes, initial, publish_initial};
    use fyrr_core::envelope::EnvelopePayload;
    use object_store::ObjectStoreExt;
    use std::sync::{Arc, atomic::AtomicBool};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    initial(&root);
    let mut next =
        serde_json::from_slice::<Value>(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    next["epoch"] = json!(2);
    next["permissions"][0][0]["revision"] = json!("p2");
    next["permissions"][0][0]["readers"] = json!([]);
    input(&root, next);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    // The committer rejects an envelope that stayed unapplied for days. The
    // permission interval is five minutes and was restarted by the sync above:
    // only the published rejection can make the source read again within the test.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, _) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    for (path, mut envelope) in envelopes(&worker).await {
        if matches!(&envelope.payload, EnvelopePayload::Permissions(p) if p.documents.iter().any(|d| d.permission_revision == "p2"))
        {
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&path, fyrr_core::write_contract(&envelope).into())
                .await
                .unwrap();
        }
    }
    let mut text = std::fs::read_to_string(&worker).unwrap();
    text.push_str("\n[writer.commit]\ncoalescing_timer='1s'\n");
    let service = root.join("service.toml");
    std::fs::write(&service, text).unwrap();
    let mut command = super::hosts::worker_command(&service);
    command.args(["writer", "serve"]);
    let mut process =
        super::hosts::CommitProcess::from_command(command, Arc::new(AtomicBool::new(true)));
    // A replacement read ends with a complete-read envelope of a later generation.
    wait_until_async(
        "the rejection makes the source read again",
        std::time::Duration::from_secs(60),
        std::time::Duration::from_millis(500),
        async || {
            let observed = envelopes(&worker).await.iter().any(|(_, e)| {
                e.source_id == "incremental"
                    && e.kind == fyrr_core::connector::SyncKind::Permissions
                    && e.rejection_generation > 0
                    && fyrr_writer::apply::complete_read(e)
            });
            observed
                .then_some(())
                .ok_or("no complete read of a later generation")
        },
    )
    .await;
    Command::new("kill")
        .args(["-TERM", &process.child().id().to_string()])
        .status()
        .unwrap();
    let result = process.finish();
    assert!(result.status.success(), "{}", report(&result));
}

#[tokio::test]
#[ignore = "real writer service, provider and metrics listener; scripts/ci"]
async fn serve_health_tracks_each_read_and_a_first_read_in_progress() {
    use std::time::Duration;
    let (config, root) = setup_sized(Backend::Local, 0);
    let text = std::fs::read_to_string(&config).unwrap();
    let (base, _) = text.split_once("[[sources]]").unwrap();
    let metrics = free_address();
    let configure = |id: &str, source: &str| {
        std::fs::write(
            &config,
            format!(
                "{base}[writer.serve]\nmetrics_listen='{metrics}'\ncommitter=false\n\
                 [[sources]]\nid='{id}'\n{source}\n[sources.scope]\nfixture='{}'\n",
                root.join("input.json").display()
            ),
        )
        .unwrap();
    };
    let start = || {
        let mut command = hosts::worker_command(&config);
        command.args(["writer", "serve", "--jobs", "1"]);
        hosts::CommitProcess::from_command(command, Default::default())
    };
    let signal = |process: &mut hosts::CommitProcess, name: &str| {
        let sent = Command::new("kill")
            .args([name, &process.child().id().to_string()])
            .status()
            .unwrap();
        assert!(sent.success());
    };
    let stop = |mut process: hosts::CommitProcess| {
        signal(&mut process, "-TERM");
        let result = process.finish_bounded();
        assert!(result.status.success(), "{}", report(&result));
    };
    let advance = |secs| fyrr_core::clock::advance(Duration::from_secs(secs)).unwrap();
    let health = async || {
        let response = reqwest::get(format!("http://{metrics}/healthz"))
            .await
            .unwrap();
        let status = response.status();
        assert!(response.bytes().await.unwrap().is_empty());
        status
    };
    let probe = async |expected: u16| assert_eq!(health().await, expected);
    // A provider gate can open before the supervisor polls the worker's progress.
    let healthy = async || {
        wait_until_async(
            "the supervisor observed read progress",
            Duration::from_secs(30),
            Duration::from_millis(100),
            async || {
                let status = health().await;
                (status == 200).then_some(()).ok_or(status)
            },
        )
        .await;
    };
    configure(
        "private-source",
        "type='incremental-test'\npermissions='sync'\nintervals={permissions='10s',members='5m'}",
    );
    success(&config, &["writer", "namespace", "create"]);
    input(
        &root,
        json!({"epoch":1,"permissions":[[]],"fail_permissions_at":0}),
    );
    // Content and members succeed. A failed permissions read gets three
    // of its own intervals, including when a restart finds older cursors.
    for _ in 0..2 {
        let service = start();
        hosts::writer_metrics(metrics, |body| {
            body.contains("fyrr_writer_failed_sources 1\n")
                && body.contains("fyrr_writer_missing_source_reads{kind=\"members\"} 0\n")
        })
        .await;
        advance(20);
        probe(200).await;
        advance(11);
        probe(503).await;
        stop(service);
    }

    // The local-files provider rejects the fixture key before discovery.
    configure(
        "unknown-scope",
        "type='local-files'\npermissions='sync'\nintervals={content='1h',permissions='10s',members='10s'}",
    );
    let service = start();
    hosts::writer_metrics(metrics, |body| {
        body.contains("fyrr_writer_failed_sources 1\n")
    })
    .await;
    advance(31);
    probe(503).await;
    stop(service);

    let permissions_since = async |retry: i64| {
        hosts::writer_metrics(metrics, |body| {
            body.lines().any(|line| {
                line.strip_prefix(
                    "fyrr_writer_oldest_source_read_timestamp_seconds{kind=\"permissions\"} ",
                )
                .and_then(|at| at.parse::<i64>().ok())
                .is_some_and(|at| at >= retry)
            })
        })
        .await;
    };
    // Neither an unfinished membership snapshot nor an incomplete listing
    // counts as a read, even when permissions have just succeeded.
    for (id, interval, data) in [
        (
            "members",
            "members='10s'",
            json!({"epoch":1,"members":[{"last":false}]}),
        ),
        (
            "listing",
            "reconcile='10s'",
            json!({"epoch":1,"listing":[{"last":true,"complete":false,"roots":[]}]}),
        ),
    ] {
        configure(
            id,
            &format!(
                "type='incremental-test'\npermissions='sync'\nintervals={{permissions='12s',{interval}}}"
            ),
        );
        input(&root, data);
        let service = start();
        hosts::writer_metrics(metrics, |body| {
            body.contains("fyrr_writer_missing_source_reads{kind=\"permissions\"} 0\n")
        })
        .await;
        // A second worker has to finish before the alarm. Even a worker
        // that succeeds with a partial listing must not restart its timer.
        let retry = fyrr_core::clock::now().timestamp() + 20;
        advance(20);
        permissions_since(retry).await;
        probe(200).await;
        advance(11);
        probe(503).await;
        stop(service);
    }

    let wait = |file: &str| {
        wait_until(
            file,
            Duration::from_secs(30),
            Duration::from_millis(50),
            || {
                root.join(file)
                    .exists()
                    .then_some(())
                    .ok_or("provider has not reached the gate")
            },
        );
    };

    // An external sync completes content before this worker skips it
    // and hangs in members. Check the original time, not the skip time.
    configure(
        "shared",
        "type='incremental-test'\npermissions='sync'\nintervals={content='30s',permissions='45s',members='45s'}",
    );
    input(&root, json!({"epoch":1}));
    let service = start();
    permissions_since(1).await;
    advance(25);
    worker_sync(&config, &["shared", "--kind", "content"]);
    input(
        &root,
        json!({"epoch":2,"gate":"members","gate_revisions":[]}),
    );
    advance(24);
    wait("gate-ready");
    advance(44);
    healthy().await;
    advance(27);
    probe(503).await;
    stop(service);
    std::fs::remove_file(root.join("gate-ready")).unwrap();

    // A skipped listing learns the last complete listing from the cursor.
    // A partial listing also advances the schedule but cannot clear an alarm.
    for (id, complete) in [("whole", true), ("partial", false)] {
        configure(
            id,
            "type='incremental-test'\npermissions='sync'\nintervals={permissions='20s',reconcile='20s'}",
        );
        input(
            &root,
            json!({"epoch":1,"listing":[{"last":true,"complete":false,"roots":[]}]}),
        );
        let service = start();
        permissions_since(1).await;
        advance(15);
        input(
            &root,
            json!({"epoch":2,"listing":[{"last":true,"complete":complete,"roots":[]}]}),
        );
        worker_sync(&config, &[id, "--kind", "reconcile"]);
        let next = fyrr_core::clock::now().timestamp() + 10;
        advance(10);
        permissions_since(next).await;
        input(&root, json!({"mode":"hang"}));
        advance(36);
        wait("entered");
        probe(if complete { 200 } else { 503 }).await;
        stop(service);
        std::fs::remove_file(root.join("entered")).unwrap();
    }

    // The next read is already due and hangs. Its deadline still runs
    // from the external sync at +15s, not the first read or the retry.
    for kind in ["content", "reconcile"] {
        configure(
            kind,
            &format!(
                "type='incremental-test'\npermissions='sync'\nintervals={{permissions='5m',{kind}='20s'}}"
            ),
        );
        input(&root, json!({"epoch":1}));
        let service = start();
        permissions_since(1).await;
        advance(15);
        input(
            &root,
            json!({"epoch":2,"listing":[{"last":true,"complete":true,"roots":[]}]}),
        );
        worker_sync(&config, &[kind, "--kind", kind]);
        input(&root, json!({"mode":"hang"}));
        advance(30);
        wait("entered");
        advance(19);
        healthy().await;
        advance(16);
        probe(503).await;
        stop(service);
        std::fs::remove_file(root.join("entered")).unwrap();
    }

    // With one job, the second source cannot discover its capabilities
    // while the first is hung. Neither provider implements reconcile.
    let content_only = "type='incremental-content-only'\npermissions='fixed'\nreaders=['grp:allow']\nintervals={content='10s',reconcile='1s'}";
    configure("held", content_only);
    let text = std::fs::read_to_string(&config).unwrap();
    let (_, source) = text.split_once("[[sources]]").unwrap();
    std::fs::write(
        &config,
        format!(
            "{text}[[sources]]{}",
            source.replace("id='held'", "id='queued'")
        ),
    )
    .unwrap();
    let service = start();
    wait("entered");
    advance(5);
    probe(200).await;
    advance(26);
    probe(503).await;
    stop(service);

    // Hold the first read before and after a batch, without returning a
    // worker report. This provider has no reconcile stream.
    configure("first-read", content_only);
    input(
        &root,
        json!({"epoch":2,"gate":"content","gate_revisions":["a"],
                        "content_log":[[],[],[{}]],"pause_content_at":1}),
    );
    let mut service = start();
    wait("gate-ready");
    advance(31);
    probe(503).await;
    // Pause only the supervisor. By the next provider request both Batch
    // and Saved are queued, so Batch alone cannot release the clock advance.
    signal(&mut service, "-STOP");
    std::fs::write(root.join("gate-go"), "").unwrap();
    wait("paused");
    signal(&mut service, "-CONT");
    healthy().await;
    advance(20);
    probe(200).await;
    advance(11);
    probe(503).await;
    // The second batch moves the cursor. The malformed third batch
    // fails the worker, but the next worker can resume at position two.
    std::fs::remove_file(root.join("paused")).unwrap();
    hosts::writer_metrics(metrics, |body| {
        body.contains("fyrr_writer_failed_sources 1\n")
    })
    .await;
    probe(200).await;
    input(
        &root,
        json!({"content_log":[[],[],[]],"capture_cursors":true,"pause_content_at":0}),
    );
    advance(31);
    wait("paused");
    assert_eq!(
        std::fs::read_to_string(root.join("content-cursor.json")).unwrap(),
        r#""2""#
    );
    probe(503).await;
    std::fs::remove_file(root.join("paused")).unwrap();
    healthy().await;
    stop(service);
}

#[tokio::test]
#[ignore = "real CLI service, metrics listener and RustFS; scripts/ci"]
async fn serve_metrics_count_publications_without_identity_on_storage() {
    use std::sync::{Arc, atomic::AtomicBool};
    let (worker, commit, root) = fixture();
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let status = super::hosts::command(&commit, &["writer", "status"]);
    let reads = status["source_reads"].as_array().unwrap();
    assert_eq!(reads.len(), 2);
    // A restart finds these reads still within their intervals. Neither a
    // skip nor another source's later success may replace the oldest stamp.
    fyrr_core::clock::advance(std::time::Duration::from_secs(5)).unwrap();
    let metrics = free_address();
    let mut text = std::fs::read_to_string(&worker).unwrap();
    for id in ["other-source", "retired-source"] {
        text.push_str(&format!(
            "\n[[sources]]\nid='{id}'\ntype='incremental-test'\npermissions='sync'\n\
            intervals={{ permissions='5m' }}\nscope={{ fixture='{}' }}\n",
            root.join("empty.json").display()
        ));
    }
    std::fs::write(root.join("empty.json"), r#"{"epoch":0}"#).unwrap();
    text.push_str(&format!(
        "\n[writer.commit]\ncoalescing_timer='1s'\n[writer.serve]\nmetrics_listen='{metrics}'\n"
    ));
    let service = root.join("service.toml");
    std::fs::write(&service, text).unwrap();
    super::hosts::command(&service, &["writer", "source", "retire", "retired-source"]);
    input(
        &root,
        json!({"epoch":1,"content":[[doc("healthy","r1","fixture document 1")]]}),
    );
    let mut command = super::hosts::worker_command(&service);
    command.args(["writer", "serve", "--jobs", "1"]);
    let mut process =
        super::hosts::CommitProcess::from_command(command, Arc::new(AtomicBool::new(true)));
    let body = super::hosts::writer_metrics(metrics, |body| {
        body.contains("fyrr_writer_commit_rounds_total{outcome=\"published\"} ")
            && body.contains("fyrr_writer_missing_source_reads{kind=\"permissions\"} 0\n")
    })
    .await;
    for read in reads {
        let kind = read["kind"].as_str().unwrap();
        let at =
            chrono::DateTime::parse_from_rfc3339(read["last_read_at"].as_str().unwrap()).unwrap();
        for line in [
            format!(
                "fyrr_writer_oldest_source_read_timestamp_seconds{{kind=\"{kind}\"}} {}\n",
                at.timestamp()
            ),
            format!("fyrr_writer_missing_source_reads{{kind=\"{kind}\"}} 0\n"),
        ] {
            assert!(body.contains(&line), "{line}\n{body}");
        }
    }
    // Each read of the same malformed envelope counts again.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, root_path) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    for path in [
        root_path
            .clone()
            .join("cursors")
            .join("incremental-content.json"),
        root_path.join("envelopes").join("broken-envelope.json"),
    ] {
        use object_store::ObjectStoreExt;
        store.put(&path, "{".into()).await.unwrap();
    }
    let broken = super::hosts::writer_metrics(metrics, |body| {
        let count = |name: &str| {
            body.lines()
                .find_map(|line| line.strip_prefix(name)?.trim().parse::<u64>().ok())
                .unwrap_or(0)
        };
        count("fyrr_writer_unreadable_envelope_reads_total ") >= 2
            && count("fyrr_writer_blocked_chain_observations_total{kind=\"content\"} ") >= 1
    })
    .await;
    Command::new("kill")
        .args(["-TERM", &process.child().id().to_string()])
        .status()
        .unwrap();
    let result = process.finish();
    assert!(result.status.success(), "{}", report(&result));
    for line in [
        "# TYPE fyrr_writer_commit_duration_seconds histogram",
        "# TYPE fyrr_writer_pending_envelopes gauge",
    ] {
        assert!(body.contains(line), "{line}\n{body}");
    }
    for private in [
        namespace.as_str(),
        "healthy",
        "fixture document",
        "incremental",
        "other-source",
        "retired-source",
        "broken-envelope",
    ] {
        for body in [&body, &broken] {
            assert!(!body.contains(private), "{private}\n{body}");
        }
    }
}

/// The second of two single-row writes reads the manifest it builds on, which
/// the stored head names, at most twice: the commit checks it and the
/// publication reuses it.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn a_write_reads_the_manifest_it_builds_on_at_most_twice_on_storage() {
    use super::write_service::{WRITE_KEY, Writer, configure, vector};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let log = root.join("object-store.jsonl");
    let diagnostics = [("FYRR_OBJECT_STORE_DIAGNOSTICS", log.to_str().unwrap())];
    let writer = Writer::start_with(&config, &root, address, &diagnostics).await;
    let write = async |n: usize| {
        let row =
            json!({"id": format!("r{n}"), "text": format!("row {n}"), "vector": vector(n, 1024)});
        let (status, answer) = writer
            .post(WRITE_KEY, "dense-fixture", &json!({"upserts": [row]}))
            .await;
        assert_eq!(status, 200, "{answer}");
    };
    let records = || -> Vec<Value> {
        let text = std::fs::read_to_string(&log).unwrap();
        text.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    };
    write(0).await;
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let head = fyrr_storage::optional_head(&loaded).await.unwrap().unwrap();
    let (_, namespace) = fyrr_storage::namespace_store(&loaded).unwrap();
    let manifest = format!("{namespace}/{}", head.content.unwrap().manifest);
    let key = fyrr_core::limits::digest(manifest.as_bytes());
    let key = key.trim_start_matches("sha256:");
    let mark = records().len();
    write(1).await;
    let second = records().split_off(mark);
    let mut methods = std::collections::BTreeMap::<String, usize>::new();
    for record in &second {
        *methods
            .entry(record["method"].as_str().unwrap().into())
            .or_default() += 1;
    }
    let predecessor = second
        .iter()
        .filter(|record| record["method"] == "GET" && record["key_sha256"] == key)
        .count();
    eprintln!(
        "second write: {predecessor} GET of the manifest it builds on; operations {methods:?}"
    );
    assert!(
        (1..=2).contains(&predecessor),
        "{predecessor} GET of {manifest}; operations {methods:?}"
    );
}

/// The index stages of a first publication.
const INDEX_STAGES: [&str; 13] = [
    "vector_idx",
    "readers_idx",
    "record_id_idx",
    "root_id_idx",
    "source_id_idx",
    "source_uri_idx",
    "source_type_idx",
    "project_idx",
    "author_idx",
    "updated_at_idx",
    "attributes_idx",
    "index_commit",
    "fts_idx",
];

/// The stages of a group that publishes after the first publication.
const LATER_GROUP: [&str; 9] = [
    "pending",
    "envelopes",
    "grants",
    "data_commit",
    "verify",
    "listings",
    "index_append",
    "attribute_indexes",
    "publication",
];

/// The stages of the group of a first publication: it adds the attribute
/// columns and builds every index instead of appending to them.
fn first_group() -> Vec<&'static str> {
    let built = ["attribute_columns"].into_iter().chain(INDEX_STAGES);
    (LATER_GROUP[..6].iter().copied())
        .chain(built)
        .chain(LATER_GROUP[7..].iter().copied())
        .collect()
}

/// That a commit's `stages` are the idle check, a group of `first`, any later
/// groups, and the receipt.
fn assert_groups(stages: &[String], first: &[&str]) {
    assert_eq!(
        stages.first().map(String::as_str),
        Some("idle_check"),
        "{stages:?}"
    );
    assert_eq!(
        stages.last().map(String::as_str),
        Some("receipt"),
        "{stages:?}"
    );
    let groups: Vec<_> = stages[1..stages.len() - 1]
        .split_inclusive(|stage| stage == "publication")
        .collect();
    assert!(!groups.is_empty(), "{stages:?}");
    for (at, group) in groups.into_iter().enumerate() {
        let expected = if at == 0 { first } else { &LATER_GROUP[..] };
        assert_eq!(group, expected, "{stages:?}");
    }
}

/// The stages `writer commit --stage-timings` wrote, in order, of a commit that
/// succeeded.
fn timed_commit(commit: &Path) -> Vec<String> {
    let result = host_command(commit)
        .args(["writer", "commit", "--stage-timings"])
        .output()
        .unwrap();
    assert!(result.status.success(), "{}", report(&result));
    stages(&result.stderr)
        .into_iter()
        .map(str::to_owned)
        .collect()
}

/// The stages of `writer commit --stage-timings`, in the order it wrote them.
fn stages(stderr: &[u8]) -> Vec<&str> {
    std::str::from_utf8(stderr)
        .unwrap()
        .lines()
        .filter_map(|line| line.strip_prefix("writer_stage stage="))
        .filter_map(|rest| rest.split_once(' ').map(|(name, _)| name))
        .collect()
}
