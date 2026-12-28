//! Real CLI crash boundaries against the local storage, using the existing proxy.
use super::hosts::{
    CommitProcess, command, committer_host, host_command, pinned_count, publication,
    worker_command, worker_sync,
};
use super::*;
use crate::common::Sentinels;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

fn host_commit(config: &Path) -> Output {
    host_command(config)
        .args(["writer", "commit"])
        .output()
        .unwrap()
}

#[tokio::test]
#[ignore = "real CLI and owned RustFS; scripts/ci"]
async fn coordination_crash_boundaries_on_storage() {
    // Distinct storage boundaries, not a cross-product. Lost successful responses
    // are replaced with a terminal transport failure to avoid SDK retry timing.
    let cases = [
        ("lance-not-sent", "/_versions/", false, false),
        ("lance-applied-without-response", "/_versions/", true, false),
        ("manifest-not-sent", "/publications/", false, false),
        ("head-not-sent", "/head.json", false, false),
        ("policy-head-not-sent", "/head.json", false, false),
        ("head-response-lost", "/head.json", true, true),
    ];
    for (name, boundary, after, published) in cases {
        let (worker, root) = setup();
        success(&worker, &["writer", "namespace", "create"]);
        worker_sync(&worker, &["--full"]);
        let committer = committer_host(&worker, &root);
        let bulk = host_commit(&committer);
        assert!(
            bulk.status.success(),
            "{name}: {}",
            String::from_utf8_lossy(&bulk.stderr)
        );
        let (_, initial) = publication(&committer).await;
        assert_eq!(pinned_count(&committer).await, 1536);
        let policy_only = name == "policy-head-not-sent";
        if policy_only {
            for config in [&worker, &committer] {
                // A source's fixed readers are policy; the namespace's settings are not.
                let text = std::fs::read_to_string(config).unwrap().replace_exactly(
                    "permissions = \"fixed\"\nreaders = [\"grp:allow\"]",
                    "permissions = \"fixed\"\nreaders = [\"grp:allow\", \"grp:extra\"]",
                    1,
                );
                std::fs::write(config, text).unwrap();
            }
        } else {
            std::fs::remove_file(root.join("sources/0.txt")).unwrap();
            worker_sync(&worker, &["allowed"]);
        }
        let stop = Arc::new(AtomicBool::new(false));
        let (gate, hook) = boundary::RequestGate::rejecting(move |request, body, response| {
            let publication_put = boundary != "/head.json"
                || serde_json::from_slice::<Value>(body)
                    .ok()
                    .is_some_and(|head| head["content"]["sequence"] == 2);
            request.starts_with("PUT ")
                && request.contains(boundary)
                && publication_put
                && response == after
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, proxy_guard) =
            boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
        let gate = gate; // Release a blocked request before joining the proxy on unwind.
        let proxied = committer.parent().unwrap().join("fault.toml");
        std::fs::write(
            &proxied,
            std::fs::read_to_string(&committer)
                .unwrap()
                .replace_exactly(&endpoint, &proxy, 1),
        )
        .unwrap();
        let mut process = CommitProcess::spawn(&proxied, Arc::new(AtomicBool::new(false)));
        gate.entered();
        process.child().kill().unwrap();
        let failed = process.finish_bounded();
        gate.release();
        assert!(!failed.status.success(), "boundary {name} must fail");
        stop.store(true, Ordering::SeqCst);
        drop(proxy_guard);
        let (_, at_failure) = publication(&committer).await;
        assert_eq!(at_failure.sequence, if published { 2 } else { 1 }, "{name}");
        assert_eq!(
            pinned_count(&committer).await,
            if published && !policy_only {
                1535
            } else {
                1536
            },
            "{name}"
        );
        // A killed process cannot release its lease. Advance the shared wall
        // clock past its persisted deadline; never rewrite the head or lease.
        let (held, _) = publication(&committer).await;
        let remaining = (held.lease.unwrap().expires_at - fyrr_core::clock::now())
            .to_std()
            .unwrap_or_default();
        // The crashed holder is gone; advance its persisted lease deadline.
        fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
        let retry = host_commit(&committer);
        assert!(
            retry.status.success(),
            "retry {name}: {}",
            String::from_utf8_lossy(&retry.stderr)
        );
        let receipt: Value = serde_json::from_slice(&retry.stdout).unwrap();
        let (_, final_manifest) = publication(&committer).await;
        assert_eq!(final_manifest.sequence, 2, "{name}: one publication only");
        assert_eq!(receipt["publication_id"], final_manifest.publication_id);
        assert_eq!(receipt["envelope_ids"], json!(final_manifest.envelope_ids));
        assert_eq!(
            pinned_count(&committer).await,
            if policy_only { 1536 } else { 1535 }
        );
        if policy_only {
            assert_eq!(final_manifest.lance_version, initial.lance_version);
            assert!(final_manifest.envelope_ids.is_empty());
        }
        let lineage = final_manifest.lineage;
        assert_eq!(lineage.base_version, initial.lance_version);
        if name == "manifest-not-sent"
            || name == "lance-applied-without-response"
            || name == "head-not-sent"
        {
            assert!(
                lineage.recovery_version.is_some(),
                "{name}: recovery used Restore"
            );
        }
        let repeated = host_commit(&committer);
        assert!(repeated.status.success(), "{}", report(&repeated));
        assert_eq!(
            serde_json::from_slice::<Value>(&repeated.stdout).unwrap(),
            receipt
        );
        if published {
            let id = receipt["envelope_ids"][0].as_str().unwrap();
            std::fs::remove_file(root.join("sources/1.txt")).unwrap();
            worker_sync(&worker, &["allowed"]);
            assert!(host_commit(&committer).status.success());
            let recovered = command(&committer, &["writer", "commit", "--receipt", id]);
            assert_eq!(recovered, receipt);
        }
        success(
            &worker,
            &["reader", "search", "fixture query", "--limit", "2"],
        );
    }
}

#[tokio::test]
#[ignore = "real CLI and owned RustFS; scripts/ci"]
async fn coordination_busy_and_expired_holder_on_storage() {
    for pause_after in [false, true] {
        let (worker, root) = setup();
        success(&worker, &["writer", "namespace", "create"]);
        worker_sync(&worker, &["--full"]);
        let committer = committer_host(&worker, &root);
        assert!(host_commit(&committer).status.success());
        std::fs::remove_file(root.join("sources/0.txt")).unwrap();
        worker_sync(&worker, &["allowed"]);
        let stop = Arc::new(AtomicBool::new(false));
        let (gate, hook) = boundary::RequestGate::new(move |request, _, after| {
            after == pause_after && request.starts_with("PUT ") && request.contains("/_versions/")
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, proxy_guard) =
            boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
        let gate = gate;
        let slow = committer.parent().unwrap().join("slow.toml");
        std::fs::write(
            &slow,
            std::fs::read_to_string(&committer)
                .unwrap()
                .replace_exactly(&endpoint, &proxy, 1),
        )
        .unwrap();
        let mut old = CommitProcess::spawn(&slow, Arc::new(AtomicBool::new(false)));
        gate.entered();
        let pid = old.child().id().to_string();
        assert!(
            Command::new("kill")
                .args(["-STOP", &pid])
                .status()
                .unwrap()
                .success()
        );
        let busy_started = Instant::now();
        let busy = host_commit(&committer);
        assert_eq!(busy.status.code(), Some(75));
        // A committer that waits on the live lease before it gives up takes
        // longer; process start has 1.5 s.
        assert!(busy_started.elapsed() < Duration::from_millis(1500));
        assert!(String::from_utf8_lossy(&busy.stderr).contains("writer_busy holder=holder-"));
        let (held, _) = publication(&committer).await;
        let remaining = (held.lease.unwrap().expires_at - fyrr_core::clock::now())
            .to_std()
            .unwrap_or_default();
        // The stopped holder cannot renew; advance its persisted lease deadline.
        fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
        let takeover = host_commit(&committer);
        assert!(takeover.status.success(), "{}", report(&takeover));
        let (new_head, manifest) = publication(&committer).await;
        assert_eq!(manifest.lineage.recovery_version.is_some(), pause_after);
        gate.release();
        assert!(
            Command::new("kill")
                .args(["-CONT", &pid])
                .status()
                .unwrap()
                .success()
        );
        let late = old.finish_bounded();
        assert!(!late.status.success(), "expired holder must be fenced");
        let error = String::from_utf8_lossy(&late.stderr);
        assert!(
            error.contains("lease_lost") || error.contains("foreign_lineage"),
            "expired holder failure: {error}"
        );
        let (final_head, final_manifest) = publication(&committer).await;
        assert_eq!(final_head.content, new_head.content);
        assert_eq!(final_manifest, manifest);
        assert_eq!(pinned_count(&committer).await, 1535);
        // A native commit that finishes after takeover may leave another orphan,
        // but never changes the head. The next holder must recover rather than block.
        let retry = host_commit(&committer);
        assert!(retry.status.success(), "{}", report(&retry));
        let (recovered_head, recovered_manifest) = publication(&committer).await;
        assert_eq!(pinned_count(&committer).await, 1535);
        if recovered_head.content != new_head.content {
            assert_eq!(recovered_manifest.sequence, manifest.sequence + 1);
            assert!(recovered_manifest.envelope_ids.is_empty());
            assert!(recovered_manifest.lineage.recovery_version.is_some());
        }
        assert!(host_commit(&committer).status.success());
        assert_eq!(
            publication(&committer).await.0.content,
            recovered_head.content
        );
        stop.store(true, Ordering::SeqCst);
        drop(proxy_guard);
    }
}

#[tokio::test]
#[ignore = "real S3 conditional publication; scripts/ci"]
async fn coordination_stale_publish_preserves_authoritative_head_on_real_s3() {
    coordination_stale_publish_preserves_authoritative_head(Backend::S3).await;
}

#[tokio::test]
#[ignore = "real local conditional publication; scripts/ci"]
async fn coordination_stale_publish_preserves_authoritative_head_on_local_storage() {
    coordination_stale_publish_preserves_authoritative_head(Backend::Local).await;
}

async fn coordination_stale_publish_preserves_authoritative_head(backend: Backend) {
    use fyrr_writer::lease::LeaseGuard;
    let (config, root) = setup_on(backend);
    success(&config, &["writer", "namespace", "create"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("head.json");
    // On S3 a proxy also records the conditional write's HTTP status.
    let statuses = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (guard_config, _proxy_guard) = match backend {
        Backend::Local => (loaded.config.clone(), None),
        Backend::S3 => {
            let target = format!(
                "PUT /{}/{} HTTP/1.1\r\n",
                std::env::var("FYRR_TEST_S3_BUCKET").unwrap(),
                path.as_ref().replace('(', "%28").replace(')', "%29")
            );
            let observed = statuses.clone();
            let transform = Arc::new(move |request: &str, response: &mut Vec<u8>| {
                if request == target {
                    observed.lock().unwrap().push(
                        String::from_utf8_lossy(response)
                            .lines()
                            .next()
                            .unwrap()
                            .to_owned(),
                    );
                }
            });
            let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
            let (proxy, proxy_guard) = boundary::proxy_transform(
                endpoint.clone(),
                Arc::new(AtomicBool::new(false)),
                transform,
                None,
            );
            let proxied = root.join("stale-publish.toml");
            std::fs::write(
                &proxied,
                std::fs::read_to_string(&config)
                    .unwrap()
                    .replace_exactly(&endpoint, &proxy, 1),
            )
            .unwrap();
            (
                fyrr_core::config::load(&proxied).unwrap().config,
                Some(proxy_guard),
            )
        }
    };
    let guard = LeaseGuard::acquire(&guard_config).await.unwrap();
    let saved = guard.head().await.unwrap();
    let original = store.head(&path).await.unwrap().e_tag;
    let mut successor = saved.clone();
    let lease = successor.lease.as_mut().unwrap();
    lease.holder = "holder-00000000000000000000000000000000".into();
    lease.epoch += 1;
    let bytes = write_contract(&successor);
    parse_contract::<ServingHead>(&bytes).unwrap();
    store.put(&path, bytes.clone().into()).await.unwrap();
    let etag = store.head(&path).await.unwrap().e_tag;
    assert_ne!(etag, original);
    statuses.lock().unwrap().clear();
    let result = tokio::time::timeout(Duration::from_secs(20), guard.publish(saved))
        .await
        .unwrap();
    let authoritative = store.get(&path).await.unwrap();
    let result = result.map_err(fyrr_writer::WriterError::as_str);
    let action = match result {
        Err("head_cas_failed") => "FencedOut",
        Ok(()) => "Publish",
        _ => "unexpected",
    };
    record_trace(
        "Publication.cas",
        json!([
            {"action":"Submit","params":[1]},
            {"action":"Dispatch","params":[1]},
            {"action":"Expire"},
            {"action":"Submit","params":[2]},
            {"action":"Dispatch","params":[2],"state":{"version":if etag != original {2} else {1}}},
            {"action":action,"params":[1],"state":{"version":if authoritative.meta.e_tag == etag {2} else {3}}}
        ]),
    );
    assert_eq!(result, Err("head_cas_failed"));
    assert_eq!(authoritative.meta.e_tag, etag);
    assert_eq!(
        authoritative.bytes().await.unwrap().as_ref(),
        bytes.as_slice()
    );
    assert_eq!(
        guard
            .head()
            .await
            .err()
            .map(fyrr_writer::WriterError::as_str),
        Some("lease_lost")
    );
    if backend == Backend::S3 {
        assert_eq!(
            *statuses.lock().unwrap(),
            ["HTTP/1.1 412 Precondition Failed"]
        );
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn coordination_live_holder_is_busy_then_fenced_after_expiry_on_local_storage() {
    coordination_live_holder_is_busy_then_fenced_after_expiry(Backend::Local).await;
}

/// A second committer exits busy at once while a holder's lease is live, takes
/// over once it expires, and the expired holder can neither publish nor
/// release over the new holder's head.
async fn coordination_live_holder_is_busy_then_fenced_after_expiry(backend: Backend) {
    use fyrr_writer::lease::LeaseGuard;
    let (config, _root) = setup_on(backend);
    success(&config, &["writer", "namespace", "create"]);
    worker_sync(&config, &["allowed"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("head.json");
    // Held without keepalive, so it expires one minute later.
    let holder = LeaseGuard::acquire(&loaded.config).await.unwrap();
    let saved = holder.head().await.unwrap();
    let started = Instant::now();
    let busy = host_commit(&config);
    assert_eq!(busy.status.code(), Some(75));
    // Busy at once, not after waiting on the lease.
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(String::from_utf8_lossy(&busy.stderr).contains("writer_busy holder=holder-"));
    let held = store.get(&path).await.unwrap().bytes().await.unwrap();
    assert_eq!(parse_contract::<ServingHead>(&held).unwrap(), saved);

    let remaining = (saved.lease.as_ref().unwrap().expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    // This holder has no keepalive; advance its persisted lease deadline.
    fyrr_core::clock::advance(remaining + Duration::from_millis(50)).unwrap();
    let takeover = host_commit(&config);
    assert!(takeover.status.success(), "{}", report(&takeover));
    let published = store.get(&path).await.unwrap();
    let (tag, bytes) = (
        published.meta.e_tag.clone(),
        published.bytes().await.unwrap(),
    );
    let head: ServingHead = parse_contract(&bytes).unwrap();
    assert!(head.content.is_some());
    let first = saved.lease.as_ref().unwrap().epoch;
    let second = head.lease.as_ref().unwrap();
    let result = holder
        .publish(saved)
        .await
        .map_err(fyrr_writer::WriterError::as_str);
    // One publication. Compare its actual lineage and the pointer still
    // authoritative after the old holder tries to replace it.
    let (stored, manifest) = publication(&config).await;
    let history = |head: &ServingHead| {
        let writer = if manifest.lineage.holder == second.holder {
            2
        } else {
            1
        };
        head.content
            .iter()
            .filter(|p| p.publication_id == manifest.publication_id)
            .map(|_| json!({"id":writer, "epoch":manifest.lineage.epoch-first+1}))
            .collect::<Vec<_>>()
    };
    let action = match result {
        Err("lease_lost") => "FencedOut",
        Ok(()) => "Publish",
        _ => "unexpected",
    };
    record_trace(
        "Publication",
        json!([
            {"action":"Submit","params":[1]},
            {"action":"Dispatch","params":[1],"state":{"busy":busy.status.code()==Some(75)}},
            {"action":"Expire"},
            {"action":"Submit","params":[2]},
            {"action":"Dispatch","params":[2],"state":{"version":second.epoch-first+1}},
            {"action":"Publish","params":[2],"state":{"history":history(&head)}},
            {"action":action,"params":[1],"state":{"history":history(&stored)}}
        ]),
    );
    assert!(second.epoch > first);
    assert_eq!(result, Err("lease_lost"));
    assert_eq!(
        holder
            .release()
            .await
            .map_err(fyrr_writer::WriterError::as_str),
        Err("lease_lost")
    );
    let after = store.get(&path).await.unwrap();
    assert_eq!(after.meta.e_tag, tag);
    assert_eq!(after.bytes().await.unwrap(), bytes);
    assert_eq!(pinned_count(&config).await, 768);
}

#[tokio::test]
#[ignore = "real native commit and S3 publication fence; scripts/ci"]
async fn coordination_foreign_native_commit_cannot_publish_head_on_real_s3() {
    let (worker, root) = setup();
    success(&worker, &["writer", "namespace", "create"]);
    worker_sync(&worker, &["--full"]);
    let committer = committer_host(&worker, &root);
    command(&committer, &["writer", "commit"]);
    let before = publication(&committer).await.0;
    std::fs::remove_file(root.join("sources/0.txt")).unwrap();
    worker_sync(&worker, &["allowed"]);
    let loaded = fyrr_core::config::load(&committer).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let bucket = std::env::var("FYRR_TEST_S3_BUCKET").unwrap();
    let encoded_ns = ns.as_ref().replace('(', "%28").replace(')', "%29");
    let prefix = format!("PUT /{bucket}/{encoded_ns}/publications/");
    let head_request = format!("PUT /{bucket}/{encoded_ns}/head.json HTTP/1.1\r\n");
    let (gate, pause) =
        boundary::RequestGate::new(move |request, _, after| after && request.starts_with(&prefix));
    let heads = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = heads.clone();
    let hook = Arc::new(move |request: &str, body: &[u8], after: bool| {
        if after && request == head_request {
            observed
                .lock()
                .unwrap()
                .push(parse_contract::<ServingHead>(body).unwrap().content);
        }
        pause(request, body, after)
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _proxy_guard) =
        boundary::proxy_at_boundary(endpoint.clone(), Arc::new(AtomicBool::new(false)), hook);
    let gate = gate;
    let proxied = root.join("foreign-lineage.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(&committer)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1),
    )
    .unwrap();
    let process = CommitProcess::spawn(&proxied, Arc::new(AtomicBool::new(false)));
    let pending: ContentManifest = parse_contract(&gate.entered()).unwrap();
    let stored: ContentManifest = fyrr_storage::read_contract(
        store.as_ref(),
        &ns.clone()
            .join("publications")
            .join(format!("{}.json", pending.publication_id)),
    )
    .await
    .unwrap();
    assert_eq!(stored, pending);
    let held = publication(&committer).await.0;
    assert_eq!(held.content, before.content);
    assert!(held.lease.as_ref().unwrap().expires_at > fyrr_core::clock::now());
    let mut native = fyrr_storage::open_version(
        &fyrr_storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        pending.lance_version,
        None,
    )
    .await
    .unwrap();
    tokio::time::timeout(Duration::from_secs(15), native.restore())
        .await
        .unwrap()
        .unwrap();
    assert!(native.latest_version_id().await.unwrap() > pending.lance_version);
    let still_held = publication(&committer).await.0;
    assert_eq!(still_held.content, before.content);
    let lease = still_held.lease.as_ref().unwrap();
    assert_eq!(lease.holder, held.lease.as_ref().unwrap().holder);
    assert_eq!(lease.epoch, held.lease.as_ref().unwrap().epoch);
    assert!(lease.expires_at > fyrr_core::clock::now());
    gate.release();
    let output = process.finish_bounded();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success(),
        "foreign native commit must prevent publication"
    );
    assert!(stderr.contains("foreign_lineage"), "{stderr}");
    assert!(!stderr.contains("lease_lost"), "{stderr}");
    assert_eq!(publication(&committer).await.0.content, before.content);
    assert!(
        heads
            .lock()
            .unwrap()
            .iter()
            .flatten()
            .all(|head| head.publication_id != pending.publication_id)
    );
    let fetched = super::mcp::body(
        super::mcp::Mcp::open(&committer)
            .call("fetch", json!({"source_id":"allowed","root_id":"0.txt"})),
    );
    assert_eq!(fetched["documents"].as_array().unwrap().len(), 1);
    assert!(fetched.to_string().contains("fixture document 0"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 conditional writes, pagination and visibility; scripts/ci"]
async fn s3_conditional_writes_and_paginated_listing_are_visible() {
    use futures::{StreamExt, TryStreamExt};
    use object_store::{PutMode, PutOptions, UpdateVersion};
    let (config, root) = setup_sized(Backend::S3, 1);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let key = namespace.clone().join("cas/head.json");
    let create = |body: &'static [u8]| {
        store.put_opts(
            &key,
            body.into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
    };
    let (first, second) = futures::future::join(create(b"first"), create(b"second")).await;
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let loser = if first.is_ok() { &second } else { &first };
    assert!(matches!(
        loser,
        Err(object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. })
    ));
    let current = store.head(&key).await.unwrap();
    let version = UpdateVersion {
        e_tag: current.e_tag,
        version: current.version,
    };
    let update = |body: &'static [u8]| {
        store.put_opts(
            &key,
            body.into(),
            PutOptions {
                mode: PutMode::Update(version.clone()),
                ..Default::default()
            },
        )
    };
    let (first, second) = futures::future::join(update(b"new-first"), update(b"new-second")).await;
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    let loser = if first.is_ok() { &second } else { &first };
    assert!(matches!(
        loser,
        Err(object_store::Error::Precondition { .. })
    ));
    let expected: &[u8] = if first.is_ok() {
        b"new-first"
    } else {
        b"new-second"
    };
    assert_eq!(
        store
            .get(&key)
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap()
            .as_ref(),
        expected
    );

    // The same objects exercise recursive listing and one prefix per namespace.
    let prefix = namespace.join("listing").join("namespaces");
    futures::stream::iter(0..1005)
        .map(|index| {
            let store = store.clone();
            let path = prefix.clone().join(format!("item-{index:04}")).join("data");
            async move { store.put(&path, vec![(index % 256) as u8].into()).await }
        })
        .buffer_unordered(16)
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    let pages = Arc::new(std::sync::Mutex::new(Vec::new()));
    let observed = pages.clone();
    let hook: boundary::BoundaryHook = Arc::new(move |request, _, after| {
        if !after
            && request.starts_with("GET ")
            && request.contains("list-type=2")
            && request.contains("listing")
        {
            observed
                .lock()
                .unwrap()
                .push(request.contains("continuation-token="));
        }
        false
    });
    let endpoint = loaded.config.storage.endpoint.clone().unwrap();
    let (proxy, guard) =
        boundary::proxy_at_boundary(endpoint.clone(), Arc::new(AtomicBool::new(false)), hook);
    let listing_config = config.with_file_name("listing-observed.toml");
    std::fs::write(
        &listing_config,
        std::fs::read_to_string(&config)
            .unwrap()
            .replace_exactly(&endpoint, &proxy, 1),
    )
    .unwrap();
    let mut observed_config = fyrr_core::config::load(&listing_config).unwrap();
    let (observed, _) = fyrr_storage::namespace_store(&observed_config.config).unwrap();
    let objects: Vec<_> = observed.list(Some(&prefix)).try_collect().await.unwrap();
    assert_eq!(
        objects.len(),
        1005,
        "a fresh listing must see every completed PUT"
    );
    let keys: std::collections::BTreeSet<_> = objects
        .iter()
        .map(|object| object.location.to_string())
        .collect();
    assert_eq!(
        keys.len(),
        1005,
        "continuation pages must neither repeat nor lose objects"
    );
    assert!(objects.iter().all(|object| object.e_tag.is_some()));
    assert_eq!(
        *pages.lock().unwrap(),
        [false, true],
        "actual S3 continuation requests"
    );
    for index in [0, 1004] {
        let path = prefix.clone().join(format!("item-{index:04}")).join("data");
        assert_eq!(
            store
                .get(&path)
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            &[(index % 256) as u8]
        );
    }
    pages.lock().unwrap().clear();
    let config = &mut observed_config.config;
    let listing_uri = format!(
        "{}/namespaces/{}/listing",
        config.storage.uri.trim_end_matches('/'),
        config.namespace.name
    );
    std::fs::write(
        &listing_config,
        std::fs::read_to_string(&listing_config)
            .unwrap()
            .replace_exactly(&config.storage.uri, &listing_uri, 1),
    )
    .unwrap();
    config.storage.uri = listing_uri;
    let mut listing = fyrr_storage::sweep_namespace_pages(config).unwrap();
    let first = listing.try_next().await.unwrap().unwrap();
    assert!(!first.last);
    assert_eq!(*pages.lock().unwrap(), [false], "only the requested page");
    let second = listing.try_next().await.unwrap().unwrap();
    assert!(second.last);
    let mut names = first.names;
    names.extend(second.names);
    assert!(listing.try_next().await.unwrap().is_none());
    assert_eq!(*pages.lock().unwrap(), [false, true]);
    names.sort_unstable();
    assert_eq!(
        names,
        (0..1005)
            .map(|i| format!("item-{i:04}"))
            .collect::<Vec<_>>()
    );
    // A partial name must reach S3 as a literal prefix, not as a directory.
    for (prefix, expected, requests) in [
        ("item-", &names[..], vec![false, true]),
        ("item-1", &names[1000..], vec![false]),
        ("item-1000", &names[1000..1001], vec![false]),
        ("missing", &names[..0], vec![false]),
    ] {
        pages.lock().unwrap().clear();
        let output = command(
            &listing_config,
            &["writer", "namespace", "list", "--prefix", prefix],
        );
        assert_eq!(output["namespaces"], json!(expected), "{prefix}");
        assert_eq!(*pages.lock().unwrap(), requests, "{prefix}");
    }

    // Observe the HTTP reader separately. The grant narrows a broader
    // request before S3 sees it, and disjoint scopes need no LIST at all.
    let scoped = api_key::Key {
        extra: "roles=['list']\nnamespace_prefix='item-1'".into(),
        ..api_key::Key::new("listing", "FYRR_TEST_LIST_KEY", 42, "")
    };
    let text = std::fs::read_to_string(&listing_config).unwrap() + &scoped.table();
    std::fs::write(&listing_config, text).unwrap();
    success(&listing_config, &["writer", "namespace", "create"]);
    worker_sync(&listing_config, &["--full"]);
    for cmd in ["commit", "keys"] {
        let output = api_key::writer(&listing_config, &[&scoped])
            .args(["writer", cmd])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    }
    let mut reader = http_reader::Reader::start_http(&listing_config, &root).await;
    for (query, expected, requests) in [
        ("?prefix=item-", &names[1000..], 1),
        ("?prefix=item-1001", &names[1001..1002], 1),
        ("?prefix=item-0", &names[..0], 0),
    ] {
        pages.lock().unwrap().clear();
        assert_eq!(
            api_keys::listed_by(&reader, &scoped.secret, query).await,
            (200, json!({"namespaces":expected})),
            "{query}"
        );
        assert_eq!(pages.lock().unwrap().len(), requests, "{query}");
    }
    let args = [
        "writer",
        "namespace",
        "list",
        "--prefix",
        "item-",
        "--page-size",
        "1000",
    ];
    pages.lock().unwrap().clear();
    let first = command(&listing_config, &args);
    let mut found = Vec::new();
    let cursor = api_keys::collect_page(&first, &mut found, 1000).unwrap();
    let sibling = root.join("sibling-list.toml");
    std::fs::write(
        &sibling,
        std::fs::read_to_string(&listing_config)
            .unwrap()
            .replace_exactly("name = \"dense-fixture\"", "name = \"another-primary\"", 1),
    )
    .unwrap();
    let second = command(&sibling, &[&args[..], &["--cursor", cursor]].concat());
    assert!(api_keys::collect_page(&second, &mut found, 1000).is_none());
    assert_eq!(found, names);
    assert_eq!(*pages.lock().unwrap(), [false, true]);
    let clock = root.join("listing-clock");
    std::fs::write(&clock, "901000").unwrap();
    let expired = host_command(&listing_config)
        .args(args)
        .args(["--cursor", cursor])
        .env("FYRR_TEST_CLOCK_FILE", clock)
        .output()
        .unwrap();
    assert!(
        !expired.status.success()
            && String::from_utf8_lossy(&expired.stderr).contains("stale_cursor")
    );
    assert_eq!(*pages.lock().unwrap(), [false, true]);
    let query = "?prefix=item-&page_size=1000";
    assert_eq!(
        api_keys::listed_by(&reader, &scoped.secret, &format!("{query}&cursor={cursor}"))
            .await
            .0,
        409
    );

    // Skip the loose key equal to the prefix. The next one fills an empty page.
    for loose in ["item-1", "item-1-"] {
        store
            .put(&prefix.clone().join(loose), vec![1].into())
            .await
            .unwrap();
    }
    let mut query = "?page_size=1".to_owned();
    found.clear();
    pages.lock().unwrap().clear();
    for i in 0..6 {
        let (status, page) = api_keys::listed_by(&reader, &scoped.secret, &query).await;
        assert_eq!(status, 200, "{page}");
        assert_eq!(pages.lock().unwrap().len(), i + 1);
        let next = api_keys::collect_page(&page, &mut found, 1);
        if i == 0 {
            assert!(found.is_empty());
        }
        if i == 5 {
            assert!(next.is_none());
        } else {
            query = format!("?page_size=1&cursor={}", next.unwrap());
        }
    }
    assert_eq!(found, names[1000..]);
    reader.stop().await;
    drop(guard);
}

/// Every object a create, sync and commit write is in the object-store
/// diagnostics log, dataset files and control objects alike. With
/// `FYRR_TEST_S3_KMS_KEY_ID` (a key ARN) set, each also answers a HEAD with that
/// key. The RustFS fixture has no KMS, so it runs the coverage half only; the
/// encryption half runs on real S3 under #108.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3; the key assertions need FYRR_TEST_S3_KMS_KEY_ID; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn s3_every_written_object_is_logged_and_carries_the_kms_key() {
    use futures::TryStreamExt;
    use object_store::{aws::AmazonS3Builder, signer::Signer};
    let key = std::env::var("FYRR_TEST_S3_KMS_KEY_ID").ok();
    let (config, root) = setup_on(Backend::S3);
    if let Some(key) = &key {
        let text = std::fs::read_to_string(&config).unwrap();
        let text = text.replace_exactly(
            "\n[embedding]",
            &format!("\nkms_key_id = \"{key}\"\n[embedding]"),
            1,
        );
        std::fs::write(&config, text).unwrap();
    }
    let log = root.join("object-store.jsonl");
    let steps: [&[&str]; 3] = [
        &["writer", "namespace", "create"],
        &["writer", "sync"],
        &["writer", "commit"],
    ];
    for args in steps {
        let output = worker_command(&config)
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
            .args(args)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {}", report(&output));
    }
    let written: std::collections::HashSet<String> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .filter(|record| {
            record["error_code"] == "ok"
                && ["PUT", "MULTIPART_CREATE", "COPY", "RENAME"]
                    .contains(&record["method"].as_str().unwrap())
        })
        .map(|record| record["key_sha256"].as_str().unwrap().to_owned())
        .collect();
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let objects: Vec<_> = store.list(Some(&namespace)).try_collect().await.unwrap();
    for suffix in ["/head.json", ".lance", ".manifest"] {
        assert!(
            objects
                .iter()
                .any(|object| object.location.as_ref().ends_with(suffix)),
            "no {suffix} object: the run did not publish"
        );
    }
    for object in &objects {
        let hash = fyrr_core::limits::digest(object.location.as_ref().as_bytes());
        assert!(
            written.contains(hash.trim_start_matches("sha256:")),
            "{} is in no write record of the diagnostics log",
            object.location
        );
    }
    let Some(key) = key else {
        eprintln!("FYRR_TEST_S3_KMS_KEY_ID is not set: coverage checked, key not asserted");
        return;
    };
    let Some(fyrr_core::config::StorageBackend::S3 { bucket, .. }) =
        loaded.config.storage.backend()
    else {
        unreachable!("the fixture is S3");
    };
    let mut builder = AmazonS3Builder::from_env().with_bucket_name(bucket);
    for (name, value) in loaded
        .config
        .storage
        .object_store_options(&fyrr_core::config::ProcessEnvironment)
        .unwrap()
        .into_map()
    {
        builder = builder.with_config(name.parse().unwrap(), value);
    }
    let s3 = builder.build().unwrap();
    let client = reqwest::Client::new();
    for object in &objects {
        let url = s3
            .signed_url(
                reqwest::Method::HEAD,
                &object.location,
                Duration::from_secs(300),
            )
            .await
            .unwrap();
        let response = client.head(url).send().await.unwrap();
        assert!(response.status().is_success(), "HEAD {}", object.location);
        let header = |name: &str| {
            response
                .headers()
                .get(name)
                .map(|value| value.to_str().unwrap().to_owned())
        };
        assert_eq!(
            header("x-amz-server-side-encryption").as_deref(),
            Some("aws:kms"),
            "{}",
            object.location
        );
        assert_eq!(
            header("x-amz-server-side-encryption-aws-kms-key-id").as_deref(),
            Some(key.as_str()),
            "{}",
            object.location
        );
    }
}

#[test]
#[ignore = "real CLI and RustFS; scripts/ci"]
fn coordination_status_bounded_backlog_on_storage() {
    let (worker, _, root) = super::incremental_source::fixture();
    let mut sentinels = Sentinels::new();
    let marker = sentinels.mark("status-private-cursor");
    let result_path = root.join("status-counts.json");
    let output = Command::new(
        std::env::var_os("FYRR_WRITER_TEST_BINARY").expect("writer libtest built by scripts/ci"),
    )
    .args([
        "envelopes::tests::status_bounded_backlog_on_storage",
        "--exact",
        "--ignored",
        "--nocapture",
    ])
    .env("FYRR_TEST_STATUS_CONFIG", &worker)
    .env("FYRR_TEST_STATUS_PRIVATE_CURSOR", &marker)
    .env("FYRR_TEST_STATUS_RESULT", &result_path)
    .output()
    .unwrap();
    for log in [&output.stdout, &output.stderr] {
        assert!(
            sentinels.found_in(&String::from_utf8_lossy(log)).is_empty(),
            "status proof leaked a private cursor"
        );
    }
    assert!(
        output.status.success(),
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
    let expected_bytes = std::fs::read(&result_path).unwrap();
    assert!(
        sentinels
            .found_in(&String::from_utf8_lossy(&expected_bytes))
            .is_empty()
    );
    let expected: Value = serde_json::from_slice(&expected_bytes).unwrap();
    let output = host_command(&worker)
        .args(["writer", "status"])
        .output()
        .unwrap();
    for log in [&output.stdout, &output.stderr] {
        assert!(
            sentinels.found_in(&String::from_utf8_lossy(log)).is_empty(),
            "writer status leaked a private cursor"
        );
    }
    assert!(
        output.status.success(),
        "{}: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let actual: Value = serde_json::from_slice(&output.stdout).unwrap();
    for field in [
        "content_sequence",
        "envelopes",
        "pending_envelopes",
        "quarantine",
    ] {
        assert_eq!(actual[field], expected[field], "status field {field}");
    }
}

/// What a newer release wrote is not written by this build, which would drop the
/// fields it does not know: not by an idle committer, not by one that takes over
/// its expired lease with work to commit, and not by any other command. Readers go
/// on, and the build that knows the fields finds them as it left them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn coordination_documents_of_a_newer_minor_survive_the_older_writer_on_local_storage() {
    let (config, root) = setup_sized(Backend::Local, 4);
    success(&config, &["writer", "namespace", "create"]);
    success(&config, &["writer", "keys"]);
    worker_sync(&config, &["allowed"]);
    success(&config, &["writer", "commit"]);
    let storage = namespaces::storage_of(&config);
    let namespace = storage.join("namespaces/dense-fixture");
    let backup = namespaces::elsewhere(&config, "newer", None);
    let read = |path: &Path| serde_json::from_slice::<Value>(&std::fs::read(path).unwrap());
    // A newer minor of `current`, with a field that this build does not know. The
    // file is overwritten in place: the store keeps the version tag it carries.
    let newer = |path: &Path, current: &Value| {
        let mut document = current.clone();
        let (major, minor) = current["schema_version"]
            .as_str()
            .unwrap()
            .split_once('.')
            .unwrap();
        let minor = if path.ends_with("head.json") {
            <fyrr_core::publication::ServingHead as fyrr_core::Contract>::VERSION.minor
        } else if path.starts_with(namespace.join("cursors")) {
            fyrr_core::connector::CURSOR_CONTRACT_VERSION.minor
        } else if path.ends_with(fyrr_storage::API_KEYS_FILE) {
            fyrr_core::identity::API_KEYS_CONTRACT_VERSION.minor
        } else if current.get("lance_version").is_some() {
            fyrr_core::publication::MANIFEST_CONTRACT_VERSION.minor
        } else {
            minor.parse().unwrap()
        };
        document["schema_version"] = format!("{major}.{}", minor + 1).into();
        document["of_a_newer_release"] = json!({"kept": true});
        let bytes = serde_json::to_vec_pretty(&document).unwrap();
        std::fs::write(path, &bytes).unwrap();
        bytes
    };
    let objects = || -> std::collections::BTreeMap<_, _> {
        let mut files = Vec::new();
        namespaces::walk(&namespace, &mut files);
        files
            .into_iter()
            .map(|file| (file.clone(), std::fs::read(file).unwrap()))
            .collect()
    };
    let refused = |args: &[&str]| {
        let output = run(&config, args);
        assert!(!output.status.success(), "{args:?}");
        let report = report(&output);
        assert!(
            report.contains("newer_release_required"),
            "{args:?}: {report}"
        );
    };
    let to = backup.to_str().unwrap().to_owned();
    let copied = ["writer", "namespace", "copy", "--to-config", &to];
    let frozen = ["writer", "namespace", "read-only", "true"];
    let searched = || {
        let found = success(&config, &["reader", "search", "fixture query"]);
        assert!(!found["hits"].as_array().unwrap().is_empty(), "{found}");
    };

    let head_path = namespace.join("head.json");
    let head = read(&head_path).unwrap();
    // Idle, while the lease of the newer release is live and once it has expired,
    // and then with a source to commit.
    let now = fyrr_core::clock::now();
    for (expires_at, pending) in [
        (now + chrono::TimeDelta::hours(1), false),
        (now - chrono::TimeDelta::hours(1), false),
        (now - chrono::TimeDelta::hours(1), true),
    ] {
        if pending {
            std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
            worker_sync(&config, &["denied"]);
        }
        let mut leased = head.clone();
        leased["lease"] = json!({
            "holder": format!("holder-{}", "0".repeat(32)),
            "epoch": 7,
            "expires_at": expires_at,
        });
        newer(&head_path, &leased);
        let before = objects();
        for args in [
            &["writer", "commit"][..],
            &["writer", "maintain"],
            &frozen,
            &copied,
            &["writer", "source", "retire", "allowed"],
            &[
                "writer",
                "namespace",
                "delete",
                "--delete-data",
                "dense-fixture",
            ],
        ] {
            refused(args);
            assert!(objects() == before, "{args:?} wrote");
        }
        success(&config, &["writer", "status"]);
        success(&config, &["writer", "namespace", "delete"]);
        searched();
    }

    // Documents of the head that this build writes. The lease is a field of it.
    for pointer in ["policy", "identity"] {
        let path = namespace.join(head[pointer]["object"].as_str().unwrap());
        let current = std::fs::read(&path).unwrap();
        let bytes = newer(&path, &read(&path).unwrap());
        let mut pointed = head.clone();
        pointed[pointer]["digest"] = fyrr_core::limits::digest(&bytes).into();
        let pointed = serde_json::to_vec_pretty(&pointed).unwrap();
        std::fs::write(&head_path, &pointed).unwrap();
        let mut before = objects();
        refused(&["writer", "commit"]);
        refused(&copied);
        assert!(objects() == before, "{pointer}: the committer wrote");
        refused(&["writer", "maintain"]);
        if pointer == "policy" {
            refused(&frozen);
            refused(&["writer", "source", "retire", "allowed"]);
        }
        let mut after = objects();
        let leased: Value = serde_json::from_slice(&after.remove(&head_path).unwrap()).unwrap();
        before.remove(&head_path);
        assert!(
            after == before,
            "{pointer}: more than the lease was written"
        );
        assert_eq!(leased[pointer]["digest"], fyrr_core::limits::digest(&bytes));
        searched();
        success(&config, &["writer", "status"]);
        std::fs::write(&path, current).unwrap();
    }
    // An identity of this minor whose inputs are gone, or of a kind this build does
    // not know: readers need none of them, and the writer builds no next identity
    // from what is left.
    let identity_path = namespace.join(head["identity"]["object"].as_str().unwrap());
    let current = std::fs::read(&identity_path).unwrap();
    let input =
        json!({"kind": "elsewhere", "id": "x", "object": "x", "digest": "x", "read_at": now});
    for inputs in [None, Some(json!([input]))] {
        let mut identity = read(&identity_path).unwrap();
        match inputs {
            Some(inputs) => identity["inputs"] = inputs,
            None => drop(identity.as_object_mut().unwrap().remove("inputs")),
        }
        let bytes = serde_json::to_vec_pretty(&identity).unwrap();
        std::fs::write(&identity_path, &bytes).unwrap();
        // The digest in the head still tells an artifact that was damaged.
        std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
        let damaged = run(&config, &["reader", "search", "fixture query"]);
        assert!(!damaged.status.success());
        assert!(report(&damaged).contains("authorization_unavailable"));
        let mut pointed = head.clone();
        pointed["identity"]["digest"] = fyrr_core::limits::digest(&bytes).into();
        std::fs::write(&head_path, serde_json::to_vec_pretty(&pointed).unwrap()).unwrap();
        searched();
        let before = objects();
        refused(&["writer", "commit"]);
        refused(&copied);
        assert!(objects() == before);
        refused(&["writer", "maintain"]);
        assert_eq!(objects().len(), before.len(), "maintenance deleted");
    }
    std::fs::write(&identity_path, current).unwrap();
    std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
    let manifest_path = namespace.join(head["content"]["manifest"].as_str().unwrap());
    let manifest = std::fs::read(&manifest_path).unwrap();
    newer(&manifest_path, &read(&manifest_path).unwrap());
    let publications = |objects: std::collections::BTreeMap<PathBuf, Vec<u8>>| -> Vec<_> {
        let of = |path: &PathBuf| path.starts_with(namespace.join("publications"));
        objects.into_iter().filter(|(path, _)| of(path)).collect()
    };
    let before = publications(objects());
    for args in [&["writer", "commit"][..], &["writer", "maintain"], &copied] {
        refused(args);
    }
    success(&config, &["writer", "status"]);
    assert!(publications(objects()) == before);
    searched();
    std::fs::write(&manifest_path, manifest).unwrap();

    // The cursor and its lease, and the keys of the deployment, at any version.
    let cursor_path = namespace.join("cursors/allowed-content.json");
    let cursor = std::fs::read(&cursor_path).unwrap();
    let bytes = newer(&cursor_path, &read(&cursor_path).unwrap());
    refused(&["writer", "sync", "allowed"]);
    refused(&copied);
    assert_eq!(std::fs::read(&cursor_path).unwrap(), bytes);
    std::fs::write(&cursor_path, cursor).unwrap();
    let keys_path = storage.join("api-keys.json");
    let mut keys = read(&keys_path).unwrap();
    for version in [None, Some("9.0")] {
        if let Some(version) = version {
            keys["schema_version"] = version.into();
        }
        let bytes = newer(&keys_path, &keys);
        refused(&["writer", "keys"]);
        assert_eq!(std::fs::read(&keys_path).unwrap(), bytes);
    }
    let credential = ["writer", "credential", "--name", "c", "--from-env"];
    let credential = |variable| [&credential[..], &[variable]].concat();
    success(&config, &credential("FYRR_TEST_SECRET"));
    let sealed = std::fs::read_dir(namespace.join("credentials")).unwrap();
    let sealed = sealed.map(|file| file.unwrap().path()).next().unwrap();
    let bytes = newer(&sealed, &read(&sealed).unwrap());
    refused(&credential("FYRR_TEST_ENCRYPTION_KEY"));
    assert_eq!(std::fs::read(&sealed).unwrap(), bytes);
    // Damaged keys are still replaced.
    std::fs::write(&keys_path, "{").unwrap();
    assert_eq!(success(&config, &["writer", "keys"])["changed"], true);

    // Nothing of it stands in the way of this build's own documents.
    worker_sync(&config, &["allowed"]);
    use super::api_key::{Key, key_http, writer};
    use lance::index::DatasetIndexExt;
    let allow = Key::new("one", "FYRR_TEST_API_KEY_ONE", 1, "grp:allow");
    let deny = Key::new("two", "FYRR_TEST_API_KEY_TWO", 2, "grp:deny");
    let keys = [&allow, &deny];
    let base = format!(
        "{}{}{}",
        std::fs::read_to_string(&config).unwrap(),
        allow.table(),
        deny.table()
    );
    std::fs::write(&config, &base).unwrap();
    for action in ["commit", "keys"] {
        let output = writer(&config, &keys)
            .args(["writer", action])
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
    }
    assert_eq!(success(&config, &frozen)["changed"], true);
    let (_, published) = publication(&config).await;
    assert!(published.sequence > 1);

    // Publish the same live rows without the four native metadata indexes.
    // The local-files source supplies null scalars and valid empty label lists.
    let compare = async |name: &str| {
        let path = root.join(format!("{name}.toml"));
        std::fs::write(
            &path,
            base.replace_exactly("/mirror\"", &format!("/{name}\""), 1),
        )
        .unwrap();
        let mut cold = fyrr_core::config::load(&path).unwrap().config;
        cold.reader.mirror_path = Some(format!("{}-cold", cold.reader.mirror_path.unwrap()));
        let opened = fyrr_reader::search::PreparedReader::open(&cold)
            .await
            .unwrap();
        let mut requests = vec![opened.readiness()["s3_requests"].as_u64().unwrap()];
        drop(opened);
        let mut reader = super::http_reader::Reader::start_appended(&path, &root, key_http).await;
        reader.warm().await;
        let mut answers = Vec::new();
        for (key, source) in keys.into_iter().zip(["allowed", "denied"]) {
            let author = json!({"field":"author","op":"eq","value":null});
            let other = json!({"field":"project","op":"eq","value":"x"});
            let labels = json!({"field":"attributes","op":"in","value":["team=blue"]});
            let allowed = json!({"field":"source_id","op":"eq","value":"allowed"});
            let listings = [
                (author.clone(), 4),
                (json!({"not":author}), 0),
                (json!({"not":other}), 0),
                (json!({"not":labels}), 4),
                (
                    json!({"or":[other,allowed]}),
                    if source == "allowed" { 4 } else { 0 },
                ),
                (
                    json!({"not":{"and":[other,allowed]}}),
                    if source == "allowed" { 0 } else { 4 },
                ),
                (json!({"not":{"or":[other,labels]}}), 0),
                (json!({"not":{"not":other}}), 0),
                (json!({"field":"author","op":"ne","value":"x"}), 0),
                (json!({"field":"project","op":"not_in","value":["x"]}), 0),
                (
                    json!({"not":{"field":"updated_at","op":"lt","value":"2020-01-01T00:00:00Z"}}),
                    0,
                ),
                (json!({"field":"updated_at","op":"ne","value":null}), 0),
            ]
            .map(|(filter, count)| (json!({"order":"updated_at","filter":filter}), count));
            let ranked = [
                (json!({"query":"fixture query","filter":{"not":labels}}), 4),
                (
                    json!({"sub_queries":[
                        {"query":"fixture","retrieval":"lexical","limit":4,"filter":{"not":other}},
                        {"query":"fixture query","retrieval":"vector","limit":2,"filter":author}
                    ]}),
                    2,
                ),
            ];
            for (mut body, count) in listings.into_iter().chain(ranked) {
                body["output"] = "metadata".into();
                let (status, answer) = reader.post(&key.secret, "dense-fixture/query", &body).await;
                assert_eq!(status, 200, "{body} {answer}");
                assert_eq!(answer["metadata"]["degraded"], json!([]));
                let hits = answer["hits"].as_array().unwrap();
                assert_eq!(hits.len(), count, "{body} {answer}");
                assert!(
                    hits.iter().all(|hit| hit["source_id"] == source),
                    "{answer}"
                );
                answers.push(hits.clone());
                requests.push(
                    answer["metadata"]["telemetry"]["s3_requests"]
                        .as_u64()
                        .unwrap(),
                );
            }
            let aggregate =
                json!({"aggregations":[{"op":"count"}],"filter":{"or":[other,allowed]}});
            let (status, answer) = reader
                .post(&key.secret, "dense-fixture/aggregate", &aggregate)
                .await;
            assert_eq!(status, 200, "{answer}");
            assert_eq!(
                answer["groups"][0]["values"][0],
                if source == "allowed" { 4 } else { 0 }
            );
            requests.push(
                answer["metadata"]["telemetry"]["s3_requests"]
                    .as_u64()
                    .unwrap(),
            );
            let invalid = json!({"order":"updated_at","filter":{"or":[author,{"field":"updated_at","op":"gt","value":"bad"}]}});
            assert_eq!(
                reader
                    .post(&key.secret, "dense-fixture/query", &invalid)
                    .await
                    .0,
                400
            );
        }
        reader.stop().await;
        (answers, requests)
    };
    let indexed = compare("indexed").await;
    let mut head = read(&head_path).unwrap();
    let path = namespace.join(head["content"]["manifest"].as_str().unwrap());
    let mut next = read(&path).unwrap();
    assert!(next["stats"].get("empty_metadata").is_none());
    let refused = |manifest: &Value| {
        newer(&path, manifest);
        let output = run(&config, &["reader", "search", "fixture query"]);
        assert!(
            !output.status.success() && report(&output).contains("incompatible_index"),
            "{}",
            report(&output)
        );
    };
    // Even a proven empty column must have the exact segment it declares.
    let mut malformed = next.clone();
    malformed["stats"]["empty_metadata"]["author"] = true.into();
    let author = malformed["indexes"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|i| i["name"] == "author_idx")
        .unwrap();
    author["uuid"] = "00000000-0000-0000-0000-000000000000".into();
    refused(&malformed);
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let mut table = fyrr_storage::open_version(
        &fyrr_storage::dataset_uri(&loaded),
        loaded
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        published.lance_version,
        None,
    )
    .await
    .unwrap();
    let original = next["indexes"].clone();
    for column in ["author", "project", "updated_at", "attributes"] {
        let index = format!("{column}_idx");
        table.drop_index(&index).await.unwrap();
        let version = table.version().version;
        next["lineage"]["transactions"]
            .as_array_mut()
            .unwrap()
            .push(json!({
                "version": version, "transaction_id": format!("drop-{column}")
            }));
        next["indexes"]
            .as_array_mut()
            .unwrap()
            .retain(|i| i["name"] != index);
        next["stats"]["empty_metadata"][column] = true.into();
    }
    // The mirror must see the selected version's own files and digests.
    let kept = next["indexes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|i| i["uuid"].as_str().unwrap().to_owned())
        .collect::<Vec<_>>();
    let files = next["files"].as_array_mut().unwrap();
    files.retain(|file| {
        let path = file["path"].as_str().unwrap();
        !path.starts_with("_versions/")
            && !path.starts_with("_transactions/")
            && path
                .strip_prefix("_indices/")
                .is_none_or(|rest| kept.iter().any(|id| rest.starts_with(id)))
    });
    let mut add = |path: String| {
        let bytes = std::fs::read(namespace.join("dataset.lance").join(&path)).unwrap();
        files.push(json!({"path": path, "size_bytes": bytes.len(), "digest": fyrr_core::pages::digest(&bytes)}));
    };
    add(format!(
        "_versions/{}",
        table.manifest_location().path.filename().unwrap()
    ));
    if let Some(tx) = &table.manifest().transaction_file {
        add(format!("_transactions/{tx}"));
    }
    next["lance_version"] = table.version().version.into();
    head["content"]["lance_version"] = next["lance_version"].clone();
    std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
    newer(&path, &next);
    let omitted = compare("omitted").await;
    assert_eq!(omitted.0, indexed.0);
    boundary::keep(&format!(
        "metadata index requests (open, then queries): indexed {:?}, omitted {:?}\n",
        indexed.1, omitted.1
    ));
    assert!(omitted.1.iter().zip(&indexed.1).all(|(a, b)| a <= b));

    let mut unknown = next.clone();
    unknown["stats"]["empty_metadata"]
        .as_object_mut()
        .unwrap()
        .remove("author");
    refused(&unknown);
    let mut declared = next;
    declared["indexes"] = original;
    refused(&declared);
}
