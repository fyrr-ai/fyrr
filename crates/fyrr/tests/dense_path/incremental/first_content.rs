//! Before the first content a namespace has no rows to check rights against:
//! what waits beside it is held or applied as it may, and a commit with nothing
//! to publish writes nothing.
use super::*;

/// Before the first content, permissions envelopes wait for rows to be checked
/// against: a commit with nothing else to do writes nothing to storage, however
/// often it runs. One that is to be rejected, over the bytes of the
/// committer's group, is judged with the others: its rejection is published
/// once, and the commits after it write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_only_waiting_permissions_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    let waiting = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    assert_eq!(
        resolved(&commit, &waiting.id).await,
        (false, false),
        "it waits"
    );

    // A newer read, 270 KB under the worker's bounds, over the committer's 256 KiB.
    let readers: Vec<String> = (0..3300).map(|n| format!("grp:wide-{n:04}")).collect();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"b","revision":"p1","readers":readers}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let over = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    equal_limits(&[&commit], "256KiB");
    publish(&commit);
    assert!(
        resolved(&commit, &over.id).await.1,
        "its rejection is published"
    );
    let writes = observed_writes(&commit, 2);
    assert!(
        writes.is_empty(),
        "a commit after the rejection wrote {writes:?}"
    );

    // A read that replaces it waits too, beside a members snapshot that is
    // over the age of an envelope: the snapshot is rejected in the same commit.
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
        object_store::ObjectStore::list(store.as_ref(), Some(&ns.join("envelopes"))),
    )
    .await
    .unwrap();
    let mut members = None;
    for object in listed {
        let mut envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if envelope.kind == SyncKind::Members && envelope.source_id == "incremental" {
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&object.location, write_contract(&envelope).into())
                .await
                .unwrap();
            members = Some(envelope.envelope_id);
        }
    }
    let members = members.expect("a members envelope");
    publish(&commit);
    assert!(
        resolved(&commit, &members).await.1,
        "the old snapshot is rejected"
    );
    let writes = observed_writes(&commit, 2);
    assert!(
        writes.is_empty(),
        "a commit after the rejections wrote {writes:?}"
    );
}

/// Waiting permissions keep no other kind from being committed before the
/// first content: a valid members snapshot behind them is applied, its input
/// in the identity the head serves. (Before the first content no manifest
/// records it as applied: it stays pending, as on main.)
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_members_behind_waiting_permissions_are_applied_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    assert!(
        !identity_inputs_of(&commit)
            .await
            .contains(&"incremental".to_owned())
    );
    publish(&commit);
    assert!(
        identity_inputs_of(&commit)
            .await
            .contains(&"incremental".to_owned()),
        "the snapshot is applied"
    );
}

/// Before the first content a members snapshot stays pending, so a commit
/// takes all that wait, whatever a group holds: the newest is served, and the
/// commits after it write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_bounded_member_groups_reach_the_newest_snapshot_before_first_content_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    one_row_groups(&commit);
    for (epoch, id) in [(1, "old"), (2, "new")] {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[{"id":id,"email":format!("{id}@example.test"),
                "email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "members"]);
    }
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let mut snapshots: Vec<_> = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == SyncKind::Members)
        .collect();
    snapshots.sort_by_key(|e| e.sequence);
    assert_eq!(snapshots.len(), 2);
    let mut served = Vec::new();
    for _ in 0..3 {
        let receipt = publish(&commit);
        assert!(receipt["publication_id"].is_null());
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
            fyrr_reader::storage::artifact(
                &loaded.config,
                store.as_ref(),
                &ns,
                &head.incarnation,
                &head.identity,
            )
            .await
            .unwrap();
        let input = identity
            .inputs
            .iter()
            .flatten()
            .find(|i| i.id == "incremental")
            .unwrap();
        let snapshot = snapshots
            .iter()
            .position(|e| e.created_at == input.read_at)
            .unwrap();
        served.push(snapshot + 1);
    }
    assert_eq!(
        served.last(),
        Some(&2),
        "snapshots served after three commits: {served:?}"
    );
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
}

/// A waiting members snapshot keeps no content from being committed before the
/// first content: deletes alone are published in the first commit, which
/// applies the snapshot too.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_behind_a_waiting_members_snapshot_are_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "content":[[{"id":"gone","delete":true,"revision":"r1"}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "members"],
    );
    let receipt = publish(&commit);
    assert_eq!(
        receipt["envelope_ids"].as_array().map(Vec::len),
        Some(2),
        "{receipt}"
    );
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
}

/// Before the first content a commit reads each waiting envelope twice (idle
/// check and group), however many snapshots of however many sources wait, and
/// an idle one once: only the newest snapshot of a source is assembled, from
/// the group itself.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_waiting_members_snapshots_are_read_twice_per_commit_on_storage() {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    one_row_groups(&commit);
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = requests.clone();
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        if !after {
            let line = request.lines().next().unwrap_or_default();
            seen.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, guard) = super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let observed = commit.parent().unwrap().join("observed.toml");
    let config = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&observed, config.replace_exactly(&endpoint, &proxy, 1)).unwrap();
    let counted = || {
        requests.lock().unwrap().clear();
        assert!(publish(&observed)["publication_id"].is_null());
        let seen = requests.lock().unwrap();
        let reads = seen
            .iter()
            .filter(|r| r.starts_with("GET ") && r.contains("/envelopes/") && r.contains(".json "))
            .count();
        let writes = seen
            .iter()
            .filter(|r| !r.starts_with("GET ") && !r.starts_with("HEAD "))
            .count();
        (reads, writes)
    };
    let (mut commits, mut idle) = (Vec::new(), Vec::new());
    let mut waiting = 0;
    for (epoch, source) in [
        (1, "incremental"),
        (2, "incremental"),
        (3, "second"),
        (4, "incremental"),
        (5, "second"),
        (6, "second"),
    ] {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[{"id":format!("u{epoch}"),
                "email":format!("u{epoch}@example.test"),"email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &[source, "--kind", "members"]);
        waiting += 1;
        let (reads, writes) = counted();
        assert!(writes > 0, "snapshot {epoch} is served");
        commits.push((waiting, reads));
        idle.push((waiting, counted()));
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(guard);
    assert!(
        commits.iter().all(|(n, reads)| reads <= &(2 * n)),
        "(waiting, envelope GETs) per commit: {commits:?}"
    );
    assert!(
        idle.iter().all(|(n, seen)| *seen == (*n, 0)),
        "(waiting, (envelope GETs, writes)) per idle commit: {idle:?}"
    );
}

/// Before the first content a listing of another source, which finds no rows
/// to delete, keeps no content from being committed: deletes alone are
/// published, with the waiting members snapshots, and the listing after them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_behind_a_waiting_listing_are_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "list-only");
    input(
        &root,
        json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["list-only", "--kind", "reconcile", "--full"]);
    one_row_groups(&commit);
    for epoch in [1, 2] {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[{"id":format!("u{epoch}"),
                "email":format!("u{epoch}@example.test"),"email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "members"]);
    }
    input(
        &root,
        json!({"epoch":3,"content":[[{"id":"gone","delete":true,"revision":"r1"}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let receipt = publish(&commit);
    let pending = command(&commit, &["writer", "status"])["pending_envelopes"].clone();
    assert!(
        !receipt["publication_id"].is_null(),
        "pending={pending}: {receipt}"
    );
    assert_eq!(pending, 0);
}

/// A content read that finds nothing writes an envelope that publishes nothing:
/// before the first content it waits as permissions do. The newest members
/// snapshot is served beside both, the commits after write nothing, and the
/// first publication, of deletes alone, applies the empty envelope before them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_empty_content_and_permissions_keep_no_members_snapshot_back_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    one_row_groups(&commit);
    let user = |id: &str| {
        json!([{"users":[{"id":id,"email":format!("{id}@example.test"),
            "email_verification":"verified_corporate","active":true}]}])
    };
    let mut read = json!({"epoch":1,"members":user("old"),"content":[[]],
        "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]});
    input(&root, read.clone());
    worker_sync(
        &worker,
        &["incremental", "--kind", "members", "--kind", "permissions"],
    );
    assert!(publish(&commit)["publication_id"].is_null());
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    read["epoch"] = json!(2);
    read["members"] = user("new");
    input(&root, read);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let waiting = pending_envelopes(&commit).await;
    let newest = waiting
        .iter()
        .rfind(|e| e.kind == SyncKind::Members)
        .unwrap()
        .created_at;
    let empty = waiting
        .iter()
        .find(|e| matches!(&e.payload, EnvelopePayload::Content(p) if p.documents.is_empty()))
        .unwrap();
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut served = Vec::new();
    for _ in 0..3 {
        assert!(publish(&commit)["publication_id"].is_null());
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
            fyrr_reader::storage::artifact(
                &loaded.config,
                store.as_ref(),
                &ns,
                &head.incarnation,
                &head.identity,
            )
            .await
            .unwrap();
        served.push(
            identity
                .inputs
                .iter()
                .flatten()
                .any(|i| i.id == "incremental" && i.read_at == newest),
        );
    }
    assert_eq!(served, [true; 3], "the newest snapshot is served");
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    input(
        &root,
        json!({"epoch":3,"content":[[{"id":"gone","delete":true,"revision":"r1"}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let deletes = cursor_of(&worker, SyncKind::Content).await.last.unwrap();
    let receipt = publish(&commit);
    assert!(!receipt["publication_id"].is_null(), "{receipt}");
    for id in [&empty.envelope_id, &deletes.id] {
        assert_eq!(resolved(&commit, id).await, (true, false));
    }
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
    // The chain goes on from the deletes.
    input(
        &root,
        json!({"epoch":4,"content":[[doc("a","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
}

/// Before the first content, envelopes over the age are rejected in the first
/// commit beside a content envelope that publishes nothing: a listing, and then
/// that envelope itself. The commits after write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_empty_content_keeps_no_rejection_back_before_first_content_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "list-only");
    input(
        &root,
        json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}],"content":[[]]}),
    );
    worker_sync(&worker, &["list-only", "--kind", "reconcile", "--full"]);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let waiting = pending_envelopes(&commit).await;
    for kind in [SyncKind::Reconcile, SyncKind::Content] {
        let aged = waiting.iter().find(|e| e.kind == kind).unwrap();
        expire(&commit, aged).await;
        // Its group publishes the rejection alone: no data, no index (#1094).
        let result = host_command(&commit)
            .args(["writer", "commit", "--stage-timings"])
            .output()
            .unwrap();
        assert!(result.status.success(), "{kind:?}");
        let stages: Vec<_> = (String::from_utf8_lossy(&result.stderr).lines())
            .filter_map(|line| line.strip_prefix("writer_stage stage="))
            .filter_map(|rest| rest.split_once(' ').map(|(name, _)| name.to_owned()))
            .collect();
        assert_eq!(
            stages,
            [
                "idle_check",
                "pending",
                "envelopes",
                "grants",
                "data_commit",
                "verify",
                "publication",
                "receipt"
            ],
            "{kind:?}"
        );
        assert_eq!(
            resolved(&commit, &aged.envelope_id).await,
            (false, true),
            "{kind:?} over the age"
        );
        let writes = observed_writes(&commit, 2);
        assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    }
}

/// Before the first content an envelope of deletes over the rows of a group is
/// published, behind an empty envelope of its source or alone, beside another
/// source's empty envelope, and a listing over the age is rejected in the same
/// commit.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_over_group_rows_after_empty_content_are_published_on_storage() {
    for empty_source in ["second", "incremental"] {
        let (worker, commit, root) = fixture_host(768, false);
        drop_other_sources(&worker).await;
        add_source(&worker, "second");
        add_source(&worker, "list-only");
        one_row_groups(&commit);
        input(
            &root,
            json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}]}),
        );
        worker_sync(&worker, &["list-only", "--kind", "reconcile", "--full"]);
        input(&root, json!({"epoch":1,"content":[[]]}));
        worker_sync(&worker, &[empty_source, "--kind", "content"]);
        input(
            &root,
            json!({"epoch":2,"content":[[{"id":"g1","delete":true,"revision":"r1"},{"id":"g2","delete":true,"revision":"r1"}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let waiting = pending_envelopes(&commit).await;
        assert_eq!(waiting.len(), 3);
        let listing = waiting.iter().find(|e| e.kind == SyncKind::Reconcile);
        expire(&commit, listing.unwrap()).await;
        let receipt = publish(&commit);
        assert!(
            !receipt["publication_id"].is_null(),
            "empty content of {empty_source}: {receipt}"
        );
        for e in &waiting {
            let rejected = e.kind == SyncKind::Reconcile;
            assert_eq!(
                resolved(&commit, &e.envelope_id).await,
                (!rejected, rejected),
                "{:?} of {}",
                e.kind,
                e.source_id
            );
        }
    }
}

/// Before the first content, deletes are published in the first commit although
/// the envelopes before them, which publish nothing, leave them no room within
/// the bytes of a group: those are applied with them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_after_empty_content_over_group_bytes_are_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    for (epoch, source) in [
        (1, "incremental"),
        (2, "second"),
        (3, "incremental"),
        (4, "incremental"),
        (5, "second"),
    ] {
        // Quarantined, with a non-ASCII ID: documents without text.
        let textless: Vec<_> = (0..100)
            .map(|n| json!({"id":format!("ž{epoch}-{n}"),"revision":"r1","texts":[""]}))
            .collect();
        input(&root, json!({"epoch":epoch,"content":[textless]}));
        worker_sync(&worker, &[source, "--kind", "content"]);
    }
    let deletes: Vec<_> = (0..150)
        .map(|n| json!({"id":format!("{n:0>500}"),"delete":true,"revision":"r1"}))
        .collect();
    input(&root, json!({"epoch":6,"content":[deletes]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let waiting = pending_envelopes(&commit).await;
    let sizes: Vec<_> = waiting.iter().map(|e| write_contract(e).len()).collect();
    assert!(
        sizes.len() == 6 && sizes.iter().sum::<usize>() > 200 * 1024,
        "{sizes:?}"
    );
    equal_limits(&[&commit], "200KiB");
    let receipt = publish(&commit);
    assert!(!receipt["publication_id"].is_null(), "{receipt}");
    for e in &waiting {
        assert_eq!(
            resolved(&commit, &e.envelope_id).await,
            (true, false),
            "{} of {}",
            e.sequence,
            e.source_id
        );
    }
}

/// A commit reads no rejection marker, the idle check before it included: the IDs
/// of the head tell what is rejected. Here empty content of three sources over
/// the age, one after the other.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_reads_no_rejection_marker_on_storage() {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    add_source(&worker, "third");
    let reads = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = reads.clone();
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        let line = request.lines().next().unwrap_or_default();
        if !after && line.starts_with("GET ") && line.contains("/rejections/") {
            seen.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, guard) = super::boundary::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let observed = commit.parent().unwrap().join("observed.toml");
    let config = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&observed, config.replace_exactly(&endpoint, &proxy, 1)).unwrap();
    for (n, source) in ["incremental", "second", "third"].into_iter().enumerate() {
        input(&root, json!({"epoch":n + 1,"content":[[]]}));
        worker_sync(&worker, &[source, "--kind", "content"]);
        let waiting = pending_envelopes(&commit).await;
        expire(&commit, &waiting[0]).await;
        reads.lock().unwrap().clear();
        publish(&observed);
        assert_eq!(
            resolved(&commit, &waiting[0].envelope_id).await,
            (false, true)
        );
        assert_eq!(*reads.lock().unwrap(), [""; 0]);
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(guard);
}

/// Before the first content, waiting permissions and a members snapshot change
/// nothing a commit publishes once the identity is: the commits after the
/// first take no lease and write nothing, and the envelopes stay pending.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_waiting_permissions_and_members_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    assert!(
        identity_inputs_of(&commit)
            .await
            .contains(&"incremental".to_owned()),
        "the snapshot is applied to the identity"
    );
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
}

/// A content envelope that only deletes waits behind the rejection of the
/// permissions of its source, before the first content: once the rejection is
/// published, the commits after it take no lease and write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_only_waiting_deletes_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"content":[[{"id":"gone","delete":true,"revision":"r1"}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let readers: Vec<String> = (0..3300).map(|n| format!("grp:wide-{n:04}")).collect();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"b","revision":"p1","readers":readers}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let over = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    equal_limits(&[&commit], "256KiB");
    publish(&commit);
    assert!(
        resolved(&commit, &over.id).await.1,
        "the envelope over the bounds is rejected"
    );
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");

    // Older than an envelope may be, the deletes still wait for the read that
    // replaces the rejected one: nothing in a commit changes.
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
        object_store::ObjectStore::list(store.as_ref(), Some(&ns.join("envelopes"))),
    )
    .await
    .unwrap();
    for object in listed {
        let mut envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if envelope.kind == SyncKind::Content {
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&object.location, write_contract(&envelope).into())
                .await
                .unwrap();
        }
    }
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "a commit past the age wrote {writes:?}");
}

/// A complete listing waits for the first content, which it reconciles
/// against: commits write nothing after the first.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_only_a_waiting_listing_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    publish(&commit);
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
}

/// A content envelope that only deletes, beside waiting permissions and one
/// over the committer's 256 KiB group, before the first content: the envelope
/// over the bounds is rejected in the first commit. (The deletes then wait for
/// a read that replaces the rejected one, as a rejection of the permissions of
/// a source holds its content; without the rejection they are published with
/// the waiting permissions in the first commit.)
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_beside_waiting_permissions_keep_no_rejection_back_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "content":[[{"id":"gone","delete":true,"revision":"r1"}]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let readers: Vec<String> = (0..3300).map(|n| format!("grp:wide-{n:04}")).collect();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"b","revision":"p1","readers":readers}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let over = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    equal_limits(&[&commit], "256KiB");
    publish(&commit);
    assert!(
        resolved(&commit, &over.id).await.1,
        "the envelope over the bounds is rejected"
    );
}

/// Waiting permissions are judged whatever else is chosen: before the first
/// content, beside a members snapshot over the committer's one-row group, a
/// permissions part of two roots, over it too, is rejected in the first
/// commit.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_waiting_permissions_are_judged_beside_an_oversized_snapshot_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let text = std::fs::read_to_string(&commit).unwrap().replace_exactly(
        "[reader]",
        "# fyrr-test-group-rows = 1\n[reader]",
        1,
    );
    std::fs::write(&commit, text).unwrap();
    publish(&commit);
    assert!(
        resolved(&commit, &read.id).await.1,
        "the read over the group is rejected in the first commit"
    );
}

/// The identity inputs of the head of a namespace, whether or not it has a publication.
async fn identity_inputs_of(config: &Path) -> Vec<String> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let identity: fyrr_core::identity::IdentityArtifact = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{ns}/{}", head.identity.object)),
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

/// Permissions that arrive before the first content have no rows to be checked
/// against: their container grants are not published, and are not once the
/// envelope is refused at the first publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_container_grant_before_the_first_content_is_not_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    initial(&root);
    small_groups(&[&commit]);
    input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p2","readers":many_readers()}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    publish(&commit);
    assert!(
        !identity_inputs_of(&commit)
            .await
            .contains(&"permissions:incremental".to_owned()),
        "no grant before there are rows to check"
    );
    // The content arrives, and the envelope is refused when its rows are written.
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r1","fixture document 0")]],
            "permissions":[[{"id":"a","revision":"p2","readers":many_readers()}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    publish(&commit);
    assert!(resolved(&commit, &read.id).await.1, "refused with a marker");
    assert!(
        !identity_inputs_of(&commit)
            .await
            .contains(&"permissions:incremental".to_owned())
    );
}
