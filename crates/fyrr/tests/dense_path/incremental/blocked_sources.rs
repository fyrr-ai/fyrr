//! A source that cannot be read is blocked alone (#370): an unreadable envelope
//! or cursor stops no other source, `writer status` names it, and a purge or a
//! retirement clears it.
use super::*;

/// An unreadable envelope of one source has every chain walked, and the walk reads the
/// content of another source that waits; a maintenance run, which takes authorization
/// envelopes alone, publishes none of it, as before.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintenance_beside_an_unreadable_envelope_publishes_no_waiting_content_on_storage()
 {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    // The first content of `incremental` waits.
    sync_envelopes(&worker, &root, "waiting", 1);
    std::fs::write(root.join("sources/0.txt"), "fixture document 9").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    // The content envelope of `allowed` that waits is truncated on storage.
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, _) = fyrr_reader::storage::namespace_store(&config).unwrap();
    let mut allowed: Vec<_> = (envelope_objects_of(&config).await.into_iter())
        .map(|object| object.location)
        .filter(|path| {
            path.filename()
                .is_some_and(|name| name.starts_with("env-allowed-content-"))
        })
        .collect();
    allowed.sort();
    let path = allowed.pop().unwrap();
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    let published =
        |taken: Vec<Vec<u64>>| -> BTreeSet<u64> { taken.into_iter().flatten().collect() };
    let before = published(taken_sequences(&commit).await);
    let maintain = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(
        maintain.status.success(),
        "writer maintain: {}",
        String::from_utf8_lossy(&maintain.stderr)
    );
    assert_eq!(published(taken_sequences(&commit).await), before);
    std::fs::remove_dir_all(root).unwrap();
}

/// A confirmed envelope that does not parse blocks only its source: another
/// source still publishes, `writer status` names the blocked one (#370), and
/// `writer maintain` succeeds with that source blocked.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_envelope_blocks_only_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    // The envelope the cursor confirmed is truncated on storage.
    let last = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("envelopes").join(format!("{}.json", last.id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document other 1").unwrap();
    root.embedding.insert_both(
        "fixture document other 1",
        root.embedding.vector("fixture document 0"),
    );
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document other 1",
        "the other source publishes"
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    assert!(
        !row_readers(&rows(&worker).await, "b").is_empty(),
        "the blocked source keeps its rights"
    );
    // Maintenance blocks that source too, as the committer does, and succeeds.
    let maintain = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(
        maintain.status.success(),
        "writer maintain: {}",
        String::from_utf8_lossy(&maintain.stderr)
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// A cursor that does not parse blocks only its source: another source still
/// publishes, `writer status` names the blocked one, and a purge clears it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_invalid_cursor_blocks_only_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let rights = row_readers(&rows(&worker).await, "a");
    assert!(!rights.is_empty(), "`a` is readable before the revoke");
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    // The cursor that confirmed the pending envelope is truncated on storage.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("cursors").join("incremental-permissions.json");
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document other 1").unwrap();
    root.embedding.insert_both(
        "fixture document other 1",
        root.embedding.vector("fixture document 0"),
    );
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document other 1",
        "the other source publishes"
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    assert_eq!(
        row_readers(&rows(&worker).await, "a"),
        rights,
        "the blocked revoke of `a` is not published"
    );
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// A purge of a source whose permissions cursor does not parse deletes the
/// unreadable envelope that its content chain names, and the namespace commits.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_with_an_invalid_cursor_deletes_its_unreadable_envelope_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let last = cursor_of(&worker, SyncKind::Content).await.last.unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let envelope = ns
        .clone()
        .join("envelopes")
        .join(format!("{}.json", last.id));
    for path in [
        envelope.clone(),
        ns.join("cursors").join("incremental-permissions.json"),
    ] {
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        store
            .put(&path, bytes.slice(..bytes.len() / 2).into())
            .await
            .unwrap();
    }
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(
        store.head(&envelope).await.is_err(),
        "the unreadable envelope is deleted"
    );
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// `writer status` names a source whose permissions cursor is lost from what
/// the publication applied, whether its configuration lists the source or not,
/// and counts its pending envelopes as the committer does: none, since the
/// committer holds its content on that chain (#431).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_status_names_a_lost_cursor_of_an_unlisted_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // The committer's configuration does not list `incremental`.
    let text = std::fs::read_to_string(&commit).unwrap();
    let block = format!(
        "[[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n[sources.scope]\nfixture='{}'\n",
        root.join("input.json").display()
    );
    std::fs::write(&commit, text.replace_exactly(&block, "", 1)).unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-permissions.json"))
        .await
        .unwrap();
    // A content envelope of it, which the committer holds on that chain, is
    // not pending.
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// Purging the source that an unreadable envelope blocks deletes that envelope
/// too, which its chain names: the namespace commits again (#370).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_of_the_blocked_source_deletes_its_unreadable_envelope_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let last = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("envelopes").join(format!("{}.json", last.id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(
        store.head(&path).await.is_err(),
        "the unreadable envelope is deleted"
    );
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // A second purge changes nothing and the namespace still commits.
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    publish(&commit);
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// Two envelopes of one chain that do not parse: the walk from the cursor stops
/// at the newer, so only the ID names the older. A purge of their source
/// deletes both, the namespace commits again, and an unreadable envelope of
/// another source whose ID starts the same stays (#966).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_deletes_every_unreadable_envelope_of_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut paths = Vec::new();
    for epoch in 2..4 {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let last = cursor_of(&worker, SyncKind::Permissions).await.last;
        paths.push(
            ns.clone()
                .join("envelopes")
                .join(format!("{}.json", last.unwrap().id)),
        );
    }
    for path in &paths {
        let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
        store
            .put(path, bytes.slice(..bytes.len() / 2).into())
            .await
            .unwrap();
    }
    let other = ns.clone().join("envelopes").join(format!(
        "{}.json",
        fyrr_core::envelope::leased_envelope_id(
            &loaded.config.namespace.name,
            "incremental-x",
            SyncKind::Permissions,
            1,
            0,
            None,
            0,
        )
    ));
    store.put(&other, "{".into()).await.unwrap();
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    for path in &paths {
        assert!(store.head(path).await.is_err(), "{path} is left");
    }
    assert!(
        store.head(&other).await.is_ok(),
        "an envelope of another source is deleted"
    );
    store.delete(&other).await.unwrap();
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// A source that is retired while an envelope of it is unreadable, or its chain
/// is lost behind one, stops no other source, and its purge works (#425).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_retired_source_with_an_unreadable_envelope_stops_no_other_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut paths = Vec::new();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for epoch in 2..4 {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let last = cursor_of(&worker, SyncKind::Permissions).await.last;
        paths.push(
            ns.clone()
                .join("envelopes")
                .join(format!("{}.json", last.unwrap().id)),
        );
    }
    let cursor = ns
        .clone()
        .join("cursors")
        .join("incremental-permissions.json");
    let truncate = async |path: &object_store::path::Path| {
        let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
        store
            .put(path, bytes.slice(..bytes.len() / 2).into())
            .await
            .unwrap();
        bytes
    };
    // The last link, then the one before it too, which the walk cannot reach,
    // then the cursor, which nothing replaces.
    truncate(&paths[1]).await;
    command(&commit, &["writer", "source", "retire", "incremental"]);
    let mut kept = Vec::new();
    for (damage, text) in [
        "fixture document 2",
        "fixture document 3",
        "fixture document 4",
    ]
    .into_iter()
    .enumerate()
    {
        if damage == 1 {
            kept.push((paths[0].clone(), truncate(&paths[0]).await));
        } else if damage == 2 {
            let bytes = store.get(&cursor).await.unwrap().bytes().await.unwrap();
            kept.push((cursor.clone(), bytes));
            store.delete(&cursor).await.unwrap();
        }
        std::fs::write(root.join("sources/0.txt"), text).unwrap();
        worker_sync(&worker, &["allowed", "--kind", "content"]);
        publish(&commit);
        let others = source_rows(&worker, "allowed").await;
        let row = roots(&others).iter().position(|id| id == "0.txt").unwrap();
        assert_eq!(
            fyrr_writer::apply::strings(&others, "searchable_text")
                .unwrap()
                .value(row),
            text,
            "the other source publishes, damage {damage}"
        );
        command(&commit, &["writer", "maintain"]);
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["blocked_sources"], json!([]), "{damage}: {status}");
        assert_eq!(status["pending_envelopes"], 0, "{damage}: {status}");
    }
    for (path, bytes) in kept {
        store.put(&path, bytes.into()).await.unwrap();
    }
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(store.head(&paths[1]).await.is_err());
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // One that no chain can hold, of a purged source neither, still fails.
    let stray = ns.join("envelopes").join("env-0.json");
    store.put(&stray, "{".into()).await.unwrap();
    for command in ["commit", "status"] {
        let refused = host_command(&commit)
            .args(["writer", command])
            .output()
            .unwrap();
        assert!(!refused.status.success(), "{command}");
        assert!(String::from_utf8_lossy(&refused.stderr).contains("publication_invalid"));
    }
}

/// An unreadable members envelope holds its source, which the configuration does
/// not list, also while a retired source has a broken chain that could hold it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_removal_holds_its_source_beside_a_retired_one_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit).unwrap();
    let block = format!(
        "[[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n[sources.scope]\nfixture='{}'\n",
        root.join("input.json").display()
    );
    std::fs::write(&commit, text.replace_exactly(&block, "", 1)).unwrap();
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "members", "--kind", "content"],
    );
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for (cursor, cut) in [
        ("incremental-members.json", true),
        // The retired source's chain is broken and names nothing unreadable.
        ("allowed-content.json", false),
    ] {
        let cursor: fyrr_core::connector::CursorState = fyrr_reader::storage::read_contract(
            store.as_ref(),
            &ns.clone().join("cursors").join(cursor),
        )
        .await
        .unwrap();
        let path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", cursor.last.unwrap().id));
        if cut {
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            store
                .put(&path, bytes.slice(..bytes.len() / 2).into())
                .await
                .unwrap();
        } else {
            store.delete(&path).await.unwrap();
        }
    }
    command(&commit, &["writer", "source", "retire", "allowed"]);
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "incremental").await,
        ["a", "b"],
        "no content is published past the removal"
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// An unreadable envelope of one source does not stop the members snapshot nor
/// the complete listing of another (#370).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_envelope_leaves_members_and_listings_of_others_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // A confirmed content envelope of `allowed` is truncated on storage.
    std::fs::write(root.join("sources/0.txt"), "fixture document other 1").unwrap();
    root.embedding.insert_both(
        "fixture document other 1",
        root.embedding.vector("fixture document 0"),
    );
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursor: fyrr_core::connector::CursorState = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.clone().join("cursors").join("allowed-content.json"),
    )
    .await
    .unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", cursor.last.unwrap().id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    // `incremental` has a members snapshot and a complete listing pending.
    let before = command(&commit, &["writer", "status"])["directory"]["identity_generation"]
        .as_u64()
        .unwrap();
    input(
        &root,
        json!({"epoch":2,
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}],
            "listing":[{"last":true,"complete":true,"roots":["a"]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!(["allowed"]), "{status}");
    assert!(
        status["directory"]["identity_generation"].as_u64().unwrap() > before,
        "the members snapshot is published: {status}"
    );
    assert_eq!(
        source_roots(&worker, "incremental").await,
        ["a"],
        "the listing is published"
    );
}

/// A purge whose process dies at any write, or whose answer to it is lost, then
/// a lease another process takes, then a commit: a native version the purge
/// wrote and no head published is found and the published version restored,
/// as the commit's idle check sees it before any lease. No unpublished version
/// is left. What each cut leads to is written to `FYRR_TEST_CUT_LOG`, when it
/// is set, to compare builds. Each cut has a fixture of its own.
#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn incremental_a_purge_cut_at_any_write_is_recovered_by_the_next_commit_on_storage() {
    use crate::dense_path::sweep::{Position, sweep};
    use members::{Cut, cut};
    let log = std::env::var_os("FYRR_TEST_CUT_LOG");
    for kind in [Cut::Before, Cut::After] {
        let outcomes = sweep(|writes| async move {
            let (worker, commit, root) = fixture();
            publish_initial(&worker, &commit, &root);
            let before = publication(&commit).await;
            let (purge, hit) = cut(&commit, writes, kind, |config| {
                host_command(config)
                    .args(["writer", "source", "purge", "incremental", "--confirm"])
                    .output()
                    .unwrap()
            });
            if !hit {
                assert!(
                    purge.status.success(),
                    "{}",
                    String::from_utf8_lossy(&purge.stdout)
                );
                return Position::Last(None);
            }
            let cut_head = publication(&commit).await;
            // Another process takes the lease the dead one held, and gives it up.
            let takeover = host_command(&commit)
                .args(["writer", "namespace", "read-only", "false"])
                .output()
                .unwrap();
            let committed = host_command(&commit)
                .args(["writer", "commit"])
                .output()
                .unwrap();
            assert!(
                committed.status.success(),
                "{kind:?} at {writes}: {}",
                String::from_utf8_lossy(&committed.stderr)
            );
            let (head, manifest) = publication(&commit).await;
            let loaded = fyrr_core::config::load(&commit).unwrap();
            let latest = fyrr_reader::storage::pinned(&loaded.config, &head)
                .await
                .unwrap()
                .latest_version_id()
                .await
                .unwrap();
            let served = head.content.as_ref().unwrap().lance_version;
            assert_eq!(
                latest, served,
                "{kind:?} at {writes}: a version left unpublished"
            );
            Position::Cut(Some(json!({
                "cut": format!("{kind:?}"),
                "writes": writes,
                "purge_succeeded": purge.status.success(),
                "published_by_purge": cut_head.1.sequence != before.1.sequence,
                "takeover_succeeded": takeover.status.success(),
                "commit_published": manifest.sequence != cut_head.1.sequence,
                "recovered": manifest.lineage.recovery_version.is_some(),
                "served_version": served,
                "rows": rows(&commit).await.num_rows(),
            })))
        });
        if let Some(log) = &log {
            use std::io::Write;
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(log)
                .unwrap();
            for outcome in outcomes.into_iter().flatten() {
                writeln!(file, "{outcome}").unwrap();
            }
        }
    }
}
