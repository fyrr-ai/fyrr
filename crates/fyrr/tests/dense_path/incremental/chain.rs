//! The cursors confirm the chain of a source's envelopes: an envelope that no
//! cursor confirmed is inert, and a broken or lost chain holds its source until
//! a read restores it.
use super::*;

/// An envelope that no cursor confirmed is inert, however late it is put and
/// whatever it changes: a worker that lost its lease before an empty `--full`
/// read of a new one cannot publish, and nor can a crash between a put and the
/// cursor write leave an envelope that is applied.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_envelope_no_cursor_confirmed_is_inert_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let readers = row_readers(&rows(&worker).await, "b");
    assert_eq!(readers.len(), 1);
    // A worker takes the lease, prepares a revoke of `b`, and loses the lease
    // before it puts it.
    let old = fyrr_writer::sync_lease::CursorLease::acquire(
        &loaded.config,
        "incremental",
        SyncKind::Permissions,
    )
    .await
    .unwrap();
    let held = old.state().await.unwrap();
    old.release().await.unwrap();
    // A new worker reads nothing, with `--full`: it writes no envelope.
    input(&root, json!({"epoch":2}));
    worker_sync(&worker, &["incremental", "--kind", "permissions", "--full"]);
    let confirmed = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(confirmed.last, held.last);

    // The late put has the sequence a read of the new worker would take, its own
    // lease generation, and follows what the cursor held before.
    let late = put_permission_envelope(
        &worker,
        held.sequence + 1,
        held.last.as_ref().map(|last| last.id.clone()),
        held.lease.as_ref().unwrap().epoch,
        &[("b", "p9")],
    )
    .await;
    publish(&commit);
    assert_eq!(resolved(&commit, &late.envelope_id).await, (false, false));
    assert_eq!(row_readers(&rows(&worker).await, "b"), readers);

    // A crash between the put and the cursor write: the envelope that was put
    // is not the cursor's, and the repeated read writes its own beside it.
    let orphan = put_permission_envelope(
        &worker,
        confirmed.sequence + 1,
        confirmed.last.as_ref().map(|last| last.id.clone()),
        confirmed.lease.as_ref().map_or(1, |lease| lease.epoch),
        &[("b", "p8")],
    )
    .await;
    // An envelope no cursor confirmed is inert: it does not block its source.
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // Neither the late put nor the orphan is pending work, to status as to the
    // committer.
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let pending = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap();
    assert!(
        pending
            .iter()
            .all(|e| e.envelope_id != late.envelope_id && e.envelope_id != orphan.envelope_id)
    );
    assert_eq!(
        status["pending_envelopes"],
        json!(pending.len()),
        "{status}"
    );
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p4","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let next = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    assert_eq!(
        next.sequence,
        confirmed.sequence + 2,
        "a part and the envelope that ends the read"
    );
    let envelopes = permission_envelopes(&worker).await;
    let ending = envelopes.iter().find(|e| e.envelope_id == next.id).unwrap();
    let part = envelopes
        .iter()
        .find(|e| Some(&e.envelope_id) == ending.previous.as_ref())
        .unwrap();
    assert_eq!(part.sequence, orphan.sequence);
    assert_ne!(
        part.envelope_id, orphan.envelope_id,
        "the lease generation is in the ID"
    );
    publish(&commit);
    assert_eq!(resolved(&commit, &orphan.envelope_id).await, (false, false));
    assert_eq!(resolved(&commit, &next.id).await, (true, false));
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
    assert_eq!(row_readers(&batch, "b"), readers);
}

/// A missing cursor is not an empty one: a source whose cursor is gone while
/// envelopes it chained wait, before the first publication, is blocked, its
/// content waits for the permission change, and `writer status` lists it; a
/// worker that starts meanwhile makes no new cursor. The supported recovery,
/// a purge and a fresh sync under a new source ID, publishes. After a
/// publication, a cursor that goes blocks its source in `writer status` with
/// nothing pending, a worker refuses it and writes nothing, and purging the
/// source ends the block.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_missing_cursor_blocks_its_source_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    initial(&root);
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursor = |source: &str| {
        ns.clone()
            .join("cursors")
            .join(format!("{source}-permissions.json"))
    };
    store.delete(&cursor("incremental")).await.unwrap();
    // The envelopes in the log, before any publication too.
    let logged = async || {
        use futures::TryStreamExt;
        let listed: Vec<_> = store
            .list(Some(&ns.clone().join("envelopes")))
            .try_collect()
            .await
            .unwrap();
        listed.len()
    };
    let blocked = |source: &str| {
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["blocked_sources"], json!([source]), "{status}");
    };
    blocked("incremental");
    // A worker refuses the source: it makes no new cursor and writes nothing,
    // and the source stays blocked.
    let refused = |source: &str| {
        let output = worker_command(&worker)
            .args(["writer", "sync", source, "--kind", "permissions"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let said = String::from_utf8_lossy(&output.stdout).into_owned()
            + &String::from_utf8_lossy(&output.stderr);
        assert!(said.contains("permission_cursor_lost"), "{said}");
    };
    let before = logged().await;
    refused("incremental");
    assert!(
        store.head(&cursor("incremental")).await.is_err(),
        "no cursor stands in for the lost one"
    );
    assert_eq!(logged().await, before);
    blocked("incremental");
    publish(&commit);
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert!(
        head.content.is_none(),
        "the content waits for its permissions"
    );
    // The recovery: purge the source and sync it afresh under a new ID.
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        std::fs::write(
            config,
            text.replace_exactly("id='incremental'", "id='fresh'", 1),
        )
        .unwrap();
    }
    worker_sync(
        &worker,
        &["fresh", "--kind", "content", "--kind", "permissions"],
    );
    publish(&commit);
    assert!(!row_readers(&source_rows(&worker, "fresh").await, "a").is_empty());
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // After a publication, with nothing pending.
    store.delete(&cursor("fresh")).await.unwrap();
    blocked("fresh");
    let before = logged().await;
    refused("fresh");
    assert!(
        store.head(&cursor("fresh")).await.is_err(),
        "no cursor is made"
    );
    assert_eq!(logged().await, before);
    // Purging the source ends the block.
    command(
        &commit,
        &["writer", "source", "purge", "fresh", "--confirm"],
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// A new cursor follows every lease generation of the log: after the cursor of
/// a source whose read was rejected is gone, with no chain left to confirm, a
/// read again takes a generation above the old one, so its envelopes are never
/// those of the old chain, and is put.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_new_cursor_follows_the_lease_generations_of_the_log_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let old = cursor_of(&worker, SyncKind::Permissions).await;
    let old_generation = old.lease.as_ref().unwrap().epoch;
    let text = std::fs::read_to_string(&commit).unwrap().replace_exactly(
        "[reader]",
        "# fyrr-test-group-rows = 1\n[reader]",
        1,
    );
    std::fs::write(&commit, text).unwrap();
    publish(&commit);
    let old_last = old.last.unwrap();
    assert!(
        resolved(&commit, &old_last.id).await.1,
        "the read is rejected"
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-permissions.json"))
        .await
        .unwrap();
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let new = cursor_of(&worker, SyncKind::Permissions).await;
    assert!(
        new.lease.as_ref().unwrap().epoch > old_generation,
        "{} after {old_generation}",
        new.lease.as_ref().unwrap().epoch
    );
    let new_last = new.last.unwrap();
    assert!(new_last.sequence > old_last.sequence);
    let waiting = pending_envelopes(&commit).await;
    assert!(waiting.iter().any(|e| e.envelope_id == new_last.id));
}

/// A copy has no chain and nothing applied: its sources read again from the start.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_copy_clears_the_chain_of_the_cursors_on_storage() {
    let (worker, commit, root) = fixture();
    // A namespace with identity inputs, which members make, is not copied.
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]],"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    publish(&commit);
    assert!(
        cursor_of(&worker, SyncKind::Permissions)
            .await
            .last
            .is_some()
    );
    assert!(!publication(&commit).await.1.chains.is_empty());
    let to = super::namespaces::elsewhere(&worker, "chain-copy", None);
    super::namespaces::copied(&worker, &to);
    let copied = cursor_of(&to, SyncKind::Permissions).await;
    assert!(copied.last.is_none() && copied.cursor.is_none());
    assert!(copied.sequence > 0, "the numeric sequence is kept");
    assert!(publication(&to).await.1.chains.is_empty());
    let _ = root;
}

/// A source whose chain is broken holds its content too: a revision does not
/// publish with rights that a missing link may have revoked, and it does once
/// the chain is whole.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_broken_chain_holds_the_content_of_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let links = permission_envelopes(&worker).await;
    let [.., first, _second] = &links[..] else {
        unreachable!()
    };
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .clone()
        .join("envelopes")
        .join(format!("{}.json", first.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    input(
        &root,
        json!({"epoch":4,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .iter()
            .all(|r| r == Some("r1")),
        "the content waits for the chain"
    );
    assert!(!row_readers(&batch, "a").is_empty());

    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r2"
    );
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());
}

/// Cleanup keeps what the committer walks: the chain the cursor held when
/// cleanup read it, and an envelope confirmed after that. An envelope off the
/// chain, of an older lease generation, goes.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_cleanup_keeps_the_chain_and_what_a_cursor_confirmed_after_it_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for (epoch, id) in [(2, "a"), (3, "b")] {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":id,"revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    }
    let links = permission_envelopes(&worker).await;
    let [.., first, second] = &links[..] else {
        unreachable!()
    };
    let cursor = cursor_of(&worker, SyncKind::Permissions).await;
    assert!(second.lease_generation >= cursor.lease.as_ref().unwrap().epoch);
    // The cursor as cleanup read it, before the worker confirmed the second.
    let held = first.clone();
    change_cursor(&worker, SyncKind::Permissions, |state| {
        state.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: held.sequence,
            id: held.envelope_id.clone(),
        });
    })
    .await;
    let dead = put_permission_envelope(&worker, cursor.sequence + 5, None, 1, &[("b", "p7")]).await;
    for id in [&first.envelope_id, &second.envelope_id, &dead.envelope_id] {
        age(&worker, id, 4).await;
    }
    command(&commit, &["writer", "maintain"]);
    let left: Vec<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e.envelope_id)
        .collect();
    assert!(
        left.contains(&first.envelope_id),
        "on the walk of the cursor"
    );
    assert!(
        left.contains(&second.envelope_id),
        "of the lease generation of the cursor"
    );
    assert!(
        !left.contains(&dead.envelope_id),
        "off the chain, of an older generation"
    );
}

/// A source with content pending is checked against its cursor before its first
/// permissions envelope is applied too: the revoke that its cursor confirmed is
/// not there, and the content does not publish with the rights it may have revoked.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_confirmed_revoke_before_any_envelope_was_applied_on_storage()
 {
    let (worker, commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]],
            "permissions":[[{"id":"a","revision":"p1","readers":[]}]]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    let revoke = permission_envelopes(&worker).await.pop().unwrap();
    assert!(
        publication(&commit)
            .await
            .1
            .chains
            .get("incremental")
            .is_none_or(|kinds| !kinds.contains_key(&SyncKind::Permissions))
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", revoke.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    publish(&commit);
    assert!(
        source_roots(&worker, "incremental").await.is_empty(),
        "the content waits for the revoke its cursor confirmed"
    );
    // What waits behind a chain with no tail is not pending work: status says what
    // the committer does.
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        fyrr_writer::commit::pending(&loaded.config, &head)
            .await
            .unwrap()
            .len()
    );
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
}

/// A source whose chain is broken holds its listings too: a listing that does
/// not name a document does not delete it, and does once the chain is whole.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_broken_chain_holds_the_listings_of_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for (epoch, id) in [(2, "a"), (3, "b")] {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":id,"revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    }
    let first = permission_envelopes(&worker)
        .await
        .into_iter()
        .rev()
        .nth(1)
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", first.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    input(
        &root,
        json!({"epoch":4,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// Content waits for a source whose chain has a tail that is not there, even
/// when no permissions envelope of it is pending: the cursor holds an envelope
/// that is not yet visible, and a revision does not publish with its rights.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_chain_whose_tail_is_missing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let tail = permission_envelopes(&worker).await.pop().unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", tail.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .iter()
            .all(|r| r == Some("r1")),
        "the content waits for the tail"
    );
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r2"
    );
    assert!(row_readers(&batch, "a").is_empty());
}

/// A cursor that lost its `last` while the manifest has a chain holds the
/// content of its source, and does not open it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_cursor_that_lost_its_chain_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let kept = cursor_of(&worker, SyncKind::Permissions).await.last;
    assert!(kept.is_some());
    change_cursor(&worker, SyncKind::Permissions, |state| state.last = None).await;
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let revision = |batch: &arrow_array::RecordBatch| {
        let row = roots(batch).iter().position(|id| id == "a").unwrap();
        fyrr_writer::apply::strings(batch, "source_revision")
            .unwrap()
            .value(row)
            .to_owned()
    };
    assert_eq!(revision(&rows(&worker).await), "r1", "the content waits");
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    change_cursor(&worker, SyncKind::Permissions, |state| state.last = kept).await;
    publish(&commit);
    assert_eq!(revision(&rows(&worker).await), "r2");
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// A permissions envelope without its lease generation, as 0.1 wrote it, is not
/// on a chain: it is never applied, and it does not stop the commit, in which
/// another source still publishes.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unchained_permissions_envelope_is_inert_and_blocks_no_commit_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let readers = row_readers(&rows(&worker).await, "a");
    let sequence = cursor_of(&worker, SyncKind::Permissions).await.sequence;
    let debris = put_permission_envelope(&worker, sequence + 1, None, 0, &[("a", "p5")]).await;
    std::fs::write(root.join("sources/0.txt"), "fixture document 7").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    assert_eq!(resolved(&commit, &debris.envelope_id).await, (false, false));
    assert_eq!(row_readers(&rows(&worker).await, "a"), readers);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 7",
        "another source publishes in the same commit"
    );
}

/// A content cursor lost while a publication is in flight is made again only
/// once it is published: the new cursor confirms what that publication
/// applied, and the source is not blocked by a chain that misses it (#422).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_content_cursor_waits_for_a_publication_in_flight_on_storage() {
    let (worker, commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    // The committer stops once the manifest of r2 is written, before the head
    // names it, holding the namespace lease.
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (gate, hook) = super::boundary::RequestGate::new(|request, _, after| {
        after && request.starts_with("PUT /local/") && request.contains("/publications/")
    });
    let (proxied_endpoint, proxy) = super::boundary::proxy_at_boundary(
        endpoint,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let proxied = super::boundary::proxied(&commit, &proxied_endpoint);
    let committer = std::thread::spawn(move || command(&proxied, &["writer", "commit"]));
    gate.entered();
    lose_content_cursor(&worker).await;
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r3","fixture document 0")]]}),
    );
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(
        !refused.status.success(),
        "the cursor is made under the namespace lease"
    );
    assert!(
        String::from_utf8_lossy(&refused.stdout).contains("committer_busy"),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    gate.release();
    committer.join().unwrap();
    drop(gate);
    drop(proxy);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    let batch = rows(&worker).await;
    let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(revisions.value(row), "r3");
}

/// A content cursor lost after a read of it was rejected reads the source from
/// the start: the marker of the rejection does not rewind the new cursor to
/// where the rejected read started (#422).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_content_cursor_after_a_rejection_reads_from_the_start_on_storage() {
    let (worker, commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    publish(&commit);
    let (head, _) = publication(&commit).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let taken = fyrr_writer::commit::taken(&loaded.config, &head)
        .await
        .unwrap();
    assert!(
        !taken.open_rejections.is_empty(),
        "the read of r2 is rejected as expired"
    );
    lose_content_cursor(&worker).await;
    input(
        &root,
        json!({"epoch":3,"capture_cursors":true,"content":[[doc("a","r3","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let captured: Value =
        serde_json::from_slice(&std::fs::read(root.join("content-cursor.json")).unwrap()).unwrap();
    assert!(
        captured.is_null(),
        "a lost content cursor reads from the start: {captured}"
    );
    publish(&commit);
    let batch = rows(&worker).await;
    let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(revisions.value(row), "r3");
}
