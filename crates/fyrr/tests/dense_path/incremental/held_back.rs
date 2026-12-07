//! Content held back behind a refused read of its source waits for the
//! replacement, is committed in the order of its source's reads, and holds back
//! no other source.
use super::*;

/// A permissions read of `incremental` that the committer refuses: the content
/// of the source then waits for a replacement.
fn refused_permissions(worker: &Path, commit: &PathBuf, root: &Path) {
    small_groups(&[commit]);
    input(
        root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p1","readers":many_readers()}]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "permissions"]);
}

/// The replacement of that read, and what it lets publish.
fn replaced_permissions(worker: &Path, commit: &Path, root: &Path) {
    input(
        root,
        json!({"epoch":6,"permissions":[[{"id":"a","revision":"p2","readers":["grp:group"]}]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "permissions"]);
    publish(commit);
}

/// The first publication is of other sources: a permissions read of this one is
/// refused in it, which holds back its content, and none of that is refused past
/// the one that waits, also when a commit died before its head. The replacement
/// publishes the content, and the refused one is rejected then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_first_publication_refuses_no_content_past_one_it_holds_back_on_storage() {
    for killed in [false, true] {
        let (worker, commit, root) = fixture_host(768, false);
        let first = json!([
            doc("a", "r1", "fixture document 0"),
            doc("b", "r1", "fixture document 1")
        ]);
        let [held, refused] = content_before_a_refused_one(&worker, &root, first).await;
        refused_permissions(&worker, &commit, &root);
        if killed {
            killed_commit(&commit, "/publications/").await;
            assert_prefixes(&commit).await;
        }
        publish(&commit);
        assert!(!source_roots(&worker, "allowed").await.is_empty());
        assert!(source_roots(&worker, "incremental").await.is_empty());
        assert_prefixes(&commit).await;
        for e in [&held, &refused] {
            assert_eq!(resolved(&commit, &e.envelope_id).await, (false, false));
        }
        replaced_permissions(&worker, &commit, &root);
        assert_eq!(resolved(&commit, &held.envelope_id).await, (true, false));
        assert_eq!(resolved(&commit, &refused.envelope_id).await, (false, true));
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
        assert_prefixes(&commit).await;
    }
}

/// Content that a commit holds back is no work: while the authorization of its
/// source is refused, or cannot be read, a tick takes no lease and writes nothing,
/// whether the content is valid or one that would be refused. Content of another
/// source and the members of this one are published meanwhile, and the next commit
/// after the authorization is there takes what was held back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_tick_with_only_held_back_content_writes_nothing_on_storage() {
    for (unread, valid) in [(false, true), (false, false), (true, true), (true, false)] {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        let readers = if unread {
            vec!["grp:group".to_owned()]
        } else {
            small_groups(&[&commit]);
            many_readers()
        };
        input(
            &root,
            json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":readers}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let read = permission_envelopes(&worker).await.pop().unwrap();
        let path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", read.envelope_id));
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        if unread {
            store.delete(&path).await.unwrap();
        } else {
            publish(&commit);
            assert_eq!(resolved(&commit, &read.envelope_id).await, (false, true));
        }
        let (proxied, requests, _proxy) = observed(&commit);
        let tick = || {
            requests.lock().unwrap().clear();
            publish(&proxied);
            let requests = requests.lock().unwrap();
            let writes: Vec<_> = requests.iter().filter(|r| writes_storage(r)).collect();
            assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
        };
        input(
            &root,
            json!({"epoch":3,"content":[[doc("c","r1","fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let held = newest_content(&worker).await;
        if !valid {
            let EnvelopePayload::Content(payload) = &held.payload else {
                unreachable!()
            };
            store
                .delete(&object_store::path::Path::from(format!(
                    "{ns}/dataset.lance/{}",
                    payload.fragments[0].files[0].path
                )))
                .await
                .unwrap();
        }
        tick();
        std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
        worker_sync(&worker, &["allowed", "--kind", "content"]);
        let mut other = pending_envelopes(&worker).await;
        other.retain(|e| e.source_id == "allowed");
        publish(&commit);
        assert_eq!(
            resolved(&commit, &other[0].envelope_id).await,
            (true, false)
        );
        input(
            &root,
            json!({"epoch":4,"members":[{"users":[{"id":"v","email":"other@example.test","email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "members"]);
        let members = cursor_of(&worker, SyncKind::Members).await.last.unwrap();
        publish(&commit);
        assert_eq!(resolved(&commit, &members.id).await, (true, false));
        assert_eq!(resolved(&commit, &held.envelope_id).await, (false, false));
        tick();
        if unread {
            store.put(&path, stored.into()).await.unwrap();
            publish(&commit);
        } else {
            replaced_permissions(&worker, &commit, &root);
        }
        assert_eq!(resolved(&commit, &held.envelope_id).await, (valid, !valid));
        assert_prefixes(&commit).await;
    }
}

/// No read replaces a rejected one of a retired source, so nothing holds back its
/// content: the next commit rejects all that waits of it, before the first content
/// and after it, whether its permissions are refused in that commit or were before
/// the source was retired, and the tick after it writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_rejects_all_that_waits_of_a_retired_source_on_storage() {
    let authorized = ["permissions", "content"].as_slice();
    let others = ["members", "reconcile"].as_slice();
    for (published, alone, held_before, kinds) in [
        (false, false, false, authorized),
        (false, true, false, authorized),
        (false, true, true, authorized),
        (true, false, false, authorized),
        (true, false, true, authorized),
        (false, true, false, others),
        (true, false, false, others),
    ] {
        let (worker, commit, root) = fixture_host(768, false);
        if alone {
            drop_other_sources(&worker).await;
        }
        if published {
            publish(&commit);
        }
        if held_before {
            refused_permissions(&worker, &commit, &root);
            publish(&commit);
        }
        input(
            &root,
            json!({"epoch":4,"content":[[doc("a","r1","fixture document 0")]],"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]],"members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]}]}),
        );
        for kind in kinds.iter().filter(|k| !held_before || **k == "content") {
            worker_sync(&worker, &["incremental", "--kind", kind]);
        }
        let mut waiting = pending_envelopes(&worker).await;
        waiting.retain(|e| e.source_id == "incremental");
        assert!(!waiting.is_empty());
        let case = format!("{published} {alone} {held_before} {kinds:?}");
        if held_before {
            publish(&commit);
            let held = resolved(&commit, &waiting[0].envelope_id).await;
            assert_eq!(held, (false, false), "{case}");
        }
        command(&worker, &["writer", "source", "retire", "incremental"]);
        publish(&commit);
        for e in &waiting {
            let resolved = resolved(&commit, &e.envelope_id).await;
            assert_eq!(resolved, (false, true), "{case}: {:?}", e.kind);
        }
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["pending_envelopes"], 0, "{case}: {status}");
        assert_prefixes(&commit).await;
        let (proxied, requests, _proxy) = observed(&commit);
        publish(&proxied);
        let requests = requests.lock().unwrap();
        let writes: Vec<_> = requests.iter().filter(|r| writes_storage(r)).collect();
        assert!(writes.is_empty(), "{case}: an idle commit wrote {writes:?}");
    }
}

/// Before the first content an empty content read waits, and a refused one after
/// it is rejected: the empty one is rejected with it, the next link and those of
/// other sources are not, also by a commit after one that died between the
/// markers, and nothing is written again. The first publication, of another source
/// while the content of this one is held back, takes no link past one that waits,
/// and the source is read again from where the empty read started.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_refused_behind_empty_content_before_the_first_content_takes_it_along_on_storage()
 {
    for killed in [false, true] {
        let (worker, commit, root) = fixture_host(768, false);
        drop_other_sources(&worker).await;
        let [empty, refused] = content_before_a_refused_one(&worker, &root, json!([])).await;
        add_source(&worker, "second");
        input(&root, json!({"epoch":3,"content":[[]]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        worker_sync(&worker, &["second", "--kind", "content"]);
        let mut others = pending_envelopes(&worker).await;
        others.retain(|e| ![&empty.envelope_id, &refused.envelope_id].contains(&&e.envelope_id));
        assert_eq!(others.len(), 2, "the next link, and that of another source");
        if killed {
            killed_commit(&commit, "/rejections/").await;
            assert_prefixes(&commit).await;
            assert_eq!(
                resolved(&commit, &refused.envelope_id).await,
                (false, false)
            );
        }
        publish(&commit);
        assert_eq!(resolved(&commit, &refused.envelope_id).await, (false, true));
        assert_prefixes(&commit).await;
        assert_eq!(resolved(&commit, &empty.envelope_id).await, (false, true));
        for e in &others {
            assert_eq!(resolved(&commit, &e.envelope_id).await, (false, false));
        }
        let writes = observed_writes(&commit, 2);
        assert!(writes.is_empty(), "an idle commit wrote {writes:?}");

        refused_permissions(&worker, &commit, &root);
        input(
            &root,
            json!({"epoch":4,"content":[[doc("s","r1","fixture document 3")]]}),
        );
        worker_sync(&worker, &["second", "--kind", "content"]);
        publish(&commit);
        assert_eq!(source_roots(&worker, "second").await, ["s"]);
        assert_prefixes(&commit).await;

        input(
            &root,
            json!({"epoch":5,"content":[[doc("a","r1","fixture document 0")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let replacement = envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .find(|e| e.kind == SyncKind::Content && e.rejection_generation == 1)
            .unwrap();
        assert_eq!(replacement.cursor.start, empty.cursor.start);
        replaced_permissions(&worker, &commit, &root);
        assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
        assert_prefixes(&commit).await;
    }
}

/// The reads of a source are committed oldest first, whatever their age: a
/// newer read that is over the age of an envelope never goes before the older
/// one. With a group of one row the older is published alone, then the newer
/// is rejected, and the replacement starts where it did. (A group that holds
/// both rejects the newer and drops the older with it.)
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_newer_read_rejected_for_its_age_never_goes_before_the_older_one_on_storage()
{
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            "[reader]",
            "# fyrr-test-group-rows = 1\n[reader]",
            1,
        );
        std::fs::write(config, text).unwrap();
    }
    for (epoch, id) in [(2, "a"), (3, "b")] {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":id,"revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    }
    let links = permission_envelopes(&worker).await;
    // A part and the envelope that ends each read.
    let [.., older, _, newer, _] = &links[..] else {
        unreachable!()
    };
    // The newer is over the age of an envelope; the older read goes first.
    age(&worker, &newer.envelope_id, 4).await;
    publish(&commit);
    publish(&commit);
    assert_eq!(resolved(&commit, &older.envelope_id).await, (true, false));
    assert_eq!(resolved(&commit, &newer.envelope_id).await, (false, true));
    assert_prefixes(&commit).await;
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"a","revision":"p3","readers":[]}],[{"id":"b","revision":"p3","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let replacement = permission_envelopes(&worker)
        .await
        .into_iter()
        .rev()
        .nth(1)
        .unwrap();
    assert_eq!(
        replacement.cursor.start, newer.cursor.start,
        "the replacement starts where the rejected read did"
    );
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());
}

/// A replacement is committed after the older content of its source, never
/// before it. The next commit applies the older revisions of `a` and `b` and
/// the first part of the replacement in the order they were read: the reader
/// serves the newest revision of `a`, and the chain names the replacement.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_replacement_is_committed_after_the_older_content_of_its_source_on_storage() {
    let (worker, commit, _root, older, parts) = pending_content_replacement(false, &["a"]).await;
    publish(&commit);
    let mut states = Vec::new();
    for envelope in older.iter().chain(&parts) {
        states.push(resolved(&commit, &envelope.envelope_id).await);
    }
    assert_eq!(
        revisions(&rows(&worker).await, "a"),
        ["r8", "r8"],
        "applied, rejected: {states:?}"
    );
    assert_eq!(states, [(true, false); 3]);
    assert_eq!(
        publication(&commit).await.1.chains["incremental"][&SyncKind::Content].id,
        parts[0].envelope_id
    );
}

/// The content of a source is ordered by its oldest pending envelope, not by a
/// replacement behind it: a fresh permissions read that revokes the readers of
/// `b` is published before the older revision of `b`, never after it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_permissions_read_precedes_the_older_content_beside_a_replacement_on_storage()
{
    let (worker, commit, root, older, parts) = pending_content_replacement(false, &["a"]).await;
    let known: BTreeSet<_> = permission_envelopes(&worker)
        .await
        .into_iter()
        .map(|e| e.envelope_id)
        .collect();
    input(
        &root,
        json!({"epoch":6,"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read: Vec<_> = permission_envelopes(&worker)
        .await
        .into_iter()
        .filter(|e| !known.contains(&e.envelope_id))
        .collect();
    assert!(!read.is_empty());
    // Groups of two rows: the content takes more than one.
    let text = std::fs::read_to_string(&commit).unwrap().replace_exactly(
        "group-rows = 3",
        "group-rows = 2",
        1,
    );
    std::fs::write(&commit, text).unwrap();
    publish(&commit);
    let at = applied_by(&commit).await;
    let revoked = read.iter().map(|e| at[&e.envelope_id]).max().unwrap();
    let content: Vec<_> = older
        .iter()
        .chain(&parts)
        .map(|e| at[&e.envelope_id])
        .collect();
    assert!(
        content.iter().all(|c| *c > revoked),
        "publications: content {content:?}, the permissions read {revoked}"
    );
}

/// A pending listing is published before ordinary content beside a
/// replacement: of the content of its source, ordered by its oldest pending
/// envelope, and of another source.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_precedes_the_content_beside_a_replacement_on_storage() {
    listing_precedes_content(false, &["a"]).await;
}

/// A group takes no content past a pending envelope of another kind that goes
/// first: beside the parts of a replacement, which go first, the content of
/// another source still waits behind a pending listing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_precedes_the_content_of_another_source_beside_replacement_parts_on_storage()
 {
    listing_precedes_content(true, &["a", "b"]).await;
}

async fn listing_precedes_content(publish_older: bool, replaced: &[&str]) {
    let (worker, commit, root, _, _) = pending_content_replacement(publish_older, replaced).await;
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    input(
        &root,
        json!({"epoch":6,"listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile"]);
    let newest = async |source: &str, kind: SyncKind| {
        envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| e.source_id == source && e.kind == kind)
            .max_by_key(|e| e.sequence)
            .unwrap()
    };
    let other = newest("allowed", SyncKind::Content).await;
    let listing = newest("incremental", SyncKind::Reconcile).await;
    publish(&commit);
    let at = applied_by(&commit).await;
    let (other, listing) = (at[&other.envelope_id], at[&listing.envelope_id]);
    assert!(
        listing < other,
        "publications: the listing {listing}, content of another source {other}"
    );
}

/// A commit returns while content waits for the replacement of a rejected
/// permissions read. The parts of a content replacement, alone pending, go
/// first, but the content of their source waits for a publication that
/// applies the pending permissions replacement: the commit applies it, then
/// the content.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_pending_permissions_replacement_and_the_commit_returns_on_storage()
 {
    let (worker, commit, root, _, parts) = pending_content_replacement(true, &["a"]).await;
    let new_permissions = async |epoch: u64, revision: &str| {
        let known: BTreeSet<_> = permission_envelopes(&worker)
            .await
            .into_iter()
            .map(|e| e.envelope_id)
            .collect();
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"b","revision":revision,"readers":["grp:group"]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let read: Vec<_> = permission_envelopes(&worker)
            .await
            .into_iter()
            .filter(|e| !known.contains(&e.envelope_id))
            .collect();
        assert!(!read.is_empty());
        read
    };
    // A read over the age of an envelope is rejected; the content waits.
    let expired = new_permissions(6, "p2").await;
    for e in &expired {
        age(&worker, &e.envelope_id, 4).await;
    }
    publish(&commit);
    for e in &expired {
        assert_eq!(resolved(&commit, &e.envelope_id).await, (false, true));
    }
    assert_eq!(
        resolved(&commit, &parts[0].envelope_id).await,
        (false, false)
    );
    let replacement = new_permissions(7, "p3").await;
    let mut committing = host_command(&commit)
        .args(["writer", "commit"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = committing.try_wait().unwrap() {
            break Some(status);
        }
        if started.elapsed() > std::time::Duration::from_secs(90) {
            committing.kill().unwrap();
            committing.wait().unwrap();
            break None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let mut states = Vec::new();
    for e in replacement.iter().chain(&parts) {
        states.push(resolved(&commit, &e.envelope_id).await);
    }
    assert!(
        status.is_some_and(|s| s.success()),
        "writer commit: {status:?}; applied, rejected: {states:?}"
    );
    assert!(states.iter().all(|s| *s == (true, false)), "{states:?}");
}

/// Content of `incremental` beside a replacement that failed. A read whose
/// first batch is over the rows of a group goes on while the committer
/// rejects that batch alone, and puts a revision of `a` and one of `b` behind
/// it: `older`, which `publish_older` publishes. The replacement of the
/// rejected batch writes a newer revision of each of `replaced`, a part each
/// (`parts`), then fails on a document that cannot be embedded, so the
/// rejection stays to be replaced.
async fn pending_content_replacement(
    publish_older: bool,
    replaced: &[&str],
) -> (
    PathBuf,
    PathBuf,
    FixtureRoot,
    Vec<PreparedEnvelope>,
    Vec<PreparedEnvelope>,
) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit).unwrap().replace_exactly(
        "[reader]",
        "# fyrr-test-group-rows = 3\n[reader]",
        1,
    );
    std::fs::write(&commit, text).unwrap();
    let before = newest_content(&worker).await.sequence;
    let over = ["c", "d", "e", "f"]
        .iter()
        .enumerate()
        .map(|(n, id)| doc(id, "r2", &format!("fixture document {}", 10 + n)))
        .collect::<Vec<_>>();
    input(
        &root,
        json!({"epoch":2,"pause_content_at":1,"content":[over,
            [doc("a","r6","fixture document 6")],[doc("b","r7","fixture document 7")]]}),
    );
    let mut reading = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .spawn()
        .unwrap();
    let paused = root.join("paused");
    let started = std::time::Instant::now();
    while !paused.exists() || newest_content(&worker).await.sequence == before {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            reading.kill().unwrap();
            panic!(
                "the read did not pause after its first batch: paused {}, newest {}",
                paused.exists(),
                newest_content(&worker).await.sequence
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let rejected = newest_content(&worker).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &rejected.envelope_id).await,
        (false, true)
    );
    std::fs::remove_file(&paused).unwrap();
    assert!(reading.wait().unwrap().success());
    let content = async || {
        let mut content: Vec<_> = envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| {
                e.source_id == "incremental"
                    && e.kind == SyncKind::Content
                    && e.sequence > rejected.sequence
            })
            .collect();
        content.sort_by_key(|e| e.sequence);
        content
    };
    let older = content().await;
    assert_eq!(older.len(), 2);
    if publish_older {
        publish(&commit);
    }
    // Document `n` of `replaced` has `n + 2` sections, one more than the
    // envelope beside the one before can hold: a part each. A batch holds as
    // many documents as an envelope holds rows.
    let rows = replaced.len() + 1;
    let text = std::fs::read_to_string(&worker).unwrap().replace_exactly(
        "[reader]",
        &format!("# fyrr-test-group-rows = {rows}\n[reader]"),
        1,
    );
    std::fs::write(&worker, text).unwrap();
    let mut documents: Vec<_> = replaced
        .iter()
        .enumerate()
        .map(|(n, id)| {
            let texts: Vec<_> = (0..n + 2)
                .map(|s| format!("fixture document {}", 5 + 3 * s + 20 * n))
                .collect();
            json!({"id":id,"revision":"r8","texts":texts,"section_readers":vec![["grp:group"]; n + 2]})
        })
        .collect();
    documents.push(doc("y", "r8", "unregistered text"));
    input(&root, json!({"epoch":5,"content":[documents]}));
    let failed = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!failed.status.success(), "the replacement was to fail");
    let parts = content().await.split_off(2);
    assert_eq!(
        parts.len(),
        replaced.len(),
        "{}",
        String::from_utf8_lossy(&failed.stdout)
    );
    assert!(
        parts.iter().all(|e| {
            e.rejection_generation > rejected.rejection_generation && !e.advances_cursor
        })
    );
    assert_eq!(parts[0].previous.as_ref(), Some(&older[1].envelope_id));
    (worker, commit, root, older, parts)
}
