//! A members read counts once the cursor write that completes it confirmed it
//! (#331): it is published whole or not at all, and a removal it confirmed is
//! never passed over.
use super::listings::{Requests, commit_at, counted, of, published, put_unconfirmed, status_at};
use super::*;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

/// The snapshot `epoch` of the source, in three parts: `u` reads `a` and `b`
/// through `group`, when it is a member.
fn members(root: &Path, epoch: u64, member: bool) {
    let mut value = snapshot(epoch, member);
    value["content"] = json!([[doc("c", &format!("r{epoch}"), "fixture document 2")]]);
    value["permissions"] = json!([[{"id":"b","revision":format!("p{epoch}"),"readers":["grp:group",format!("grp:g{epoch}")]}]]);
    input(root, value);
}

pub(super) fn snapshot(epoch: u64, member: bool) -> Value {
    let child = if member { json!(["usr:u"]) } else { json!([]) };
    json!({"epoch":epoch,"members":[
        {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]},
        {"last":false,"groups":[{"id":"child","members":child}]},
        {"last":true,"groups":[{"id":"group","members":["grp:child"]}]}]})
}

pub(super) fn sync(worker: &Path, kind: &str) -> std::process::Output {
    worker_command(worker)
        .args(["writer", "sync", "incremental", "--kind", kind])
        .output()
        .unwrap()
}

pub(super) fn read_ok(worker: &Path) {
    let output = sync(worker, "members");
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

/// Whether `u` reads `a`, by a fetch that succeeded: an error is neither.
pub(super) fn reads(worker: &Path) -> bool {
    let result = crate::dense_path::mcp::Mcp::open(worker)
        .call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    !crate::dense_path::mcp::body(result)["documents"]
        .as_array()
        .expect("documents")
        .is_empty()
}

/// The members envelopes of `incremental`, oldest first.
pub(super) async fn parts(config: &Path) -> Vec<PreparedEnvelope> {
    let mut found: Vec<_> = envelopes(config)
        .await
        .into_iter()
        .map(|(_, envelope)| envelope)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Members)
        .collect();
    found.sort_by_key(|e| (e.lease_generation, e.sequence));
    found
}

/// What `fyrr writer status` says is blocked and, when nothing is, that nothing
/// waits.
pub(super) fn settled(commit: &Path, blocked: &[&str]) {
    let status = command(commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!(blocked), "{status}");
    if blocked.is_empty() {
        assert_eq!(status["pending_envelopes"], 0, "{status}");
    }
}

/// What storage does to the write after the first `writes` of a process. The files
/// of the dataset, which no answer but Lance's reads, are no writes of `After` and
/// `Answer`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Cut {
    /// It refuses that one and every later one, as the process died before it.
    Before,
    /// It takes that one, whose answer is lost, and no later one.
    After,
    /// It takes that one, whose answer is lost, and the later ones.
    Answer,
}

/// Runs `command` at `config` on a storage that does `cut` to the write after the
/// first `writes`, and the time of its leases passes. Also whether there was one.
pub(super) fn cut(
    config: &Path,
    writes: usize,
    cut: Cut,
    command: impl FnOnce(&Path) -> std::process::Output,
) -> (std::process::Output, bool) {
    let seen = Arc::new(AtomicUsize::new(0));
    let count = seen.clone();
    let lost = std::sync::Mutex::new(None::<String>);
    let hook: crate::dense_path::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        if !request.starts_with("PUT ") {
            return false;
        }
        let mut lost = lost.lock().unwrap();
        if after {
            return lost.take_if(|at| at == request).is_some();
        }
        let at = if cut == Cut::Before || !request.contains("/dataset.lance/") {
            count.fetch_add(1, Ordering::SeqCst)
        } else {
            // Of a process that died there is no later write of any kind.
            let written = count.load(Ordering::SeqCst);
            return written > writes && cut == Cut::After;
        };
        if at == writes && cut != Cut::Before {
            *lost = Some(request.to_owned());
            return false;
        }
        at >= writes && cut != Cut::Answer
    });
    let (endpoint, proxy) = crate::dense_path::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let output = command(&crate::dense_path::boundary::proxied(config, &endpoint));
    drop(proxy);
    crate::dense_path::sweep::advance(std::time::Duration::from_secs(120));
    (output, seen.load(Ordering::SeqCst) > writes)
}

/// [`cut`] as a process that died before the write leaves it.
pub(super) fn dies(
    config: &Path,
    writes: usize,
    command: impl FnOnce(&Path) -> std::process::Output,
) -> std::process::Output {
    cut(config, writes, Cut::Before, command).0
}

pub(super) async fn lose_cursor(config: &Path) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-members.json"))
        .await
        .unwrap();
}

/// Truncates the object at `path`, and gives what it held.
pub(super) async fn truncate(config: &Path, path: &object_store::path::Path) -> Vec<u8> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
    store
        .put(path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    bytes.to_vec()
}

/// The source's content, rights and members that wait: none of it is published,
/// and another source is.
async fn held(worker: &Path, commit: &Path, root: &FixtureRoot, other: usize) {
    let before = publication(commit).await.0;
    let rights = row_readers(&rows(worker).await, "b");
    for kind in ["content", "permissions"] {
        worker_sync(worker, &["incremental", "--kind", kind]);
    }
    let text = format!("fixture document other {other}");
    std::fs::write(root.join("sources/0.txt"), &text).unwrap();
    root.embedding
        .insert_both(&text, root.embedding.vector("fixture document 0"));
    worker_sync(worker, &["allowed", "--kind", "content"]);
    publish(commit);
    assert_eq!(source_roots(worker, "incremental").await, ["a", "b"]);
    assert_eq!(row_readers(&rows(worker).await, "b"), rights);
    let after = publication(commit).await.0;
    assert_eq!(after.identity, before.identity, "no identity is published");
    let control = source_rows(worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        text,
        "the other source publishes"
    );
    settled(commit, &["incremental"]);
}

/// A worker that dies at any write of a members read before the one that
/// completes it leaves a read that counts for nothing, whole or in part; the
/// next read is published. A committer that dies at any write of the commit
/// leaves the old members or the new ones, and the next commit finishes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_read_counts_once_its_cursor_write_confirmed_it_on_storage() {
    let (worker, commit, root) = published();
    let mut epoch = 1;
    let mut read = |member| {
        epoch += 1;
        input(&root, snapshot(epoch, member));
    };
    // The lease, three parts with their objects, and the write that completes.
    for writes in 1..8 {
        read(false);
        let known = parts(&worker).await.len();
        let died = dies(&worker, writes, |config| sync(config, "members"));
        assert!(!died.status.success(), "{writes} writes");
        let left = parts(&worker).await.len() - known;
        assert_eq!(left, (writes - 1) / 2, "{writes} writes");
        publish(&commit);
        assert!(
            reads(&worker),
            "{writes} writes: nothing confirmed the read"
        );
        settled(&commit, &[]);
    }
    // What is left does not make a read of the published rights write.
    let left = envelopes(&worker).await.len();
    let published = ["a", "b"].map(|id| json!({"id":id,"revision":"p1","readers":["grp:group"]}));
    input(&root, json!({"epoch":1,"permissions":[published]}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    assert_eq!(envelopes(&worker).await.len(), left);
    // All of the read is there, but for the write that gives the lease back.
    read(false);
    dies(&worker, 8, |config| sync(config, "members"));
    let confirmed = cursor_of(&worker, SyncKind::Members).await;
    assert_eq!(
        confirmed.last.unwrap().id,
        parts(&worker).await.last().unwrap().envelope_id
    );
    publish(&commit);
    assert!(!reads(&worker), "the removal is confirmed");
    settled(&commit, &[]);
    let mut writes = 0;
    loop {
        let member = writes % 2 == 0;
        read(member);
        read_ok(&worker);
        let killed = dies(&commit, writes, commit_at);
        assert!(reads(&worker) == member || !killed.status.success());
        publish(&commit);
        assert_eq!(reads(&worker), member, "{writes} writes of the commit");
        settled(&commit, &[]);
        if killed.status.success() {
            break;
        }
        writes += 1;
    }
    assert!(writes > 3, "{writes} writes of a commit");
    // Cleanup removes what nothing confirms.
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let dead: Vec<_> = parts(&worker).await;
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    command(&commit, &["writer", "maintain"]);
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    // The newest one that was taken is all that is left.
    let taken = fyrr_writer::commit::taken(&loaded.config, &head)
        .await
        .unwrap();
    assert!(dead.iter().all(|e| taken.contains(&e.envelope_id)));
    let left = parts(&worker).await;
    let ids: Vec<_> = left.iter().map(|e| &e.envelope_id).collect();
    assert_eq!(
        ids,
        [&cursor_of(&worker, SyncKind::Members).await.last.unwrap().id]
    );
}

/// A worker whose lease another took over puts a snapshot late: it is not on the
/// chain, and is not published, whether it was put under the sequence and the
/// predecessor of the newest read or after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_snapshot_put_late_is_not_published_on_storage() {
    let (worker, commit, root) = published();
    input(&root, snapshot(2, false));
    read_ok(&worker);
    publish(&commit);
    let cursor = cursor_of(&worker, SyncKind::Members).await;
    let newest = parts(&worker).await.pop().unwrap();
    assert_eq!(newest.envelope_id, cursor.last.clone().unwrap().id);
    // The snapshot that names `u` a member, as the old worker held it.
    let old = parts(&worker).await.remove(0);
    for (sequence, previous) in [
        (newest.sequence, newest.previous.clone()),
        (cursor.sequence + 1, cursor.last.map(|last| last.id)),
    ] {
        let mut late = old.clone();
        late.sequence = sequence;
        late.previous = previous;
        late.lease_generation = cursor.lease.as_ref().unwrap().epoch - 1;
        let late = put_unconfirmed(&worker, late).await;
        publish(&commit);
        assert_eq!(resolved(&commit, &late).await, (false, false));
        assert!(!reads(&worker));
        settled(&commit, &[]);
    }
    input(&root, snapshot(3, true));
    read_ok(&worker);
    publish(&commit);
    assert!(reads(&worker));
    settled(&commit, &[]);
}

/// The cursor is lost while a removal it confirmed waits, before and after a
/// members read was ever applied. Nothing of the source is published until a
/// read has completed under the new cursor, also when a read under it failed;
/// then the removal is, by that read, and the lost one never is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_members_cursor_passes_over_no_removal_on_storage() {
    for applied in [false, true] {
        let setup = setup_sized(Backend::selected(), 8);
        let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
        initial(&root);
        let mut kinds = vec!["incremental", "--kind", "content", "--kind", "permissions"];
        if applied {
            kinds.extend(["--kind", "members"]);
        }
        worker_sync(&worker, &kinds);
        publish(&commit);
        assert_eq!(reads(&worker), applied);
        members(&root, 2, !applied);
        read_ok(&worker);
        let lost = parts(&worker).await.pop().unwrap().envelope_id;
        lose_cursor(&worker).await;
        held(&worker, &commit, &root, 1).await;
        // A read that fails leaves a new cursor, and its first part.
        members(&root, 3, !applied);
        let died = dies(&worker, 4, |config| sync(config, "members"));
        assert!(!died.status.success());
        let new = cursor_of(&worker, SyncKind::Members).await;
        assert!(new.rejection_generation > 0);
        held(&worker, &commit, &root, 2).await;
        // So does one that finds no snapshot.
        input(&root, json!({"epoch":3}));
        let empty = sync(&worker, "members");
        assert!(
            String::from_utf8_lossy(&empty.stdout).contains("membership_snapshot_incomplete"),
            "{}",
            String::from_utf8_lossy(&empty.stdout)
        );
        members(&root, 3, !applied);
        held(&worker, &commit, &root, 3).await;
        members(&root, 4, !applied);
        read_ok(&worker);
        publish(&commit);
        assert_eq!(reads(&worker), !applied, "applied before: {applied}");
        assert_eq!(resolved(&commit, &lost).await, (false, false));
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b", "c"]);
        settled(&commit, &[]);
        // Lost with no envelope that waits, once cleanup removed the dead ones, it
        // holds nothing, and the next read makes it.
        fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
        command(&commit, &["writer", "maintain"]);
        lose_cursor(&worker).await;
        settled(&commit, &[]);
        members(&root, 5, applied);
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        settled(&commit, &[]);
        read_ok(&worker);
        publish(&commit);
        assert_eq!(reads(&worker), applied);
        settled(&commit, &[]);
    }
}

/// A members cursor lost while a publication is in flight is made again only
/// once it is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_members_cursor_waits_for_a_publication_in_flight_on_storage() {
    use crate::dense_path::boundary::{RequestGate, proxied, proxy_at_boundary};
    let (worker, commit, root) = published();
    input(&root, snapshot(2, false));
    read_ok(&worker);
    let (gate, hook) = RequestGate::new(|request, _, after| {
        after && request.starts_with("PUT /local/") && request.contains("/publications/")
    });
    let (endpoint, proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let paused = proxied(&commit, &endpoint);
    let committer = std::thread::spawn(move || command(&paused, &["writer", "commit"]));
    gate.entered();
    lose_cursor(&worker).await;
    let refused = sync(&worker, "members");
    assert!(
        String::from_utf8_lossy(&refused.stdout).contains("committer_busy"),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    gate.release();
    committer.join().unwrap();
    drop(gate);
    drop(proxy);
    read_ok(&worker);
    publish(&commit);
    assert!(!reads(&worker));
    settled(&commit, &[]);
}

/// A confirmed members envelope that does not parse, the first, the middle or
/// the last of its read, or a cursor that does not parse, holds its source: the
/// removal is never passed over, and the other sources go on. Put back, it is
/// published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_members_envelope_holds_its_source_on_storage() {
    let (worker, commit, root) = published();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for broken in 0..5 {
        let epoch = 2 * broken as u64 + 2;
        members(&root, epoch, false);
        // One of a read of one part leaves no other envelope that waits.
        if broken == 4 {
            let mut value: Value =
                serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
            value["members"] = json!([{"users":value["members"][0]["users"],
                "groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}]);
            input(&root, value);
        }
        read_ok(&worker);
        let mut read = parts(&worker).await;
        let path = if broken == 3 {
            ns.clone().join("cursors").join("incremental-members.json")
        } else {
            let part = if broken == 4 {
                read.pop().unwrap()
            } else {
                read.swap_remove(read.len() - 3 + broken)
            };
            ns.clone()
                .join("envelopes")
                .join(format!("{}.json", part.envelope_id))
        };
        let kept = truncate(&worker, &path).await;
        held(&worker, &commit, &root, broken).await;
        assert!(reads(&worker), "the old members are served");
        if broken == 3 {
            let refused = sync(&worker, "members");
            assert!(String::from_utf8_lossy(&refused.stdout).contains("cursor_invalid"));
        }
        command(&commit, &["writer", "maintain"]);
        settled(&commit, &["incremental"]);
        store.put(&path, kept.into()).await.unwrap();
        publish(&commit);
        assert!(!reads(&worker), "the removal is published");
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b", "c"]);
        settled(&commit, &[]);
        input(
            &root,
            json!({"epoch":epoch + 1,"members":snapshot(epoch + 1, true)["members"],
                "content":[[{"id":"c","revision":"gone","delete":true}]]}),
        );
        worker_sync(
            &worker,
            &["incremental", "--kind", "members", "--kind", "content"],
        );
        publish(&commit);
        assert!(reads(&worker));
    }
    // A retired source is refused its members, and a purge deletes what its
    // chain names.
    input(&root, snapshot(20, false));
    read_ok(&worker);
    let last = parts(&worker).await.pop().unwrap().envelope_id;
    let path = ns.join("envelopes").join(format!("{last}.json"));
    let kept = truncate(&worker, &path).await;
    settled(&commit, &["incremental"]);
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(store.head(&path).await.is_err());
    assert!(!reads(&worker));
    publish(&commit);
    settled(&commit, &[]);
    // A late put of the purged source is discarded, never published.
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    assert!(store.head(&path).await.is_err());
    settled(&commit, &[]);
}

/// A read that equals the published members is written while a removal that was
/// confirmed before it waits: the newest read is the one published.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_read_follows_a_removal_that_waits_on_storage() {
    let (worker, commit, root) = published();
    for (epoch, member) in [(2, true), (3, false), (4, true)] {
        input(&root, snapshot(epoch, member));
        read_ok(&worker);
        if epoch == 2 {
            publish(&commit);
        }
    }
    publish(&commit);
    assert!(reads(&worker));
    settled(&commit, &[]);
}

/// A members read of a connector SDK of a newer minor is published as earlier
/// releases published it: its part is stored as it came, and the published
/// input is that part. The reads after it, of one part and of several, compare
/// with it and publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_members_of_a_newer_minor_connector_are_published_on_storage() {
    let (worker, commit, root) = published();
    let ahead = |mut value: Value| {
        value["contract_minor_ahead"] = json!(true);
        value
    };
    let whole = |epoch: u64| {
        ahead(json!({"epoch":epoch,"members":[{"last":true,
            "users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],
            "groups":[{"id":"group","members":["usr:u"]}]}]}))
    };
    input(&root, whole(2));
    read_ok(&worker);
    publish(&commit);
    settled(&commit, &[]);
    assert!(reads(&worker));
    let part = parts(&worker).await.pop().unwrap();
    let fyrr_core::envelope::EnvelopePayload::Members(part) = part.payload else {
        panic!("a members part")
    };
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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
    let served = identity
        .inputs
        .iter()
        .flatten()
        .find(|i| i.id == "incremental")
        .unwrap();
    assert_eq!(
        (&served.object, &served.digest),
        (&part.snapshot_object, &part.snapshot_digest)
    );
    let stored: fyrr_core::connector::ConnectorBatch = fyrr_writer::secrets::read(
        &loaded.config,
        store.as_ref(),
        &object_store::path::Path::from(format!("{ns}/{}", served.object)),
        fyrr_writer::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    let mut sdk = fyrr_core::connector::CONNECTOR_CONTRACT_VERSION;
    sdk.minor += 1;
    assert_eq!(stored.schema_version, sdk);
    // A read of one part compares with the published one; one of several parts
    // is assembled from them.
    input(&root, whole(3));
    read_ok(&worker);
    publish(&commit);
    settled(&commit, &[]);
    input(&root, ahead(snapshot(4, false)));
    read_ok(&worker);
    publish(&commit);
    settled(&commit, &[]);
    assert!(!reads(&worker));
}

/// A copy has no members chain: the first read there is whole and is published,
/// and one that dies before it holds nothing, whatever became of the cursor that
/// was copied. A cursor lost in the copy holds its source until a read there has
/// completed. The copy of a source whose permissions are synchronized opens
/// behind a recovery gate (#312, design r2 §G3c and r4 "the gate is closed"):
/// the members read publishes its snapshot as an input of the copy's identity,
/// but no member reads the source until its permissions and its listing have
/// been read again as well. Once they have, the gate opens and `u` reads `a`
/// in the copy (r8 §G4).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_copy_reads_its_members_again_on_storage() {
    // The cursor that is copied: never lost, or lost, with a read that then
    // completed or died.
    for lost in [None, Some(true), Some(false)] {
        let setup = setup_sized(Backend::selected(), 8);
        let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
        initial(&root);
        worker_sync(
            &worker,
            &["incremental", "--kind", "content", "--kind", "permissions"],
        );
        publish(&commit);
        input(&root, snapshot(2, true));
        read_ok(&worker);
        if let Some(completes) = lost {
            lose_cursor(&worker).await;
            input(&root, snapshot(3, true));
            let read = dies(&worker, if completes { 20 } else { 6 }, |config| {
                sync(config, "members")
            });
            assert_eq!(read.status.success(), completes);
        }
        let from = cursor_of(&worker, SyncKind::Members).await;
        assert_eq!(from.rejection_generation > 0, lost.is_some());
        assert_eq!(from.completed_generation > 0, lost == Some(true));
        let to = crate::dense_path::namespaces::elsewhere(&worker, "members-copy", None);
        crate::dense_path::namespaces::copied(&worker, &to);
        assert!(cursor_of(&to, SyncKind::Members).await.last.is_none());
        settled(&to, &[]);
        let content = |epoch: u64, change: Value| {
            input(&root, json!({"epoch":epoch,"content":[[change]]}));
            worker_sync(&to, &["incremental", "--kind", "content"]);
            publish(&to);
        };
        input(&root, snapshot(4, true));
        assert!(
            !dies(&to, 4, |config| sync(config, "members"))
                .status
                .success()
        );
        assert_eq!(parts(&to).await.len(), 1);
        content(5, doc("c", "r5", "fixture document 2"));
        assert_eq!(source_roots(&to, "incremental").await, ["a", "b", "c"]);
        settled(&to, &[]);
        // The cursor of the copy is lost, and a read under the new one dies.
        lose_cursor(&to).await;
        content(6, json!({"id":"c","revision":"gone","delete":true}));
        assert_eq!(source_roots(&to, "incremental").await, ["a", "b", "c"]);
        input(&root, snapshot(7, true));
        assert!(
            !dies(&to, 6, |config| sync(config, "members"))
                .status
                .success()
        );
        assert!(cursor_of(&to, SyncKind::Members).await.rejection_generation > 0);
        publish(&to);
        assert_eq!(source_roots(&to, "incremental").await, ["a", "b", "c"]);
        settled(&to, &["incremental"]);
        assert!(gated_members(&to, false).await.is_none());
        input(&root, snapshot(8, true));
        read_ok(&to);
        publish(&to);
        assert_eq!(source_roots(&to, "incremental").await, ["a", "b"]);
        let read = gated_members(&to, true)
            .await
            .expect("the snapshot is published");
        assert_eq!(read.kind, fyrr_core::identity::IdentityInputKind::Source);
        assert!(
            !reads(&to),
            "the gate waits for the permissions and the listing"
        );
        settled(&to, &[]);
        let applied = cursor_of(&to, SyncKind::Members).await.last.unwrap();
        assert!(applied.sequence > from.sequence);
        assert_eq!(resolved(&to, &applied.id).await, (true, false));
        // The copy reads its permissions and its listing again: the gate opens.
        input(
            &root,
            json!({"epoch":9,
                "permissions":[[{"id":"a","revision":"p9","readers":["grp:group"]},
                    {"id":"b","revision":"p9","readers":["grp:group"]}]],
                "listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
        );
        worker_sync(
            &to,
            &[
                "incremental",
                "--kind",
                "permissions",
                "--kind",
                "reconcile",
            ],
        );
        publish(&to);
        assert!(!recovering(&to).await, "every read followed the copy");
        assert!(reads(&to), "the copy serves what its own reads grant");
        settled(&to, &[]);
        input(&root, snapshot(9, true));
        read_ok(&worker);
        publish(&commit);
        assert!(reads(&worker));
    }
}

/// Whether the head of `config` still names a recovery gate.
async fn recovering(config: &Path) -> bool {
    let loaded = fyrr_core::config::load(config).unwrap();
    fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap()
        .recovering
}

/// The members input of `incremental` that the identity of the copy `to`
/// publishes, behind its closed recovery gate, which still waits for the
/// source's permissions and listing; the members read cleared its own entry
/// when `members` is set.
async fn gated_members(to: &Path, members: bool) -> Option<fyrr_core::identity::IdentityInput> {
    let loaded = fyrr_core::config::load(to).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert!(head.recovering);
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
    let gate = identity.closed().expect("closed");
    for entry in ["incremental:permissions", "incremental:reconcile"] {
        assert!(gate.required.contains(entry), "{gate:?}");
    }
    assert!(gate.required.contains("incremental:members"), "{gate:?}");
    let cleared: Vec<&str> = gate.cleared.iter().map(String::as_str).collect();
    let expected: &[&str] = if members {
        &["incremental:members"]
    } else {
        &[]
    };
    assert_eq!(cleared, expected, "{gate:?}");
    identity
        .inputs
        .iter()
        .flatten()
        .find(|i| i.id == "incremental")
        .cloned()
}

/// A members read reads no log, whatever is retained; the commit of a snapshot
/// reads its cursor and nothing else that it did not read before members were
/// chained, and `writer status` reads it only while a snapshot waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_read_reads_no_log_on_storage() {
    let (worker, commit, root) = published();
    let total = |requests: &Requests| requests.values().sum::<usize>();
    let status = counted(&commit, status_at);
    let read = |config: &Path| sync(config, "members");
    input(&root, json!({"epoch":2,"members":[{}]}));
    let one = counted(&worker, read);
    input(&root, snapshot(3, false));
    let three = counted(&worker, read);
    let unchanged = {
        publish(&commit);
        counted(&worker, read)
    };
    for seen in [&one, &three, &unchanged] {
        assert_eq!(of(seen, "LIST envelopes"), 0, "{seen:?}");
        assert_eq!(of(seen, "GET envelopes"), 0, "{seen:?}");
        assert_eq!(of(seen, "PUT cursors"), 3, "{seen:?}");
    }
    let idle = counted(&commit, commit_at);
    assert!(total(&idle) <= 16, "{idle:?}");
    let after = counted(&commit, status_at);
    assert_eq!(of(&status, "GET cursors"), of(&after, "GET cursors"));
    input(&root, json!({"epoch":4,"members":[{"users":[]}]}));
    read_ok(&worker);
    let committed = counted(&commit, commit_at);
    assert_eq!(of(&committed, "GET cursors"), 2, "{committed:?}");
    assert!(total(&committed) <= 45, "{committed:?}");
    // A kind whose replacement is complete takes no lease until it is due.
    input(&root, snapshot(5, true));
    read_ok(&worker);
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    publish(&commit);
    let due = |config: &Path| {
        worker_command(config)
            .args([
                "writer",
                "sync",
                "incremental",
                "--kind",
                "members",
                "--due",
            ])
            .output()
            .unwrap()
    };
    let replacement = counted(&worker, due);
    assert!(of(&replacement, "PUT envelopes") == 4, "{replacement:?}");
    let idle = counted(&worker, due);
    assert_eq!(of(&idle, "PUT cursors"), 0, "{idle:?}");
    publish(&commit);
    assert!(reads(&worker));
    settled(&commit, &[]);
}

/// The keys of the `members/`, `grants/` and `directory/` objects of the namespace.
pub(super) async fn input_objects(config: &Path) -> BTreeSet<String> {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut found = BTreeSet::new();
    for prefix in ["members", "grants", "directory"] {
        let listed: Vec<_> = store
            .list(Some(&ns.clone().join(prefix)))
            .try_collect()
            .await
            .unwrap();
        found.extend(
            listed
                .iter()
                .map(|o| fyrr_reader::storage::relative_path(&o.location, &ns)),
        );
    }
    found
}

/// The keys of the objects that the published identity is built from, and the
/// head that names it.
pub(super) async fn named(config: &Path) -> (BTreeSet<String>, ServingHead) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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
    let objects = identity
        .inputs
        .clone()
        .into_iter()
        .flatten()
        .map(|i| i.object)
        .collect();
    (objects, head)
}

/// A storage that refuses every PUT of an object whose key holds `part`.
pub(super) fn refusing(
    config: &Path,
    part: &'static str,
) -> (PathBuf, crate::dense_path::boundary::ProxyGuard) {
    let hook: crate::dense_path::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        let line = request.lines().next().unwrap_or_default();
        !after && line.starts_with("PUT ") && line.contains(part)
    });
    let (endpoint, proxy) = crate::dense_path::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let config = crate::dense_path::boundary::proxied(config, &endpoint);
    (config, proxy)
}

/// Deletes `objects`, as a delete does that lands after its sender's lease.
async fn delete(config: &Path, objects: &BTreeSet<String>) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for object in objects {
        store
            .delete(&object_store::path::Path::from(format!("{ns}/{object}")))
            .await
            .unwrap();
    }
}

/// What a dead worker, committer or directory pull left is named by no later
/// holder of the lease, which writes the same bytes under a key of its own: a
/// late delete of what was left hits nothing that is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_delete_hits_no_identity_input_of_a_later_holder_on_storage() {
    use crate::dense_path::directory::{publish_held, pull, snapshot as directory, stored, user};
    let (worker, commit, root) = published();
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let before = input_objects(&worker).await;
    let mut value = snapshot(2, true);
    value["members"][2]["groups"]
        .as_array_mut()
        .unwrap()
        .push(json!({"id":"more","members":["usr:u"]}));
    value["container_grants"] = json!([[{"container_id":"folder","container_kind":"folder",
        "permission_revision":"c1","readers":["grp:group"]}]]);
    input(&root, value);
    // A worker dies before the envelope of its first part, a committer and an
    // directory pull before the identity that names what they wrote.
    let (refused, proxy) = refusing(&worker, "/envelopes/");
    assert!(!sync(&refused, "members").status.success());
    drop(proxy);
    fyrr_core::clock::advance(std::time::Duration::from_secs(120)).unwrap();
    read_ok(&worker);
    let mut imported = directory(&loaded.config, "test-directory");
    imported
        .users
        .push(user(&loaded.config, "fixture@example.test"));
    let (refused, proxy) = refusing(&commit, "/identity/");
    let dies_committing = || {
        let died = crate::dense_path::hosts::host_command(&refused)
            .args(["writer", "commit"])
            .output()
            .unwrap();
        assert!(!died.status.success());
    };
    dies_committing();
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    dies_committing();
    assert!(!pull(&refused, &imported).status.success());
    drop(proxy);
    fyrr_core::clock::advance(std::time::Duration::from_secs(120)).unwrap();
    let waiting: BTreeSet<_> = envelopes(&worker)
        .await
        .into_iter()
        .filter_map(|(_, e)| match e.payload {
            EnvelopePayload::Members(p) => Some(p.snapshot_object),
            _ => None,
        })
        .collect();
    let dead: BTreeSet<_> = input_objects(&worker)
        .await
        .into_iter()
        .filter(|object| !before.contains(object) && !waiting.contains(object))
        .collect();
    let epoch = named(&commit).await.1.lease.unwrap().epoch;
    // Another identity generation is published before they are done again, the
    // directory with the bytes that the dead pull wrote.
    let object = dead.iter().find(|o| o.starts_with("directory/")).unwrap();
    imported = stored(&commit, object).await;
    let mut other = imported.clone();
    other.built_at -= chrono::Duration::seconds(1);
    other.users.push(user(&loaded.config, "other@example.test"));
    for snapshot in [&other, &imported] {
        publish_held(&commit, snapshot).await.unwrap();
    }
    publish(&commit);
    let (objects, _) = named(&commit).await;
    assert_eq!(objects.len(), 3, "{objects:?}");
    assert!(objects.is_disjoint(&dead), "{objects:?} and {dead:?}");
    let of = |prefix: &str| dead.iter().filter(|o| o.starts_with(prefix)).count();
    assert_eq!(
        (
            of("members/incremental-"),
            of(&format!("members/{}-", epoch - 2)),
            of(&format!("grants/{}-", epoch - 1)),
            of(&format!("directory/{epoch}-")),
            dead.len(),
        ),
        (1, 1, 1, 1, 4),
        "{dead:?}"
    );
    let keys: BTreeSet<_> = objects
        .iter()
        .map(|object| object.rsplit_once('-').unwrap().0.to_owned())
        .collect();
    assert_eq!(
        keys,
        BTreeSet::from([
            format!("directory/{}", epoch + 2),
            format!("grants/{}", epoch + 3),
            format!("members/{}", epoch + 3),
        ])
    );
    delete(&commit, &dead).await;
    imported.built_at = fyrr_core::clock::now();
    imported
        .users
        .push(user(&loaded.config, "other@example.test"));
    publish_held(&commit, &imported).await.unwrap();
    publish(&commit);
    assert!(reads(&worker));
    settled(&commit, &[]);
}

/// A snapshot that comes back after another replaced it is another object, also
/// when no identity generation lies between them: the older holder's delete of
/// what the other one replaced, landing late, hits nothing that is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_delete_hits_no_members_snapshot_that_came_back_on_storage() {
    let (worker, commit, root) = published();
    let mut published = Vec::new();
    let mut replaced = BTreeSet::new();
    for (epoch, group) in [(2, "one"), (3, "two"), (2, "one")] {
        // A group without members: the inputs change, and nothing they grant.
        let mut value = snapshot(epoch, true);
        value["members"][2]["groups"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":group,"members":[]}));
        input(&root, value);
        read_ok(&worker);
        publish(&commit);
        let (objects, head) = named(&commit).await;
        let [object] = objects.into_iter().collect::<Vec<_>>().try_into().unwrap();
        // What the holder that published the second snapshot finds superseded.
        if published.len() == 1 {
            replaced = input_objects(&commit).await;
            assert!(replaced.remove(&object));
        }
        published.push((
            object,
            head.identity.generation,
            head.lease.unwrap().epoch.to_string(),
        ));
    }
    let of = |at: usize| {
        let (object, generation, epoch) = &published[at];
        let (number, hash) = object
            .strip_prefix("members/")
            .unwrap()
            .split_once('-')
            .unwrap();
        assert_eq!(number, epoch, "{published:?}");
        (hash, generation)
    };
    assert_eq!(of(0), of(2), "{published:?}");
    assert_eq!(of(1).1, of(2).1, "{published:?}");
    assert!(replaced.contains(&published[0].0), "{replaced:?}");
    delete(&commit, &replaced).await;
    assert!(reads(&worker));
    input(&root, snapshot(4, false));
    read_ok(&worker);
    publish(&commit);
    assert!(!reads(&worker));
    settled(&commit, &[]);
}

/// A members snapshot of several parts that waits for the first content keeps
/// its object in the commits after the one that named it, also in the one that
/// publishes that content.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_waiting_members_snapshot_keeps_its_object_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, false, "listings", setup);
    drop_other_sources(&worker).await;
    input(&root, snapshot(1, true));
    read_ok(&worker);
    assert!(publish(&commit)["publication_id"].is_null());
    let (objects, first) = named(&commit).await;
    let stored = input_objects(&worker).await;
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    initial(&root);
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    publish(&commit);
    assert!(reads(&worker));
    let (named, last) = named(&commit).await;
    assert!(last.lease.unwrap().epoch > first.lease.unwrap().epoch);
    assert_eq!((named, last.identity), (objects, first.identity));
    assert_eq!(input_objects(&worker).await, stored);
    settled(&commit, &[]);
}
