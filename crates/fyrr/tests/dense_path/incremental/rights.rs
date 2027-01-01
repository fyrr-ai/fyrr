//! What a permission read publishes of the rights of a document: revokes,
//! removals, reads that change nothing, section readers and readers stated in
//! content.
use super::*;

/// A permission read that takes the last reader off a row refuses the running
/// session pinned to the publication before it (`row_acl_sequence`), although
/// the identity did not change, until its next version check, up to 30 s later.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_row_revoke_refuses_the_session_pinned_before_it_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut client = super::mcp::Mcp::open(&worker);
    let fetch = json!({"source_id":"incremental","root_id":"a"});
    let before = client.call("fetch", fetch.clone());
    assert_eq!(
        before["structuredContent"]["documents"][0]["root_id"], "a",
        "{before}"
    );
    let (head, _) = publication(&commit).await;

    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let answer = client.call("fetch", fetch);
    let (after, manifest) = publication(&commit).await;
    assert_eq!(after.identity, head.identity);
    let content = &answer["structuredContent"];
    // A check that came due meanwhile has switched the session.
    let switched = content["metadata"]["publication_id"] == manifest.publication_id;
    assert!(
        content["code"] == "authorization_unavailable" || switched,
        "{answer}"
    );
}

/// A member read that repeats the published snapshot writes no envelope and
/// publishes nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_idle_member_reread_publishes_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let before = publication(&commit).await;
    let staged = envelopes(&worker).await.len();
    let mut repeated: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    repeated["epoch"] = json!(2);
    input(&root, repeated);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    assert_eq!(envelopes(&worker).await.len(), staged, "no envelope");
    publish(&commit);
    let after = publication(&commit).await;
    assert_eq!(after.0.content, before.0.content);
    assert_eq!(after.0.identity, before.0.identity);
    assert_eq!(after.1.publication_id, before.1.publication_id);
}

/// A permission read that repeats the published rights, its documents and its
/// container grants, writes no envelope and publishes nothing; its cursor still
/// moves. A read that repeats only some of them writes the others.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_idle_permission_reread_publishes_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let read = |epoch: u64, readers: Value| {
        json!({"epoch":epoch,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":readers}]]})
    };
    // The documents repeat what is published, the grant is new.
    let staged = envelopes(&worker).await.len();
    input(&root, read(2, json!(["grp:group", "grp:child"])));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let written: Vec<_> = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.kind == SyncKind::Permissions)
        .filter_map(|(_, e)| match e.payload {
            fyrr_core::envelope::EnvelopePayload::Permissions(p) => Some(p),
            _ => None,
        })
        .filter(|p| !p.complete_read)
        .collect();
    assert_eq!(
        envelopes(&worker).await.len(),
        staged + 2,
        "a part and its end"
    );
    assert!(
        written
            .iter()
            .any(|p| p.documents.is_empty() && p.container_grants.len() == 1),
        "only the grant is written"
    );
    publish(&commit);
    let before = publication(&commit).await;
    let staged = envelopes(&worker).await.len();
    let cursor = cursor_of(&worker, SyncKind::Permissions).await;
    // The same read again, its grant readers in another order, changes nothing.
    input(
        &root,
        read(3, json!(["grp:child", "grp:group", "grp:child"])),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    assert_eq!(envelopes(&worker).await.len(), staged, "no envelope");
    let moved = cursor_of(&worker, SyncKind::Permissions).await;
    assert_ne!(moved.cursor, cursor.cursor, "the cursor moves");
    assert_eq!(moved.last, cursor.last);
    publish(&commit);
    let after = publication(&commit).await;
    assert_eq!(after.0.content, before.0.content);
    assert_eq!(after.0.identity, before.0.identity);
    assert_eq!(after.1.publication_id, before.1.publication_id);
}

/// New content with the same container grants read again stores the identity
/// under its generation with other `inputs`. The first strong fetch of a running
/// reader answers with that content, and with nothing once the grant is gone.
#[tokio::test]
#[ignore = "real CLI, HTTP reader and local storage; scripts/ci"]
async fn incremental_first_strong_fetch_answers_after_new_content_on_storage() {
    use super::api_key::{Key, writer};
    let setup = setup_sized(Backend::selected(), 8);
    let key = Key::new("group", "FYRR_TEST_GROUP_KEY", 77, "grp:group");
    let text = std::fs::read_to_string(&setup.0).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&setup.0, format!("{text}{}", key.table())).unwrap();
    let (worker, commit, root) = fixture_host_at(8, false, "strong-fixture", setup);
    let step = |epoch: u64, readers: Value| {
        input(
            &root,
            json!({"epoch":epoch,
                "content":[[{"id":"a","revision":format!("r{epoch}"),"readers":[],"containers":["folder"],"texts":[format!("fixture document {epoch}")]}]],
                "permissions":[[{"id":"a","revision":"p1","readers":[],"containers":["folder"]}]],
                "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":format!("c{}", readers.as_array().unwrap().len()),"readers":readers}]]}),
        );
        worker_sync(
            &worker,
            &["incremental", "--kind", "content", "--kind", "permissions"],
        );
        for command in ["commit", "keys"] {
            let output = writer(&commit, &[&key])
                .args(["writer", command])
                .output()
                .unwrap();
            assert!(output.status.success(), "{command}: {output:?}");
        }
    };
    step(1, json!(["grp:group"]));
    let mut reader = super::http_reader::Reader::start_http(&worker, &root).await;
    let fetch = async || {
        let body = json!({"source_id":"incremental","root_id":"a","consistency":"strong"});
        let (status, body) = (reader.post(&key.secret, "strong-fixture/fetch", &body)).await;
        (
            status,
            body["documents"][0]["records"][0]["text"].clone(),
            body,
        )
    };
    let (status, text, body) = fetch().await;
    assert_eq!((status, text), (200, json!("fixture document 1")), "{body}");

    let before = publication(&commit).await.0.identity;
    step(2, json!(["grp:group"]));
    let after = publication(&commit).await.0.identity;
    assert_eq!(after.generation, before.generation);
    assert_ne!(after.digest, before.digest);
    let (status, text, body) = fetch().await;
    assert_eq!((status, text), (200, json!("fixture document 2")), "{body}");

    step(3, json!([]));
    let (status, text, body) = fetch().await;
    assert_eq!((status, text), (200, Value::Null), "{body}");
    reader.stop().await;
}

/// A grant and its removal inside one read: the removal names the published
/// revision again, and still publishes, since it follows the grant.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_grant_removed_inside_one_read_publishes_the_removal_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p0","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert!(row_readers(&rows(&worker).await, "a").is_empty());
    input(
        &root,
        json!({"epoch":3,"permissions":[
            [{"id":"a","revision":"p1","readers":["grp:group"]}],
            [{"id":"a","revision":"p0","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "the removal is published"
    );
}

/// A removal after the envelopes of the reads before it were cleaned up: the
/// rights it is compared with are the published rows, not the log.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_removal_after_cleanup_publishes_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "a");
    let read = |epoch: u64, revision: &str, readers: Value| {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"a","revision":revision,"readers":readers}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        publish(&commit);
    };
    read(2, "p2", json!([]));
    assert!(row_readers(&rows(&worker).await, "a").is_empty());
    read(3, "p3", json!(["grp:group"]));
    assert_eq!(row_readers(&rows(&worker).await, "a"), granted);
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    command(&commit, &["writer", "maintain"]);
    read(4, "p2", json!([]));
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "the removal is published"
    );
}

/// Publishes the one-document content `envelopes`, which one commit step
/// takes, and tells whether the publication fences the sessions pinned before
/// it (a new policy generation): whether the step narrowed who reads a row.
async fn step_fences(
    worker: &Path,
    commit: &Path,
    root: &Path,
    epoch: u64,
    envelopes: Value,
) -> bool {
    input(root, json!({"epoch": epoch, "content": envelopes}));
    worker_sync(worker, &["incremental", "--kind", "content"]);
    let (before, _) = publication(commit).await;
    publish(commit);
    let (after, _) = publication(commit).await;
    after.policy.generation > before.policy.generation
}

/// The envelopes of one commit step are each applied to the stored state of
/// their own document (#1096). Of three, the one that narrows its document's
/// readers in content narrows that document alone, and the publication fences
/// the sessions pinned before it; so does one that drops a stored record. A
/// step whose envelopes narrow nothing fences nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_one_envelope_of_a_step_narrows_only_its_own_document_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "b");
    assert!(!granted.is_empty());
    let mut narrowing = doc("a", "r2", "fixture document 0");
    narrowing["readers"] = json!(["grp:child"]);
    let new = |id: &str, text: &str| json!([doc(id, "r1", text)]);
    // A section with readers of its own is a record of its own.
    let b = |revision: &str, texts: &[&str]| {
        let sections: Vec<_> = (0..texts.len())
            .map(|at| (at > 0).then(|| json!(["grp:group"])))
            .collect();
        json!([{"id": "b", "revision": revision, "texts": texts, "section_readers": sections}])
    };
    let fences = step_fences(
        &worker,
        &commit,
        &root,
        2,
        json!([
            new("c", "fixture document 2"),
            [narrowing],
            b("r2", &["fixture document 1"]),
        ]),
    );
    assert!(fences.await, "a narrowed in content");
    let published = rows(&worker).await;
    assert!(row_readers(&published, "a").is_empty());
    assert_eq!(row_readers(&published, "b"), granted);
    let fences = step_fences(
        &worker,
        &commit,
        &root,
        3,
        json!([
            new("d", "fixture document 3"),
            b("r3", &["fixture document 1", "fixture document 4"]),
        ]),
    );
    assert!(!fences.await, "b keeps its readers and gains a record");
    let records = roots(&rows(&worker).await)
        .iter()
        .filter(|r| *r == "b")
        .count();
    assert_eq!(records, 2);
    let fences = step_fences(
        &worker,
        &commit,
        &root,
        4,
        json!([
            new("e", "fixture document 5"),
            b("r4", &["fixture document 1"]),
            new("f", "fixture document 6"),
        ]),
    );
    assert!(fences.await, "b dropped a record its readers read");
    assert_eq!(row_readers(&rows(&worker).await, "b"), granted);
}

/// Content that narrows the readers of a document leaves it without a
/// permission revision: a permission read that sends the same revision again
/// restores its rights.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_same_revision_restores_rights_narrowed_by_content_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "a");
    assert!(!granted.is_empty());
    // Readers that share none of the published ones narrow them to nobody.
    let mut narrowing = doc("a", "r2", "fixture document 0");
    narrowing["readers"] = json!(["grp:child"]);
    input(&root, json!({"epoch":2,"content":[[narrowing]]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert!(row_readers(&rows(&worker).await, "a").is_empty());
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert_eq!(
        row_readers(&rows(&worker).await, "a"),
        granted,
        "the rights are restored"
    );
}

/// The readers of the plain and of the restricted section of the two-section
/// documents below.
fn section_readers(batch: &arrow_array::RecordBatch, id: &str) -> [BTreeSet<String>; 2] {
    let texts = batch
        .column_by_name("searchable_text")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let acl = batch
        .column_by_name("readers")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    ["fixture document 5", "fixture document 6"].map(|text| {
        let row = (0..batch.num_rows())
            .find(|row| roots(batch)[*row] == id && texts.value(*row) == text)
            .unwrap();
        let readers = acl.value(row);
        let readers = readers.as_any().downcast_ref::<StringArray>().unwrap();
        readers
            .iter()
            .map(|v| v.unwrap().to_owned())
            .collect::<BTreeSet<_>>()
    })
}

/// A section with its own readers stays restricted to them within the
/// document's readers, whichever of content and permissions arrives first.
#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn incremental_section_readers_survive_a_later_permission_state_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let hasher = fyrr_storage::Hasher::new(&loaded.config);
    let tokens = fyrr_writer::apply::SourceTokens::new(&loaded.config, &hasher, "incremental");
    let token = |reader: &str| tokens.token(reader).unwrap();
    let (group, other) = (token("grp:group"), token("grp:other"));
    let set = |tokens: &[&String]| tokens.iter().map(|t| (*t).clone()).collect::<BTreeSet<_>>();
    let content = |id: &str, revision: &str, prior: Option<&str>| {
        let mut change = json!({"id":id,"revision":revision,"readers":[],
            "texts":["fixture document 5","fixture document 6"],
            "section_readers":[null,["grp:other"]]});
        if let Some(prior) = prior {
            change["expected_prior_revision"] = json!(prior);
        }
        change
    };
    let permission = |id: &str, revision: &str, readers: Value| json!({"id":id,"revision":revision,"readers":readers});
    let apply = |epoch: u64, kind: &str, value: Value| {
        let mut data = json!({"epoch":epoch});
        data[kind] = json!([[value]]);
        input(&root, data);
        worker_sync(&worker, &["incremental", "--kind", kind]);
        publish(&commit);
    };

    // Content first in an empty namespace, with no permission state, in the
    // first publication; there `f` states its readers in content, and its
    // restricted section names only a reader the document does not grant.
    let mut stated = content("f", "r1", None);
    stated["readers"] = json!(["grp:group"]);
    input(
        &root,
        json!({"epoch":1,"content":[[content("s", "r1", None), stated]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test",
                "email_verification":"verified_corporate","active":true}],
                "groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "members"],
    );
    publish(&commit);
    let batch = rows(&worker).await;
    assert_eq!(
        section_readers(&batch, "f"),
        [set(&[&group]), set(&[])],
        "a first publication keeps a section within its document's readers"
    );
    // The document's reader gets the open section and not the restricted one.
    let fetched = super::mcp::body(
        super::mcp::Mcp::open(&worker)
            .call("fetch", json!({"source_id":"incremental","root_id":"f"})),
    )
    .to_string();
    assert!(fetched.contains("fixture document 5"), "{fetched}");
    assert!(!fetched.contains("fixture document 6"), "{fetched}");
    let metadata = batch
        .column_by_name("metadata_json")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(
        metadata
            .iter()
            .all(|row| !row.unwrap().contains("no_permission_statement")),
        "the staging marker is not published"
    );
    assert_eq!(section_readers(&batch, "s"), [set(&[]), set(&[])]);
    apply(
        2,
        "permissions",
        permission("s", "p1", json!(["grp:group", "grp:other"])),
    );
    let both = [set(&[&group, &other]), set(&[&other])];
    assert_eq!(
        section_readers(&rows(&worker).await, "s"),
        both,
        "the restricted section keeps its own readers"
    );
    // The document loses and regains the section's reader.
    apply(
        3,
        "permissions",
        permission("s", "p2", json!(["grp:group"])),
    );
    assert_eq!(
        section_readers(&rows(&worker).await, "s"),
        [set(&[&group]), set(&[])]
    );
    apply(
        4,
        "permissions",
        permission("s", "p3", json!(["grp:group", "grp:other"])),
    );
    assert_eq!(section_readers(&rows(&worker).await, "s"), both);
    // A content edit states nothing about permissions.
    apply(5, "content", content("s", "r2", Some("r1")));
    assert_eq!(section_readers(&rows(&worker).await, "s"), both);
    // Permissions first, then content.
    apply(
        6,
        "permissions",
        permission("t", "p1", json!(["grp:group", "grp:other"])),
    );
    apply(7, "content", content("t", "r1", None));
    assert_eq!(section_readers(&rows(&worker).await, "t"), both);
}

/// A sync provider without a permission stream states readers only in
/// content: there an empty reader set means nobody, and content never widens
/// the applied state again. Only a provider with a permission
/// stream makes no statement that way.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_only_provider_empty_readers_narrow_to_nobody_on_storage() {
    let (worker, commit, root) = fixture();
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        std::fs::write(
            config,
            text.replace_exactly(
                "type='incremental-test'",
                "type='incremental-content-only'",
                1,
            ),
        )
        .unwrap();
    }
    let content = |epoch: u64, change: Value| {
        input(&root, json!({"epoch":epoch,"content":[[change]]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    };
    let step = |epoch: u64, revision: &str, prior: Option<&str>, readers: Option<Value>| {
        let mut change = doc("a", revision, "fixture document 0");
        if let Some(prior) = prior {
            change["expected_prior_revision"] = json!(prior);
        }
        if let Some(readers) = readers {
            change["readers"] = readers;
        }
        content(epoch, change);
    };
    step(1, "r1", None, None);
    assert_eq!(
        row_readers(&rows(&worker).await, "a").len(),
        1,
        "the reader stated in content"
    );
    step(2, "r2", Some("r1"), Some(json!([])));
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "empty content readers mean nobody"
    );
    step(3, "r3", Some("r2"), None);
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "content readers never widen the applied state"
    );
    // Nor what a delete ended.
    let returned = doc("b", "r1", "fixture document 1");
    content(4, returned.clone());
    assert_eq!(row_readers(&rows(&worker).await, "b").len(), 1);
    content(5, json!({"id":"b","delete":true,"revision":"gone"}));
    content(6, returned);
    assert!(row_readers(&rows(&worker).await, "b").is_empty());
}

/// A permission read is published whole or not at all: one that fails on a
/// later batch writes nothing and leaves the stored cursor, and the next read
/// publishes the whole change as one envelope that follows the one before.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_failed_permission_read_keeps_rights_and_the_next_read_publishes_whole_on_storage()
 {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let readers = row_readers(&rows(&worker).await, "a");
    assert_eq!(readers.len(), 1);
    let staged = permission_envelopes(&worker).await;
    let before = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        before.last.as_ref().map(|last| &last.id),
        staged.last().map(|e| &e.envelope_id)
    );
    let revoke = |epoch: u64, fail: Option<u64>| {
        let mut input = json!({"epoch":epoch,"permissions":[
            [{"id":"a","revision":"p2","readers":[]}],
            [{"id":"b","revision":"p2","readers":[]}]]});
        if let Some(batch) = fail {
            input["fail_permissions_at"] = json!(batch);
        }
        input
    };
    input(&root, revoke(2, Some(1)));
    let failed = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert_eq!(permission_envelopes(&worker).await.len(), staged.len());
    let kept = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        (&kept.cursor, kept.sequence, &kept.last),
        (&before.cursor, before.sequence, &before.last)
    );
    publish(&commit);
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), readers);
    assert_eq!(row_readers(&batch, "b"), readers);

    input(&root, revoke(3, None));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let all = permission_envelopes(&worker).await;
    assert_eq!(
        all.len(),
        staged.len() + 2,
        "a part and the envelope that ends the read"
    );
    let [.., part, read] = &all[..] else {
        unreachable!()
    };
    assert_eq!(
        part_shape(&all[all.len() - 2..]),
        [(2, false, false), (0, true, true)]
    );
    assert_eq!(read.cursor.start, before.cursor);
    assert_eq!(part.previous.as_ref(), before.last.as_ref().map(|l| &l.id));
    assert_eq!(read.previous.as_ref(), Some(&part.envelope_id));
    let confirmed = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(confirmed.cursor.as_deref(), Some("3-1"));
    assert_eq!(confirmed.last.unwrap().id, read.envelope_id);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
    assert!(row_readers(&batch, "b").is_empty());
}

/// A permissions envelope for many roots reads their rows a page of roots at a
/// time, not with a scan of its own for each: its commit makes fewer storage
/// reads than roots. Every record gets its own root's readers, those of a root
/// of more records than one step of a scan reads too, and a reader taken away
/// leaves every record of that root.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permissions_of_many_roots_read_their_rows_in_pages_on_storage() {
    use arrow_array::cast::AsArray;
    let (n, records_of_p0) = (300, 129);
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let ids: Vec<usize> = (0..n).collect();
    let batches = |document: &dyn Fn(usize) -> Value| -> Vec<Vec<Value>> {
        ids.chunks(200)
            .map(|chunk| chunk.iter().map(|i| document(*i)).collect())
            .collect()
    };
    let vector =
        |i: usize| -> Vec<f32> { (0..1024).map(|d| ((i * 1024 + d) as f32).sin()).collect() };
    let content = batches(&|i| {
        // p0 holds `records` records, one a section; the rest one each.
        let sections = if i == 0 { records_of_p0 } else { 1 };
        let texts: Vec<String> = (0..sections)
            .map(|s| format!("document {i} section {s}"))
            .collect();
        let vectors: Vec<Vec<f32>> = (0..sections)
            .map(|s| vector(i * records_of_p0 + s))
            .collect();
        json!({"id": format!("p{i}"), "revision": "r1", "texts": texts, "vectors": vectors,
               "section_readers": vec![Value::Null; sections]})
    });
    input(&root, json!({"epoch":2,"content":content}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    // What each root is granted at `epoch`: p0 loses a reader at 4, p1 has
    // another one throughout.
    let granted = |epoch: u64, i: usize| -> Vec<&'static str> {
        match (epoch, i) {
            (4, 0) => vec!["grp:group"],
            (_, 1) => vec!["grp:group", "usr:other"],
            _ => vec!["grp:group", "usr:extra"],
        }
    };
    let grant = |epoch: u64| {
        let permissions = batches(
            &|i| json!({"id": format!("p{i}"), "revision": format!("p{epoch}"), "readers": granted(epoch, i)}),
        );
        input(&root, json!({"epoch":epoch,"permissions":permissions}));
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    };
    let loaded = fyrr_core::config::load(&commit).unwrap().config;
    // Every record of every `p` root holds the tokens of what its root was granted.
    let check = async |epoch: u64| {
        let rows = rows(&commit).await;
        let roots = rows.column_by_name("root_id").unwrap().as_string::<i32>();
        let readers = rows.column_by_name("readers").unwrap().as_list::<i32>();
        let mut records = std::collections::BTreeMap::<usize, usize>::new();
        for row in 0..rows.num_rows() {
            let Some(at) = roots.value(row).strip_prefix('p') else {
                continue;
            };
            let at: usize = at.parse().unwrap();
            let tokens = readers.value(row);
            let tokens = tokens.as_string::<i32>();
            let tokens: std::collections::BTreeSet<String> = (0..tokens.len())
                .map(|t| tokens.value(t).to_owned())
                .collect();
            let hasher = fyrr_storage::Hasher::new(&loaded);
            let source = fyrr_writer::apply::SourceTokens::new(&loaded, &hasher, "incremental");
            let expected: std::collections::BTreeSet<String> = granted(epoch, at)
                .into_iter()
                .map(|reader| source.token(reader).unwrap())
                .collect();
            assert_eq!(tokens, expected, "p{at} at {epoch}");
            *records.entry(at).or_default() += 1;
        }
        assert_eq!(records.len(), n, "{epoch}");
        assert_eq!(records[&0], records_of_p0, "{epoch}");
    };
    grant(3);
    let log = root.join("objects.jsonl");
    let output = super::hosts::host_command(&commit)
        .args(["writer", "commit"])
        .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let text = std::fs::read_to_string(&log).unwrap();
    let gets = text
        .lines()
        .filter(|line| line.contains("\"method\":\"GET\""))
        .count();
    assert!(
        0 < gets && gets < n,
        "the commit of {n} roots' permissions made {gets} GETs"
    );
    check(3).await;
    grant(4);
    publish(&commit);
    check(4).await;
}

/// The reader list published for a `fixed` source holds until something
/// replaces it. Rows keep the readers they were indexed with, and those give no
/// right back, and take none away, when the block of the source is deleted. A
/// source switched to `sync` keeps the list until a whole permissions read of it
/// is published, also when it was synchronized before.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_published_fixed_reader_list_holds_until_it_is_replaced_on_storage() {
    let (worker, commit, root) = fixture();
    let synced = "type='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n";
    let fixed = |reader: &str| {
        format!("type='incremental-test'\npermissions='fixed'\nreaders=['{reader}']\n")
    };
    let files = [&worker, &commit].map(|config| (config, std::fs::read_to_string(config).unwrap()));
    let configure = |block: Option<&str>| {
        for (config, text) in &files {
            let text = match block {
                Some(block) => text.replace_exactly(synced, block, 1),
                None => text[..text.find("[[sources]]\nid='incremental'").unwrap()].to_owned(),
            };
            std::fs::write(config, text).unwrap();
        }
    };
    let reads = || {
        let fetch = json!({"source_id":"incremental","root_id":"a"});
        let answer = super::mcp::Mcp::open(&worker).call("fetch", fetch);
        answer["structuredContent"]["documents"][0]["root_id"] == "a"
    };
    let sync = |kind: &str| worker_sync(&worker, &["incremental", "--kind", kind]);
    // Whether `writer status` names the source as served by a list that its file does not name.
    let kept = || {
        let status = command(&commit, &["writer", "status"]);
        let warned =
            (status["warnings"].as_array().unwrap()).contains(&json!("fixed_readers_kept"));
        let named = status["kept_reader_sources"] == json!(["incremental"]);
        assert_eq!(warned, named, "{status}");
        named
    };
    initial(&root);

    // The person over stdio holds `grp:allow`.
    for (indexed, published) in [("grp:allow", "grp:deny"), ("grp:deny", "grp:allow")] {
        configure(Some(&fixed(indexed)));
        let mut data: Value =
            serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
        data["epoch"] = json!(indexed);
        data["content"][0][0]["revision"] = json!(format!("indexed for {indexed}"));
        input(&root, data);
        sync("content");
        publish(&commit);
        assert_eq!(reads(), indexed == "grp:allow");
        configure(Some(&fixed(published)));
        publish(&commit);
        assert_eq!(reads(), published == "grp:allow");
        assert!(!kept());
        configure(None);
        publish(&commit);
        assert_eq!(reads(), published == "grp:allow", "the block is deleted");
        assert!(kept());
        let (before, _) = publication(&commit).await;
        publish(&commit);
        let (after, _) = publication(&commit).await;
        assert_eq!(after.policy, before.policy, "nothing more to publish");
    }

    // Indexed for `grp:allow`, published for `grp:deny`, then synchronized.
    configure(Some(&fixed("grp:allow")));
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r3","fixture document 0")]]}),
    );
    sync("content");
    publish(&commit);
    configure(Some(&fixed("grp:deny")));
    publish(&commit);
    configure(Some(synced));
    publish(&commit);
    assert!(!reads(), "no permissions read yet");
    let grant = |epoch: u64, readers: Value| {
        let log = json!([{"id":"a","revision":"p1","readers":readers}]);
        let mut data = json!({"epoch":epoch,"permission_log":log});
        data["members"] = json!([{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[]}]);
        data
    };
    input(&root, grant(4, json!(["usr:u"])));
    sync("members");
    sync("permissions");
    publish(&commit);
    assert!(reads(), "the source grants it");

    // `fixed` for a while: its cursor would hide the rights read before.
    configure(Some(&fixed("grp:deny")));
    publish(&commit);
    assert!(!reads());
    configure(Some(synced));
    publish(&commit);
    assert!(!reads(), "the published list holds");
    assert!(kept());
    sync("permissions");
    publish(&commit);
    assert!(reads(), "the source still grants it");
    assert!(!kept());
}

/// The whole permissions read that ends the published reader list of a source that
/// was `fixed` says who reads each of its documents: whom the source names, and nobody
/// where it names none, whatever readers the rows were indexed with. Until such a read
/// is published the list holds, for those it lets in and those it does not.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_source_switched_to_sync_is_read_by_whom_its_permissions_name_on_storage() {
    let (worker, commit, root) = fixture();
    let synced = "type='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n";
    let files = [&worker, &commit].map(|config| (config, std::fs::read_to_string(config).unwrap()));
    let configure = |reader: Option<&str>| {
        for (config, text) in &files {
            let text = match reader {
                Some(reader) => text.replace_exactly(
                    synced,
                    &format!(
                        "type='incremental-test'\npermissions='fixed'\nreaders=['{reader}']\n"
                    ),
                    1,
                ),
                None => text.clone(),
            };
            std::fs::write(config, text).unwrap();
        }
    };
    let readable = || {
        let mut mcp = super::mcp::Mcp::open(&worker);
        ["a", "b", "c"].map(|id| {
            let answer = mcp.call("fetch", json!({"source_id":"incremental","root_id":id}));
            answer["structuredContent"]["documents"][0]["root_id"] == id
        })
    };
    let sync = |kind: &str| {
        let output = worker_command(&worker)
            .args(["writer", "sync", "incremental", "--kind", kind])
            .output()
            .unwrap();
        output.status.success()
    };
    let mut epoch = 1;
    let mut content = |ids: &[&str]| {
        epoch += 1;
        let docs: Vec<_> = (ids.iter())
            .map(|id| {
                doc(
                    id,
                    &format!("r{epoch}"),
                    &format!("fixture document {epoch}"),
                )
            })
            .collect();
        input(&root, json!({"epoch":epoch,"content":[docs]}));
        assert!(sync("content"));
        epoch
    };
    // The person over stdio holds `grp:allow`, and is `usr:u` of the source.
    let grant = |epoch: u64, batches: &[&[&str]], fail_at: Option<usize>| {
        let batch = |ids: &&[&str]| -> Vec<Value> {
            (ids.iter())
                .map(|id| json!({"id":id,"revision":format!("p{epoch}"),"readers":["usr:u"]}))
                .collect()
        };
        let batches: Vec<_> = batches.iter().map(batch).collect();
        input(
            &root,
            json!({"epoch":epoch,"permissions":batches,"fail_permissions_at":fail_at}),
        );
        assert_eq!(sync("permissions"), fail_at.is_none());
    };
    initial(&root);
    assert!(sync("members"));
    publish(&commit);

    let (all, none) = ([true; 3], [false; 3]);
    let cases: [(_, _, &[&[&str]], _, _); 7] = [
        ("some", "grp:deny", &[&["a"]], None, [true, false, false]),
        ("an empty batch", "grp:deny", &[&[]], None, none),
        ("no batch", "grp:deny", &[], None, none),
        ("failed", "grp:allow", &[&["a"]], Some(0), all),
        ("in part", "grp:allow", &[&["a"], &["b"]], Some(1), all),
        ("in part", "grp:deny", &[&["a"], &["b"]], Some(1), none),
        ("all", "grp:allow", &[&["a", "b"], &["c"]], None, all),
    ];
    for (named, published, batches, fail_at, expected) in cases {
        let case = format!("published for {published}, then a read naming {named}");
        configure(Some("grp:allow"));
        content(&["a", "b"]);
        publish(&commit);
        configure(Some(published));
        publish(&commit);
        // Prepared while the source was `fixed`, and published after that.
        configure(Some("grp:allow"));
        let epoch = content(&["c"]);
        configure(None);
        grant(epoch, batches, fail_at);
        // Maintenance publishes rights without the content that waits.
        command(&commit, &["writer", "maintain"]);
        publish(&commit);
        assert_eq!(readable(), expected, "{case}");
        if fail_at.is_some() {
            grant(epoch + 1, &[&["b"]], None);
            publish(&commit);
            assert_eq!(readable(), [false, true, false], "{case}, then a whole one");
        }
        if expected != all {
            let before = readable();
            content(&["c"]);
            publish(&commit);
            assert_eq!(readable(), before, "{case}, then indexed again");
        }
    }

    // A whole read that is refused: content waits for the one that replaces it, and the
    // list ends with the read after that content.
    configure(Some("grp:allow"));
    content(&["a", "b"]);
    publish(&commit);
    configure(None);
    grant(100, &[&["a"]], None);
    let refused = permission_envelopes(&worker).await.pop().unwrap();
    age(&worker, &refused.envelope_id, 4).await;
    publish(&commit);
    assert!(resolved(&commit, &refused.envelope_id).await.1);
    configure(Some("grp:allow"));
    content(&["c"]);
    configure(None);
    for (epoch, expected) in [(101, all), (102, [false, true, true])] {
        grant(epoch, &[&["b", "c"]], None);
        publish(&commit);
        assert_eq!(readable(), expected, "{epoch} after a refused read");
    }

    configure(Some("grp:allow"));
    let epoch = content(&["a", "b", "c"]);
    publish(&commit);
    assert_eq!(readable(), all);
    configure(None);
    grant(epoch, &[&["a"]], None);
    for end in [
        &["retire", "incremental"][..],
        &["purge", "incremental", "--confirm"],
    ] {
        command(&commit, &[&["writer", "source"], end].concat());
        publish(&commit);
        assert_eq!(readable(), none, "{end:?}");
    }
}

/// `writer serve` publishes content while its file names the rights it loaded,
/// whatever else changes in it. Once the file names others, it stops instead of
/// publishing over them, and started again it publishes with them: a reader who
/// was removed stays removed, and one who was added stays.
#[tokio::test]
#[ignore = "real CLI service and local storage; scripts/ci"]
async fn incremental_a_service_never_publishes_over_newer_rights_of_its_file_on_storage() {
    use std::sync::{Arc, atomic::AtomicBool};
    let (worker, commit, root) = fixture();
    let synced = "type='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n";
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap().replace_exactly(
            synced,
            "type='incremental-test'\npermissions='fixed'\nreaders=['grp:allow']\n",
            1,
        );
        std::fs::write(config, text).unwrap();
    }
    let service = commit.with_file_name("service.toml");
    let edit = |old: &str, new: &str| {
        let text = std::fs::read_to_string(&service).unwrap();
        std::fs::write(&service, text.replace_exactly(old, new, 1)).unwrap();
    };
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(
        &service,
        format!("{text}\n[writer.commit]\ncoalescing_timer='1s'\n"),
    )
    .unwrap();
    let reads = || {
        let fetch = json!({"source_id":"incremental","root_id":"a"});
        let answer = super::mcp::Mcp::open(&worker).call("fetch", fetch);
        answer["structuredContent"]["documents"][0]["root_id"] == "a"
    };
    let content = |epoch: u64| {
        let doc = doc("a", &format!("r{epoch}"), "fixture document 0");
        input(&root, json!({"epoch":epoch,"content":[[doc]]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
    };
    let sequence = async || {
        let content = publication(&commit).await.0.content;
        content.map_or(0, |content| content.sequence)
    };
    let published = async |after: u64| {
        wait_until_async(
            "the service publishes the content",
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(100),
            async || (sequence().await > after).then_some(()).ok_or(after),
        )
        .await;
    };
    let serve = || {
        let mut command = super::hosts::worker_command(&service);
        command.args(["writer", "serve", "--jobs", "1"]);
        super::hosts::CommitProcess::from_command(command, Arc::new(AtomicBool::new(true)))
    };
    content(1);
    publish(&service);
    assert!(reads());

    let mut epoch = 1;
    let (allow, deny) = ("readers=['grp:allow']", "readers=['grp:deny']");
    for (old, new) in [
        (allow, deny),
        (deny, allow),
        (
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:none\"]",
        ),
        (
            "stdio_readers = [\"grp:none\"]",
            "stdio_readers = [\"grp:allow\"]",
        ),
    ] {
        let mut process = serve();
        // An edit that names no right does not stop it.
        edit("coalescing_timer='1s'", "coalescing_timer='1s'\n# edited");
        epoch += 1;
        let before = sequence().await;
        content(epoch);
        published(before).await;
        assert!(process.child().try_wait().unwrap().is_none());

        edit(old, new);
        // The service may hold the lease, and may stop before this commit.
        wait_until_async(
            "the new rights are published",
            std::time::Duration::from_secs(60),
            std::time::Duration::from_millis(100),
            async || {
                let commit = super::hosts::host_command(&service)
                    .args(["writer", "commit"])
                    .output()
                    .unwrap();
                commit.status.success().then_some(()).ok_or(report(&commit))
            },
        )
        .await;
        let stopped = process.finish_bounded();
        assert!(!stopped.status.success(), "{}", report(&stopped));
        assert!(
            report(&stopped).contains("error: configuration_changed"),
            "{}",
            report(&stopped)
        );
        assert_eq!(reads(), new.contains("grp:allow"), "{new}");
        let after = publication(&commit).await.0;
        publish(&service);
        assert_eq!(publication(&commit).await.0.policy, after.policy, "{new}");
        assert_eq!(publication(&commit).await.0.identity, after.identity);
    }
}
