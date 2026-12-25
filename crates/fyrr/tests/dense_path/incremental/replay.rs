//! A delete ends the rights of its document (#510): whatever of the source's older
//! log is read again, a deleted document is readable only once a permissions read
//! newer than its delete names readers.
//!
//! Not asserted, the connector's duty: a permissions read that names a deleted
//! document with readers while an older log is replayed without an order, and
//! `permissions = "fixed"`, where the readers are the configured ones.
use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Gone {
    /// A `Delete` in the source's log.
    Log,
    /// A complete listing no longer names it.
    Listing,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Again {
    /// `writer sync --full` of the content.
    Full,
    /// `writer sync --full` of every kind; the permissions read and the listing
    /// are of the state of now and do not name the documents.
    FullAll,
    /// The first read after `writer namespace copy`.
    Copied,
    /// A refused envelope that takes the worker back before the documents.
    Refused,
    /// The content cursor is lost.
    LostCursor,
    /// The source delivers them as news: they were moved back. No replay.
    Return,
    /// The same; the permissions read of the return is published before it.
    ReturnPermissionsFirst,
}
use self::Again::*;

/// Content that states no readers.
const SYNCED: &str = "synced";
/// Content that states the readers too.
const STATED: &str = "stated";
/// A permissions read takes every reader before the delete.
const REVOKED_BEFORE: &str = "revoked-before";
/// A permissions read names the deleted document, without a reader.
const REVOKED_AFTER: &str = "revoked-after";
/// No permissions read names the document before the delete.
const NEVER_NAMED: &str = "never-named";
/// A permissions read proves it for a revision that content has not read.
const AHEAD: &str = "ahead";
/// The content has an order.
const ORDERED: &str = "ordered";
const DOCUMENTS: [&str; 6] = [
    SYNCED,
    STATED,
    REVOKED_BEFORE,
    REVOKED_AFTER,
    NEVER_NAMED,
    ORDERED,
];

fn content(id: &str, order: i64) -> Value {
    let mut change = doc(id, "r1", "fixture document 2");
    change["readers"] = match id {
        STATED => json!(["grp:group"]),
        _ => json!([]),
    };
    if id == ORDERED {
        change["revision_order"] = json!(order);
    }
    change
}
fn contents(order: i64) -> Value {
    DOCUMENTS.iter().map(|id| content(id, order)).collect()
}
fn delete(id: &str) -> Value {
    json!({"id":id,"delete":true,"revision":"gone"})
}
fn named<'a>(
    ids: impl IntoIterator<Item = &'a str>,
    revision: &str,
    readers: &[&str],
) -> Vec<Value> {
    ids.into_iter()
        .map(|id| json!({"id":id,"revision":revision,"readers":readers}))
        .collect()
}
/// The readers of the rows of `id`; `None` when it has none.
fn served(rows: &arrow_array::RecordBatch, id: &str) -> Option<Vec<String>> {
    roots(rows)
        .iter()
        .any(|root| root == id)
        .then(|| row_readers(rows, id))
}

struct Run {
    worker: PathBuf,
    commit: PathBuf,
    root: FixtureRoot,
    log: Vec<Value>,
    epoch: u64,
    /// The steps after the delete at which a document is readable.
    readable: Vec<String>,
}

impl Run {
    /// `published` or before the first content of its namespace.
    fn new(published: bool) -> Self {
        let setup = setup_sized(Backend::selected(), 8);
        let (worker, commit, root) = fixture_host_at(8, published, "replay", setup);
        Self {
            worker,
            commit,
            root,
            log: Vec::new(),
            epoch: 0,
            readable: Vec::new(),
        }
    }
    fn input(&mut self, mut value: Value) {
        self.epoch += 1;
        value["epoch"] = json!(self.epoch);
        value["content_log"] = json!(self.log);
        input(&self.root, value);
    }
    fn run(&self, kinds: &[&str], full: bool) {
        let mut args = vec!["incremental"];
        for kind in kinds {
            args.extend(["--kind", kind]);
        }
        args.extend(full.then_some("--full"));
        worker_sync(&self.worker, &args);
    }
    /// Reads what follows the content cursor, and `changes` with it.
    fn content(&mut self, changes: impl Into<Option<Value>>) {
        self.log.extend(changes.into());
        self.input(json!({}));
        self.run(&["content"], false);
    }
    fn permissions(&mut self, documents: Vec<Value>) {
        self.input(json!({"permissions":[documents]}));
        self.run(&["permissions"], false);
    }
    fn members(&mut self, users: &[&str]) {
        let users: Vec<_> = users
            .iter()
            .map(|id| {
                json!({"id":id,"email":format!("{id}@example.test"),
                    "email_verification":"verified_corporate","active":true})
            })
            .collect();
        self.input(json!({"members":[{"users":users,"groups":[]}]}));
        self.run(&["members"], false);
    }
    fn listing(&mut self, roots: &[&str]) {
        self.input(json!({"listing":[{"last":true,"complete":true,"roots":roots}]}));
        self.run(&["reconcile"], false);
    }
    fn gone(&mut self, gone: Gone, documents: &[&str]) {
        match gone {
            Gone::Log => self.content(Value::from_iter(documents.iter().map(|id| delete(id)))),
            Gone::Listing => {
                let kept: Vec<_> = ["a", "b", "y"]
                    .into_iter()
                    .chain(DOCUMENTS)
                    .filter(|id| !documents.contains(id))
                    .collect();
                self.listing(&kept);
            }
        }
    }
    /// The documents that are readable, none of which may be.
    async fn hidden(&mut self, step: &str) {
        publish(&self.commit);
        let rows = rows(&self.worker).await;
        for id in DOCUMENTS {
            if served(&rows, id).is_some_and(|readers| !readers.is_empty()) {
                self.readable.push(format!("{id} at {step}"));
            }
        }
    }
    async fn rows(&self) -> arrow_array::RecordBatch {
        rows(&self.worker).await
    }

    async fn case(&mut self, gone: Gone, again: Again) {
        self.content(json!([doc("a", "r1", "fixture document 0")]));
        self.permissions(named(["a", "b"], "p1", &["grp:group"]));
        if again == Refused {
            let mut bad = doc("y", "r1", "fixture document 1");
            bad["expected_prior_revision"] = json!("never");
            self.log.push(json!([bad]));
        }
        self.content(contents(5));
        let before = DOCUMENTS.into_iter().filter(|id| *id != NEVER_NAMED);
        self.permissions(named(before, "p1", &["grp:group"]));
        if again == Refused && gone == Gone::Log {
            // Both reads wait for one commit: the first takes the worker back.
            self.gone(gone, &DOCUMENTS);
        } else {
            publish(&self.commit);
            let rows = self.rows().await;
            for id in DOCUMENTS {
                let readers = served(&rows, id).unwrap().len();
                assert_eq!(readers, usize::from(id != NEVER_NAMED), "{id}");
            }
            self.permissions(named([REVOKED_BEFORE], "p2", &[]));
            publish(&self.commit);
            self.gone(gone, &DOCUMENTS);
        }
        publish(&self.commit);
        let rows = self.rows().await;
        for id in DOCUMENTS {
            assert_eq!(served(&rows, id), None, "{id}: the delete is published");
        }
        if again == Refused {
            self.log[1] = json!([doc("y", "r1", "fixture document 1")]);
        }
        self.permissions(named([REVOKED_AFTER], "p2", &[]));
        self.hidden("a permissions read of one without readers")
            .await;
        match again {
            Full => {
                self.input(json!({}));
                self.run(&["content"], true);
            }
            FullAll => {
                self.input(json!({
                    "permissions":[named(["a", "b"], "p1", &["grp:group"])],
                    "listing":[{"last":true,"complete":true,"roots":["a"]}],
                }));
                self.run(&["content", "permissions", "reconcile"], true);
            }
            Copied => {
                let to = super::super::namespaces::elsewhere(&self.worker, "copy", None);
                super::super::namespaces::copied(&self.worker, &to);
                self.worker.clone_from(&to);
                self.commit = to;
                self.content(None);
            }
            Refused => self.content(None),
            LostCursor => {
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
                store
                    .delete(&ns.join("cursors").join("incremental-content.json"))
                    .await
                    .unwrap();
                self.content(None);
            }
            Return => {
                self.content(contents(6));
                self.hidden("the return").await;
                // The revision a permissions read named before the delete counts again.
                self.permissions(named(DOCUMENTS, "p1", &["grp:group"]));
                publish(&self.commit);
            }
            ReturnPermissionsFirst => {
                self.permissions(named(DOCUMENTS, "p3", &["grp:group"]));
                publish(&self.commit);
                self.content(contents(6));
                publish(&self.commit);
            }
        }
        if matches!(again, Return | ReturnPermissionsFirst) {
            let rows = self.rows().await;
            for id in DOCUMENTS {
                let readers = served(&rows, id).expect(id);
                assert_eq!(readers.len(), 1, "{id}: its rights are newer");
            }
            return;
        }
        self.hidden("read 1 from the older position").await;
        // The source's schedule goes on: what is left of its log, then a listing.
        self.content(None);
        self.hidden("read 2, as scheduled").await;
        self.listing(&["a", "b", "y"]);
        self.hidden("the next listing").await;
        let rows = self.rows().await;
        for id in DOCUMENTS {
            assert_eq!(served(&rows, id), None, "{id}: deleted again");
        }
    }
}

async fn cases(gone: Gone, cases: &[Again]) {
    let mut failed = Vec::new();
    for again in cases {
        let mut run = Run::new(true);
        run.case(gone, *again).await;
        for document in run.readable {
            failed.push(format!("{gone:?} {again:?}: {document}"));
        }
    }
    assert!(failed.is_empty(), "{failed:#?}");
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_replay_after_a_delete_in_the_log_is_readable_by_nobody_on_storage() {
    cases(Gone::Log, &[Full, FullAll, Copied, Refused, LostCursor]).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_replay_after_a_delete_by_listing_is_readable_by_nobody_on_storage() {
    cases(Gone::Listing, &[Full, FullAll, Copied, Refused, LostCursor]).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_returned_document_is_readable_by_its_newer_rights_on_storage() {
    for gone in [Gone::Log, Gone::Listing] {
        cases(gone, &[Return, ReturnPermissionsFirst]).await;
    }
}

fn retention(run: &Run) -> impl Fn(u32) + use<> {
    let configs = [run.worker.clone(), run.commit.clone()].map(|path| {
        let text = std::fs::read_to_string(&path).unwrap();
        (path, text)
    });
    move |days| {
        for (path, text) in &configs {
            let text = text.replace_exactly(
                "id='incremental'",
                &format!("id='incremental'\nretention_days={days}"),
                1,
            );
            std::fs::write(path, text).unwrap();
        }
    }
}

fn document(id: &str, revision: &str, days: Option<i64>) -> Value {
    let mut change = doc(id, revision, "fixture document 2");
    change["readers"] = json!([]);
    if let Some(days) = days {
        change["updated_at"] = json!(fyrr_core::clock::now() - chrono::Duration::days(days));
    }
    change
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_expired_content_clears_prior_permissions_on_storage() {
    let mut run = Run::new(true);
    retention(&run)(30);
    let ids = ["absent", ORDERED, "published", "unseen"];
    run.content(json!([document("published", "r1", Some(0))]));
    run.permissions(named(
        ["absent", ORDERED, "published"],
        "p1",
        &["usr:fixture"],
    ));
    publish(&run.commit);
    for (revision, age, order) in [("r2", 65, 2), ("r3", 0, 3)] {
        run.content(Value::from_iter(ids.map(|id| {
            let mut change = document(id, revision, Some(age));
            if id == ORDERED {
                change["revision_order"] = json!(order);
            }
            if id == "unseen" && age == 0 {
                change["readers"] = json!(["usr:fixture"]);
            }
            change
        })));
        publish(&run.commit);
    }
    let rows = run.rows().await;
    for id in ids {
        assert_eq!(served(&rows, id), Some(vec![]), "{id}");
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_expired_content_keeps_revision_order_on_storage() {
    let mut run = Run::new(true);
    let retention = retention(&run);
    for (days, order, visible) in [
        (90, 1, true),
        (30, 2, false),
        (30, 5, false),
        (90, 4, false),
        (90, 5, false),
        (90, 6, true),
    ] {
        retention(days);
        let mut change = document(ORDERED, &format!("v{order}"), Some(65));
        change["revision_order"] = json!(order);
        run.content(json!([change]));
        run.permissions(named(
            [ORDERED],
            &format!("p{days}-{order}"),
            &["usr:fixture"],
        ));
        publish(&run.commit);
        assert_eq!(
            served(&run.rows().await, ORDERED).is_some(),
            visible,
            "v{order}"
        );
    }
}

#[test]
#[ignore = "real CLI and local storage; scripts/ci"]
fn incremental_expired_first_sync_publishes_an_empty_namespace_on_storage() {
    let (config, root) = setup_sized(Backend::selected(), 1);
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "[sources.scope]",
        "retention_days = 1\n[sources.settings]\nmetadata = true\n[sources.scope]",
        2,
    );
    std::fs::write(&config, text).unwrap();
    std::fs::File::open(root.join("sources/0.txt"))
        .unwrap()
        .set_modified((fyrr_core::clock::now() - chrono::Duration::days(2)).into())
        .unwrap();
    success(&config, &["writer", "namespace", "create"]);
    worker_sync(&config, &["allowed", "--kind", "content"]);
    publish(&config);
    success(&config, &["reader", "check"]);
    assert_eq!(
        success(&config, &["reader", "search", "fixture query"])["hits"],
        json!([])
    );
}

/// A shorter retention period also applies to roots still listed by the source.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_expires_unchanged_documents_on_storage() {
    let mut run = Run::new(true);
    let retention = retention(&run);
    retention(90);
    let all = ["delivered", "new", "old", "undated"];
    run.content(json!([
        document("old", "r1", Some(60)),
        document("delivered", "r1", Some(60)),
        document("new", "r1", Some(1)),
        document("undated", "r1", None)
    ]));
    run.permissions(named(all, "p1", &["usr:fixture"]));
    run.members(&["fixture"]);
    publish(&run.commit);
    let search = |worker: &Path| {
        let result = super::super::mcp::Mcp::open(worker).call(
            "search",
            json!({"order":"updated_at","sources":["incremental"]}),
        );
        let mut ids: Vec<_> = result["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .map(|hit| hit["root_id"].as_str().unwrap().to_owned())
            .collect();
        ids.sort();
        ids
    };
    retention(30);
    run.input(json!({"listing":[{"last":true,"complete":false,"roots":[]}]}));
    run.run(&["reconcile"], false);
    publish(&run.commit);
    assert_eq!(search(&run.worker), all);

    run.listing(&all);
    // This delivery of the served revision leaves the old timestamp in storage.
    run.content(json!([document("delivered", "r1", None)]));
    let expired = publish(&run.commit);
    assert_eq!(search(&run.worker), ["delivered", "new", "undated"]);

    // A snapshot provider offers the missing document again on every scan.
    let (commit, requests, _guard) = observed(&run.commit);
    for _ in 0..2 {
        run.content(json!([document("old", "r1", Some(60))]));
        assert_eq!(publish(&commit), expired);
        assert!(!requests.lock().unwrap().iter().any(|r| writes_storage(r)));
    }

    run.content(json!([document("old", "r2", Some(0))]));
    run.permissions(named(["old"], "p2", &["usr:fixture"]));
    publish(&run.commit);
    assert_eq!(search(&run.worker), all);

    // A one-row group still removes a missing root before a listed
    // document that can now expire. Resume after the first publication.
    one_row_groups(&run.commit);
    run.listing(&["delivered"]);
    killed_commit(&run.commit, "/head.json ").await;
    let first = search(&run.worker);
    assert_eq!(first.len(), 3);
    assert!(first.iter().any(|id| id == "delivered"));
    publish(&run.commit);
    assert!(search(&run.worker).is_empty());
}

/// The delete ends what is published with it and what a permissions read said of
/// the deleted document before another delete, and the mark of a purge.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_delete_ends_the_rights_published_before_it_on_storage() {
    /// Its text is purged before its delete.
    const PURGED: &str = REVOKED_BEFORE;
    for gone in [Gone::Log, Gone::Listing] {
        let mut run = Run::new(true);
        run.content(contents(5));
        run.permissions(named(DOCUMENTS, "p1", &["grp:group"]));
        publish(&run.commit);
        run.permissions(named([PURGED], "p2", &[]));
        publish(&run.commit);
        command(&run.commit, &["writer", "maintain"]);
        assert_eq!(
            served(&run.rows().await, PURGED),
            None,
            "its text is purged"
        );
        // Its marker holds the grant; the document does not come back.
        run.permissions(named([PURGED], "p3", &["grp:group"]));
        publish(&run.commit);
        // A permissions read and the delete wait for one commit.
        run.permissions(named([SYNCED, STATED], "p3", &["grp:group"]));
        run.gone(gone, &DOCUMENTS);
        publish(&run.commit);
        // A marker that holds readers, as one written before deletes ended the
        // rights: the next delete ends them.
        run.permissions(named([NEVER_NAMED], "p4", &["grp:group"]));
        publish(&run.commit);
        run.content(json!([delete(NEVER_NAMED)]));
        publish(&run.commit);
        run.content(contents(6));
        run.hidden("the return").await;
        let rows = run.rows().await;
        for id in DOCUMENTS {
            assert_eq!(served(&rows, id), Some(Vec::new()), "{gone:?} {id}");
        }
        assert!(run.readable.is_empty(), "{:#?}", run.readable);
        run.permissions(named(DOCUMENTS, "p5", &["grp:group"]));
        publish(&run.commit);
        let rows = run.rows().await;
        for id in DOCUMENTS {
            assert_eq!(served(&rows, id).unwrap().len(), 1, "{gone:?} {id}");
        }
    }
}

/// A delete before the first publication leaves no rights either: none of a
/// permissions read published with it, and none that content states later.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_delete_in_the_first_publication_ends_the_rights_on_storage() {
    let mut run = Run::new(false);
    drop_other_sources(&run.worker).await;
    run.content(json!([
        doc("a", "r1", "fixture document 0"),
        delete(SYNCED),
        delete(STATED)
    ]));
    run.permissions(named(["a", SYNCED], "p1", &["grp:group"]));
    run.members(&["u"]);
    publish(&run.commit);
    let rows = run.rows().await;
    assert_eq!(roots(&rows), ["a"]);
    assert_eq!(row_readers(&rows, "a").len(), 1);
    run.content(json!([content(SYNCED, 5), content(STATED, 5)]));
    run.hidden("the return").await;
    assert!(run.readable.is_empty(), "{:#?}", run.readable);
    let rows = run.rows().await;
    for id in [SYNCED, STATED] {
        assert_eq!(served(&rows, id), Some(Vec::new()), "{id}");
    }
    run.permissions(named([SYNCED, STATED], "p1", &["grp:group"]));
    publish(&run.commit);
    let rows = run.rows().await;
    for id in [SYNCED, STATED] {
        assert_eq!(served(&rows, id).unwrap().len(), 1, "{id}");
    }
}

/// Of two listings that wait only the newest deletes: the rights of a document
/// that it names stay.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_superseded_listing_ends_no_rights_on_storage() {
    let mut run = Run::new(true);
    run.content(contents(5));
    run.permissions(named(DOCUMENTS, "p1", &["grp:group"]));
    publish(&run.commit);
    run.listing(&[]);
    run.listing(&[SYNCED]);
    publish(&run.commit);
    let rows = run.rows().await;
    assert_eq!(roots(&rows), [SYNCED]);
    assert_eq!(row_readers(&rows, SYNCED).len(), 1);
}

/// The tools that give the subject of `config` the document.
fn found(config: &Path) -> Vec<&'static str> {
    let mut client = super::super::mcp::Mcp::open(config);
    let filter = json!({"field":"team","op":"eq","value":"core"});
    let mut found = Vec::new();
    for (tool, name, arguments) in [
        (
            "query",
            "search",
            json!({"query":"fixture document 2","limit":20}),
        ),
        (
            "filtered query",
            "search",
            json!({"query":"fixture document 2","limit":20,"filter":filter}),
        ),
        (
            "list",
            "search",
            json!({"order":"updated_at","output":"metadata","filter":filter}),
        ),
        (
            "fetch",
            "fetch",
            json!({"source_id":"incremental","root_id":"c"}),
        ),
        ("list_filters", "list_filters", json!({})),
    ] {
        let answer = client.call(name, arguments);
        if name == "search" {
            assert!(answer["structuredContent"]["hits"].is_array(), "{answer}");
        }
        let content = answer["structuredContent"].to_string();
        if content.contains("\"root_id\":\"c\"") || content.contains("the author of c") {
            found.push(tool);
        }
    }
    found
}

/// Who read the document before its delete reads it nowhere after its return,
/// neither before the permissions read that names its new reader nor after it.
/// The mirrors of both readers hold it from before the delete.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_returned_document_is_not_served_to_its_old_readers_on_storage() {
    const EVERYWHERE: [&str; 5] = ["query", "filtered query", "list", "fetch", "list_filters"];
    for gone in [Gone::Log, Gone::Listing] {
        let mut run = Run::new(true);
        let other = run.worker.with_file_name("other.toml");
        let text = std::fs::read_to_string(&run.worker).unwrap();
        let text = text.replace_exactly("fixture@example.test", "other@example.test", 1);
        std::fs::write(&other, text).unwrap();
        let mut document = doc("c", "r1", "fixture document 2");
        document["readers"] = json!([]);
        document["team"] = json!("core");
        document["author"] = json!("the author of c");
        run.content(json!([document]));
        run.permissions(named(["c"], "p1", &["usr:fixture"]));
        run.members(&["fixture", "other"]);
        publish(&run.commit);
        assert_eq!(found(&run.worker), EVERYWHERE, "{gone:?}");
        assert!(found(&other).is_empty(), "{gone:?}");
        match gone {
            Gone::Log => run.content(json!([delete("c")])),
            Gone::Listing => run.listing(&[]),
        }
        publish(&run.commit);
        assert!(found(&run.worker).is_empty(), "{gone:?}");
        // The reader is taken while the document is gone: no read names it then.
        run.content(json!([document]));
        publish(&run.commit);
        assert_eq!(served(&run.rows().await, "c"), Some(Vec::new()), "{gone:?}");
        assert!(found(&run.worker).is_empty(), "{gone:?}");
        assert!(found(&other).is_empty(), "{gone:?}");
        run.permissions(named(["c"], "p2", &["usr:other"]));
        publish(&run.commit);
        assert!(found(&run.worker).is_empty(), "{gone:?}");
        assert_eq!(found(&other), EVERYWHERE, "{gone:?}");
    }
}

/// Maintenance leaves the text of a returned document that waits for its rights, as of a
/// new one. It takes that of a document that nobody may read: once it is granted, a read
/// from the start serves it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintenance_purges_no_document_that_waits_for_its_rights_on_storage() {
    // The source cursor counts logical changes. After loss the same changes
    // may have new envelope IDs, so match the manifest to the confirmed ID.
    async fn commit_observed(run: &Run, trace: &mut Vec<Value>) {
        let cursor = cursor_of(&run.worker, SyncKind::Content).await;
        let position = cursor.cursor.unwrap().parse::<u64>().unwrap();
        let last = cursor.last.unwrap();
        let log: std::collections::BTreeMap<_, _> = envelopes(&run.worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Content)
            .map(|e| (e.envelope_id, e.cursor.end.parse::<u64>().unwrap()))
            .collect();
        let durable: BTreeSet<_> = log.values().copied().collect();
        trace.push(json!({"action":"Prepare","state":{"log":durable}}));
        trace.push(json!({"action":"Confirm","state":{"cursor":position}}));
        assert_eq!(log[&last.id], position);
        publish(&run.commit);
        let manifest = publication(&run.commit).await.1;
        let mark = &manifest.chains["incremental"][&SyncKind::Content];
        let readers = served(&run.rows().await, SYNCED);
        trace.push(json!({"action":"Commit","state":{
            "mark":log[&mark.id],
            "visible":readers.is_some_and(|r| !r.is_empty()),
        }}));
        assert_eq!(*mark, last);
    }
    let mut run = Run::new(true);
    let mut trace = vec![];
    run.content(json!([content(SYNCED, 5)]));
    run.permissions(named([SYNCED], "p1", &["grp:group"]));
    commit_observed(&run, &mut trace).await;
    run.gone(Gone::Log, &[SYNCED]);
    commit_observed(&run, &mut trace).await;
    lose_content_cursor(&run.worker).await;
    trace.push(json!({"action":"LoseCursor"}));
    // The new ones require a proof, as the content of a scan does.
    let scanned = |id| {
        let mut change = content(id, 5);
        change["permission_revision"] = json!("fyrr:require-proof:v1");
        change["texts"] = json!(vec!["fixture document 2"; 32]);
        // Each section needs a location of its own, which the provider gives with these.
        change["section_readers"] = json!(vec![false; 32]);
        change
    };
    run.content(json!([
        content(SYNCED, 5),
        scanned(NEVER_NAMED),
        scanned(AHEAD)
    ]));
    trace.push(json!({"action":"Recover"}));
    commit_observed(&run, &mut trace).await;
    record_trace("SyncReplay", json!(trace));
    run.permissions(named([AHEAD], "fyrr:proof:v1:r2:acl", &["grp:group"]));
    publish(&run.commit);
    command(&run.commit, &["writer", "maintain"]);
    // Over 64 rows that nobody may read warn, if they do not wait.
    assert_eq!(
        command(&run.commit, &["writer", "status"])["warnings"],
        json!([])
    );
    let mut rights = named([SYNCED], "p2", &[]);
    rights.extend(named(
        [NEVER_NAMED, AHEAD],
        "fyrr:proof:v1:r1:acl",
        &["grp:group"],
    ));
    run.permissions(rights);
    publish(&run.commit);
    let rows = run.rows().await;
    assert_eq!(served(&rows, SYNCED), Some(Vec::new()));
    for id in [NEVER_NAMED, AHEAD] {
        assert_eq!(served(&rows, id).unwrap().len(), 1, "{id}");
    }
    command(&run.commit, &["writer", "maintain"]);
    // Permission scans need the purged revision for reauthorization. The
    // content lookup must still miss, so the provider refetches the text.
    run.input(json!({
        "record_revisions":[SYNCED],
        "permissions":[named([SYNCED], "p1", &["grp:group"])]
    }));
    run.run(&["permissions"], false);
    let seen: Value =
        serde_json::from_slice(&std::fs::read(run.root.join("revisions-seen.json")).unwrap())
            .unwrap();
    assert_eq!(seen["lookup"], json!({}));
    let next = seen["next"].as_array().unwrap();
    assert!(next.contains(&json!([SYNCED, "r1"])), "{next:?}");
    publish(&run.commit);
    assert_eq!(served(&run.rows().await, SYNCED), None);
    run.log = vec![json!([content(SYNCED, 5)])];
    run.input(json!({}));
    run.run(&["content"], true);
    publish(&run.commit);
    assert_eq!(served(&run.rows().await, SYNCED).unwrap().len(), 1);
}

/// `SYNCED` and `STATED` are purged and their markers hold a reader.
async fn purged() -> Run {
    const BOTH: [&str; 2] = [SYNCED, STATED];
    let mut run = Run::new(true);
    run.content(json!([content(SYNCED, 5), content(STATED, 5)]));
    run.permissions(named(BOTH, "p1", &["grp:group"]));
    publish(&run.commit);
    run.permissions(named(BOTH, "p2", &[]));
    publish(&run.commit);
    for id in BOTH {
        assert_eq!(served(&run.rows().await, id), Some(Vec::new()), "{id}");
    }
    command(&run.commit, &["writer", "maintain"]);
    run.permissions(named(BOTH, "p3", &["grp:group"]));
    publish(&run.commit);
    assert!(
        roots(&run.rows().await).is_empty(),
        "granted, not read again"
    );
    run
}

/// A delete of a document whose text is purged ends the rights its marker holds,
/// also by a listing, and the marker is as that of any deleted document.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purged_document_that_is_gone_returns_hidden_on_storage() {
    for (gone, again) in [
        (Gone::Log, Return),
        (Gone::Listing, Return),
        (Gone::Listing, Full),
        (Gone::Listing, Copied),
    ] {
        let mut run = purged().await;
        let case = format!("{gone:?} {again:?}");
        run.gone(gone, &[SYNCED]);
        publish(&run.commit);
        // Maintenance and the next listing leave the marker of a deleted document.
        command(&run.commit, &["writer", "maintain"]);
        run.gone(Gone::Listing, &[SYNCED]);
        publish(&run.commit);
        command(&run.commit, &["writer", "verify"]);
        match again {
            Return => run.content(json!([content(SYNCED, 7), content(STATED, 7)])),
            Full => {
                run.input(json!({}));
                run.run(&["content"], true);
            }
            Copied => {
                let to = super::super::namespaces::elsewhere(&run.worker, "copy", None);
                super::super::namespaces::copied(&run.worker, &to);
                run.worker.clone_from(&to);
                run.commit = to;
                run.content(None);
            }
            other => unreachable!("{other:?}"),
        }
        publish(&run.commit);
        let rows = run.rows().await;
        assert_eq!(served(&rows, SYNCED), Some(Vec::new()), "{case}");
        // The listing names this one: the rights that its marker holds count.
        assert_eq!(served(&rows, STATED).unwrap().len(), 1, "{case}");
        run.permissions(named([SYNCED], "p3", &["grp:group"]));
        publish(&run.commit);
        let rows = run.rows().await;
        assert_eq!(served(&rows, SYNCED).unwrap().len(), 1, "{case}");
        command(&run.commit, &["writer", "verify"]);
    }
    // A purge of the source takes the marker too.
    let mut run = purged().await;
    run.gone(Gone::Listing, &[SYNCED]);
    publish(&run.commit);
    let markers = fyrr_writer::apply::state_source("incremental");
    assert_eq!(source_rows(&run.worker, &markers).await.num_rows(), 2);
    command(
        &run.commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(source_rows(&run.worker, &markers).await.num_rows(), 0);
}

/// A permissions read that names a document before its first content is no purged
/// document: a listing without it leaves its readers.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_ends_no_rights_of_a_document_not_read_yet_on_storage() {
    let mut run = Run::new(true);
    run.content(json!([doc("a", "r1", "fixture document 0")]));
    run.permissions(named(["a", SYNCED], "p1", &["grp:group"]));
    publish(&run.commit);
    run.listing(&["a"]);
    publish(&run.commit);
    run.content(json!([content(SYNCED, 5)]));
    publish(&run.commit);
    assert_eq!(served(&run.rows().await, SYNCED).unwrap().len(), 1);
}

/// A listing ends the rights of purged documents in its bounded steps, and not of
/// one that newer content followed after the listing was read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_ends_the_rights_of_purged_documents_in_steps_on_storage() {
    use crate::dense_path::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    const GONE: [&str; 3] = [SYNCED, STATED, REVOKED_AFTER];
    const NEWER: &str = REVOKED_BEFORE;
    let mut run = Run::new(true);
    run.content(GONE.iter().map(|id| content(id, 5)).collect::<Value>());
    run.permissions(named(GONE, "p1", &["grp:group"]));
    publish(&run.commit);
    run.permissions(named(GONE, "p2", &[]));
    publish(&run.commit);
    command(&run.commit, &["writer", "maintain"]);
    run.permissions(named(GONE, "p3", &["grp:group"]));
    run.content(json!([content(NEWER, 5)]));
    publish(&run.commit);
    run.permissions(named([NEWER], "p2", &[]));
    publish(&run.commit);
    command(&run.commit, &["writer", "maintain"]);
    assert!(roots(&run.rows().await).is_empty(), "purged");
    let text = std::fs::read_to_string(&run.commit).unwrap();
    let bounds = "# fyrr-test-group-rows = 2\n[reader]";
    std::fs::write(&run.commit, text.replace_exactly("[reader]", bounds, 1)).unwrap();
    // Content and its rights are published while the listing is read.
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/envelopes/")
    });
    let (endpoint, proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    run.input(json!({"listing":[{"last":true,"complete":true,"roots":[]}]}));
    let reading = proxied(&run.worker, &endpoint);
    let listing = std::thread::spawn(move || {
        worker_sync(&reading, &["incremental", "--kind", "reconcile"]);
    });
    gate.entered();
    let mut change = content(NEWER, 6);
    change["revision"] = json!("r2");
    run.content(json!([change]));
    publish(&run.commit);
    run.permissions(named([NEWER], "p1", &["grp:group"]));
    publish(&run.commit);
    assert!(roots(&run.rows().await).is_empty(), "purged");
    gate.release();
    listing.join().unwrap();
    drop((gate, proxy));
    publish(&run.commit);
    std::fs::write(&run.commit, text).unwrap();
    let mut change = content(NEWER, 7);
    change["revision"] = json!("r3");
    run.content(json!([change]));
    run.content(GONE.iter().map(|id| content(id, 6)).collect::<Value>());
    publish(&run.commit);
    let rows = run.rows().await;
    for id in GONE {
        assert_eq!(served(&rows, id), Some(Vec::new()), "{id}");
    }
    assert_eq!(served(&rows, NEWER).unwrap().len(), 1);
}

/// A listing bounds what it deletes by the marker that stays, not by the rights
/// the document held: one named by as many containers as a permissions read
/// carries ends with the smallest bounds, live or purged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_ends_the_rights_of_many_containers_on_storage() {
    for purged in [false, true] {
        let mut run = Run::new(true);
        run.content(json!([content(SYNCED, 5)]));
        run.permissions(named([SYNCED], "p1", &["grp:group"]));
        publish(&run.commit);
        if purged {
            run.permissions(named([SYNCED], "p2", &[]));
            publish(&run.commit);
            command(&run.commit, &["writer", "maintain"]);
        }
        let containers: Vec<String> = (0..16_384).map(|i| format!("c{i}")).collect();
        run.permissions(vec![
            json!({"id":SYNCED,"revision":"p3","readers":[],"containers":containers}),
        ]);
        let text = std::fs::read_to_string(&run.commit).unwrap();
        let bounds = "[writer]\ndocument_max_bytes='64KiB'\n[writer.commit]\ngroup_max_bytes='1MiB'\n[reader]";
        std::fs::write(&run.commit, text.replace_exactly("[reader]", bounds, 1)).unwrap();
        publish(&run.commit);
        run.listing(&[]);
        publish(&run.commit);
        assert!(
            source_roots(&run.worker, "incremental").await.is_empty(),
            "purged {purged}"
        );
    }
}

/// A grant may arrive on either side of the replacement it authorizes.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_scan_grants_match_the_served_revision_on_storage() {
    let mut run = Run::new(true);
    let mut trace = Vec::new();
    for (action, revision, expected) in [
        ("Content", 1, false),
        ("Authorize", 1, true),
        ("Content", 2, false),
        ("Authorize", 1, false),
        ("Authorize", 2, true),
        ("Authorize", 0, false),
        ("Maintain", 0, false),
        ("Authorize", 2, false),
        ("Content", 1, false),
        ("Content", 2, false),
        ("Authorize", 1, false),
        ("Content", 1, true),
    ] {
        let mut state = if action == "Content" {
            let mut change = content(SYNCED, 0);
            change["revision"] = json!(format!("r{revision}"));
            change["permission_revision"] = json!("fyrr:require-proof:v1");
            run.content(json!([change]));
            json!({})
        } else if action == "Maintain" {
            command(&run.commit, &["writer", "maintain"]);
            json!({})
        } else {
            let readers: &[&str] = if revision == 0 { &[] } else { &["grp:group"] };
            let key = format!("fyrr:proof:v1:r{revision}:acl");
            run.permissions(named([SYNCED], &key, readers));
            json!({"proof":revision})
        };
        if action != "Maintain" {
            publish(&run.commit);
        }
        let readers = served(&run.rows().await, SYNCED);
        if action == "Maintain" {
            assert!(readers.is_none());
            state["served"] = json!(0);
        } else if action == "Content" {
            let field = if readers.is_some() {
                "served"
            } else {
                "purged"
            };
            state[field] = json!(revision);
        }
        let visible = readers.is_some_and(|tokens| !tokens.is_empty());
        assert_eq!(visible, expected, "{action} {revision}");
        state["visible"] = json!(visible);
        trace.push(json!({"action":action,"state":state}));
    }
    record_trace("VerifiedAccess", json!(trace));
}
