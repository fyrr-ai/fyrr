//! A delivery of a document "as it is served" is prepared without rows. One that
//! no longer holds when it is applied is refused, and stops no commit. Nor does
//! one revision that is delivered with several row counts. Within one read, a
//! delivery follows what the read staged before it: the last one wins (#915).
use super::*;

/// What happens to the document of a case before the commit, in order.
enum Step {
    /// One read of these changes, each a batch of its own.
    Read(Vec<Value>),
    /// A read that waits before its last change while the step runs.
    During(Vec<Value>, Box<Step>),
    Commit,
    /// The source no longer lists it, and the delete is published.
    Unlist,
    /// The source grants it to nobody and maintenance purges its text, before
    /// the content that waits is committed.
    Purge,
    /// The source grants it again.
    Grant,
    /// The namespace is copied, and the copy goes on.
    Copy,
}
use Step::{Commit, Copy, During, Grant, Purge, Read, Unlist};

fn change(mut change: Value, order: Option<i64>) -> Value {
    if let Some(order) = order {
        change["revision_order"] = json!(order);
    }
    change
}
/// The content of a read: the `n`-th batch is the `n`-th change of each document.
fn batches(logs: &[Vec<Value>]) -> Value {
    let longest = logs.iter().map(Vec::len).max().unwrap_or_default();
    (0..longest)
        .map(|n| {
            let changes = logs.iter().enumerate().filter_map(|(document, log)| {
                let mut change = log.get(n)?.clone();
                change["id"] = json!(format!("d{document}"));
                Some(change)
            });
            changes.collect::<Value>()
        })
        .collect()
}
fn permission(document: usize, revision: &str, readers: &[&str]) -> Value {
    json!({"id":format!("d{document}"),"revision":revision,"readers":readers})
}
/// The document of a case is delivered as `revision`.
fn at(revision: &str, order: impl Into<Option<i64>>) -> Value {
    change(doc("", revision, "fixture document 2"), order.into())
}
fn gone(order: impl Into<Option<i64>>) -> Value {
    change(
        json!({"id":"","delete":true,"revision":"gone"}),
        order.into(),
    )
}
/// It is delivered as `revision`, which is refused when it is applied.
fn refused(revision: &str) -> Value {
    let mut change = at(revision, None);
    change["expected_prior_revision"] = json!("never");
    change
}

/// The changes of the document of a case, from the one that is published first.
fn log(case: &Case) -> Vec<Value> {
    let mut log = vec![at("r1", case.0)];
    for step in &case.1 {
        if let Read(changes) | During(changes, _) = step {
            log.extend(changes.iter().cloned());
        }
    }
    log
}

struct Run {
    worker: PathBuf,
    commit: PathBuf,
    root: FixtureRoot,
    epoch: u64,
    /// The number of the case; its document is in the source `second` too.
    number: usize,
}
impl Run {
    /// The two sources in a namespace, `published` or before its first content.
    fn start(published: bool) -> Self {
        let setup = setup_sized(Backend::selected(), 8);
        let (worker, commit, root) = fixture_host_at(8, published, "redelivery", setup);
        add_source(&worker, "second");
        add_source(&commit, "second");
        Self {
            worker,
            commit,
            root,
            epoch: 0,
            number: 0,
        }
    }
    /// The documents of all cases are published.
    fn new(cases: &[Case]) -> Self {
        let mut run = Self::start(true);
        let logs: Vec<_> = cases.iter().map(|case| vec![log(case).remove(0)]).collect();
        run.input(json!({
            "content":batches(&logs),
            "permissions":[(0..cases.len()).map(|n| permission(n, "p1", &["grp:group"])).collect::<Vec<_>>()],
        }));
        for (source, kind) in [
            ("incremental", "content"),
            ("incremental", "permissions"),
            ("second", "content"),
        ] {
            run.sync(source, kind, false);
        }
        publish(&run.commit);
        run
    }
    /// Documents of more than one chunk are taken.
    fn long_documents(&self) {
        for config in [&self.worker, &self.commit] {
            let text = std::fs::read_to_string(config).unwrap();
            std::fs::write(config, text.replace("'64B'", "'128KiB'")).unwrap();
        }
    }
    /// The embedding of a text without spaces, by chunk.
    fn embed(&self, text: &str) {
        for chunk in text.as_bytes().chunks(16_384) {
            let chunk = std::str::from_utf8(chunk).unwrap();
            self.root.embedding.insert_both(chunk, vec![1.0; 1024]);
        }
    }
    fn document(&self) -> String {
        format!("d{}", self.number)
    }
    fn input(&mut self, mut value: Value) {
        self.epoch += 1;
        value["epoch"] = json!(self.epoch);
        input(&self.root, value);
    }
    fn sync(&self, source: &str, kind: &str, full: bool) {
        let mut args = vec![source, "--kind", kind];
        args.extend(full.then_some("--full"));
        worker_sync(&self.worker, &args);
    }
    /// The changes of the case's document, each a batch.
    fn changes(&self, changes: &[Value]) -> Value {
        let mut logs = vec![Vec::new(); self.number];
        logs.push(changes.to_vec());
        batches(&logs)
    }
    fn read(&mut self, source: &str, changes: &[Value]) {
        self.input(json!({"content":self.changes(changes)}));
        self.sync(source, "content", false);
    }
    fn permissions(&mut self, readers: &[&str]) {
        let revision = format!("p{}-{}", self.number, self.epoch);
        self.input(json!({"permissions":[[permission(self.number, &revision, readers)]]}));
        self.sync("incremental", "permissions", false);
    }
    fn step(&mut self, step: &Step, documents: usize) {
        match step {
            Read(changes) => self.read("incremental", changes),
            During(changes, step) => {
                self.input(json!({
                    "content":self.changes(changes),"pause_content_at":changes.len() - 1
                }));
                let mut sync = super::coordination::worker_command(&self.worker)
                    .args(["writer", "sync", "incremental", "--kind", "content"])
                    .spawn()
                    .unwrap();
                let paused = self.root.join("paused");
                let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
                while !paused.exists() {
                    assert!(std::time::Instant::now() < deadline, "the read never waits");
                    std::thread::sleep(std::time::Duration::from_millis(20));
                }
                self.step(step, documents);
                std::fs::remove_file(paused).unwrap();
                assert!(sync.wait().unwrap().success());
            }
            Commit => {
                publish(&self.commit);
            }
            Unlist => {
                let listed: Vec<_> = (0..documents)
                    .filter(|number| *number != self.number)
                    .map(|number| format!("d{number}"))
                    .collect();
                self.input(json!({"listing":[{"last":true,"complete":true,"roots":listed}]}));
                self.sync("incremental", "reconcile", false);
                publish(&self.commit);
            }
            Purge => {
                self.permissions(&[]);
                command(&self.commit, &["writer", "maintain"]);
            }
            Grant => self.permissions(&["grp:group"]),
            Copy => {
                let uri = fyrr_core::config::load(&self.worker)
                    .unwrap()
                    .config
                    .storage
                    .uri;
                let from = self.commit.clone();
                for config in [&mut self.worker, &mut self.commit] {
                    let text = std::fs::read_to_string(&*config).unwrap();
                    *config = config.with_file_name("copy.toml");
                    std::fs::write(&*config, text.replace(&uri, &format!("{uri}-copy"))).unwrap();
                }
                super::super::namespace_copy::copied(&from, &self.commit);
            }
        }
    }
    /// The revision of the document that is published in `source`.
    async fn served(&self, source: &str) -> Option<String> {
        let batch = source_rows(&self.worker, source).await;
        let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
        let row = roots(&batch)
            .iter()
            .position(|root| *root == self.document())?;
        Some(revisions.value(row).to_owned())
    }
    /// How many envelopes were rejected.
    async fn rejections(&self) -> usize {
        let loaded = fyrr_core::config::load(&self.worker).unwrap();
        let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        futures::StreamExt::count(store.list(Some(&root.join("rejections")))).await
    }
    /// The commit publishes the other source too.
    async fn case(&mut self, number: usize, cases: &[Case]) {
        self.number = number;
        let (published, steps, served, refuses, ..) = &cases[number];
        let mut before = self.rejections().await;
        for step in steps {
            self.step(step, cases.len());
            if matches!(step, Copy) {
                before = 0;
            }
        }
        self.read("second", &[at("r2", published.map(|order| order + 1))]);
        publish(&self.commit);
        let now = self.served("incremental").await;
        assert_eq!(now.as_deref(), *served, "case {number}");
        let second = self.served("second").await;
        assert_eq!(second.as_deref(), Some("r2"), "case {number}");
        let refused = self.rejections().await > before;
        assert_eq!(refused, *refuses, "case {number}");
    }
    /// The last change of every document is read again, then the source's whole log.
    async fn reread(&mut self, cases: &[Case]) {
        let logs: Vec<_> = cases.iter().map(log).collect();
        let last: Vec<_> = logs
            .iter()
            .map(|log| log[log.len() - 1..].to_vec())
            .collect();
        for replayed in [false, true] {
            if replayed {
                self.input(json!({"content":batches(&logs)}));
                self.sync("incremental", "content", true);
                publish(&self.commit);
            }
            self.input(json!({"content":batches(&last)}));
            self.sync("incremental", "content", false);
            publish(&self.commit);
            for (number, case) in cases.iter().enumerate() {
                self.number = number;
                let served = self.served("incremental").await;
                let expected = if replayed { case.5 } else { case.4 };
                assert_eq!(served.as_deref(), expected, "case {number}, {replayed}");
            }
            healthy(&self.commit);
        }
    }
}

/// The published order of the document, what happens to it, the revision served after
/// the commit, whether the commit refuses a delivery, and the revision served
/// once the source's last change is read again, and after a replay of its log.
type Case = (
    Option<i64>,
    Vec<Step>,
    Option<&'static str>,
    bool,
    Option<&'static str>,
    Option<&'static str>,
);

fn cases() -> Vec<Case> {
    let (r1, r2) = (Some("r1"), Some("r2"));
    let deleted = |order: Option<i64>, delete: Option<i64>, delivery: Option<i64>| {
        vec![Read(vec![
            at("r1", order),
            gone(delete),
            at("r1", delivery),
        ])]
    };
    let replaced = |order: Option<i64>, other: Option<i64>, delivery: Option<i64>| {
        vec![Read(vec![
            at("r1", order),
            at("r2", other),
            at("r1", delivery),
        ])]
    };
    vec![
        // The same read deletes it and delivers it again (#915, owner 2026-12-06: what
        // the source sent last in one read wins): it is published, with no readers until a
        // permissions read names them. The maintenance of a later case purges its text, so
        // the last change read again, as it is served, leaves it purged, and so does a
        // replay whose order is not above the one applied.
        (
            Some(5),
            deleted(Some(5), None, Some(6)),
            r1,
            false,
            None,
            None,
        ),
        (
            Some(5),
            deleted(Some(5), Some(6), Some(7)),
            r1,
            false,
            None,
            None,
        ),
        (None, deleted(None, Some(5), Some(6)), r1, false, None, None),
        (None, deleted(None, None, None), r1, false, None, r1),
        (Some(5), deleted(Some(5), None, None), r1, false, None, r1),
        // An order that is not above the applied one is skipped, whatever it claims.
        (
            Some(5),
            deleted(Some(5), None, Some(5)),
            None,
            false,
            None,
            None,
        ),
        // The same read replaces it and delivers it again: the last delivery wins (#915),
        // and a replay without an order replaces it again.
        (
            Some(5),
            replaced(Some(5), Some(6), Some(7)),
            r1,
            false,
            r1,
            r1,
        ),
        (None, replaced(None, Some(6), Some(7)), r1, false, r1, r1),
        (Some(5), replaced(Some(5), None, Some(7)), r1, false, r1, r2),
        (None, replaced(None, None, None), r1, false, r1, r1),
        (
            Some(5),
            replaced(Some(5), Some(6), Some(6)),
            r2,
            false,
            r2,
            r2,
        ),
        // A commit while the source is read publishes the delete or the other revision;
        // the read's last delivery, committed after, wins (#915). Delivered again after a
        // delete, it has no readers, and a later case's maintenance purges its text.
        (
            Some(5),
            vec![During(vec![gone(6), at("r1", 7)], Box::new(Commit))],
            r1,
            false,
            None,
            None,
        ),
        (
            Some(5),
            vec![During(vec![at("r2", 6), at("r1", 7)], Box::new(Commit))],
            r1,
            false,
            r1,
            r1,
        ),
        // A listing deletes it while it is read.
        (
            Some(5),
            vec![During(vec![at("r1", 6)], Box::new(Unlist))],
            None,
            true,
            r1,
            r1,
        ),
        // Its text is purged while the delivery waits; it stays readable by
        // nobody, or is granted again.
        (
            Some(5),
            vec![Read(vec![at("r1", 5)]), Purge],
            None,
            true,
            None,
            None,
        ),
        (
            Some(5),
            vec![Read(vec![at("r1", 5)]), Purge, Grant],
            None,
            true,
            r1,
            r1,
        ),
        (
            Some(5),
            vec![Read(vec![at("r1", 6)]), Purge, Grant],
            None,
            true,
            r1,
            r1,
        ),
        (
            None,
            vec![Read(vec![at("r1", None)]), Purge, Grant],
            None,
            true,
            r1,
            r1,
        ),
        // The change before it is refused: the document is as it was served.
        (
            Some(5),
            vec![Read(vec![refused("r2"), at("r1", 7)])],
            r1,
            true,
            r1,
            r1,
        ),
        // The change before it is refused, the one before that is not: the last delivery
        // follows the one staged before it and wins (#915).
        (
            Some(5),
            vec![Read(vec![at("r2", 6), refused("r3"), at("r1", 7)])],
            r1,
            true,
            r1,
            r1,
        ),
        // It holds: nothing is written.
        (Some(5), vec![Read(vec![at("r1", 6)])], r1, false, r1, r1),
        // It holds, and later reads of the same commit replace the document and
        // bring the revision back with rows.
        (
            Some(5),
            vec![
                Read(vec![at("r1", 6)]),
                Read(vec![at("r2", 7)]),
                Read(vec![at("r1", 8)]),
            ],
            r1,
            false,
            r1,
            r1,
        ),
        (
            None,
            vec![
                Read(vec![at("r1", None)]),
                Read(vec![at("r2", None)]),
                Read(vec![at("r1", None)]),
            ],
            r1,
            false,
            r1,
            r1,
        ),
        // So does a delivery that follows another of its read, which is no longer refused
        // (#915).
        (
            Some(5),
            vec![
                Read(vec![at("r2", 6), at("r1", 7)]),
                Read(vec![at("r2", 8)]),
                Read(vec![at("r1", 9)]),
            ],
            r1,
            false,
            r1,
            r1,
        ),
        // A copy holds what was published, not what waits, and reads from the start; the
        // read's last delivery wins (#915).
        (
            Some(5),
            vec![
                Read(vec![at("r2", 6)]),
                Copy,
                Read(vec![at("r1", 5), at("r2", 6), at("r1", 7)]),
            ],
            r1,
            false,
            r1,
            r1,
        ),
    ]
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_delivery_without_rows_that_does_not_hold_stops_no_commit_on_storage() {
    let cases = std::sync::Arc::new(cases());
    let mut failed = Vec::new();
    let mut run = Run::new(&cases);
    for number in 0..=cases.len() {
        let all = cases.clone();
        // A commit that fails would fail the cases after it too.
        run = match tokio::spawn(async move {
            if number < all.len() {
                run.case(number, &all).await;
            } else {
                run.reread(&all).await;
            }
            run
        })
        .await
        {
            Ok(run) => run,
            Err(_) => {
                failed.push(number);
                Run::new(&cases)
            }
        };
    }
    assert!(failed.is_empty(), "cases {failed:?}");
}

/// `revision` in as many rows as `texts`, each a section of its own.
fn rows_of(revision: &str, order: Option<i64>, texts: &[&str]) -> Value {
    let readers = vec![["grp:group"]; texts.len()];
    change(
        json!({"id":"","revision":revision,"texts":texts,"section_readers":readers}),
        order,
    )
}

/// The texts of `rows` that each document has, in the order of its rows.
fn texts_of(rows: &arrow_array::RecordBatch) -> std::collections::BTreeMap<String, Vec<String>> {
    use arrow_array::cast::AsArray;
    let texts = fyrr_writer::apply::strings(rows, "searchable_text").unwrap();
    let orders = rows
        .column_by_name("record_order")
        .unwrap()
        .as_primitive::<arrow_array::types::UInt64Type>();
    let mut sorted: Vec<_> = roots(rows)
        .into_iter()
        .enumerate()
        .map(|(row, root)| (root, orders.value(row), texts.value(row).to_owned()))
        .collect();
    sorted.sort();
    let mut documents = std::collections::BTreeMap::<_, Vec<_>>::new();
    for (root, _, text) in sorted {
        documents.entry(root).or_default().push(text);
    }
    documents
}

/// A source delivers one revision of a document with two row counts in one commit:
/// what is served when it is applied is not replaced, and no commit stops.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_one_revision_with_two_row_counts_stops_no_commit_on_storage() {
    let long = "x".repeat(40_000);
    let one = |revision, order| rows_of(revision, order, &["one"]);
    let two = |revision, order| rows_of(revision, order, &["first", "second"]);
    // The deliveries of a document, and the rows it is served with.
    let cases: Vec<(Vec<Value>, Vec<&str>)> = vec![
        // The revision is served already.
        (vec![one("r1", None), two("r1", None)], vec!["one"]),
        (
            vec![two("r1", None), one("r1", None)],
            vec!["first", "second"],
        ),
        (vec![one("r1", Some(5)), two("r1", Some(6))], vec!["one"]),
        // Another one, or a delete, is between: the last one is applied.
        (
            vec![one("r1", None), one("r2", None), two("r1", None)],
            vec!["first", "second"],
        ),
        (
            vec![two("r1", None), one("r2", None), one("r1", None)],
            vec!["one"],
        ),
        (
            vec![one("r1", Some(5)), one("r2", Some(6)), two("r1", Some(7))],
            vec!["first", "second"],
        ),
        (
            vec![one("r1", None), gone(None), two("r1", None)],
            vec!["first", "second"],
        ),
        // An order below the applied one is skipped.
        (
            vec![one("r1", Some(5)), one("r2", Some(7)), two("r1", Some(6))],
            vec!["one"],
        ),
        // The count of each delivery holds.
        (
            vec![two("r1", None), one("r2", None), two("r1", None)],
            vec!["first", "second"],
        ),
        // A section that is split into chunks, and one that is not.
        (
            vec![
                rows_of("r1", None, &["short"]),
                rows_of("r2", None, &["short"]),
                rows_of("r1", None, &[&long]),
            ],
            vec![],
        ),
        (
            vec![
                rows_of("r1", None, &[&long]),
                rows_of("r1", None, &["short"]),
            ],
            vec![],
        ),
    ];
    let logs: Vec<_> = cases.iter().map(|case| case.0.clone()).collect();
    // One read compares all its batches with what was before it: they need orders.
    let ordered: Vec<Vec<_>> = logs
        .iter()
        .map(|log| {
            let changes = log.iter().enumerate();
            changes
                .map(|(n, change)| {
                    let mut change = change.clone();
                    if change.get("revision_order").is_none() {
                        change["revision_order"] = json!(n);
                    }
                    change
                })
                .collect()
        })
        .collect();
    for published in [true, false] {
        let mut run = Run::start(published);
        run.long_documents();
        for text in ["one", "first", "second", "short", &long] {
            run.embed(text);
        }
        std::fs::write(run.root.join("sources/new.txt"), "fixture document 9").unwrap();
        run.sync("allowed", "content", false);
        run.input(json!({"content":batches(&ordered)}));
        run.sync("incremental", "content", false);
        // The other source reads each delivery alone.
        for batch in batches(&logs).as_array().unwrap() {
            run.input(json!({"content":[batch]}));
            run.sync("second", "content", false);
        }
        for replayed in [false, true] {
            if replayed {
                run.input(json!({"content":batches(&ordered)}));
                run.sync("incremental", "content", true);
            }
            publish(&run.commit);
            let allowed = source_roots(&run.worker, "allowed").await;
            assert!(
                allowed.iter().any(|root| root == "new.txt"),
                "another source publishes"
            );
            for source in ["incremental", "second"] {
                let served = texts_of(&source_rows(&run.worker, source).await);
                for (number, (_, texts)) in cases.iter().enumerate() {
                    let served = &served[&format!("d{number}")];
                    if texts.is_empty() {
                        assert!(served.len() > 2, "{published} {source} {number}");
                        assert_eq!(served.concat(), long, "{published} {source} {number}");
                    } else {
                        assert_eq!(served, texts, "{published} {source} {number} {replayed}");
                    }
                }
            }
            assert_eq!(run.rejections().await, 0, "nothing is refused");
        }
        healthy(&run.commit);
    }
}

/// Deliveries of two sources, drawn from a seed, and what they may publish.
struct Deliveries {
    run: Run,
    dice: Dice,
    seed: u64,
    trace: Vec<String>,
    /// The source, the document and the texts of each delivery, which are its own.
    delivered: Vec<(&'static str, String, Vec<String>)>,
    texts: u64,
}
impl Deliveries {
    fn document(&mut self) -> String {
        format!("d{}", self.dice.below(2))
    }
    /// A delivery of `id`: an upsert of up to three rows or of a long section, a
    /// delete, or one that is refused when it is applied. Half carry no order; the
    /// orders of the others rise, with some out of sequence.
    fn delivery(&mut self, source: &'static str, id: String) -> Value {
        self.texts += 1;
        let order = (self.dice.below(2) > 0).then(|| (self.texts + self.dice.below(4)) as i64);
        let mut delivery = if self.dice.below(6) == 0 {
            gone(order)
        } else {
            let revision = format!("r{}", self.dice.below(2));
            let rows = self.dice.below(4);
            let text = self.texts;
            let sections: Vec<_> = if rows == 0 {
                vec![format!("{text}-").repeat(10_000)]
            } else {
                (0..rows).map(|row| format!("{text}-{row}")).collect()
            };
            for section in &sections {
                self.run.embed(section);
            }
            let delivery = rows_of(
                &revision,
                order,
                &sections.iter().map(String::as_str).collect::<Vec<_>>(),
            );
            self.delivered.push((source, id.clone(), sections));
            delivery
        };
        if self.dice.below(8) == 0 {
            delivery["expected_prior_revision"] = json!("never");
        }
        delivery["id"] = json!(id);
        delivery
    }
    fn batches(&mut self, source: &'static str) -> Vec<Vec<Value>> {
        (0..=self.dice.below(3))
            .map(|_| {
                let mut ids: Vec<_> = (0..=self.dice.below(2)).map(|_| self.document()).collect();
                ids.sort();
                ids.dedup();
                ids.into_iter()
                    .map(|id| self.delivery(source, id))
                    .collect()
            })
            .collect()
    }
    /// The command succeeds: nothing but storage may stop it.
    fn command(&mut self, config: &Path, args: &[&str]) {
        self.trace.push(format!("{args:?}"));
        let output = super::coordination::worker_command(config)
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "seed {}: {}; trace:\n  {}",
            self.seed,
            String::from_utf8_lossy(&output.stderr),
            self.trace.join("\n  ")
        );
    }
    fn sync(&mut self, source: &str, kind: &str, full: bool) {
        let worker = self.run.worker.clone();
        let mut args = vec!["writer", "sync", source, "--kind", kind];
        args.extend(full.then_some("--full"));
        self.command(&worker, &args);
    }
    fn commit(&mut self) {
        let commit = self.run.commit.clone();
        self.command(&commit, &["writer", "commit"]);
    }
    fn input(&mut self, value: Value) {
        let mut shown = value.to_string();
        shown.truncate(600);
        self.trace.push(shown);
        self.run.input(value);
    }
    fn step(&mut self) {
        let source = ["incremental", "second"][self.dice.below(2) as usize];
        match self.dice.below(10) {
            0 | 1 => self.commit(),
            2 => {
                let id = self.document();
                let readers: Vec<_> = (0..self.dice.below(2)).map(|_| "grp:group").collect();
                let revision = format!("p{}", self.run.epoch);
                self.input(json!({"permissions":[[
                    {"id":id,"revision":revision,"readers":readers}]]}));
                self.sync(source, "permissions", false);
                if self.dice.below(2) == 0 && self.published() {
                    let commit = self.run.commit.clone();
                    self.command(&commit, &["writer", "maintain"]);
                }
            }
            3 => {
                let listed = [self.document()];
                self.input(json!({"listing":[{"last":true,"complete":true,"roots":listed}]}));
                self.sync(source, "reconcile", false);
            }
            n => {
                let batches = self.batches(source);
                self.input(json!({"content":batches}));
                self.sync(source, "content", n == 4);
            }
        }
    }
    fn published(&self) -> bool {
        command(&self.run.commit, &["writer", "status"])["content_sequence"]
            .as_u64()
            .is_some()
    }
    /// Every document is served as one delivery had it, and both sources publish.
    async fn check(&mut self) {
        let control = "control";
        self.run.embed("control");
        for source in ["incremental", "second"] {
            self.input(json!({
                "content":[[{"id":control,"revision":"control","texts":["control"]}]],
                "permissions":[[{"id":control,"revision":"control","readers":["grp:group"]}]],
            }));
            self.sync(source, "permissions", false);
            self.sync(source, "content", false);
        }
        self.commit();
        self.commit();
        for source in ["incremental", "second"] {
            let served = texts_of(&source_rows(&self.run.worker, source).await);
            let trace = self.trace.join("\n  ");
            assert_eq!(
                served.get(control),
                Some(&vec!["control".to_owned()]),
                "seed {} {source}:\n  {trace}",
                self.seed
            );
            for (id, texts) in served.iter().filter(|(id, _)| *id != control) {
                assert!(
                    self.delivered.iter().any(|(of, root, sections)| {
                        *of == source && root == id && sections.concat() == texts.concat()
                    }),
                    "seed {} {source} {id}: {texts:?}:\n  {trace}",
                    self.seed
                );
            }
        }
    }
}

/// Short schedules of deliveries of two sources, in a namespace that is published or before
/// its first content: no commit fails, and no document is served in rows of two deliveries.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_scheduled_deliveries_of_two_sources_stop_no_commit_on_storage() {
    for (published, seed) in [(true, 5), (false, 1005)] {
        let run = Run::start(published);
        run.long_documents();
        let mut schedule = Deliveries {
            run,
            dice: Dice(seed),
            seed,
            trace: Vec::new(),
            delivered: Vec::new(),
            texts: 0,
        };
        for _ in 0..6 {
            schedule.step();
        }
        schedule.check().await;
    }
}
