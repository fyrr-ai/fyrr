//! A delivery of a document "as it is served" is prepared without rows. One that
//! no longer holds when it is applied is refused, and stops no commit.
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
    /// The documents of all cases are published.
    fn new(cases: &[Case]) -> Self {
        let setup = setup_sized(Backend::selected(), 8);
        let (worker, commit, root) = fixture_host_at(8, true, "redelivery", setup);
        add_source(&worker, "second");
        add_source(&commit, "second");
        let mut run = Self {
            worker,
            commit,
            root,
            epoch: 0,
            number: 0,
        };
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
        // The same read deletes it. A replayed delete without an order is applied
        // again, and the delivery's order is not above the one applied before it.
        (
            Some(5),
            deleted(Some(5), None, Some(6)),
            None,
            true,
            r1,
            None,
        ),
        (
            Some(5),
            deleted(Some(5), Some(6), Some(7)),
            None,
            true,
            r1,
            r1,
        ),
        (None, deleted(None, Some(5), Some(6)), None, true, r1, r1),
        (None, deleted(None, None, None), None, true, r1, r1),
        (Some(5), deleted(Some(5), None, None), None, true, r1, r1),
        // An order that is not above the applied one is skipped, whatever it claims.
        (
            Some(5),
            deleted(Some(5), None, Some(5)),
            None,
            false,
            None,
            None,
        ),
        // The same read replaces it, and a replay without an order does again.
        (
            Some(5),
            replaced(Some(5), Some(6), Some(7)),
            r2,
            true,
            r1,
            r1,
        ),
        (None, replaced(None, Some(6), Some(7)), r2, true, r1, r1),
        (Some(5), replaced(Some(5), None, Some(7)), r2, true, r1, r2),
        (None, replaced(None, None, None), r2, true, r1, r1),
        (
            Some(5),
            replaced(Some(5), Some(6), Some(6)),
            r2,
            false,
            r2,
            r2,
        ),
        // A commit while the source is read publishes the delete or the other revision.
        (
            Some(5),
            vec![During(vec![gone(6), at("r1", 7)], Box::new(Commit))],
            None,
            true,
            r1,
            r1,
        ),
        (
            Some(5),
            vec![During(vec![at("r2", 6), at("r1", 7)], Box::new(Commit))],
            r2,
            true,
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
        // The change before it is refused, the one before that is not.
        (
            Some(5),
            vec![Read(vec![at("r2", 6), refused("r3"), at("r1", 7)])],
            r2,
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
        // So does a delivery that is refused.
        (
            Some(5),
            vec![
                Read(vec![at("r2", 6), at("r1", 7)]),
                Read(vec![at("r2", 8)]),
                Read(vec![at("r1", 9)]),
            ],
            r1,
            true,
            r1,
            r1,
        ),
        // A copy holds what was published, not what waits, and reads from the start.
        (
            Some(5),
            vec![
                Read(vec![at("r2", 6)]),
                Copy,
                Read(vec![at("r1", 5), at("r2", 6), at("r1", 7)]),
            ],
            r2,
            true,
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
