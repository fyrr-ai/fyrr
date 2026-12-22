//! Maintenance runs in turns: a write waits behind at most one step of it.
use super::super::boundary::{BoundaryHook, ProxyGuard, proxy_at_boundary};
use super::super::hosts::CommitProcess;
use super::super::write_service::{
    WRITE_KEY, Writer, configure, enqueued, held_lease, objects, vector,
};
use super::*;
use futures::TryStreamExt;
use fyrr_core::publication::ContentManifest;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, AtomicUsize};

const NAMESPACE: &str = "dense-fixture";
/// How long a process that waits for a lease is left before it gets it.
const TURN: Duration = Duration::from_secs(10);
const ROWS: usize = 6 * 3;
pub(super) const LIMIT: Duration = Duration::from_secs(120);

fn row(id: &str) -> Value {
    json!({"upserts": [{"id": id, "text": id, "vector": vector(id.len(), 1024)}]})
}

/// A namespace never maintained, of six fragments with a deletion each, and its writer's address.
/// `pending` is the sequence of the next publication.
struct Fixture {
    config: PathBuf,
    root: FixtureRoot,
    address: std::net::SocketAddr,
    pending: u64,
}
impl Fixture {
    async fn new() -> Self {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(
            &config,
            text.clone() + "[writer.serve]\nmaintenance=false\n",
        )
        .unwrap();
        let writer = Writer::start(&config, &root, address).await;
        for t in 0..6 {
            let rows: Vec<_> = (0..3)
                .map(|n| json!({"id": format!("t{t}-{n}"), "text": "row", "vector": vector(3 * t + n, 1024)}))
                .collect();
            post(&writer, &json!({ "upserts": rows })).await;
        }
        for t in 0..6 {
            post(&writer, &json!({"deletes": [format!("t{t}-1")]})).await;
        }
        drop(writer);
        std::fs::write(&config, text).unwrap();
        let pending = publication(&config).await.1.sequence + 1;
        Self {
            config,
            root,
            address,
            pending,
        }
    }

    /// A namespace never maintained, of `rows` single-row publications, which leave every index
    /// with as many segments. Its writer maintains at a timer of one second.
    async fn single(rows: usize) -> Self {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        let text = std::fs::read_to_string(&config).unwrap();
        let unmaintained = text.clone() + "[writer.serve]\nmaintenance=false\n";
        std::fs::write(&config, unmaintained).unwrap();
        let writer = Writer::start(&config, &root, address).await;
        for n in 0..rows {
            let upsert = json!({"id": format!("s{n}"), "text": "row", "vector": vector(n, 1024)});
            post(&writer, &json!({ "upserts": [upsert] })).await;
        }
        drop(writer);
        let text = text.replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
        std::fs::write(&config, text).unwrap();
        let pending = publication(&config).await.1.sequence + 1;
        Self {
            config,
            root,
            address,
            pending,
        }
    }

    /// Its writer, which maintains, with what it does to storage seen by `watch`.
    async fn serve(&self, watch: &Arc<Watch>) -> (ProxyGuard, Writer) {
        self.serve_with(watch, &[]).await
    }

    /// `serve`, with `env`.
    async fn serve_with(&self, watch: &Arc<Watch>, env: &[(&str, &str)]) -> (ProxyGuard, Writer) {
        let (proxied, guard) = watch.proxied(&self.config);
        let writer = Writer::start_with(&proxied, &self.root, self.address, env).await;
        (guard, writer)
    }

    fn configure(&self, from: &str, to: &str) {
        let text = std::fs::read_to_string(&self.config).unwrap();
        std::fs::write(&self.config, text.replace_exactly(from, to, 1)).unwrap();
    }

    /// The publication of `sequence`, however many came after it.
    async fn publication(&self, sequence: u64) -> ContentManifest {
        let mut history = history(&self.config).await;
        history.retain(|manifest| manifest.sequence == sequence);
        history.pop().unwrap()
    }

    async fn completed(&self) {
        wait_until_async(
            "the maintenance run completes",
            LIMIT,
            Duration::from_millis(100),
            async || {
                let completed = publication(&self.config).await.1.maintenance_completed_at;
                completed.map(drop).ok_or_else(|| self.log())
            },
        )
        .await;
        let shape = fragments(&self.config).await;
        assert!(shape.iter().all(|(_, deleted)| !deleted), "{shape:?}");
    }

    /// Every row of the fixture is there once, and so is each of `written`.
    async fn intact(&self, written: &[&str]) {
        let dataset = served(&self.config).await;
        let count = async |filter: &str| dataset.count_rows(Some(filter.to_owned())).await.unwrap();
        let live = "root_id LIKE 't%' AND source_id NOT LIKE '__fyrr_state_%'";
        assert_eq!(count(live).await, ROWS - 6);
        for id in written {
            assert_eq!(count(&format!("root_id = '{id}'")).await, 1, "{id}");
        }
        assert_eq!(
            command(&self.config, &["writer", "verify"])["verified"],
            true
        );
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.root.join("service.stderr")).unwrap_or_default()
    }

    async fn logged(&self, line: &str, count: usize) {
        wait_until_async(
            &format!("the service logs {line} {count} times"),
            LIMIT,
            Duration::from_millis(20),
            async || {
                let log = self.log();
                (log.matches(line).count() >= count)
                    .then_some(())
                    .ok_or(log)
            },
        )
        .await
    }
}

async fn post(writer: &Writer, body: &Value) {
    let (status, answer) = writer.post(WRITE_KEY, NAMESPACE, body).await;
    assert_eq!(status, 200, "{answer}");
}

/// The publications, the oldest first.
pub(super) async fn history(config: &Path) -> Vec<ContentManifest> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let head = publication(config).await.0.content.unwrap();
    let mut history: Vec<_> = fyrr_storage::manifest_chain(store, root, Some(head.manifest))
        .try_collect()
        .await
        .unwrap();
    history.reverse();
    history
}

pub(super) fn until(flag: &AtomicBool) {
    let began = Instant::now();
    while !flag.load(Ordering::SeqCst) && began.elapsed() < LIMIT {
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub(super) async fn reached(flag: &AtomicBool) {
    wait_until_async(
        "the writer gets there",
        LIMIT,
        Duration::from_millis(5),
        async || flag.load(Ordering::SeqCst).then_some(()).ok_or("not there"),
    )
    .await
}

type Before = dyn Fn(&Watch, &str) + Send + Sync;

/// What a writer does to storage. It holds the first step of maintenance after publication `after`
/// of the namespace until `go`.
struct Watch {
    /// The namespace and sequence of each publication, in the order they were served.
    served: Mutex<Vec<(String, u64)>>,
    after: AtomicU64,
    held: AtomicBool,
    go: Arc<AtomicBool>,
    /// The writer waits for the answer of the release of its lease after this publication, between
    /// two turns, until `resume`.
    stop: AtomicU64,
    stopped: AtomicBool,
    resume: AtomicBool,
    /// Fails the answer of the first publication after `after`.
    lose: AtomicBool,
    /// Called before each request.
    also: Box<Before>,
}
impl Watch {
    fn new(after: u64) -> Arc<Self> {
        Self::also(after, |_, _| {})
    }

    fn also(after: u64, also: impl Fn(&Watch, &str) + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            served: Mutex::default(),
            after: AtomicU64::new(after),
            held: AtomicBool::new(false),
            go: Arc::new(AtomicBool::new(false)),
            stop: AtomicU64::new(u64::MAX),
            stopped: AtomicBool::new(false),
            resume: AtomicBool::new(false),
            lose: AtomicBool::new(false),
            also: Box::new(also),
        })
    }

    fn served(&self, namespace: &str) -> u64 {
        let served = self.served.lock().unwrap();
        let of = served.iter().rev().find(|(name, _)| name == namespace);
        of.map_or(0, |(_, sequence)| *sequence)
    }

    fn proxied(self: &Arc<Self>, config: &Path) -> (PathBuf, ProxyGuard) {
        let watch = self.clone();
        let hook: BoundaryHook = Arc::new(move |request, body, after| {
            if !after {
                (watch.also)(&watch, request);
            }
            if !request.starts_with("PUT ") {
                return false;
            }
            if request.contains("/head.json") {
                let head: Value = serde_json::from_slice(body).unwrap_or_default();
                let (name, sequence) = (&head["namespace"], &head["content"]["sequence"]);
                let (Some(name), Some(sequence)) = (name.as_str(), sequence.as_u64()) else {
                    return false;
                };
                let new = watch.served(name) != sequence;
                if after && new {
                    let mut served = watch.served.lock().unwrap();
                    served.push((name.to_owned(), sequence));
                }
                let free = head["lease"]["expires_at"].as_str();
                if after
                    && name == NAMESPACE
                    && sequence >= watch.stop.load(Ordering::SeqCst)
                    && free.is_some_and(|at| at.starts_with("1970"))
                    && !watch.stopped.swap(true, Ordering::SeqCst)
                {
                    until(&watch.resume);
                }
                return after
                    && new
                    && name == NAMESPACE
                    && sequence > watch.after.load(Ordering::SeqCst)
                    && watch.lose.swap(false, Ordering::SeqCst);
            }
            if after {
                return false;
            }
            let step = request.contains(&format!("/{NAMESPACE}/"))
                && (request.contains("/data/") || request.contains("/_indices/"));
            if step
                && watch.served(NAMESPACE) >= watch.after.load(Ordering::SeqCst)
                && !watch.held.swap(true, Ordering::SeqCst)
            {
                until(&watch.go);
            }
            false
        });
        let (endpoint, mut guard) = proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            hook,
        );
        guard.resume = self.go.clone();
        (proxied(config, &endpoint), guard)
    }

    async fn held(&self) {
        reached(&self.held).await;
    }

    fn go(&self) {
        self.go.store(true, Ordering::SeqCst);
    }
}

/// A write to the namespace in maintenance is the publication after the step that it found, and
/// the run goes on to its end after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_to_its_namespace_pass_after_one_step_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    let first = fixture.pending;
    let watch = Watch::new(first);
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &row("w0")).await;
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w1");
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, NAMESPACE, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        watch.go();
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    let rows = async |sequence| fixture.publication(sequence).await.stats.rows;
    // The step, and then the write.
    assert_eq!(rows(first + 1).await, rows(first).await);
    assert_eq!(rows(first + 2).await, rows(first + 1).await + 1);
    let written = fixture.publication(first + 2).await;
    assert_eq!(written.maintenance_completed_at, None);
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1"]).await;
}

/// A write queued once the first step has merged crowded indexes, while the head that publishes
/// it is written, is the publication after that step, before the next one merges (#1098).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_queued_right_after_one_index_pass_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::single(65).await;
    let first = fixture.pending;
    let (heading, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (held, resume) = (heading.clone(), go.clone());
    let indexed = AtomicBool::new(false);
    // No step is held but the head written after the files of the first step.
    let watch = Watch::also(u64::MAX, move |_, request| {
        let put = request.starts_with("PUT ");
        if put && index_uuid(request).is_some() {
            indexed.store(true, Ordering::SeqCst);
        }
        if put
            && request.contains("/head.json")
            && indexed.load(Ordering::SeqCst)
            && !held.swap(true, Ordering::SeqCst)
        {
            until(&resume);
        }
    });
    // Exactly two scalar indexes fit at 65 rows each. The third must wait for another turn.
    let (_guard, writer) = fixture
        .serve_with(&watch, &[("FYRR_TEST_STEP_ROWS", "130")])
        .await;
    reached(&heading).await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w1");
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, NAMESPACE, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        go.store(true, Ordering::SeqCst);
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    let (before, step) = (
        fixture.publication(first - 1).await,
        fixture.publication(first).await,
    );
    let merged = merged_between(&before, &step);
    assert_eq!(merged.len(), 2, "{merged:?}");
    let written = fixture.publication(first + 1).await;
    assert_eq!(written.stats.rows, step.stats.rows + 1);
}

/// The segment an index request writes.
fn index_uuid(request: &str) -> Option<&str> {
    let (_, path) = request.split_once("/_indices/")?;
    path.split_once('/').map(|(uuid, _)| uuid)
}

/// A write that comes while the second step merges the full-text index waits for the files of that
/// index only: each index merged by the step before was made durable as it was published (#1098).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_makes_each_index_durable_as_it_merges_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::single(65).await;
    let first = fixture.pending;
    let before = fixture.publication(first - 1).await;
    // The first step merges the fixture's scalar indexes, the second its full-text index.
    let expected: BTreeSet<_> = before
        .indexes
        .iter()
        .filter(|index| index.partitions.is_none())
        .map(|index| index.name.clone())
        .collect();
    let through_text = expected.len();
    let log = fixture.root.join("syncs.jsonl");
    std::fs::write(&log, "").unwrap();
    let (second, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let (held, resume) = (second.clone(), go.clone());
    let segments = Mutex::new(Vec::<String>::new());
    // No step is held but the second, at the first segment after those of the scalar indexes.
    let watch = Watch::also(u64::MAX, move |_, request| {
        let Some(uuid) = request
            .starts_with("PUT ")
            .then(|| index_uuid(request))
            .flatten()
        else {
            return;
        };
        let mut segments = segments.lock().unwrap();
        if !segments.iter().any(|seen| seen == uuid) {
            segments.push(uuid.to_owned());
        }
        if segments.len() == through_text && !held.swap(true, Ordering::SeqCst) {
            drop(segments);
            until(&resume);
        }
    });
    let sync_log = log.to_str().unwrap();
    let (_guard, writer) = fixture
        .serve_with(&watch, &[("FYRR_TEST_SYNC_LOG", sync_log)])
        .await;
    reached(&second).await;
    let synced_before = std::fs::read_to_string(&log).unwrap().lines().count();
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w1");
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, NAMESPACE, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        go.store(true, Ordering::SeqCst);
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    // Each step is a publication of its own; the write is the one after the second.
    let step = &fixture.publication(first + 1).await;
    assert_eq!(merged_between(&before, step), expected);
    assert_eq!(
        fixture.publication(first + 2).await.stats.rows,
        step.stats.rows + 1
    );
    let old: BTreeSet<_> = before.indexes.iter().map(|index| &index.uuid).collect();
    let merged: BTreeMap<_, _> = (step.indexes.iter())
        .filter(|index| !old.contains(&index.uuid))
        .map(|index| (index.uuid.as_str(), index.name.as_str()))
        .collect();
    // The files synced before the write came and after it, by path in the dataset.
    let text = std::fs::read_to_string(&log).unwrap();
    let synced = |events: &mut dyn Iterator<Item = &str>| -> BTreeSet<String> {
        events
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|event| event["event"] == "sync" && event["directory"] == false)
            .filter_map(|event| {
                let path = event["path"].as_str()?;
                path.find("/_indices/").map(|at| path[at + 1..].to_owned())
            })
            .collect()
    };
    let (early, late) = (
        synced(&mut text.lines().take(synced_before)),
        synced(&mut text.lines().skip(synced_before)),
    );
    let files = |uuid: &str| -> Vec<&str> {
        let prefix = format!("_indices/{uuid}/");
        let files = step.files.iter().map(|file| file.path.as_str());
        files.filter(|path| path.starts_with(&prefix)).collect()
    };
    let mut merging = Vec::new();
    for (uuid, name) in &merged {
        let files = files(uuid);
        assert!(!files.is_empty(), "{name}");
        if files.iter().all(|path| early.contains(*path)) {
            assert!(files.iter().all(|path| !late.contains(*path)), "{name}");
        } else {
            assert!(files.iter().all(|path| late.contains(*path)), "{name}");
            merging.push(*name);
        }
    }
    assert_eq!(merging, ["fts_idx"], "synced after the write came");
}

/// A write to another namespace of the process does not wait for the step at all: each
/// namespace has its own task, and a turn of one holds none of another's publications (#892).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_does_not_hold_a_write_to_another_namespace_on_storage() {
    let fixture = Fixture::new().await;
    let first = fixture.pending;
    let watch = Watch::new(first);
    let (_guard, writer) = fixture.serve(&watch).await;
    let other = writer.post(WRITE_KEY, "shop-b", &row("b0")).await;
    assert_eq!(other.0, 200, "{}", other.1);
    post(&writer, &row("w0")).await;
    watch.held().await;
    let before = watch.served("shop-b");
    // Published while the step is held.
    let body = row("b1");
    let answer = tokio::time::timeout(LIMIT, writer.post(WRITE_KEY, "shop-b", &body)).await;
    let answer = answer.expect("the write waits for the step");
    assert_eq!(answer.0, 200, "{}", answer.1);
    watch.go();
    fixture.completed().await;
    let served = watch.served.lock().unwrap().clone();
    let at = |publication: (&str, u64)| {
        let publication = (publication.0.to_owned(), publication.1);
        served.iter().position(|served| *served == publication)
    };
    let (write, step) = (at(("shop-b", before + 1)), at((NAMESPACE, first + 1)));
    assert!(write.unwrap() < step.unwrap(), "{served:?}");
    drop(writer);
    fixture.intact(&["w0"]).await;
}

pub(super) fn storage_of(config: &Path, namespace: &str) -> PathBuf {
    let loaded = fyrr_core::config::load(config).unwrap();
    let uri = loaded.config.storage.uri;
    PathBuf::from(uri.strip_prefix("file://").unwrap())
        .join("namespaces")
        .join(namespace)
}

/// A schema change waits through the current step even past the ordinary five-second
/// lease retry window. Another namespace can still publish during that wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_that_adds_an_attribute_pass_after_one_step_on_storage() {
    let fixture = Fixture::new().await;
    let first = fixture.pending;
    let changed = AtomicBool::new(false);
    let watch = Watch::also(first, move |watch, request| {
        if !request.starts_with("PUT ") {
            return;
        }
        if request.contains("/policy/") {
            changed.store(true, Ordering::SeqCst);
        }
        let began = Instant::now();
        while request.contains("/_indices/")
            && watch.served(NAMESPACE) > first
            && !changed.load(Ordering::SeqCst)
            && began.elapsed() < Duration::from_secs(20)
        {
            std::thread::sleep(Duration::from_millis(5));
        }
    });
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &row("w0")).await;
    watch.held().await;
    let mut body = row("w1");
    body["upserts"][0]["n"] = json!(1);
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, NAMESPACE, &body), async {
        fixture.logged("writer_busy holder=", 1).await;
        let sibling = writer.post(WRITE_KEY, "shop-b", &row("b0")).await;
        assert_eq!(sibling.0, 200, "{}", sibling.1);
        tokio::time::sleep(Duration::from_secs(7)).await;
        watch.go();
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1"]).await;
}

/// `writer maintain` of another process gives the lease up after ten seconds at the next step,
/// so a write of `writer serve` is the publication after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_another_process_lets_a_write_pass_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    std::fs::write(
        &fixture.config,
        text + "[writer.serve]\nmaintenance=false\n",
    )
    .unwrap();
    let first = fixture.pending;
    let writer = Writer::start(&fixture.config, &fixture.root, fixture.address).await;
    post(&writer, &row("w0")).await;
    let watch = Watch::new(0);
    let (proxied, _guard) = watch.proxied(&fixture.config);
    let began = Instant::now();
    let resume = Arc::new(AtomicBool::new(false));
    let mut maintain =
        CommitProcess::spawn_command(&proxied, &["writer", "maintain"], resume.clone());
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w1");
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, NAMESPACE, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        fixture.logged("writer_busy holder=", 1).await;
        tokio::time::sleep(TURN.saturating_sub(began.elapsed())).await;
        watch.go();
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    let rows = async |sequence| fixture.publication(sequence).await.stats.rows;
    assert_eq!(rows(first + 1).await, rows(first).await);
    assert_eq!(rows(first + 2).await, rows(first + 1).await + 1);
    assert!(maintain.child().wait().unwrap().success());
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1"]).await;
}

/// Clients that never pause, and that delete: every index keeps at most 64 segments and what comes
/// until each is merged, the fragments stay bounded, and no more than a step of maintenance comes
/// between two writes until a run is an interval late. Then it goes first, and reaches its end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_is_not_starved_by_writes_without_a_pause_on_storage() {
    let _spill = crate::common::park("api-memory");
    const CLIENTS: usize = 3;
    let fixture = Fixture::new().await;
    let writer = Writer::start(&fixture.config, &fixture.root, fixture.address).await;
    post(&writer, &row("w0")).await;
    fixture.completed().await;
    let begun = publication(&fixture.config).await.1;
    let data = |manifest: &ContentManifest| -> std::collections::BTreeSet<String> {
        let files = manifest.files.iter().map(|file| file.path.clone());
        files.filter(|path| path.starts_with("data/")).collect()
    };
    let stop = AtomicBool::new(false);
    let lanes = futures::future::join_all((0..CLIENTS).map(|client| {
        let (writer, stop) = (&writer, &stop);
        async move {
            for n in 0.. {
                if stop.load(Ordering::SeqCst) {
                    break;
                }
                let id = format!("c{client}-{n}");
                let two = json!({"upserts": [row(&id)["upserts"][0], row(&format!("{id}-d"))["upserts"][0]]});
                post(writer, &two).await;
                if n % 10 == 9 {
                    // Leaves a deletion in its fragment.
                    post(writer, &json!({"deletes": [format!("{id}-d")]})).await;
                }
            }
        }
    }));
    let progress = async {
        // Follows the round of writes that leaves an index crowded, and the merges after it.
        let due = wait_until_async(
            "a step joins the fragments that were there before the writes",
            LIMIT,
            Duration::from_millis(50),
            async || {
                let now = publication(&fixture.config).await.1;
                data(&now)
                    .is_disjoint(&data(&begun))
                    .then_some(now)
                    .ok_or_else(|| fixture.log())
            },
        )
        .await;
        // A late run cuts it.
        let history = history(&fixture.config).await;
        // The window after which versions are purgeable, an hour before the day, and an hour.
        fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
        let late = fyrr_core::clock::now();
        wait_until_async(
            "a late maintenance run completes",
            LIMIT,
            Duration::from_millis(50),
            async || {
                let completed = publication(&fixture.config)
                    .await
                    .1
                    .maintenance_completed_at;
                (completed != due.maintenance_completed_at)
                    .then_some(())
                    .ok_or_else(|| fixture.log())
            },
        )
        .await;
        stop.store(true, Ordering::SeqCst);
        // The text of the rows deleted before it was late has left storage.
        let left = objects(&fixture.config, "dataset.lance/data");
        assert!(
            !data(&begun)
                .iter()
                .any(|path| left.contains(&path["data/".len()..]))
        );
        (history, due.maintenance_completed_at, late)
    };
    let (_, (history, completed, late)) = tokio::join!(lanes, progress);
    let mut after = self::history(&fixture.config).await;
    after.retain(|manifest| manifest.committed_at >= late);
    let ended = after
        .iter()
        .position(|manifest| manifest.maintenance_completed_at != completed)
        .unwrap();
    let took = after[ended].committed_at - after[0].committed_at;
    // The first is the round that found it late: the publication before it is gone. Only a write
    // changes the number of live rows.
    let rounds: BTreeSet<_> = after[..ended]
        .windows(2)
        .filter(|pair| pair[1].stats.rows != pair[0].stats.rows)
        .map(|pair| pair[1].lineage.epoch)
        .chain([after[0].lineage.epoch])
        .collect();
    // The run lets another one pass after thirty seconds.
    assert!(
        rounds.len() <= 1 + took.num_seconds() as usize / 30,
        "{} rounds in {took} before a late run ended",
        rounds.len()
    );
    let indexes = publication(&fixture.config).await.1.indexes;
    let indexes: std::collections::BTreeSet<_> = indexes.iter().map(|i| &i.name).collect();
    let indexes = indexes.len();
    let (mut most_segments, mut most_fragments, mut steps, mut most_steps) = (0, 0, 0, 0);
    let mut before = data(&begun);
    // Of each lease, of a round of writes or of a step: its first and its last publication, how many
    // there are, and their new data files.
    let mut leases = BTreeMap::<u64, (_, _, usize, usize)>::new();
    for manifest in history.iter().filter(|m| m.sequence > begun.sequence) {
        let mut segments = std::collections::BTreeMap::<_, usize>::new();
        for index in &manifest.indexes {
            *segments.entry(&index.name).or_default() += 1;
        }
        let now = data(manifest);
        most_segments = most_segments.max(segments.into_values().max().unwrap());
        most_fragments = most_fragments.max(now.len());
        // A write adds a data file, and a join replaces some by one.
        let write = now.difference(&before).next().is_some() && now.len() + 1 >= before.len();
        steps = if write { 0 } else { steps + 1 };
        most_steps = most_steps.max(steps);
        let at = manifest.committed_at;
        let lease = leases
            .entry(manifest.lineage.epoch)
            .or_insert((at, at, 0, 0));
        lease.1 = at;
        lease.2 += 1;
        lease.3 += now.difference(&before).count();
        before = now;
    }
    // The round of writes that leaves an index crowded lasts ten seconds and a publication, however
    // many come.
    let longest = leases
        .values()
        .map(|lease| lease.1 - lease.0)
        .max()
        .unwrap();
    assert!(
        longest.to_std().unwrap() <= 2 * TURN,
        "a round of {longest}"
    );
    let publications = leases.values().map(|lease| lease.2).max().unwrap();
    let files = leases.values().map(|lease| lease.3).max().unwrap();
    assert!(
        most_segments <= 64 + publications + indexes,
        "{most_segments} segments, {publications}"
    );
    // A publication holds a fragment of each client at most.
    assert!(
        most_fragments <= CLIENTS * (64 + indexes) + files,
        "{most_fragments} fragments, {files}"
    );
    // A run takes a step for each index. A pause of the clients lets a second one in.
    assert!(most_steps <= indexes / 2, "{most_steps} steps");
    drop(writer);
    assert_eq!(
        command(&fixture.config, &["writer", "verify"])["verified"],
        true
    );
}

/// A run whose version cleanup left something behind, here for the limit of what it deletes at
/// once, is not complete: its next turns go on until nothing is left.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_that_left_versions_behind_is_not_complete_on_storage() {
    let fixture = Fixture::new().await;
    success(&fixture.config, &["writer", "maintain"]);
    let completed = publication(&fixture.config).await.1;
    fyrr_core::clock::advance(Duration::from_secs(2 * 24 * 3600)).unwrap();
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    let limited = format!("# fyrr-test-group-rows = 3\n{text}");
    std::fs::write(&fixture.config, limited).unwrap();
    let done = success(&fixture.config, &["writer", "maintain"]);
    assert!(done["deleted_files"].as_u64().unwrap() > 3, "{done}");
    let whole = publication(&fixture.config).await.1;
    assert!(whole.maintenance_completed_at > completed.maintenance_completed_at);
    std::fs::write(&fixture.config, text).unwrap();
    let again = success(&fixture.config, &["writer", "maintain"]);
    assert_eq!(again["deleted_files"], 0, "nothing is left: {again}");
    fixture.intact(&[]).await;
}

/// The same of a namespace that is not the configured one, and that is not written again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_another_namespace_goes_on_until_its_cleanup_is_complete_on_storage() {
    let fixture = Fixture::new().await;
    success(&fixture.config, &["writer", "maintain"]);
    let completed = publication(&fixture.config)
        .await
        .1
        .maintenance_completed_at;
    fyrr_core::clock::advance(Duration::from_secs(2 * 24 * 3600)).unwrap();
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    let primary = text
        .replace_exactly(NAMESPACE, "shop-primary", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
    let other = fixture.config.with_file_name("primary.toml");
    std::fs::write(&other, format!("# fyrr-test-group-rows = 3\n{primary}")).unwrap();
    success(&other, &["writer", "namespace", "create"]);
    let writer = Writer::start(&other, &fixture.root, fixture.address).await;
    post(&writer, &row("last-write")).await;
    fixture.logged("writer_service event=maintained", 1).await;
    let maintained = publication(&fixture.config).await.1;
    assert!(maintained.maintenance_completed_at > completed);
    drop(writer);
    fixture.intact(&["last-write"]).await;
}

/// A namespace whose run has given the lease up to the write `w1`, and waits to go on: until
/// `resume`, the writer waits for the answer of the release, and so does the request of the write.
async fn between_turns(
    fixture: &Fixture,
    watch: &Arc<Watch>,
) -> (
    ProxyGuard,
    Arc<Writer>,
    tokio::task::JoinHandle<(u16, Value)>,
) {
    let _spill = crate::common::park("api-memory");
    let first = fixture.pending;
    watch.stop.store(first + 2, Ordering::SeqCst);
    let (guard, writer) = fixture.serve(watch).await;
    let writer = Arc::new(writer);
    post(&writer, &row("w0")).await;
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let client = writer.clone();
    let answer = tokio::spawn(async move { client.post(WRITE_KEY, NAMESPACE, &row("w1")).await });
    enqueued(&writer, &fixture.config, data, 1).await;
    watch.go();
    reached(&watch.stopped).await;
    let (head, manifest) = publication(&fixture.config).await;
    assert_eq!(manifest.sequence, first + 2);
    assert_eq!(manifest.maintenance_completed_at, None);
    assert!(head.lease.unwrap().expires_at < fyrr_core::clock::now());
    (guard, writer, answer)
}

/// A process killed between two turns leaves a namespace that the next one maintains to the end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_killed_between_two_turns_converges_on_storage() {
    let fixture = Fixture::new().await;
    let watch = Watch::new(fixture.pending);
    let (guard, writer, answer) = between_turns(&fixture, &watch).await;
    let pid = writer.child.id().to_string();
    let killed = Command::new("kill").args(["-KILL", &pid]).status().unwrap();
    assert!(killed.success());
    watch.resume.store(true, Ordering::SeqCst);
    answer.abort();
    let _ = answer.await;
    drop((writer, guard));
    let writer = Writer::start(&fixture.config, &fixture.root, fixture.address).await;
    post(&writer, &row("w2")).await;
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1", "w2"]).await;
}

/// A process that takes the lease between two turns, and publishes, keeps what it did: the next
/// turn waits for it, and goes on from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_goes_on_after_another_process_had_the_lease_on_storage() {
    let fixture = Fixture::new().await;
    let watch = Watch::new(fixture.pending);
    let (_guard, writer, answer) = between_turns(&fixture, &watch).await;
    let lease = held_lease(&fixture.config).await;
    watch.resume.store(true, Ordering::SeqCst);
    assert_eq!(answer.await.unwrap().0, 200);
    fixture
        .logged("writer_service event=committer_busy", 1)
        .await;
    lease.release().await.unwrap();
    wait_until("writer maintain succeeds", LIMIT, Duration::ZERO, || {
        let output = host_command(&fixture.config)
            .args(["writer", "maintain"])
            .output()
            .unwrap();
        if output.status.success() {
            Ok(())
        } else {
            Err(report(&output))
        }
    });
    fixture.logged("writer_service event=maintained", 1).await;
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1"]).await;
}

/// A turn whose publication was stored and not answered ends, and what it published stands.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_goes_on_after_a_lost_answer_on_storage() {
    let fixture = Fixture::new().await;
    let first = fixture.pending;
    let watch = Watch::new(first);
    watch.lose.store(true, Ordering::SeqCst);
    watch.go();
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &row("w0")).await;
    // The line names the namespace and the closed code, never the error's text.
    fixture
        .logged(
            &format!(
                "writer_service event=maintenance_failed namespace={NAMESPACE} code=head_cas_failed"
            ),
            1,
        )
        .await;
    let step = fixture.publication(first + 1).await;
    let before = fixture.publication(first).await;
    assert_eq!(step.stats.rows, before.stats.rows);
    // It is due at the next publication.
    post(&writer, &row("w1")).await;
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1"]).await;
}

/// A namespace deleted and created again between two turns is maintained from its beginning.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_of_a_namespace_created_again_between_two_turns_starts_over_on_storage() {
    let fixture = Fixture::new().await;
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    // A deletion waits for the lease to run out, twice.
    let short = "# fyrr-test-lease-ttl = 5s\ncoalescing_timer";
    std::fs::write(
        &fixture.config,
        text.replace_exactly("coalescing_timer", short, 1),
    )
    .unwrap();
    let watch = Watch::new(fixture.pending);
    let (_guard, writer, answer) = between_turns(&fixture, &watch).await;
    let signal = |name: &str| {
        let pid = writer.child.id().to_string();
        let sent = Command::new("kill").args([name, &pid]).status().unwrap();
        assert!(sent.success());
    };
    // The writer takes no lease while the namespace is replaced.
    signal("-STOP");
    watch.resume.store(true, Ordering::SeqCst);
    let delete = ["writer", "namespace", "delete", "--delete-data", NAMESPACE];
    success(&fixture.config, &delete);
    success(&fixture.config, &["writer", "namespace", "create"]);
    signal("-CONT");
    // It was served before its namespace was deleted.
    assert_eq!(answer.await.unwrap().0, 200);
    let mut body = row("new");
    body["upserts"].as_array_mut().unwrap().push(json!({
        "id": "gone", "text": "gone", "vector": vector(1, 1024),
    }));
    post(&writer, &body).await;
    post(&writer, &json!({"deletes": ["gone"]})).await;
    fixture.completed().await;
    let dataset = served(&fixture.config).await;
    let new = dataset.count_rows(Some("root_id = 'new'".into())).await;
    assert_eq!(new.unwrap(), 1);
    let old = dataset.count_rows(Some("root_id LIKE 't%' OR root_id LIKE 'w%'".into()));
    assert_eq!(old.await.unwrap(), 0);
    drop(writer);
    assert_eq!(
        command(&fixture.config, &["writer", "verify"])["verified"],
        true
    );
}

/// `writer maintain` of a namespace deleted between two of its turns ends without a failure and
/// leaves it deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_a_namespace_deleted_between_two_turns_ends_on_storage() {
    let fixture = Fixture::new().await;
    // A deletion waits for the lease to run out, twice.
    fixture.configure(
        "coalescing_timer",
        "# fyrr-test-lease-ttl = 5s\ncoalescing_timer",
    );
    let watch = Watch::new(0);
    // The first turn ends after its first step and waits at the release of its lease.
    watch.stop.store(fixture.pending, Ordering::SeqCst);
    let (proxied, _guard) = watch.proxied(&fixture.config);
    let resume = Arc::new(AtomicBool::new(false));
    let maintain = CommitProcess::spawn_command(&proxied, &["writer", "maintain"], resume);
    watch.held().await;
    tokio::time::sleep(TURN).await;
    watch.go();
    reached(&watch.stopped).await;
    let delete = ["writer", "namespace", "delete", "--delete-data", NAMESPACE];
    success(&fixture.config, &delete);
    watch.resume.store(true, Ordering::SeqCst);
    let output = maintain.finish_bounded();
    assert!(output.status.success(), "{}", report(&output));
    let head = storage_of(&fixture.config, NAMESPACE).join("head.json");
    assert!(!head.exists());
}

/// Of two writes that wait behind a merge of a crowded index, and that do not fit one group, the
/// second does not wait behind another merge, and the run takes one step per kind of index.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_every_write_that_waited_pass_before_the_next_step_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    std::fs::write(
        &fixture.config,
        format!("{text}\n[writer.serve]\nmaintenance=false\n"),
    )
    .unwrap();
    let writer = Writer::start(&fixture.config, &fixture.root, fixture.address).await;
    for n in 0..65 {
        post(&writer, &row(&format!("seed-{n}"))).await;
    }
    drop(writer);
    std::fs::write(
        &fixture.config,
        format!("# fyrr-test-group-rows = 1\n{text}"),
    )
    .unwrap();
    let first = publication(&fixture.config).await.1.sequence + 1;
    let watch = Watch::new(first);
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &row("w0")).await;
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let (one, two) = (row("w1"), row("w2"));
    tokio::join!(post(&writer, &one), post(&writer, &two), async {
        enqueued(&writer, &fixture.config, data, 2).await;
        watch.go();
    });
    let rows = async |sequence| fixture.publication(sequence).await.stats.rows;
    let written = rows(first).await;
    assert_eq!(rows(first + 1).await, written, "the step");
    assert_eq!(rows(first + 2).await, written + 1);
    assert_eq!(rows(first + 3).await, written + 2);
    // The twelve crowded indexes go under the limit in three steps: the vector index, the
    // full-text one and the others together (#1098).
    fixture.completed().await;
    let crowded = |manifest: &ContentManifest| {
        let mut segments = BTreeMap::<&str, usize>::new();
        for index in &manifest.indexes {
            *segments.entry(&index.name).or_default() += 1;
        }
        segments.into_values().any(|segments| segments > 64)
    };
    let history = history(&fixture.config).await;
    let steps = (history.windows(2))
        .filter(|pair| pair[1].sequence >= first && crowded(&pair[0]))
        .filter(|pair| pair[1].stats.rows == pair[0].stats.rows)
        .count();
    assert_eq!(steps, 3, "{}", fixture.log());
}

/// A write that waits behind the first tier of a full-text merge is the publication after it, and
/// the next turns merge the other tiers (`FYRR_TEST_STEP_ROWS = 3`, debug builds).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_pass_between_two_tiers_of_text_on_storage() {
    let _spill = crate::common::park("api-memory");
    let (config, root) = setup_sized(Backend::Local, 0);
    written(&config, &root, (0..9).map(|n| row(&format!("s{n}")))).await;
    let text = std::fs::read_to_string(&config).unwrap();
    let listen = text
        .lines()
        .find_map(|line| line.strip_prefix("listen='")?.strip_suffix('\''));
    let address = listen.unwrap().parse().unwrap();
    std::fs::write(
        &config,
        text.replace_exactly("[writer.serve]\nmaintenance=false\n", "", 1),
    )
    .unwrap();
    let pending = publication(&config).await.1.sequence + 1;
    let fixture = Fixture {
        config,
        root,
        address,
        pending,
    };
    // Hold the first text tier after w0 was published. It can be the
    // first merge when the namespace has no empty metadata indexes.
    let watch = Watch::also(u64::MAX, move |watch, request| {
        if request.starts_with("PUT ")
            && request.contains("_tokens.lance")
            && watch.served(NAMESPACE) >= pending
            && !watch.held.swap(true, Ordering::SeqCst)
        {
            until(&watch.go);
        }
    });
    let (proxied, _guard) = watch.proxied(&fixture.config);
    let env = [("FYRR_TEST_STEP_ROWS", "3")];
    let writer = Writer::start_with(&proxied, &fixture.root, address, &env).await;
    post(&writer, &row("w0")).await;
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w1");
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, NAMESPACE, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        watch.go();
    });
    assert_eq!(answer.0, 200, "{}", answer.1);
    fixture.completed().await;
    drop(writer);
    let history = history(&fixture.config).await;
    let text = |manifest: &ContentManifest| {
        let indexes = manifest.indexes.iter();
        indexes.filter(|index| index.name == "fts_idx").count()
    };
    let tiers: Vec<_> = (1..history.len())
        .filter(|&n| text(&history[n]) < text(&history[n - 1]))
        .collect();
    // Of three rows each, and the last of `w0` and `w1`.
    assert_eq!(tiers.len(), 4, "{}", fixture.log());
    let (tier, write) = (&history[tiers[0]], &history[tiers[0] + 1]);
    assert_eq!(text(tier), 8);
    assert_eq!(write.stats.rows, tier.stats.rows + 1);
    assert_eq!(text(history.last().unwrap()), 4);
    let dataset = served(&fixture.config).await;
    let rows = dataset.count_rows(Some("root_id LIKE 's%' OR root_id LIKE 'w%'".into()));
    assert_eq!(rows.await.unwrap(), 11);
    assert_eq!(
        command(&fixture.config, &["writer", "verify"])["verified"],
        true
    );
}

/// A namespace that was never maintained is due since its first publication, whichever process
/// finds it: one of two days is late at once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_never_done_is_late_by_the_first_publication_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    fyrr_core::clock::advance(Duration::from_secs(49 * 3600)).unwrap();
    fixture.configure("coalescing_timer='10m'", "coalescing_timer='2h'");
    let first = fixture.pending;
    let watch = Watch::new(first);
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &row("w0")).await;
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w1");
    tokio::join!(post(&writer, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        watch.go();
    });
    let rows = async |sequence| fixture.publication(sequence).await.stats.rows;
    // Two steps at least before the write.
    assert_eq!(rows(first + 1).await, rows(first).await);
    assert_eq!(rows(first + 2).await, rows(first).await);
}

/// A read of the history that does not come back ends with the time of a step, and the write that
/// waits is published.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_pass_while_it_reads_the_history_on_storage() {
    let fixture = Fixture::new().await;
    let old = history(&fixture.config).await[1].publication_id.clone();
    fixture.configure(
        "[writer.serve.admin]",
        "[writer.maintenance]\nstep_max_duration='1s'\n[writer.serve.admin]",
    );
    let (held, go) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let hook: BoundaryHook = {
        let (held, go) = (held.clone(), go.clone());
        Arc::new(move |request, _, after| {
            if !after
                && request.starts_with("GET ")
                && request.contains(&old)
                && !held.swap(true, Ordering::SeqCst)
            {
                until(&go);
            }
            false
        })
    };
    let (endpoint, mut guard) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    guard.resume = go.clone();
    let proxied = proxied(&fixture.config, &endpoint);
    let writer = Writer::start(&proxied, &fixture.root, fixture.address).await;
    post(&writer, &row("w0")).await;
    reached(&held).await;
    let body = row("w1");
    let write = tokio::time::timeout(LIMIT / 2, post(&writer, &body)).await;
    go.store(true, Ordering::SeqCst);
    write.expect("the write waits for the read");
}

/// Clients of two namespaces that never pause: each namespace is bounded by its own round, and by
/// a round of both for each step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_bounds_two_busy_namespaces_on_storage() {
    let fixture = Fixture::new().await;
    let writer = Writer::start(&fixture.config, &fixture.root, fixture.address).await;
    let other = fixture.config.with_file_name("shop-b.toml");
    let text = std::fs::read_to_string(&fixture.config).unwrap();
    std::fs::write(&other, text.replace_exactly(NAMESPACE, "shop-b", 1)).unwrap();
    post(&writer, &row("seed")).await;
    let seeded = writer.post(WRITE_KEY, "shop-b", &row("seed")).await;
    assert_eq!(seeded.0, 200);
    fixture.completed().await;
    fixture.logged("writer_service event=maintained", 2).await;
    let configs = [&fixture.config, &other];
    let mut starts = Vec::new();
    for config in configs {
        starts.push(publication(config).await.1.sequence);
    }
    let lanes = (0..6).map(|lane| {
        let writer = &writer;
        async move {
            let name = if lane % 2 == 0 { NAMESPACE } else { "shop-b" };
            for n in 0..150 {
                let body = row(&format!("lane{lane}-{n}"));
                let (status, answer) = writer.post(WRITE_KEY, name, &body).await;
                assert_eq!(status, 200, "{answer}");
            }
        }
    });
    futures::future::join_all(lanes).await;
    drop(writer);
    for (config, first) in configs.into_iter().zip(starts) {
        let (mut most_segments, mut most_fragments, mut indexes) = (0, 0, 0);
        // The publications under one lease, of a round or a turn.
        let mut rounds = std::collections::BTreeMap::<u64, usize>::new();
        let history = history(config).await;
        for manifest in history.iter().filter(|m| m.sequence > first) {
            let mut segments = std::collections::BTreeMap::<_, usize>::new();
            for index in &manifest.indexes {
                *segments.entry(&index.name).or_default() += 1;
            }
            let files = manifest.files.iter();
            let data = files.filter(|file| file.path.starts_with("data/")).count();
            *rounds.entry(manifest.lineage.epoch).or_default() += 1;
            indexes = indexes.max(segments.len());
            most_segments = most_segments.max(segments.into_values().max().unwrap());
            most_fragments = most_fragments.max(data);
        }
        let round = rounds.into_values().max().unwrap();
        // A merge for each index and the joins of up to 3 * 128 fragments, the last of which finds
        // none: a round of both comes before each.
        let steps = configs.len() * (indexes + 4);
        assert!(
            most_segments <= 64 + round + steps,
            "{most_segments} segments, {round}"
        );
        // A publication holds a fragment of each client at most.
        assert!(
            most_fragments <= 3 * (64 + round + steps),
            "{most_fragments} fragments, {round}"
        );
    }
}

/// A write that comes while the timer's round looks at the namespace is published before the next
/// step, although the round was chosen first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_at_the_timer_lets_a_write_pass_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    let timer = Duration::from_secs(15);
    fixture.configure("coalescing_timer='10m'", "coalescing_timer='15s'");
    let flag = || Arc::new(AtomicBool::new(false));
    let (arm, held, go) = (flag(), flag(), flag());
    let watch = {
        let (arm, held, go) = (arm.clone(), held.clone(), go.clone());
        // The round of the timer lists the envelopes that wait, before it takes the lease, and no
        // other request lists them before it. (It was held at its policy read before the policy
        // was kept by digest: the round no longer reads it there.)
        Watch::also(fixture.pending, move |_, request| {
            if request.contains("list-type=2")
                && request.contains("/envelopes/")
                && arm.load(Ordering::SeqCst)
                && !held.swap(true, Ordering::SeqCst)
            {
                until(&go);
            }
        })
    };
    let (_guard, writer, answer) = between_turns(&fixture, &watch).await;
    // The timer fires while the writer gives its lease back.
    tokio::time::sleep(timer + Duration::from_secs(1)).await;
    arm.store(true, Ordering::SeqCst);
    watch.resume.store(true, Ordering::SeqCst);
    reached(&held).await;
    assert_eq!(answer.await.unwrap().0, 200);
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("w2");
    tokio::join!(post(&writer, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        go.store(true, Ordering::SeqCst);
    });
    let first = fixture.pending;
    let rows = async |sequence| fixture.publication(sequence).await.stats.rows;
    assert_eq!(rows(first + 3).await, rows(first + 2).await + 1);
    fixture.completed().await;
    drop(writer);
    fixture.intact(&["w0", "w1", "w2"]).await;
}

/// Every part of the cleanup ends at a boundary: a write that waits behind one is published before
/// the next, in whichever turn, and no part is done twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_pass_after_each_part_of_the_cleanup_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    // Maintained, so that it is due and not late with a deletion two hours later.
    success(&fixture.config, &["writer", "maintain"]);
    let completed = publication(&fixture.config)
        .await
        .1
        .maintenance_completed_at;
    fyrr_core::clock::advance(Duration::from_secs(2 * 3600)).unwrap();
    // What the parts list: the identity inputs, the cursors of uploads, the history.
    const PARTS: [&str; 3] = ["/grants/ HTTP", "/cursors/ HTTP", "/publications/ HTTP"];
    let lists: Arc<[AtomicUsize; 3]> = Arc::default();
    let reply = Arc::new(AtomicUsize::new(0));
    let watch = {
        let (lists, reply) = (lists.clone(), reply.clone());
        Watch::also(u64::MAX, move |_, request| {
            let listed = request.contains("list-type=2");
            let Some(part) = PARTS
                .iter()
                .position(|part| listed && request.contains(part))
            else {
                return;
            };
            let first = lists[part].fetch_add(1, Ordering::SeqCst) == 0;
            let began = Instant::now();
            while first && reply.load(Ordering::SeqCst) <= part && began.elapsed() < LIMIT {
                std::thread::sleep(Duration::from_millis(5));
            }
        })
    };
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &json!({"deletes": ["t0-0"]})).await;
    for part in 0..PARTS.len() {
        wait_until_async(
            &format!("listing {part} is held"),
            LIMIT,
            Duration::from_millis(5),
            async || {
                (lists[part].load(Ordering::SeqCst) > 0)
                    .then_some(())
                    .ok_or_else(|| fixture.log())
            },
        )
        .await;
        let found = publication(&fixture.config).await.1;
        assert_eq!(found.maintenance_completed_at, completed);
        let data = objects(&fixture.config, "dataset.lance/data").len();
        let body = row(&format!("part-{part}"));
        tokio::join!(post(&writer, &body), async {
            enqueued(&writer, &fixture.config, data, 1).await;
            reply.store(part + 1, Ordering::SeqCst);
        });
        let next = fixture.publication(found.sequence + 1).await;
        assert_eq!(next.stats.rows, found.stats.rows + 1, "{part}");
        assert_eq!(next.maintenance_completed_at, completed);
    }
    fixture.logged("writer_service event=maintained", 1).await;
    let whole = publication(&fixture.config).await.1;
    assert!(whole.maintenance_completed_at > completed);
    assert_eq!(lists[0].load(Ordering::SeqCst), 1);
    assert_eq!(lists[2].load(Ordering::SeqCst), 1);
    drop(writer);
    assert_eq!(
        command(&fixture.config, &["writer", "verify"])["verified"],
        true
    );
}

/// A process that cleans up cuts the history before the manifest that the walk of another one came
/// to: the walk begins again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_reads_the_history_again_after_it_was_cut_on_storage() {
    let fixture = Fixture::new().await;
    let manifests = history(&fixture.config).await;
    let cursor = manifests[manifests.len() - 3].publication_id.clone();
    fyrr_core::clock::advance(Duration::from_secs(3 * 24 * 3600)).unwrap();
    let flag = || Arc::new(AtomicBool::new(false));
    let (paused, resume, seen) = (flag(), flag(), flag());
    let hook: BoundaryHook = {
        let (paused, resume, cursor) = (paused.clone(), resume.clone(), cursor.clone());
        Arc::new(move |request, body, after| {
            if !after
                && request.starts_with("GET ")
                && request.contains(&cursor)
                && !seen.swap(true, Ordering::SeqCst)
            {
                // The turn has held the lease for its time.
                std::thread::sleep(TURN + Duration::from_secs(1));
            }
            let free = || {
                let head: Value = serde_json::from_slice(body).unwrap_or_default();
                let at = head["lease"]["expires_at"].as_str();
                at.is_some_and(|at| at.starts_with("1970"))
            };
            if after
                && seen.load(Ordering::SeqCst)
                && request.starts_with("PUT ")
                && request.contains("/head.json")
                && free()
                && !paused.swap(true, Ordering::SeqCst)
            {
                until(&resume);
            }
            false
        })
    };
    let (endpoint, mut guard) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    guard.resume = resume.clone();
    let proxied = proxied(&fixture.config, &endpoint);
    let process = CommitProcess::spawn_command(&proxied, &["writer", "maintain"], resume.clone());
    reached(&paused).await;
    success(&fixture.config, &["writer", "maintain"]);
    let cut = !objects(&fixture.config, "publications").contains(&format!("{cursor}.json"));
    resume.store(true, Ordering::SeqCst);
    assert!(cut, "the manifest that the walk came to is kept");
    let output = process.finish_bounded();
    assert!(output.status.success(), "{}", report(&output));
    fixture.intact(&[]).await;
}

/// The run of a namespace that another one of its name replaced before the first turn ends: the
/// new one is maintained after its own publications, and is not as late as that one was.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn maintenance_of_a_replaced_namespace_has_its_own_age_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    // A deletion waits for the lease to run out, twice.
    fixture.configure(
        "coalescing_timer",
        "# fyrr-test-lease-ttl = 5s\ncoalescing_timer",
    );
    fyrr_core::clock::advance(Duration::from_secs(49 * 3600)).unwrap();
    let fresh = Fixture::new().await;
    let first = fixture.pending;
    let watch = Watch::new(u64::MAX);
    watch.stop.store(first, Ordering::SeqCst);
    let (_guard, writer) = fixture.serve(&watch).await;
    let writer = Arc::new(writer);
    let client = writer.clone();
    let old =
        tokio::spawn(async move { client.post(WRITE_KEY, NAMESPACE, &row("old-write")).await });
    reached(&watch.stopped).await;
    let delete = ["writer", "namespace", "delete", "--delete-data", NAMESPACE];
    success(&fixture.config, &delete);
    let to = fixture.config.to_str().unwrap();
    let copy = ["writer", "namespace", "copy", "--to-config", to];
    success(&fresh.config, &copy);
    let initial = publication(&fixture.config).await.1;
    let found = initial.sequence;
    watch.after.store(found + 1, Ordering::SeqCst);
    watch.resume.store(true, Ordering::SeqCst);
    assert_eq!(old.await.unwrap().0, 200);
    post(&writer, &row("fresh-write")).await;
    watch.held().await;
    let data = objects(&fixture.config, "dataset.lance/data").len();
    let body = row("second-write");
    tokio::join!(post(&writer, &body), async {
        enqueued(&writer, &fixture.config, data, 1).await;
        watch.go();
    });
    let rows = async |sequence| fixture.publication(sequence).await.stats.rows;
    // Nothing of the old run came before the write; one step came before the next one.
    assert_eq!(rows(found + 1).await, initial.stats.rows + 1);
    assert_eq!(rows(found + 2).await, initial.stats.rows + 1);
    assert_eq!(rows(found + 3).await, initial.stats.rows + 2);
}

/// A write that waits while a turn reads the last manifest of the history is published before the
/// first step, also when that turn read no other one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "real writer executable on local storage; scripts/ci"]
async fn maintenance_lets_a_write_pass_at_the_end_of_the_history_on_storage() {
    let _spill = crate::common::park("api-memory");
    let fixture = Fixture::new().await;
    let oldest = history(&fixture.config).await[0].publication_id.clone();
    let first = fixture.pending;
    let held: Arc<[AtomicBool; 2]> = Arc::default();
    let go: Arc<[AtomicBool; 2]> = Arc::default();
    let watch = {
        let (held, go) = (held.clone(), go.clone());
        Watch::also(u64::MAX, move |watch, request| {
            if !request.starts_with("GET ") || !request.contains(&oldest) {
                return;
            }
            let served = watch.served(NAMESPACE);
            for (turn, sequence) in [first, first + 1].into_iter().enumerate() {
                if served == sequence && !held[turn].swap(true, Ordering::SeqCst) {
                    until(&go[turn]);
                }
            }
        })
    };
    let (_guard, writer) = fixture.serve(&watch).await;
    post(&writer, &row("w0")).await;
    reached(&held[0]).await;
    let mut turn = 0;
    loop {
        let before = publication(&fixture.config).await.1;
        let data = objects(&fixture.config, "dataset.lance/data").len();
        let body = row(&format!("turn-{turn}"));
        tokio::join!(post(&writer, &body), async {
            enqueued(&writer, &fixture.config, data, 1).await;
            go[turn].store(true, Ordering::SeqCst);
        });
        let next = fixture.publication(before.sequence + 1).await;
        assert_eq!(next.stats.rows, before.stats.rows + 1, "turn {turn}");
        turn += 1;
        // Once the walk is at its end, no turn reads the history again.
        if turn == held.len() || !read_again(&held[turn], &fixture).await {
            break;
        }
    }
    fixture.completed().await;
}

/// Whether the manifest is read again before the run completes.
async fn read_again(held: &AtomicBool, fixture: &Fixture) -> bool {
    wait_until_async(
        "the manifest is read again or the run completes",
        LIMIT,
        Duration::from_millis(20),
        async || {
            if held.load(Ordering::SeqCst) {
                return Ok(true);
            }
            let manifest = publication(&fixture.config).await.1;
            match manifest.maintenance_completed_at {
                Some(_) => Ok(false),
                None => Err(fixture.log()),
            }
        },
    )
    .await
}
