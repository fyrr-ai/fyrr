//! `writer maintain` deletes the `grants/`, `directory/` and `members/` objects
//! that nothing names any more (#224).
use super::listings::{Requests, counted, of, published};
use super::members::{
    dies, input_objects, lose_cursor, named, parts, read_ok, reads, refusing, settled, snapshot,
    sync, truncate,
};
use super::*;
use crate::dense_path::corrections::{BoundaryHook, RequestGate, proxied, proxy_at_boundary};
use crate::dense_path::identity::{applied, import, snapshot as directory, user};
use fyrr_core::directory::{DirectorySnapshot, DirectoryStatePointer};
use fyrr_writer::{directory::publish_held, lease::LeaseGuard};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
use std::time::Duration;
use tokio::runtime::Handle;

const HOUR: Duration = Duration::from_secs(3600);
const PREFIXES: [&str; 3] = ["grants/", "directory/", "members/"];

fn advance(duration: Duration) {
    fyrr_core::clock::advance(duration).unwrap();
}

fn count(objects: &BTreeSet<String>) -> [usize; 3] {
    PREFIXES.map(|prefix| objects.iter().filter(|o| o.starts_with(prefix)).count())
}

/// Those that are no worker's part, which the log names.
fn joined(objects: &BTreeSet<String>) -> BTreeSet<String> {
    let part = |o: &&String| o.starts_with("members/incremental-");
    objects.iter().filter(|o| !part(o)).cloned().collect()
}

/// The members parts that the envelopes of the log name.
async fn log_parts(config: &Path) -> BTreeSet<String> {
    let envelopes = parts(config).await.into_iter();
    envelopes
        .filter_map(|e| match e.payload {
            EnvelopePayload::Members(p) => Some(p.snapshot_object),
            _ => None,
        })
        .collect()
}

struct Fixture {
    worker: PathBuf,
    commit: PathBuf,
    root: FixtureRoot,
    directory: DirectorySnapshot,
}

impl Fixture {
    fn new() -> Self {
        let (worker, commit, root) = published();
        let loaded = fyrr_core::config::load(&commit).unwrap();
        let mut directory = directory(&loaded.config, "test-directory");
        directory
            .users
            .push(user(&loaded.config, "fixture@example.test"));
        Self {
            worker,
            commit,
            root,
            directory,
        }
    }

    /// A publication that replaces the members, the container grants and the
    /// directory snapshot. The members and the grants are those of `content`.
    fn round(&mut self, content: u64) {
        let mut value = snapshot(content, true);
        let group = format!("g{content}");
        value["members"][2]["groups"]
            .as_array_mut()
            .unwrap()
            .push(json!({"id":group,"members":["usr:u"]}));
        value["container_grants"] = json!([[{"container_id":"folder","container_kind":"folder",
            "permission_revision":format!("c{content}"),
            "readers":["grp:group",format!("grp:{group}")]}]]);
        input(&self.root, value);
        read_ok(&self.worker);
        worker_sync(&self.worker, &["incremental", "--kind", "permissions"]);
        self.import();
        publish(&self.commit);
    }

    /// A directory snapshot of one more user, with no content publication.
    fn import(&mut self) {
        let email = format!("u{}@example.test", self.directory.users.len());
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        self.directory.users.push(user(&loaded.config, &email));
        self.directory.built_at = fyrr_core::clock::now();
        if self.directory.state.is_none() {
            applied(&self.commit, &self.root, &self.directory);
            return;
        }
        // As SCIM publishes: an import names no state but the served one.
        let (config, directory) = (&loaded.config, &self.directory);
        let publish = LeaseGuard::with(config, |lease| async move {
            publish_held(config, directory, &lease).await
        });
        tokio::task::block_in_place(|| Handle::current().block_on(publish)).unwrap();
    }

    /// A stored SCIM state, for a directory to name.
    async fn state(&self, content: &str) -> DirectoryStatePointer {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let digest = fyrr_reader::embedding::digest(content.as_bytes());
        let object = format!("directory/state-1-{}.json", &digest[7..]);
        let path = object_store::path::Path::from(format!("{ns}/{object}"));
        store.put(&path, content.to_owned().into()).await.unwrap();
        DirectoryStatePointer { object, digest }
    }

    fn maintain(&self) {
        command(&self.commit, &["writer", "maintain"]);
    }

    /// What is served is whole: the named objects are there, the members read, and
    /// the next publication is built from them.
    async fn serves(&mut self, content: u64) {
        let (objects, _) = named(&self.commit).await;
        let stored = input_objects(&self.commit).await;
        assert!(objects.is_subset(&stored), "{objects:?} of {stored:?}");
        assert!(reads(&self.worker));
        self.round(content);
        assert!(reads(&self.worker));
        settled(&self.commit, &[]);
    }
}

/// `maintain` at a storage with `hook`, in a thread.
fn maintain_at(
    config: &Path,
    hook: BoundaryHook,
) -> (
    std::thread::JoinHandle<std::process::Output>,
    crate::dense_path::corrections::ProxyGuard,
) {
    let (endpoint, proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let config = proxied(config, &endpoint);
    let run = std::thread::spawn(move || maintain(&config));
    (run, proxy)
}

fn maintain(config: &Path) -> std::process::Output {
    host_command(config)
        .args(["writer", "maintain"])
        .output()
        .unwrap()
}

fn deletes(line: &str, prefix: &str) -> bool {
    line.starts_with("DELETE ") && line.contains(&format!("/{prefix}"))
}

/// Ten publications leave ten objects and more under each prefix. Inside the
/// grace all stay, past it those the head names, and, as long as the log has
/// them, the parts that its envelopes name. A crash at any delete loses nothing
/// that is named, and a run with nothing to delete lists each prefix once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_deletes_superseded_identity_inputs_on_storage() {
    let mut fixture = Fixture::new();
    for content in 2..=11 {
        fixture.round(content);
    }
    let commit = fixture.commit.clone();
    let before = input_objects(&commit).await;
    assert_eq!(count(&before), [10, 10, 41], "{before:?}");
    fixture.maintain();
    assert_eq!(input_objects(&commit).await, before);

    advance(25 * HOUR);
    fixture.maintain();
    let (objects, _) = named(&commit).await;
    let log = log_parts(&commit).await;
    let left = input_objects(&commit).await;
    assert_eq!(count(&left), [1, 1, 32], "{left:?}");
    assert_eq!(left, &objects | &log);

    // Past the age of the envelopes, the parts of the newest read stay: they are
    // of the epoch that the cursor has.
    advance(72 * HOUR);
    for crash in 0.. {
        let seen = AtomicUsize::new(0);
        let (run, proxy) = maintain_at(
            &commit,
            Arc::new(move |request, _, after| {
                let line = request.lines().next().unwrap_or_default();
                !after
                    && PREFIXES.iter().any(|prefix| deletes(line, prefix))
                    && seen.fetch_add(1, Ordering::SeqCst) >= crash
            }),
        );
        let output = run.join().unwrap();
        drop(proxy);
        advance(Duration::from_secs(120));
        let stored = input_objects(&commit).await;
        assert!(objects.is_subset(&stored), "{crash}: {stored:?}");
        publish(&commit);
        if output.status.success() {
            assert!(crash > 3, "{crash} deletes");
            break;
        }
    }
    let left = input_objects(&commit).await;
    assert_eq!(count(&left), [1, 1, 4], "{left:?}");
    // A read that finds nothing new moves the cursor on.
    read_ok(&fixture.worker);
    advance(2 * HOUR);
    fixture.maintain();
    let left = input_objects(&commit).await;
    assert_eq!(count(&left), [1, 1, 2], "{left:?}");
    assert!(objects.is_subset(&left));

    advance(2 * HOUR);
    let requests: Requests = counted(&commit, maintain);
    for prefix in PREFIXES {
        let kind = prefix.trim_end_matches('/');
        assert_eq!(of(&requests, &format!("LIST {kind}")), 1, "{requests:?}");
        assert_eq!(of(&requests, &format!("DELETE {kind}")), 0, "{requests:?}");
    }
    assert_eq!(input_objects(&commit).await, left);
    let failed = |args: &[&str], code: &str| {
        let output = host_command(&commit).args(args).output().unwrap();
        assert!(!output.status.success());
        let text = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(text.contains(code), "{text}");
    };
    failed(&["writer", "rollback"], "restore_unsupported");
    fixture.serves(12).await;
}

/// A pass that ends at any of its deletes, and a head that is newer than the grace
/// after it: the next one succeeds at once, though the snapshot of the newest older
/// publication may be gone and its state not, and the last leaves what an
/// uninterrupted pass does. The state that the head names stays, also if the one
/// that is gone named it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_goes_on_after_a_pass_cut_at_any_delete_on_storage() {
    let mut fixture = Fixture::new();
    let commit = fixture.commit.clone();
    let shared = fixture.state("shared").await;
    let mut orphans = 0;
    // The last is not cut, and its publication names the state of the head.
    for (own, publishes, first) in [(true, false, 0), (true, true, 0), (false, false, 1000)] {
        for cut in first.. {
            // Publication, then a directory alone, then the grace.
            if own {
                fixture.directory.state = Some(fixture.state("published").await);
            }
            fixture.round(2 + cut % 2);
            let (published, _) = named(&commit).await;
            fixture.directory.state = Some(shared.clone());
            fixture.import();
            advance(25 * HOUR);
            let seen = AtomicUsize::new(0);
            let (run, proxy) = maintain_at(
                &commit,
                Arc::new(move |request, _, after| {
                    let line = request.lines().next().unwrap_or_default();
                    !after
                        && PREFIXES.iter().any(|prefix| deletes(line, prefix))
                        && seen.fetch_add(1, Ordering::SeqCst) >= cut as usize
                }),
            );
            let whole = run.join().unwrap().status.success();
            drop(proxy);
            advance(Duration::from_secs(120));
            let stored = input_objects(&commit).await;
            let gone = published
                .iter()
                .any(|o| o.starts_with("directory/") && !stored.contains(o));
            let states = stored.iter().filter(|o| o.starts_with("directory/state-"));
            orphans += usize::from(gone && states.count() > 1);
            if publishes {
                fixture.round(4 + cut % 2);
            } else {
                fixture.import();
            }
            for age in [Duration::ZERO, HOUR / 2, 2 * HOUR] {
                advance(age);
                fixture.maintain();
                let (mut objects, _) = named(&commit).await;
                objects.insert(shared.object.clone());
                let stored = input_objects(&commit).await;
                assert!(
                    objects.is_subset(&stored),
                    "{cut}: {objects:?} of {stored:?}"
                );
                if age == 2 * HOUR {
                    assert_eq!(stored, &objects | &log_parts(&commit).await, "{cut}");
                }
            }
            if whole {
                assert!(cut > 3, "{cut} deletes");
                break;
            }
        }
    }
    assert!(orphans > 0);
    fixture.serves(6).await;
}

/// A snapshot that a publication of the grace names is there. A pass that does not
/// find it deletes nothing, also if an older publication names it as well.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_refuses_a_lost_snapshot_of_the_grace_on_storage() {
    let mut fixture = Fixture::new();
    let commit = fixture.commit.clone();
    fixture.round(2);
    fixture.directory.state = Some(fixture.state("kept").await);
    fixture.round(3);
    advance(2 * HOUR);
    input(&fixture.root, snapshot(4, true));
    read_ok(&fixture.worker);
    publish(&commit);
    let (objects, _) = named(&commit).await;
    fixture.directory.state = None;
    fixture.import();
    let before = input_objects(&commit).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let snapshot_path = |objects: &BTreeSet<String>| {
        let snapshot = objects.iter().find(|o| o.starts_with("directory/"));
        object_store::path::Path::from(format!("{ns}/{}", snapshot.unwrap()))
    };
    let path = snapshot_path(&objects);
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    let output = maintain(&commit);
    assert!(String::from_utf8_lossy(&output.stderr).contains("storage_unavailable"));
    store.put(&path, bytes.into()).await.unwrap();
    assert_eq!(input_objects(&commit).await, before);
    fixture.maintain();
    let left = input_objects(&commit).await;
    assert!(objects.is_subset(&left), "{objects:?} of {left:?}");
    assert!(left.len() < before.len());
    let state = |objects: &BTreeSet<String>| objects.iter().any(|o| o.contains("/state-"));
    assert!(state(&left));

    // One of an older publication that is there but does not read is not gone.
    fixture.directory.state = Some(fixture.state("kept").await);
    fixture.round(5);
    let path = snapshot_path(&named(&commit).await.0);
    fixture.directory.state = None;
    advance(2 * HOUR);
    fixture.import();
    let bytes = truncate(&commit, &path).await;
    assert!(!maintain(&commit).status.success());
    assert!(state(&input_objects(&commit).await));
    store.put(&path, bytes.into()).await.unwrap();
    fixture.maintain();
    assert!(state(&input_objects(&commit).await));
    fixture.serves(6).await;
}

/// A tick that loaded the head before the last publication reads the inputs of
/// that head, and a reader pinned to an older publication reads none at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_keeps_the_identity_inputs_of_a_head_in_the_grace_on_storage() {
    let mut fixture = Fixture::new();
    fixture.round(2);
    advance(2 * HOUR);
    let (old, _) = named(&fixture.commit).await;
    let older = &input_objects(&fixture.commit).await - &old;
    assert!(!older.is_empty());
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let (endpoint, reader_proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        Arc::new(move |request, _, after| {
            if !after {
                let line = request.lines().next().unwrap_or_default();
                seen.lock().unwrap().push(line.to_owned());
            }
            false
        }),
    );
    let held =
        crate::dense_path::maintenance::reader_config(&fixture.worker, &fixture.root, "held");
    let mut reader = crate::dense_path::tools::Mcp::open(&proxied(&held, &endpoint));
    let mut fetch = || {
        let answer = reader.call("fetch", json!({"source_id":"incremental","root_id":"a"}));
        let documents = answer["structuredContent"]["documents"].as_array();
        assert!(documents.is_some_and(|d| !d.is_empty()), "{answer}");
    };
    fetch();

    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("GET ") && request.contains("/directory/")
    });
    let (endpoint, proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let tick = proxied(&fixture.commit, &endpoint);
    let tick = std::thread::spawn(move || super::listings::commit_at(&tick));
    gate.entered();
    // A directory that another replaces with no content publication between them.
    fixture.directory.built_at = fyrr_core::clock::now();
    fixture.directory.users.pop();
    applied(&fixture.commit, &fixture.root, &fixture.directory);
    fixture.round(3);
    advance(HOUR / 2);
    let before = input_objects(&fixture.commit).await;
    fixture.maintain();
    let (new, _) = named(&fixture.commit).await;
    assert!(old.is_disjoint(&new));
    let stored = input_objects(&fixture.commit).await;
    assert_eq!(stored, &before - &joined(&older));
    gate.release();
    let output = tick.join().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    drop(gate);
    drop(proxy);

    fetch();
    advance(HOUR);
    fixture.maintain();
    let stored = input_objects(&fixture.commit).await;
    assert!(old.is_disjoint(&stored), "{stored:?}");
    assert!(new.is_subset(&stored));
    fetch();
    drop(reader);
    drop(reader_proxy);
    let read = requests.lock().unwrap().clone();
    assert!(
        read.iter().any(|line| line.contains("/identity/")),
        "{read:?}"
    );
    for prefix in PREFIXES {
        assert!(
            !read.iter().any(|line| line.contains(&format!("/{prefix}"))),
            "{read:?}"
        );
    }
    fixture.serves(4).await;
}

/// A delete that lands after its holder lost the lease hits nothing that a later
/// holder names, also when that one publishes the same members and grants again
/// (#275).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_delete_of_maintain_hits_nothing_named_on_storage() {
    let mut fixture = Fixture::new();
    for prefix in PREFIXES {
        fixture.round(2);
        let (replaced, _) = named(&fixture.commit).await;
        fixture.round(3);
        advance(97 * HOUR);
        let (gate, hook) = RequestGate::new(move |request, _, after| {
            let line = request.lines().next().unwrap_or_default();
            // A joined snapshot, not a part.
            !after && deletes(line, prefix) && !line.contains("/members/incremental-")
        });
        let (run, proxy) = maintain_at(&fixture.commit, hook);
        gate.entered();
        let refused = import(&fixture.commit, &fixture.root, &fixture.directory);
        assert!(String::from_utf8_lossy(&refused.stderr).contains("committer_busy"));
        advance(Duration::from_secs(120));
        fixture.round(2);
        let (again, _) = named(&fixture.commit).await;
        assert!(again.is_disjoint(&replaced), "{again:?}");
        let digest = |objects: &BTreeSet<String>| {
            let key = objects.iter().find(|o| o.starts_with("members/")).unwrap();
            key.rsplit_once('-').unwrap().1.to_owned()
        };
        assert_eq!(digest(&again), digest(&replaced));
        gate.release();
        assert!(!run.join().unwrap().status.success());
        drop(gate);
        drop(proxy);
        assert!(again.is_subset(&input_objects(&fixture.commit).await));
        fixture.serves(4).await;
    }
}

/// A worker that is between its part and the envelope that names it keeps the
/// part, and completes its read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_keeps_the_part_of_a_held_worker_on_storage() {
    let mut fixture = Fixture::new();
    fixture.round(2);
    advance(25 * HOUR);
    let before = input_objects(&fixture.commit).await;
    input(&fixture.root, snapshot(3, false));
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/envelopes/")
    });
    let (endpoint, proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let held = proxied(&fixture.worker, &endpoint);
    let held = std::thread::spawn(move || sync(&held, "members"));
    gate.entered();
    let part = input_objects(&fixture.commit).await;
    assert_eq!(part.difference(&before).count(), 1);
    fixture.maintain();
    let left = input_objects(&fixture.commit).await;
    assert!(part.difference(&before).all(|o| left.contains(o)));
    gate.release();
    assert!(held.join().unwrap().status.success());
    drop(gate);
    drop(proxy);
    publish(&fixture.commit);
    assert!(!reads(&fixture.worker));
    settled(&fixture.commit, &[]);
}

/// What a worker left whose cursor is lost stays: the new cursor counts again
/// from the log, so it may reach the epoch of that part. What a purged source
/// left goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_keeps_the_parts_of_a_lost_members_cursor_on_storage() {
    let mut fixture = Fixture::new();
    fixture.round(2);
    let before = input_objects(&fixture.commit).await;
    input(&fixture.root, snapshot(3, true));
    let (refused, proxy) = refusing(&fixture.worker, "/envelopes/");
    assert!(!sync(&refused, "members").status.success());
    drop(proxy);
    let part: BTreeSet<_> = &input_objects(&fixture.commit).await - &before;
    assert_eq!(part.len(), 1, "{part:?}");
    lose_cursor(&fixture.worker).await;
    advance(25 * HOUR);
    fixture.maintain();
    assert!(part.is_subset(&input_objects(&fixture.commit).await));
    // A new cursor, until it has passed that epoch, keeps it as well.
    for _ in 0..2 {
        read_ok(&fixture.worker);
    }
    publish(&fixture.commit);
    assert!(reads(&fixture.worker));
    settled(&fixture.commit, &[]);
    advance(25 * HOUR);
    fixture.maintain();
    let left = input_objects(&fixture.commit).await;
    assert!(part.is_disjoint(&left), "{left:?}");
    command(
        &fixture.commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    advance(25 * HOUR);
    fixture.maintain();
    let left = input_objects(&fixture.commit).await;
    assert_eq!(count(&left)[2], 0, "{left:?}");
}

/// Reads that are repeated before a commit leave three parts each; maintenance
/// bounds them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_bounds_repeated_members_reads_on_storage() {
    let mut fixture = Fixture::new();
    fixture.round(2);
    let before = input_objects(&fixture.commit).await;
    input(&fixture.root, snapshot(3, true));
    for repeated in 1..=3 {
        read_ok(&fixture.worker);
        let stored = input_objects(&fixture.commit).await;
        assert_eq!(stored.len() - before.len(), 3 * repeated);
    }
    // All of them wait, and their cursor has left the epochs of the first two.
    fixture.maintain();
    settled(&fixture.commit, &[]);
    advance(97 * HOUR);
    fixture.maintain();
    let left = input_objects(&fixture.commit).await;
    assert_eq!(count(&left), [1, 1, 4], "{left:?}");
    fixture.serves(4).await;
}

/// The parts of a read that waits behind an envelope that does not parse stay,
/// though only the log names them and the cursor has left their epoch.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_keeps_the_parts_of_an_unreadable_envelope_on_storage() {
    let mut fixture = Fixture::new();
    fixture.round(2);
    let before = input_objects(&fixture.commit).await;
    input(&fixture.root, snapshot(3, false));
    read_ok(&fixture.worker);
    let waiting = &input_objects(&fixture.commit).await - &before;
    assert_eq!(waiting.len(), 3);
    let read = parts(&fixture.worker).await;
    let loaded = fyrr_core::config::load(&fixture.worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", read[read.len() - 2].envelope_id));
    let kept = truncate(&fixture.worker, &path).await;
    // A worker that takes the lease and dies.
    let died = dies(&fixture.worker, 1, |config| sync(config, "members"));
    assert!(!died.status.success());
    advance(2 * HOUR);
    fixture.maintain();
    settled(&fixture.commit, &["incremental"]);
    assert!(waiting.is_subset(&input_objects(&fixture.commit).await));
    store.put(&path, kept.into()).await.unwrap();
    publish(&fixture.commit);
    assert!(!reads(&fixture.worker));
    settled(&fixture.commit, &[]);
}
