// Process-kill tests verify restart recovery; they do not simulate power loss.
use super::*;
use object_store::{ObjectStoreExt, UpdateVersion};
use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::ErrorKind;
use std::os::unix::fs::PermissionsExt;
use std::process::{Child, Command};
use std::time::Duration;

#[cfg(target_os = "macos")]
const DESCRIPTORS: &str = "/dev/fd";
#[cfg(target_os = "linux")]
const DESCRIPTORS: &str = "/proc/self/fd";

const CHILD: &str = "local::tests::local_store_child_process";

/// The pause, hold or sync record of `point`, under the stage names the
/// process-kill tests set.
pub(super) fn point(point: Point<'_>, path: &std::path::Path) {
    // Stage names predate point names: `locked`, `unlinked` are not `Locked`, `Unlinked`.
    match point {
        Point::Staged => pause("staged"),
        Point::Versioned => pause("versioned"),
        Point::Renaming => pause("locked"),
        Point::Published => pause("published"),
        Point::Removed => pause("removed"),
        Point::Batched => pause("unlinked"),
        Point::Opened => hold("opened"),
        Point::Synced(_) => synced(path),
        _ => {}
    }
}

/// Test-only fault point: with `FYRR_TEST_LOCAL_PAUSE_<STAGE>` set, a write
/// announces the stage by creating the named file and then never returns, so
/// its process can be killed exactly there.
fn pause(stage: &str) {
    let variable = format!("FYRR_TEST_LOCAL_PAUSE_{}", stage.to_uppercase());
    if let Some(marker) = std::env::var_os(variable) {
        std::fs::write(marker, b"").expect("announce the paused stage");
        loop {
            std::thread::sleep(Duration::from_secs(60));
        }
    }
}

thread_local! {
    /// The files and directories this thread synced, oldest first.
    static SYNCED: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The same, of every thread: for a call that syncs on a blocking thread.
static SYNCED_ANYWHERE: std::sync::Mutex<Vec<PathBuf>> = std::sync::Mutex::new(Vec::new());

fn synced(path: &std::path::Path) {
    SYNCED.with(|synced| synced.borrow_mut().push(path.to_owned()));
    SYNCED_ANYWHERE.lock().unwrap().push(path.to_owned());
}

/// The syncs below the scratch directory `root` of any thread, taken out of the
/// record.
fn take_synced_below(root: &std::path::Path) -> Vec<PathBuf> {
    let name = root.file_name().expect("a scratch directory");
    let mut synced = SYNCED_ANYWHERE.lock().unwrap();
    let (below, others) = std::mem::take(&mut *synced)
        .into_iter()
        .partition(|path| path.components().any(|part| part.as_os_str() == name));
    *synced = others;
    below
}

fn take_synced() -> Vec<PathBuf> {
    SYNCED.with(|synced| synced.take())
}

/// Callbacks by directory: a delimited listing runs one before it checks a
/// common prefix, a put before it stages an object in the directory. Each runs
/// once, and only the test that set it sees it.
#[allow(clippy::type_complexity)]
static DIRECTORY_HOOKS: std::sync::Mutex<Vec<(PathBuf, Box<dyn FnOnce() + Send>)>> =
    std::sync::Mutex::new(Vec::new());

pub(super) fn directory_hook(directory: &std::path::Path) {
    let hook = {
        let mut hooks = DIRECTORY_HOOKS.lock().expect("directory hooks");
        hooks
            .iter()
            .position(|(path, _)| path == directory)
            .map(|at| hooks.remove(at).1)
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// Test-only gate: with `FYRR_TEST_LOCAL_HOLD_<STAGE>` set, a write announces
/// the stage once by creating the named file and continues when the file
/// with the added extension `go` appears.
fn hold(stage: &str) {
    let variable = format!("FYRR_TEST_LOCAL_HOLD_{}", stage.to_uppercase());
    let Some(marker) = std::env::var_os(variable).map(PathBuf::from) else {
        return;
    };
    if marker.exists() {
        return;
    }
    std::fs::write(&marker, b"").expect("announce the held stage");
    while !marker.with_extension("go").exists() {
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn reached(marker: &std::path::Path, process: &mut Child) {
    let started = std::time::Instant::now();
    while !marker.exists() {
        if started.elapsed() >= Duration::from_secs(30) {
            process.kill().unwrap();
            process.wait().unwrap();
            panic!("{} was not reached", marker.display());
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn put_at(store: &LocalStore, relative: &str, bytes: &[u8], mode: PutMode) -> Result<PutResult> {
    store.put_blocking(&at(store, relative), bytes.to_vec().into(), mode)
}

/// The bytes and tag of one object, read from one descriptor.
fn read_at(store: &LocalStore, relative: &str) -> (Vec<u8>, String) {
    let read = store
        .get_blocking(at(store, relative), GetOptions::default())
        .unwrap();
    let tag = read.meta.e_tag.clone().unwrap();
    (
        futures::executor::block_on(read.bytes()).unwrap().to_vec(),
        tag,
    )
}

const STRESS_ROUNDS: usize = 20;
/// The failed-closed updates in a row a contender takes for a slow holder,
/// about two minutes of lock waits; past them it takes the holder for frozen.
const STRESS_BUSY: usize = 24;

/// One contender of the stress test: per round a key of its own, a key every
/// contender creates, and one compare-and-swap increment of a shared counter.
fn stress(store: &LocalStore) {
    let id: usize = std::env::var("FYRR_TEST_LOCAL_ID")
        .unwrap()
        .parse()
        .unwrap();
    let mut log = Vec::new();
    for round in 0..STRESS_ROUNDS {
        let own = format!("namespaces/ns/own/{id}-{round}");
        put_at(store, &own, &payload(round, id), PutMode::Create).unwrap();
        let raced = format!("namespaces/ns/raced/{round}");
        // A create takes no object lock: it wins or finds the winner's object.
        match outcome(put_at(store, &raced, &payload(round, id), PutMode::Create)) {
            Outcome::Won => log.push(format!("raced {round}")),
            Outcome::Exists => {}
            other => panic!("a contested create reported {other:?}"),
        }
        let mut busy = 0;
        loop {
            // The counter holds one count per contender: each adds to its own.
            let (bytes, tag) = read_at(store, "namespaces/ns/counter");
            let mut counts = counts(&bytes);
            counts[id] += 1;
            let next = counts
                .iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join(",");
            let mode = PutMode::Update(version(Some(tag.clone())));
            match outcome(put_at(
                store,
                "namespaces/ns/counter",
                next.as_bytes(),
                mode,
            )) {
                Outcome::Won => {
                    log.push(format!("swapped {tag}"));
                    break;
                }
                // Another contender's update went through: no holder is frozen.
                Outcome::Precondition => busy = 0,
                // On a loaded host a holder can keep the lock past `LOCK_WAIT`
                // (the stopped contender, or one starved of CPU): the update
                // fails closed before it renames anything, and is tried again
                // like a lost compare-and-swap. A holder that never lets go is
                // frozen: the contender gives up instead of polling for ever.
                Outcome::Busy(error) => {
                    busy += 1;
                    assert!(
                        busy <= STRESS_BUSY,
                        "round {round}: {busy} updates in a row failed closed, the last with \
                         {error}: a lock holder is frozen"
                    );
                    log.push(format!("busy {round}"));
                }
                Outcome::Exists => panic!("an update cannot report an existing object"),
            }
        }
    }
    std::fs::write(
        std::env::var_os("FYRR_TEST_LOCAL_RESULT").unwrap(),
        log.join("\n"),
    )
    .unwrap();
}

/// The staging files currently present in `root`.
fn staged(root: &std::path::Path) -> Vec<PathBuf> {
    match std::fs::read_dir(root.join(STAGES)) {
        Ok(entries) => entries.map(|entry| entry.unwrap().path()).collect(),
        Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("{error}"),
    }
}

fn scratch(name: &str) -> PathBuf {
    std::env::temp_dir().join(format!(
        "fyrr-local-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::from(fyrr_core::clock::now())
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}

fn at(store: &LocalStore, relative: &str) -> Path {
    Path::from(format!("{}/{relative}", store.root()))
}

fn object(store: &LocalStore) -> Path {
    at(store, "namespaces/ns/head.json")
}

fn version(e_tag: Option<String>) -> UpdateVersion {
    UpdateVersion {
        e_tag,
        version: None,
    }
}

fn put(store: &LocalStore, bytes: &[u8], mode: PutMode) -> Result<PutResult> {
    store.put_blocking(&object(store), bytes.to_vec().into(), mode)
}

fn read(store: &LocalStore, root: &std::path::Path) -> Vec<u8> {
    std::fs::read(store.inner.path_to_filesystem(&object(store)).unwrap())
        .unwrap_or_else(|_| panic!("object under {}", root.display()))
}

fn current(store: &LocalStore) -> String {
    let path = store.inner.path_to_filesystem(&object(store)).unwrap();
    version_tag(read_version(&File::open(path).unwrap()).unwrap())
}

/// The counts of the stress test's counter, one per contender.
fn counts(bytes: &[u8]) -> Vec<usize> {
    std::str::from_utf8(bytes)
        .unwrap()
        .split(',')
        .map(|count| count.parse().unwrap())
        .collect()
}

/// Same-size payloads exercise versions independently of file size.
fn payload(round: usize, contender: usize) -> Vec<u8> {
    format!("round-{round:04}-contender-{contender:04}").into_bytes()
}

#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Won,
    Precondition,
    Exists,
    /// An update failed closed before it renamed anything: its object's lock
    /// did not come within `LOCK_WAIT`, or the object kept changing under it.
    /// The error, as `Debug` shows it.
    Busy(String),
}

/// The two errors with which a write fails closed under contention.
const FAILED_CLOSED: [&str; 2] = [
    "storage lock acquisition deadline exceeded",
    "storage object kept changing under this write",
];

fn outcome(result: Result<PutResult>) -> Outcome {
    match result {
        Ok(_) => Outcome::Won,
        Err(Error::Precondition { .. }) => Outcome::Precondition,
        Err(Error::AlreadyExists { .. }) => Outcome::Exists,
        Err(error @ Error::Generic { .. })
            if matches!(&error, Error::Generic { source, .. }
            if source.downcast_ref::<std::io::Error>().is_some_and(|io| {
                io.kind() == ErrorKind::WouldBlock
                    && FAILED_CLOSED.contains(&io.to_string().as_str())
            })) =>
        {
            Outcome::Busy(format!("{error:?}"))
        }
        Err(error) => panic!("unexpected storage error: {error:?}"),
    }
}

/// A child process that is killed and reaped when dropped, so a failing
/// assertion leaves none of a test's children running.
struct Reaped(Child);

impl std::ops::Deref for Reaped {
    type Target = Child;
    fn deref(&self) -> &Child {
        &self.0
    }
}

impl std::ops::DerefMut for Reaped {
    fn deref_mut(&mut self) -> &mut Child {
        &mut self.0
    }
}

impl Drop for Reaped {
    fn drop(&mut self) {
        // A child already reaped is not signalled again.
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn child(root: &std::path::Path, action: &str, extra: &[(&str, &std::ffi::OsStr)]) -> Reaped {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args([
            CHILD,
            "--exact",
            "--ignored",
            "--nocapture",
            "--test-threads=1",
        ])
        .env("FYRR_TEST_LOCAL_ROOT", root)
        .env("FYRR_TEST_LOCAL_ACTION", action)
        // The child's libtest summary must not count as the parent's.
        .stdout(std::process::Stdio::null());
    for (key, value) in extra {
        command.env(key, value);
    }
    Reaped(command.spawn().unwrap())
}

/// One storage write in its own process, started by the race and crash tests.
#[test]
#[ignore = "child process of the local storage process tests"]
fn local_store_child_process() {
    let root = PathBuf::from(std::env::var_os("FYRR_TEST_LOCAL_ROOT").unwrap());
    let store = LocalStore::open(&root).unwrap();
    if std::env::var("FYRR_TEST_LOCAL_ACTION").as_deref() == Ok("native") {
        let dataset = at(&store, "namespaces/ns/dataset.lance");
        store
            .persist_native(
                &dataset,
                &[fyrr_core::envelope::FileRef {
                    path: "data/new.lance".into(),
                    size_bytes: 6,
                    digest: fyrr_core::pages::digest(b""),
                }],
            )
            .unwrap();
        pause("native");
        put(&store, b"new-reference", PutMode::Overwrite).unwrap();
        return;
    }
    if std::env::var("FYRR_TEST_LOCAL_ACTION").as_deref() == Ok("cleanup-limit") {
        use rustix::process::{Resource, getrlimit, setrlimit};
        let store = store.cleanup_batch();
        // Room for the descriptors a batch holds, the chain of one delete and a
        // few more; not for a second chain opened while all of them are held.
        let open = std::fs::read_dir(DESCRIPTORS).unwrap().count() as u64;
        let mut limit = getrlimit(Resource::Nofile);
        limit.current = Some(open + CLEANUP_DIRECTORIES as u64 + 9);
        setrlimit(Resource::Nofile, limit).unwrap();
        for n in 0..CLEANUP_DIRECTORIES + 44 {
            let file = format!("namespaces/ns/dataset.lance/_indices/{n}/part.idx");
            store.delete_blocking(&at(&store, &file)).unwrap();
        }
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(store.finish_cleanup()).unwrap();
        return;
    }
    if std::env::var("FYRR_TEST_LOCAL_ACTION").as_deref() == Ok("cleanup") {
        let store = store.cleanup_batch();
        store
            .delete_blocking(&at(&store, "namespaces/ns/retired"))
            .unwrap();
        futures::executor::block_on(store.finish_cleanup()).unwrap();
        return;
    }
    if let Some(go) = std::env::var_os("FYRR_TEST_LOCAL_GO") {
        while !std::path::Path::new(&go).exists() {
            std::thread::sleep(Duration::from_micros(200));
        }
    }
    if std::env::var("FYRR_TEST_LOCAL_ACTION").as_deref() == Ok("stress") {
        return stress(&store);
    }
    if std::env::var("FYRR_TEST_LOCAL_ACTION").as_deref() == Ok("delete") {
        store.delete_blocking(&object(&store)).unwrap();
        std::fs::write(
            std::env::var_os("FYRR_TEST_LOCAL_RESULT").unwrap(),
            "deleted",
        )
        .unwrap();
        return;
    }
    let bytes = std::env::var("FYRR_TEST_LOCAL_PAYLOAD")
        .unwrap()
        .into_bytes();
    let mode = match std::env::var("FYRR_TEST_LOCAL_ACTION").unwrap().as_str() {
        "create" => PutMode::Create,
        "overwrite" => PutMode::Overwrite,
        "update" => PutMode::Update(version(std::env::var("FYRR_TEST_LOCAL_EXPECTED").ok())),
        other => panic!("unknown action {other}"),
    };
    let result = match outcome(put(&store, &bytes, mode)) {
        Outcome::Won => "won",
        Outcome::Precondition => "precondition",
        Outcome::Exists => "exists",
        Outcome::Busy(error) => panic!("a single write failed closed: {error}"),
    };
    std::fs::write(std::env::var_os("FYRR_TEST_LOCAL_RESULT").unwrap(), result).unwrap();
}

fn race(root: &std::path::Path, action: &str, round: usize, expected: Option<&str>) -> usize {
    const PROCESSES: usize = 6;
    let go = root.join(format!("go-{round}"));
    let children: Vec<_> = (0..PROCESSES)
        .map(|contender| {
            let result = root.join(format!("result-{round}-{contender}"));
            let bytes = String::from_utf8(payload(round, contender)).unwrap();
            let mut extra = vec![
                ("FYRR_TEST_LOCAL_GO", go.as_os_str()),
                ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
                ("FYRR_TEST_LOCAL_PAYLOAD", bytes.as_ref()),
            ];
            if let Some(expected) = expected {
                extra.push(("FYRR_TEST_LOCAL_EXPECTED", expected.as_ref()));
            }
            (child(root, action, &extra), result)
        })
        .collect();
    // Every child is past process start-up and polling before the start.
    std::thread::sleep(Duration::from_millis(500));
    std::fs::write(&go, b"").unwrap();
    let mut winners = Vec::new();
    for (contender, (mut process, result)) in children.into_iter().enumerate() {
        assert!(process.wait().unwrap().success());
        match std::fs::read_to_string(result).unwrap().as_str() {
            "won" => winners.push(contender),
            "precondition" => assert_eq!(action, "update"),
            "exists" => assert_eq!(action, "create"),
            other => panic!("{other}"),
        }
    }
    assert_eq!(winners.len(), 1, "round {round}: winners {winners:?}");
    winners[0]
}

#[test]
fn local_store_updates_are_compare_and_swap_across_processes() {
    let root = scratch("processes");
    let store = LocalStore::open(&root).unwrap();
    let winner = race(&root, "create", 0, None);
    assert_eq!(read(&store, &root), payload(0, winner));
    for round in 1..=4 {
        let expected = current(&store);
        let winner = race(&root, "update", round, Some(&expected));
        assert_eq!(read(&store, &root), payload(round, winner));
        assert_ne!(current(&store), expected);
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn local_store_crash_before_publication_keeps_the_old_object() {
    let root = scratch("crash");
    let store = LocalStore::open(&root).unwrap();
    put(&store, &payload(0, 0), PutMode::Create).unwrap();
    for (round, stage) in ["staged", "locked", "versioned"].into_iter().enumerate() {
        let expected = current(&store);
        let marker = root.join(format!("paused-{stage}"));
        let bytes = String::from_utf8(payload(round + 1, 9)).unwrap();
        let pause = format!("FYRR_TEST_LOCAL_PAUSE_{}", stage.to_uppercase());
        let result = root.join("crash-result");
        let mut process = child(
            &root,
            "update",
            &[
                (pause.as_str(), marker.as_os_str()),
                ("FYRR_TEST_LOCAL_PAYLOAD", bytes.as_ref()),
                ("FYRR_TEST_LOCAL_EXPECTED", expected.as_ref()),
                ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
            ],
        );
        let started = std::time::Instant::now();
        while !marker.exists() {
            assert!(
                started.elapsed() < Duration::from_secs(30),
                "{stage} not reached"
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        // SIGKILL: no unwinding, no cleanup, the lock released by the kernel.
        process.kill().unwrap();
        process.wait().unwrap();
        assert!(!result.exists());
        assert_eq!(
            staged(&root).len(),
            1,
            "the killed writer left its staging file"
        );
        assert_eq!(read(&store, &root), payload(round, 0), "{stage}");
        assert_eq!(current(&store), expected, "{stage}");
        // The store checks a listing in Tokio's blocking pool.
        let listed: Vec<_> = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(
                store
                    .list(Some(&at(&store, "namespaces")))
                    .try_collect::<Vec<_>>(),
            )
            .unwrap();
        assert_eq!(
            listed
                .iter()
                .map(|o| o.location.clone())
                .collect::<Vec<_>>(),
            [object(&store)],
            "a staged file is never listed"
        );
        // The writer that saw the surviving version still wins, so the dead
        // process left no lock behind.
        let mode = PutMode::Update(version(Some(expected.clone())));
        put(
            &LocalStore::open(&root).unwrap(),
            &payload(round + 1, 0),
            mode,
        )
        .unwrap();
        assert_ne!(current(&store), expected);
        assert!(
            staged(&root).is_empty(),
            "the next store handle reaps the abandoned stage"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer killed after it gave the object its name, or removed it, and
/// before it flushed the directory: the change is visible and complete,
/// nothing was acknowledged, and no lock or staging file is left behind.
#[test]
fn local_store_crash_after_publication_leaves_a_complete_object() {
    let root = scratch("crash-published");
    let store = LocalStore::open(&root).unwrap();
    let killed = |action: &str, stage: &str, expected: Option<&str>| {
        let marker = root.join(format!("paused-{action}"));
        let result = root.join(format!("result-{action}"));
        let pause = format!("FYRR_TEST_LOCAL_PAUSE_{stage}");
        let mut extra = vec![
            (pause.as_str(), marker.as_os_str()),
            ("FYRR_TEST_LOCAL_PAYLOAD", action.as_ref()),
            ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
        ];
        if let Some(expected) = expected {
            extra.push(("FYRR_TEST_LOCAL_EXPECTED", expected.as_ref()));
        }
        let mut process = child(&root, action, &extra);
        reached(&marker, &mut process);
        process.kill().unwrap();
        process.wait().unwrap();
        assert!(!result.exists(), "{action} was not acknowledged");
        assert!(staged(&root).is_empty(), "{action} left a staging file");
    };

    killed("create", "PUBLISHED", None);
    assert_eq!(read(&store, &root), b"create");
    let created = current(&store);

    killed("update", "PUBLISHED", Some(&created));
    assert_eq!(read(&store, &root), b"update");
    let updated = current(&store);
    assert_ne!(updated, created);
    // The published object is not locked by the dead writer, and only its
    // own tag matches.
    let fresh = LocalStore::open(&root).unwrap();
    let stale = put(&fresh, b"stale", PutMode::Update(version(Some(created))));
    assert_eq!(outcome(stale), Outcome::Precondition);
    put(&fresh, b"next", PutMode::Update(version(Some(updated)))).unwrap();
    assert_eq!(read(&store, &root), b"next");

    killed("delete", "REMOVED", None);
    assert!(!root.join("namespaces/ns/head.json").exists());
    assert!(matches!(
        store.get_blocking(object(&store), GetOptions::default()),
        Err(Error::NotFound { .. })
    ));
    put(&fresh, b"again", PutMode::Create).unwrap();
    assert_eq!(read(&store, &root), b"again");
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn local_store_e_tags_never_repeat_and_conditions_fail_closed() {
    let root = scratch("tags");
    let store = LocalStore::open(&root).unwrap();
    let path = object(&store);
    let missing = store
        .put_opts(
            &path,
            b"absent".to_vec().into(),
            PutMode::Update(version(Some("\"0-0-0\"".into()))).into(),
        )
        .await;
    assert!(
        matches!(missing, Err(Error::Precondition { .. })),
        "{missing:?}"
    );
    let first = store
        .put_opts(&path, payload(0, 0).into(), PutMode::Create.into())
        .await
        .unwrap();
    let again = store
        .put_opts(&path, payload(0, 1).into(), PutMode::Create.into())
        .await;
    assert!(
        matches!(again, Err(Error::AlreadyExists { .. })),
        "{again:?}"
    );
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        payload(0, 0)
    );

    // A tight loop of same-size rewrites: inodes are recycled and many writes
    // share a timestamp tick, yet no tag repeats.
    let mut seen = BTreeSet::from([first.e_tag.clone().unwrap()]);
    let mut previous = first.e_tag.clone();
    let mut stale = Vec::new();
    for round in 1..=400 {
        let mode = if round % 2 == 0 {
            PutMode::Update(version(previous.clone()))
        } else {
            PutMode::Overwrite
        };
        let written = store
            .put_opts(&path, payload(round, 0).into(), mode.into())
            .await
            .unwrap();
        let head = store.head(&path).await.unwrap();
        assert_eq!(head.e_tag, written.e_tag, "reads report the written e-tag");
        let get = store.get(&path).await.unwrap();
        assert_eq!(get.meta.e_tag, written.e_tag);
        assert_eq!(get.bytes().await.unwrap(), payload(round, 0));
        assert!(
            seen.insert(written.e_tag.clone().unwrap()),
            "round {round} repeated"
        );
        stale.extend(previous.replace(written.e_tag.unwrap()));
    }
    // Every superseded version is refused, the object unchanged.
    for tag in stale.iter().step_by(37) {
        let refused = store
            .put_opts(
                &path,
                b"stale".to_vec().into(),
                PutMode::Update(version(Some(tag.clone()))).into(),
            )
            .await;
        assert!(
            matches!(refused, Err(Error::Precondition { .. })),
            "{refused:?}"
        );
    }
    assert_eq!(store.head(&path).await.unwrap().e_tag, previous);

    // Timestamp changes and identical payloads cannot reuse a version.
    let file = store.inner.path_to_filesystem(&path).unwrap();
    for _ in 0..50 {
        File::options()
            .write(true)
            .open(&file)
            .unwrap()
            .set_modified(UNIX_EPOCH)
            .unwrap();
        let written = store
            .put_opts(
                &path,
                payload(400, 0).into(),
                PutMode::Update(version(previous.clone())).into(),
            )
            .await
            .unwrap();
        assert!(seen.insert(written.e_tag.clone().unwrap()));
        previous = written.e_tag;
    }
    let untagged = store
        .put_opts(
            &path,
            b"untagged".to_vec().into(),
            PutMode::Update(version(None)).into(),
        )
        .await;
    assert!(
        matches!(untagged, Err(Error::Generic { .. })),
        "{untagged:?}"
    );

    // A control object whose tag disappeared is not an untagged Lance file;
    // reads must fail rather than invent an e-tag.
    let file = store.inner.path_to_filesystem(&path).unwrap();
    let control = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&file)
        .unwrap();
    rustix::fs::fremovexattr(&control, VERSION).unwrap();
    assert!(matches!(store.get(&path).await, Err(Error::Generic { .. })));
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
async fn local_store_root_is_private_and_behaves_like_s3() {
    let root = scratch("root").join("nested/storage");
    let store = LocalStore::open(&root).unwrap();
    for directory in [&root, root.parent().unwrap()] {
        let mode = std::fs::metadata(directory).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "{}", directory.display());
    }
    for name in ["b/2", "a/1", "c", "b/1"] {
        let path = at(&store, &format!("namespaces/ns/{name}"));
        store
            .put(&path, name.as_bytes().to_vec().into())
            .await
            .unwrap();
        let file = store.inner.path_to_filesystem(&path).unwrap();
        assert_eq!(
            std::fs::metadata(file).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
    let names = |objects: Vec<ObjectMeta>| -> Vec<String> {
        objects
            .iter()
            .map(|o| crate::relative_path(&o.location, store.root()))
            .collect()
    };
    let listed = names(store.list(None).try_collect().await.unwrap());
    assert_eq!(
        listed,
        [
            "namespaces/ns/a/1",
            "namespaces/ns/b/1",
            "namespaces/ns/b/2",
            "namespaces/ns/c"
        ],
        "sorted like S3"
    );
    let delimited = store
        .list_with_delimiter(Some(&at(&store, "namespaces/ns")))
        .await
        .unwrap();
    assert_eq!(names(delimited.objects), ["namespaces/ns/c"]);
    assert_eq!(
        delimited
            .common_prefixes
            .iter()
            .map(|prefix| crate::relative_path(prefix, store.root()))
            .collect::<Vec<_>>(),
        ["namespaces/ns/a", "namespaces/ns/b"]
    );
    // The root lists like a bucket: the staging directory is neither an
    // object nor a prefix. The earlier release opened the root lock file with
    // `O_CREAT` in every put, so the puts above leaving no file means that none
    // of them opened it; the test store does not record opens.
    let mut entries: Vec<_> = std::fs::read_dir(&root)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    entries.sort();
    assert_eq!(entries, [STAGES, "namespaces"]);
    let top = store.list_with_delimiter(None).await.unwrap();
    assert!(top.objects.is_empty());
    assert_eq!(
        top.common_prefixes
            .iter()
            .map(|prefix| crate::relative_path(prefix, store.root()))
            .collect::<Vec<_>>(),
        ["namespaces"]
    );
    let empty: Vec<_> = store
        .list(Some(&at(&store, "namespaces/other")))
        .try_collect()
        .await
        .unwrap();
    assert!(empty.is_empty());
    let gone = at(&store, "namespaces/ns/c");
    let abandoned = root.join(STAGES).join("abandoned");
    std::fs::write(&abandoned, b"retired private content").unwrap();
    std::fs::set_permissions(&abandoned, std::fs::Permissions::from_mode(0o600)).unwrap();
    let staged_listing: Vec<_> = store.list(None).try_collect().await.unwrap();
    assert!(
        staged_listing
            .iter()
            .all(|meta| !store.is_internal(&meta.location))
    );
    store.delete(&gone).await.unwrap();
    assert!(
        staged(&root).is_empty(),
        "purge must reap abandoned staged content"
    );
    store.delete(&gone).await.unwrap();
    assert!(matches!(
        store.get(&gone).await,
        Err(Error::NotFound { .. })
    ));
    assert!(
        store
            .copy(&at(&store, "namespaces/ns/a/1"), &gone)
            .await
            .is_err()
    );
    assert!(store.put_multipart(&gone).await.is_err());

    let external = root.with_file_name("external");
    std::fs::write(&external, b"unchanged").unwrap();
    let link_path = at(&store, "namespaces/ns/link");
    std::os::unix::fs::symlink(&external, root.join("namespaces/ns/link")).unwrap();
    assert!(store.get(&link_path).await.is_err());
    assert!(
        store
            .put(&link_path, b"changed".to_vec().into())
            .await
            .is_err()
    );
    assert!(store.delete(&link_path).await.is_err());
    std::os::unix::fs::symlink(root.parent().unwrap(), root.join("redirect")).unwrap();
    assert!(
        store
            .put(&at(&store, "redirect/escaped"), b"changed".to_vec().into())
            .await
            .is_err()
    );
    assert_eq!(std::fs::read(&external).unwrap(), b"unchanged");
    // Neither a redirected staging directory nor a foreign entry in it is
    // written through, followed or removed.
    let stages = root.join(STAGES);
    std::os::unix::fs::symlink(&external, stages.join("link")).unwrap();
    assert!(store.delete(&gone).await.is_err());
    assert!(stages.join("link").is_symlink());
    std::fs::remove_file(stages.join("link")).unwrap();
    std::fs::remove_dir(&stages).unwrap();
    std::os::unix::fs::symlink(root.parent().unwrap(), &stages).unwrap();
    assert!(store.put(&gone, b"changed".to_vec().into()).await.is_err());
    assert!(store.delete(&gone).await.is_err());
    assert_eq!(std::fs::read(&external).unwrap(), b"unchanged");
    std::fs::remove_file(&stages).unwrap();
    std::fs::remove_file(&external).unwrap();

    // Native Lance files have no tag xattr and retain LocalFileSystem's
    // metadata. That exception must not apply to a control object.
    let native_path = at(&store, "namespaces/ns/dataset.lance/data/native.lance");
    let native = LocalFileSystem::new();
    native
        .put(&native_path, b"native data".to_vec().into())
        .await
        .unwrap();
    let native_get = store.get(&native_path).await.unwrap();
    assert_eq!(
        native_get.meta.e_tag,
        native.head(&native_path).await.unwrap().e_tag
    );
    assert_eq!(native_get.bytes().await.unwrap(), b"native data".as_slice());

    // A retained handle must not validate an absolute path through a replaced root.
    let moved = root.with_extension("moved");
    std::fs::rename(&root, &moved).unwrap();
    std::fs::create_dir(&root).unwrap();
    assert!(store.get(&native_path).await.is_err());
    std::fs::remove_dir(&root).unwrap();
    std::os::unix::fs::symlink(&moved, &root).unwrap();
    assert!(store.get(&native_path).await.is_err());
    std::fs::remove_file(&root).unwrap();
    std::fs::rename(&moved, &root).unwrap();
    assert!(store.get(&native_path).await.is_ok());

    // An existing root must be private, owned and not a symlink.
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(LocalStore::open(&root).is_err());
    std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
    let link = root.with_file_name("link");
    std::os::unix::fs::symlink(&root, &link).unwrap();
    assert!(LocalStore::open(&link).is_err());
    std::fs::remove_dir_all(scratch_root(&root)).unwrap();
}

/// The one rule for a private directory. An owner other than this process
/// cannot be made without privileges, so that row expects another user ID.
#[test]
fn private_directory_rule_refuses_every_other_directory() {
    use std::os::unix::fs::DirBuilderExt;
    let root = scratch("private-rule");
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .unwrap();
    let (open, shared, other, link, file) = (
        root.join("open"),
        root.join("shared"),
        root.join("other"),
        root.join("link"),
        root.join("file"),
    );
    for (directory, mode) in [(&open, 0o700), (&shared, 0o750), (&other, 0o701)] {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .unwrap();
        std::fs::set_permissions(directory, std::fs::Permissions::from_mode(mode)).unwrap();
    }
    std::os::unix::fs::symlink(&open, &link).unwrap();
    for path in [&link, &link.join(""), &link.join(".")] {
        assert!(private_directory(path).is_err(), "{}", path.display());
    }
    std::fs::write(&file, b"").unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    let uid = rustix::process::geteuid().as_raw();
    for (path, owner, private) in [
        (&open, uid, true),
        (&open, uid.wrapping_add(1), false),
        (&shared, uid, false),
        (&other, uid, false),
        (&link, uid, false),
        (&file, uid, false),
    ] {
        let meta = std::fs::symlink_metadata(path).unwrap();
        assert_eq!(
            private_directory_of(&meta, owner),
            private,
            "{} owned by {owner}",
            path.display()
        );
    }
    assert!(is_private_directory(
        &std::fs::symlink_metadata(&open).unwrap()
    ));
    std::fs::remove_dir_all(root).unwrap();
}

/// A listing re-reads every object it found. One that a concurrent delete
/// removed in between is gone, as on S3; it must not fail the whole listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_store_listing_tolerates_concurrent_deletes() {
    let root = scratch("listing");
    let store = LocalStore::open(&root).unwrap();
    let prefix = at(&store, "namespaces/ns");
    let kept = object(&store);
    store.put(&kept, b"kept".to_vec().into()).await.unwrap();
    for round in 0..3 {
        // Native Lance files, which Lance also deletes without this store
        // (rounds 0 and 1), then control objects (round 2).
        let (directory, objects) = match round {
            0 | 1 => ("namespaces/ns/dataset.lance/data", 400),
            _ => ("namespaces/ns/envelopes", 40),
        };
        std::fs::create_dir_all(root.join(directory)).unwrap();
        for index in 0..objects {
            let name = format!("{directory}/{index:04}");
            if round < 2 {
                std::fs::write(root.join(&name), b"native").unwrap();
            } else {
                let path = at(&store, &name);
                store.put(&path, b"envelope".to_vec().into()).await.unwrap();
            }
        }
        // The first delete waits for the first listing.
        let start = std::sync::Arc::new(std::sync::Barrier::new(2));
        let deleter = {
            let (store, root, start) = (store.clone(), root.clone(), start.clone());
            std::thread::spawn(move || {
                start.wait();
                for index in 0..objects {
                    let name = format!("{directory}/{index:04}");
                    if round == 1 {
                        std::fs::remove_file(root.join(name)).unwrap();
                    } else {
                        store.delete_blocking(&at(&store, &name)).unwrap();
                    }
                }
            })
        };
        start.wait();
        let mut listings = 0;
        loop {
            let listed: Vec<ObjectMeta> = store
                .list(Some(&prefix))
                .try_collect()
                .await
                .unwrap_or_else(|error| panic!("round {round}, listing {listings}: {error}"));
            assert!(listed.iter().any(|object| object.location == kept));
            let delimited = store
                .list_with_delimiter(Some(&at(&store, directory)))
                .await
                .unwrap_or_else(|error| panic!("round {round}, delimited {listings}: {error}"));
            assert!(delimited.objects.len() <= objects);
            listings += 1;
            if deleter.is_finished() {
                break;
            }
        }
        deleter.join().unwrap();
    }
    let listed: Vec<ObjectMeta> = store.list(Some(&prefix)).try_collect().await.unwrap();
    assert_eq!(listed.len(), 1);
    // Any other failure still fails the listing: a control object that lost
    // its version is refused, not skipped.
    let damaged = OpenOptions::new()
        .read(true)
        .write(true)
        .open(root.join("namespaces/ns/head.json"))
        .unwrap();
    rustix::fs::fremovexattr(&damaged, VERSION).unwrap();
    assert!(
        store
            .list(Some(&prefix))
            .try_collect::<Vec<_>>()
            .await
            .is_err()
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Another writer may create the directory of an object while this one looks
/// for the object: that is a missing object, whenever the directory appears.
#[test]
fn local_store_reads_tolerate_concurrent_directory_creation() {
    let root = scratch("directories");
    let store = LocalStore::open(&root).unwrap();
    std::fs::create_dir_all(root.join("namespaces/ns")).unwrap();
    for round in 0..2000 {
        let directory = root.join(format!("namespaces/ns/{round}"));
        let location = at(&store, &format!("namespaces/ns/{round}/object.json"));
        let start = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let creator = scope.spawn(|| {
                start.wait();
                std::fs::create_dir(&directory).unwrap();
            });
            start.wait();
            loop {
                let done = creator.is_finished();
                let read = store.get_blocking(location.clone(), GetOptions::default());
                assert!(
                    matches!(read, Err(Error::NotFound { .. })),
                    "round {round}: {read:?}"
                );
                if done {
                    break;
                }
            }
        });
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// Every write draws a new random tag, so an object deleted and created
/// again never matches a tag of an earlier incarnation, whatever inode it
/// reuses and whatever bytes it holds.
#[tokio::test]
async fn local_store_recreated_objects_never_match_earlier_tags() {
    let root = scratch("recreate");
    let store = LocalStore::open(&root).unwrap();
    let path = object(&store);
    let mut seen = BTreeSet::new();
    let mut earlier: Vec<String> = Vec::new();
    for round in 0..60 {
        // The same bytes every time: same size, often the same inode and tick.
        let created = store
            .put_opts(&path, payload(0, 0).into(), PutMode::Create.into())
            .await
            .unwrap()
            .e_tag
            .unwrap();
        assert!(seen.insert(created.clone()), "round {round} repeated");
        for tag in earlier.iter().rev().take(8) {
            let refused = store
                .put_opts(
                    &path,
                    b"stale".to_vec().into(),
                    PutMode::Update(version(Some(tag.clone()))).into(),
                )
                .await;
            assert!(
                matches!(refused, Err(Error::Precondition { .. })),
                "round {round}: {refused:?}"
            );
        }
        assert_eq!(
            store.head(&path).await.unwrap().e_tag,
            Some(created.clone())
        );
        store.delete(&path).await.unwrap();
        // A deleted object matches nothing, not even its last tag.
        let missing = store
            .put_opts(
                &path,
                b"stale".to_vec().into(),
                PutMode::Update(version(Some(created.clone()))).into(),
            )
            .await;
        assert!(
            matches!(missing, Err(Error::Precondition { .. })),
            "{missing:?}"
        );
        assert!(matches!(
            store.get(&path).await,
            Err(Error::NotFound { .. })
        ));
        earlier.push(created);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A root that a release serialized by a root lock may still write to is
/// refused.
#[test]
fn local_store_refuses_a_root_of_a_release_that_locked_the_root() {
    for name in OLD_ROOT_FILES {
        let root = scratch("old-root");
        std::fs::create_dir_all(&root).unwrap();
        std::fs::set_permissions(&root, std::fs::Permissions::from_mode(0o700)).unwrap();
        std::fs::write(root.join(name), b"").unwrap();
        let error = LocalStore::open(&root).unwrap_err();
        assert!(
            error.get_ref().is_some_and(|source| source.is::<OldRoot>()),
            "{error}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// A staging file is abandoned exactly when nobody holds its lock. The
/// reaper removes those and leaves a live writer's file alone.
#[test]
fn local_store_reaps_only_unlocked_staging_files() {
    let root = scratch("reap");
    let store = LocalStore::open(&root).unwrap();
    put(&store, b"object", PutMode::Create).unwrap();
    let directory = store.root_directory().unwrap();
    let live = store.stage(&directory).unwrap();
    let abandoned = root.join(STAGES).join("abandoned");
    std::fs::write(&abandoned, b"retired private content").unwrap();
    std::fs::set_permissions(&abandoned, std::fs::Permissions::from_mode(0o600)).unwrap();
    assert_eq!(staged(&root).len(), 2);

    store.reap(&directory).unwrap();
    assert_eq!(
        staged(&root),
        std::slice::from_ref(&live.path),
        "only the locked file stays"
    );
    // A delete reaps every time, and still leaves the live writer's file.
    store
        .delete_blocking(&at(&store, "namespaces/ns/missing"))
        .unwrap();
    assert_eq!(staged(&root), std::slice::from_ref(&live.path));

    // The writer is gone without publishing: its file is abandoned now.
    drop(live);
    store.reap(&directory).unwrap();
    assert!(staged(&root).is_empty());
    assert_eq!(read(&store, &root), b"object");
    std::fs::remove_dir_all(root).unwrap();
}

const LANCE_CHILD: &str = "local::tests::lance_append_child_process";

/// `appends` single-row versions from one writer, each a separate commit.
async fn lance_append(uri: &str, writer: i64, appends: i64) {
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};
    let schema = Arc::new(Schema::new(vec![
        Field::new("writer", DataType::Int64, false),
        Field::new("row", DataType::Int64, false),
    ]));
    for row in 0..appends {
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![writer])),
                Arc::new(Int64Array::from(vec![row])),
            ],
        )
        .unwrap();
        let params = WriteParams {
            mode: WriteMode::Append,
            ..Default::default()
        };
        // Lance rebases a lost append itself; a commit that still fails wrote
        // no version, so the row is appended again.
        let mut attempts = 0;
        while let Err(error) = crate::Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch.clone())], schema.clone()),
            uri,
            Some(params.clone()),
        )
        .await
        {
            attempts += 1;
            assert!(attempts < 50, "writer {writer} row {row}: {error}");
        }
    }
}

/// One Lance writer in its own process, started by the commit race below.
#[tokio::test]
#[ignore = "child process of the Lance commit race"]
async fn lance_append_child_process() {
    let uri = std::env::var("FYRR_TEST_LANCE_URI").unwrap();
    let go = std::env::var_os("FYRR_TEST_LOCAL_GO").unwrap();
    while !std::path::Path::new(&go).exists() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let writer = std::env::var("FYRR_TEST_LANCE_WRITER")
        .unwrap()
        .parse()
        .unwrap();
    let appends = std::env::var("FYRR_TEST_LANCE_APPENDS")
        .unwrap()
        .parse()
        .unwrap();
    lance_append(&uri, writer, appends).await;
}

/// Lance commits a version of a local dataset by creating its manifest
/// exclusively. Writers in several processes and tasks, racing with this
/// store's own writes and listings in the same root, each get their own
/// version: none is lost, none is committed twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lance_commits_on_a_local_root_are_exclusive() {
    use arrow_array::Int64Array;
    const PROCESSES: i64 = 4;
    const TASKS: i64 = 4;
    const APPENDS: i64 = 8;
    let root = scratch("lance");
    let store = LocalStore::open(&root).unwrap();
    let dataset_root = root.join("namespaces/ns/dataset.lance");
    let uri = format!("file-object-store://{}", dataset_root.display());
    // As in a namespace: the serving head exists before the dataset.
    let head = object(&store);
    store.put(&head, payload(0, 0).into()).await.unwrap();
    lance_append(&uri, -1, 1).await;

    let go = root.join("go-lance");
    let mut children: Vec<Reaped> = (0..PROCESSES)
        .map(|writer| {
            let process = Command::new(std::env::current_exe().unwrap())
                .args([
                    LANCE_CHILD,
                    "--exact",
                    "--ignored",
                    "--nocapture",
                    "--test-threads=1",
                ])
                .env("FYRR_TEST_LANCE_URI", &uri)
                .env("FYRR_TEST_LOCAL_GO", &go)
                .env("FYRR_TEST_LANCE_WRITER", writer.to_string())
                .env("FYRR_TEST_LANCE_APPENDS", APPENDS.to_string())
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap();
            Reaped(process)
        })
        .collect();
    tokio::time::sleep(Duration::from_millis(500)).await;
    std::fs::write(&go, b"").unwrap();
    let tasks: Vec<_> = (PROCESSES..PROCESSES + TASKS)
        .map(|writer| {
            let uri = uri.clone();
            tokio::spawn(async move { lance_append(&uri, writer, APPENDS).await })
        })
        .collect();
    // The store's control writes and listings share the root with Lance.
    let listed = at(&store, "namespaces/ns/dataset.lance");
    let mut control = 0;
    while tasks.iter().any(|task| !task.is_finished()) {
        store.put(&head, payload(control, 0).into()).await.unwrap();
        let objects: Vec<ObjectMeta> = store.list(Some(&listed)).try_collect().await.unwrap();
        assert!(
            objects
                .iter()
                .all(|object| !object.location.as_ref().contains('#')),
            "a staged Lance file is never listed"
        );
        control += 1;
    }
    for task in tasks {
        task.await.unwrap();
    }
    for child in &mut children {
        assert!(child.wait().unwrap().success());
    }
    assert!(control > 0);

    let commits = (PROCESSES + TASKS) * APPENDS;
    let dataset = crate::Dataset::open(&uri).await.unwrap();
    assert_eq!(
        dataset.version().version,
        1 + commits as u64,
        "every append is exactly one version"
    );
    let versions: Vec<u64> = dataset
        .versions()
        .await
        .unwrap()
        .iter()
        .map(|version| version.version)
        .collect();
    assert_eq!(versions, (1..=1 + commits as u64).collect::<Vec<_>>());
    let manifests = std::fs::read_dir(dataset_root.join("_versions"))
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".manifest")
        })
        .count();
    assert_eq!(manifests as i64, 1 + commits);
    let batch = dataset.scan().try_into_batch().await.unwrap();
    let column = |name: &str| -> Vec<i64> {
        batch
            .column_by_name(name)
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    };
    let rows: BTreeSet<(i64, i64)> = column("writer").into_iter().zip(column("row")).collect();
    assert_eq!(batch.num_rows() as i64, 1 + commits, "no row twice");
    let expected: BTreeSet<(i64, i64)> = (0..PROCESSES + TASKS)
        .flat_map(|writer| (0..APPENDS).map(move |row| (writer, row)))
        .chain([(-1, 0)])
        .collect();
    assert_eq!(rows, expected, "no append lost");
    std::fs::remove_dir_all(root).unwrap();
}

fn scratch_root(root: &std::path::Path) -> &std::path::Path {
    root.parent().and_then(std::path::Path::parent).unwrap()
}

#[tokio::test]
async fn local_cleanup_process_restart_converges_and_preserves_referenced_objects() {
    let root = scratch("cleanup-crash");
    let store = LocalStore::open(&root).unwrap();
    put(&store, b"referenced", PutMode::Create).unwrap();
    let retired = at(&store, "namespaces/ns/retired");
    store
        .put_opts(&retired, b"retired".to_vec().into(), PutMode::Create.into())
        .await
        .unwrap();
    let marker = root.join("unlinked");
    let mut process = child(
        &root,
        "cleanup",
        &[("FYRR_TEST_LOCAL_PAUSE_UNLINKED", marker.as_os_str())],
    );
    let started = std::time::Instant::now();
    while !marker.exists() {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "unlink boundary not reached"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().unwrap();
    process.wait().unwrap();
    let batch = LocalStore::open(&root).unwrap().cleanup_batch();
    batch.delete_blocking(&retired).unwrap();
    batch.finish_cleanup().await.unwrap();
    assert_eq!(read(&store, &root), b"referenced");
    assert!(matches!(
        store.get(&retired).await,
        Err(Error::NotFound { .. })
    ));
    // Several deletions in one directory produce one durability obligation.
    for key in ["a", "b"] {
        let path = at(&store, &format!("namespaces/ns/{key}"));
        store
            .put_opts(&path, b"retired".to_vec().into(), PutMode::Create.into())
            .await
            .unwrap();
        batch.delete_blocking(&path).unwrap();
    }
    assert_eq!(
        batch
            .cleanup_directories
            .as_ref()
            .unwrap()
            .lock()
            .unwrap()
            .len(),
        1
    );
    batch.finish_cleanup().await.unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn local_native_process_restart_preserves_unpublished_reference() {
    let root = scratch("native-durability");
    let store = LocalStore::open(&root).unwrap();
    put(&store, b"old-reference", PutMode::Create).unwrap();
    let native = root.join("namespaces/ns/dataset.lance/data/new.lance");
    std::fs::create_dir_all(native.parent().unwrap()).unwrap();
    std::fs::write(&native, b"native").unwrap();
    let marker = root.join("native-persisted");
    let mut process = child(
        &root,
        "native",
        &[("FYRR_TEST_LOCAL_PAUSE_NATIVE", marker.as_os_str())],
    );
    let start = std::time::Instant::now();
    while !marker.exists() {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "native persistence call boundary"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    process.kill().unwrap();
    process.wait().unwrap();
    let restarted = LocalStore::open(&root).unwrap();
    assert_eq!(read(&restarted, &root), b"old-reference");
    let dataset = at(&restarted, "namespaces/ns/dataset.lance");
    restarted
        .persist_native(
            &dataset,
            &[fyrr_core::envelope::FileRef {
                path: "data/new.lance".into(),
                size_bytes: 6,
                digest: fyrr_core::pages::digest(b""),
            }],
        )
        .unwrap();
    put(&restarted, b"new-reference", PutMode::Overwrite).unwrap();
    assert_eq!(read(&restarted, &root), b"new-reference");
    assert_eq!(std::fs::read(native).unwrap(), b"native");
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer stopped while it holds an object's lock blocks replacements and
/// removals of that object only, and those fail within a bound without
/// writing. Every other object and every create proceeds at once.
#[test]
fn local_store_frozen_holder_bounds_lock_acquisition() {
    let root = scratch("frozen-holder");
    let store = LocalStore::open(&root).unwrap();
    put(&store, b"original", PutMode::Create).unwrap();
    put_at(&store, "namespaces/ns/other", b"other", PutMode::Create).unwrap();
    put_at(&store, "namespaces/ns/retired", b"retired", PutMode::Create).unwrap();
    let marker = root.join("locked");
    let expected = current(&store);
    let result = root.join("holder-result");
    let mut holder = child(
        &root,
        "update",
        &[
            ("FYRR_TEST_LOCAL_PAUSE_LOCKED", marker.as_os_str()),
            ("FYRR_TEST_LOCAL_PAYLOAD", "holder".as_ref()),
            ("FYRR_TEST_LOCAL_EXPECTED", expected.as_ref()),
            ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
        ],
    );
    reached(&marker, &mut holder);

    // Other objects: create, replace, compare-and-swap and remove. One that
    // waited for the held object's lock would fail at the deadline, so their
    // success shows that none did, however slow the disk is.
    let unrelated = || -> Result<()> {
        let fresh = LocalStore::open(&root).unwrap();
        put_at(&fresh, "namespaces/ns/created", b"created", PutMode::Create)?;
        put_at(
            &fresh,
            "namespaces/ns/other",
            b"replaced",
            PutMode::Overwrite,
        )?;
        let (_, tag) = read_at(&fresh, "namespaces/ns/other");
        let swap = PutMode::Update(version(Some(tag)));
        put_at(&fresh, "namespaces/ns/other", b"swapped", swap)?;
        fresh.delete_blocking(&at(&fresh, "namespaces/ns/retired"))
    };
    let others = unrelated();

    // The held object: a replacement and a removal each give up in time.
    let contender = store.clone();
    let (send, receive) = std::sync::mpsc::channel();
    let thread = std::thread::spawn(move || {
        let replaced = put(&contender, b"contender", PutMode::Overwrite);
        let removed = contender.delete_blocking(&object(&contender));
        send.send((replaced, removed)).unwrap();
    });
    // The bound applies to the lock; staging the replacement first flushes,
    // which a busy disk can stretch. This guard is against waiting forever.
    let bounded = receive.recv_timeout(Duration::from_secs(120));
    // A stopped writer's staging file is not abandoned: its lock is held.
    let kept = staged(&root).len();
    // A holder that exited, say killed from outside, released its locks, and
    // then the reaper rightly removed its file.
    let held = holder.try_wait().unwrap().is_none();
    // Release the holder even when a regression blocks someone forever.
    holder.kill().unwrap();
    holder.wait().unwrap();
    thread.join().unwrap();
    others.expect("a held object does not block other objects");
    assert_eq!(read_at(&store, "namespaces/ns/other").0, b"swapped");
    assert_eq!(read_at(&store, "namespaces/ns/created").0, b"created");
    assert!(!root.join("namespaces/ns/retired").exists());
    assert!(
        held,
        "the holder exited before its staging file was counted"
    );
    assert_eq!(kept, 1, "the reaper left the stopped writer's staging file");
    let (replaced, removed) = bounded.expect("lock acquisition exceeded its bound");
    for error in [
        replaced
            .expect_err("a frozen holder retains exclusion")
            .to_string(),
        removed
            .expect_err("a frozen holder retains exclusion")
            .to_string(),
    ] {
        assert!(
            error.contains("storage lock acquisition deadline exceeded"),
            "unexpected storage failure: {error}"
        );
    }
    assert_eq!(read(&store, &root), b"original");
    assert_eq!(current(&store), expected);
    put(
        &LocalStore::open(&root).unwrap(),
        b"recovered",
        PutMode::Overwrite,
    )
    .unwrap();
    assert_eq!(read(&store, &root), b"recovered");
    assert!(staged(&root).is_empty(), "the dead writer's file is reaped");

    // Stopped before it took the lock, a writer blocks nobody at all.
    let marker = root.join("staged");
    let expected = current(&store);
    let mut holder = child(
        &root,
        "update",
        &[
            ("FYRR_TEST_LOCAL_PAUSE_STAGED", marker.as_os_str()),
            ("FYRR_TEST_LOCAL_PAYLOAD", "holder".as_ref()),
            ("FYRR_TEST_LOCAL_EXPECTED", expected.as_ref()),
            ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
        ],
    );
    reached(&marker, &mut holder);
    let replaced = put(&store, b"unblocked", PutMode::Overwrite);
    holder.kill().unwrap();
    holder.wait().unwrap();
    replaced.expect("a writer that holds no lock blocks nobody");
    assert_eq!(read(&store, &root), b"unblocked");
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer that waits for an object's lock holds the inode the name meant
/// when it arrived. If the object is removed and created again meanwhile,
/// the lock it finally gets is on an inode the name no longer means. It must
/// notice and act on the new object, never on the strength of the old lock.
#[test]
fn local_store_waiter_across_delete_and_recreate_acts_on_the_new_object() {
    let root = scratch("waiter");
    let store = LocalStore::open(&root).unwrap();
    for (round, (action, recreate, outcome, bytes)) in [
        // A stale tag is refused against the new object, which is untouched.
        ("update", true, "precondition", b"second".as_slice()),
        // An unconditional write replaces the new object, not the old inode.
        ("overwrite", true, "won", b"waiter".as_slice()),
        // With no new object, the update finds nothing and the overwrite
        // creates one.
        ("update", false, "precondition", b"".as_slice()),
        ("overwrite", false, "won", b"waiter".as_slice()),
    ]
    .into_iter()
    .enumerate()
    {
        let _ = store.delete_blocking(&object(&store));
        put(&store, b"first", PutMode::Create).unwrap();
        let first = current(&store);
        let marker = root.join(format!("opened-{round}"));
        let result = root.join(format!("waiter-{round}"));
        let mut waiter = child(
            &root,
            action,
            &[
                ("FYRR_TEST_LOCAL_HOLD_OPENED", marker.as_os_str()),
                ("FYRR_TEST_LOCAL_PAYLOAD", "waiter".as_ref()),
                ("FYRR_TEST_LOCAL_EXPECTED", first.as_ref()),
                ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
            ],
        );
        // The waiter has the first inode open and has not locked it yet.
        reached(&marker, &mut waiter);
        // However long the writes below take, the waiter spends none of that
        // time waiting for a lock, so its lock wait does not run out.
        std::thread::sleep(LOCK_WAIT + Duration::from_secs(1));
        store.delete_blocking(&object(&store)).unwrap();
        let second = recreate.then(|| {
            put(&store, b"second", PutMode::Create).unwrap();
            current(&store)
        });
        std::fs::write(marker.with_extension("go"), b"").unwrap();
        assert!(waiter.wait().unwrap().success(), "round {round}");
        assert_eq!(
            std::fs::read_to_string(&result).unwrap(),
            outcome,
            "round {round}"
        );
        if bytes.is_empty() {
            assert!(!root.join("namespaces/ns/head.json").exists());
            continue;
        }
        assert_eq!(read(&store, &root), bytes, "round {round}");
        let now = current(&store);
        assert_ne!(now, first, "round {round}");
        assert_eq!(second.is_some_and(|second| second == now), outcome != "won");
    }
    assert!(staged(&root).is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

/// Several processes write the same and different objects at once, while
/// one of them is stopped and resumed repeatedly and another is killed. No
/// compare-and-swap is lost or applied twice, each contested create has one
/// winner, every acknowledged object keeps its bytes, and nothing is left
/// in the staging directory.
#[test]
#[allow(clippy::print_stderr)]
fn local_store_processes_stress_the_same_and_different_objects() {
    use rustix::process::{Pid, Signal, kill_process};
    const PROCESSES: usize = 7;
    const KILLED: usize = PROCESSES - 1;
    let root = scratch("stress");
    let store = LocalStore::open(&root).unwrap();
    let zero = ["0"; PROCESSES].join(",");
    put_at(
        &store,
        "namespaces/ns/counter",
        zero.as_bytes(),
        PutMode::Create,
    )
    .unwrap();
    let go = root.join("go");
    let mut children: Vec<_> = (0..PROCESSES)
        .map(|id| {
            let result = root.join(format!("stress-{id}"));
            let name = id.to_string();
            let process = child(
                &root,
                "stress",
                &[
                    ("FYRR_TEST_LOCAL_GO", go.as_os_str()),
                    ("FYRR_TEST_LOCAL_ID", name.as_ref()),
                    ("FYRR_TEST_LOCAL_RESULT", result.as_os_str()),
                ],
            );
            (process, result)
        })
        .collect();
    std::thread::sleep(Duration::from_millis(500));
    std::fs::write(&go, b"").unwrap();
    // SIGKILL one contender once it is writing: wherever it dies, its locks
    // go with it and its unfinished write is not acknowledged.
    let started = std::time::Instant::now();
    let first = root.join(format!("namespaces/ns/own/{KILLED}-0"));
    while !first.exists() && started.elapsed() < Duration::from_secs(30) {
        std::thread::sleep(Duration::from_millis(1));
    }
    children[KILLED].0.kill().unwrap();
    // SIGSTOP and SIGCONT another, for less than the lock bound each time:
    // the others wait for it at most that long, and a reaper leaves the
    // stopped writer's staging file alone.
    let stopped = Pid::from_child(&children[0].0);
    for _ in 0..10 {
        let _ = kill_process(stopped, Signal::STOP);
        std::thread::sleep(Duration::from_millis(100));
        let _ = kill_process(stopped, Signal::CONT);
        std::thread::sleep(Duration::from_millis(50));
    }
    let mut swapped = BTreeSet::new();
    let mut winners = std::collections::BTreeMap::new();
    // Updates that failed closed and were tried again.
    let mut busy = 0;
    let mut finished = Vec::new();
    // Contenders give up after `STRESS_BUSY` failed-closed updates in a row;
    // any still running past this is killed and reaped when `children` drops.
    let deadline = std::time::Instant::now() + Duration::from_secs(600);
    for (id, (process, result)) in children.iter_mut().enumerate() {
        let status = loop {
            if let Some(status) = process.try_wait().unwrap() {
                break status;
            }
            assert!(
                std::time::Instant::now() <= deadline,
                "contender {id} still running after ten minutes"
            );
            std::thread::sleep(Duration::from_millis(50));
        };
        // The killed contender may have finished first on a fast disk.
        let Ok(log) = std::fs::read_to_string(result) else {
            assert!(id == KILLED && !status.success(), "contender {id}");
            continue;
        };
        assert!(status.success() || id == KILLED, "contender {id}");
        finished.push(id);
        for line in log.lines() {
            let (event, value) = line.split_once(' ').unwrap();
            match event {
                "swapped" => assert!(
                    swapped.insert(value.to_owned()),
                    "two updates succeeded against the tag {value}"
                ),
                "raced" => assert!(
                    winners
                        .insert(value.parse::<usize>().unwrap(), id)
                        .is_none(),
                    "round {value} has two winners"
                ),
                "busy" => busy += 1,
                other => panic!("{other}"),
            }
        }
    }
    eprintln!("updates that failed closed and were tried again: {busy}");
    assert!(finished.len() >= PROCESSES - 1);
    let acknowledged = finished.len() * STRESS_ROUNDS;
    let (bytes, last) = read_at(&store, "namespaces/ns/counter");
    let counts = counts(&bytes);
    // Each finished contender's increments are all there and no other. The
    // killed one adds those it published unacknowledged: at most one for each
    // round it began, as it creates its own key of a round before it touches
    // the counter.
    for id in &finished {
        assert_eq!(counts[*id], STRESS_ROUNDS, "contender {id}: {counts:?}");
    }
    if !finished.contains(&KILLED) {
        let begun = (0..STRESS_ROUNDS)
            .filter(|round| {
                root.join(format!("namespaces/ns/own/{KILLED}-{round}"))
                    .exists()
            })
            .count();
        assert!(counts[KILLED] <= begun, "{counts:?}: {begun} rounds begun");
    }
    assert_eq!(swapped.len(), acknowledged);
    assert!(!swapped.contains(&last));
    for round in 0..STRESS_ROUNDS {
        // A round without a logged winner was won by the killed contender.
        let winner = winners.get(&round).copied().unwrap_or(KILLED);
        let raced = read_at(&store, &format!("namespaces/ns/raced/{round}")).0;
        assert_eq!(raced, payload(round, winner), "round {round}");
        for id in &finished {
            let own = read_at(&store, &format!("namespaces/ns/own/{id}-{round}")).0;
            assert_eq!(own, payload(round, *id));
        }
    }
    LocalStore::open(&root)
        .unwrap()
        .delete_blocking(&at(&store, "namespaces/ns/missing"))
        .unwrap();
    assert!(staged(&root).is_empty());
    std::fs::remove_dir_all(root).unwrap();
}

/// A namespace directory removed between the delimited walk and the check of
/// its prefix is not listed, as a file removed during a listing is not
/// (#399, N78). Any other failure still fails the listing.
#[tokio::test]
async fn local_store_delimited_listing_drops_a_prefix_that_vanished() {
    let root = scratch("vanished-prefix");
    let store = LocalStore::open(&root).unwrap();
    for name in ["namespaces/kept/head.json", "namespaces/gone/head.json"] {
        store
            .put(&at(&store, name), b"{}".to_vec().into())
            .await
            .unwrap();
    }
    let gone = root.join("namespaces/gone");
    let directory = store
        .inner
        .path_to_filesystem(&at(&store, "namespaces/gone"))
        .unwrap();
    DIRECTORY_HOOKS.lock().unwrap().push((
        directory,
        Box::new(move || std::fs::remove_dir_all(&gone).unwrap()),
    ));
    let listed = store
        .list_with_delimiter(Some(&at(&store, "namespaces")))
        .await
        .unwrap();
    assert_eq!(listed.common_prefixes, [at(&store, "namespaces/kept")]);
    std::fs::remove_dir_all(root).unwrap();
}

/// The prefixes of a delimited listing are checked in the directory they share,
/// walked to once (#916): a namespace that is a symlink still fails the listing,
/// wherever it sorts, and the others are listed as they were.
#[tokio::test]
async fn local_store_delimited_listing_checks_each_prefix_in_their_directory() {
    let root = scratch("prefix-directory");
    let store = LocalStore::open(&root).unwrap();
    let names: Vec<String> = (0..20).map(|n| format!("ns{n:02}")).collect();
    for name in &names {
        store
            .put(
                &at(&store, &format!("namespaces/{name}/head.json")),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
    }
    let listed = store
        .list_with_delimiter(Some(&at(&store, "namespaces")))
        .await
        .unwrap();
    let expected: Vec<_> = names
        .iter()
        .map(|name| at(&store, &format!("namespaces/{name}")))
        .collect();
    assert_eq!(listed.common_prefixes, expected);
    let outside = scratch("prefix-directory-outside");
    std::fs::create_dir_all(&outside).unwrap();
    std::fs::write(outside.join("head.json"), b"{}").unwrap();
    std::os::unix::fs::symlink(&outside, root.join("namespaces/ns10-link")).unwrap();
    let refused = store
        .list_with_delimiter(Some(&at(&store, "namespaces")))
        .await
        .unwrap_err();
    assert!(
        refused.to_string().contains("symlink in storage path"),
        "{refused}"
    );
    std::fs::remove_dir_all(outside).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A cleanup batch holds a bounded number of directory descriptors however
/// many directories it deletes in, and a directory emptied by the batch, as
/// that of a retired index segment, is gone once the batch finishes.
#[tokio::test]
async fn cleanup_batch_holds_few_directories_and_removes_the_emptied_ones() {
    let root = scratch("cleanup-directories");
    let store = LocalStore::open(&root).unwrap().cleanup_batch();
    let dataset = root.join("namespaces/ns/dataset.lance");
    std::fs::create_dir_all(dataset.join("_versions")).unwrap();
    std::fs::write(dataset.join("_versions/1.manifest"), b"kept").unwrap();
    let segments: Vec<_> = (0..2000).map(|n| format!("_indices/{n}")).collect();
    for segment in &segments {
        std::fs::create_dir_all(dataset.join(segment)).unwrap();
        std::fs::write(dataset.join(segment).join("part.idx"), b"retired").unwrap();
    }
    let descriptors = || std::fs::read_dir(DESCRIPTORS).unwrap().count();
    let before = descriptors();
    for segment in &segments {
        let file = at(
            &store,
            &format!("namespaces/ns/dataset.lance/{segment}/part.idx"),
        );
        store.delete_blocking(&file).unwrap();
    }
    // Other tests of this process open descriptors too; on main this grew by 2,000.
    let held = descriptors().saturating_sub(before);
    assert!(held < 1000, "{held} descriptors held");
    store.finish_cleanup().await.unwrap();
    for segment in &segments {
        assert!(!dataset.join(segment).exists(), "{segment}");
    }
    assert!(!dataset.join("_indices").exists());
    assert_eq!(
        std::fs::read(dataset.join("_versions/1.manifest")).unwrap(),
        b"kept"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Deleting the last object of a namespace removes its empty directories, so
/// the name is no longer listed; another namespace keeps its own.
#[tokio::test]
async fn local_store_delete_removes_emptied_directories_up_to_the_namespace() {
    let root = scratch("emptied-namespace");
    let store = LocalStore::open(&root).unwrap();
    for name in [
        "namespaces/kept/head.json",
        "namespaces/gone/head.json",
        "namespaces/gone/leases/sync/source.json",
    ] {
        store
            .put(&at(&store, name), b"{}".to_vec().into())
            .await
            .unwrap();
    }
    store
        .delete(&at(&store, "namespaces/gone/leases/sync/source.json"))
        .await
        .unwrap();
    assert!(!root.join("namespaces/gone/leases").exists());
    assert!(root.join("namespaces/gone").exists());
    store
        .delete(&at(&store, "namespaces/gone/head.json"))
        .await
        .unwrap();
    assert!(!root.join("namespaces/gone").exists());
    let listed = store
        .list_with_delimiter(Some(&at(&store, "namespaces")))
        .await
        .unwrap();
    assert_eq!(listed.common_prefixes, [at(&store, "namespaces/kept")]);
    assert!(root.join("namespaces").exists());
    std::fs::remove_dir_all(root).unwrap();
}

/// Deleting a key no file can be at succeeds and changes nothing, as on S3: a
/// name longer than the filesystem holds, a directory, and a key beneath a file,
/// for Lance's files and for control objects alike.
#[tokio::test]
async fn local_store_delete_of_a_key_no_file_can_be_at_succeeds() {
    let root = scratch("no-object");
    let store = LocalStore::open(&root).unwrap();
    let long = "l".repeat(256);
    for base in ["namespaces/ns/dataset.lance/data", "namespaces/ns/leases"] {
        store
            .put(
                &at(&store, &format!("{base}/dir/kept")),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        for key in [
            format!("{base}/{long}"),
            format!("{base}/{long}/x"),
            format!("{base}/dir"),
            format!("{base}/dir/kept/x"),
        ] {
            store.delete(&at(&store, &key)).await.unwrap();
        }
        assert_eq!(
            std::fs::read(root.join(base).join("dir/kept")).unwrap(),
            b"{}"
        );
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A delete fails when a directory above the key is there but cannot be
/// opened: the object may be in it, so nothing is acknowledged.
#[tokio::test]
async fn local_store_delete_below_a_directory_it_cannot_open_fails() {
    if rustix::process::geteuid().is_root() {
        return; // root opens a directory whatever its mode
    }
    let root = scratch("unopenable");
    let store = LocalStore::open(&root).unwrap();
    for base in ["namespaces/ns/dataset.lance/data", "namespaces/ns/leases"] {
        let key = at(&store, &format!("{base}/a"));
        store.put(&key, b"{}".to_vec().into()).await.unwrap();
        let directory = root.join(base);
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o000)).unwrap();
        let deleted = store.delete(&key).await;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(deleted.is_err(), "{base}: {deleted:?}");
        assert_eq!(std::fs::read(directory.join("a")).unwrap(), b"{}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A delete fails when the root path no longer names the held root, here
/// because a directory above it became a file: the object is still in the
/// held root.
#[tokio::test]
async fn local_store_delete_after_its_root_path_changed_fails() {
    let above = scratch("moved-root");
    let root = above.join("root");
    std::fs::create_dir(&above).unwrap();
    let store = LocalStore::open(&root).unwrap();
    let key = at(&store, "namespaces/ns/dataset.lance/data/a.lance");
    store.put(&key, b"{}".to_vec().into()).await.unwrap();
    let moved = above.with_file_name(format!(
        "{}-moved",
        above.file_name().unwrap().to_string_lossy()
    ));
    std::fs::rename(&above, &moved).unwrap();
    std::fs::write(&above, b"file").unwrap();
    let deleted = store.delete(&key).await;
    assert!(deleted.is_err(), "{deleted:?}");
    let kept = moved.join("root/namespaces/ns/dataset.lance/data/a.lance");
    assert_eq!(std::fs::read(kept).unwrap(), b"{}");
    std::fs::remove_file(&above).unwrap();
    std::fs::remove_dir_all(moved).unwrap();
}

/// A put whose directory a delete removed after the put opened it, as the
/// delete of that directory's last object does, opens its directories again
/// and publishes the object.
#[test]
fn local_store_put_into_a_directory_removed_meanwhile_publishes() {
    let root = scratch("removed-directory");
    let store = LocalStore::open(&root).unwrap();
    put_at(&store, "namespaces/ns/head.json", b"{}", PutMode::Create).unwrap();
    let directory = root.join("namespaces/ns/leases");
    let removed = directory.clone();
    DIRECTORY_HOOKS.lock().unwrap().push((
        directory.clone(),
        Box::new(move || std::fs::remove_dir(&removed).unwrap()),
    ));
    put_at(
        &store,
        "namespaces/ns/leases/source.json",
        b"lease",
        PutMode::Create,
    )
    .unwrap();
    assert!(
        DIRECTORY_HOOKS
            .lock()
            .unwrap()
            .iter()
            .all(|(path, _)| *path != directory)
    );
    assert_eq!(
        read_at(&store, "namespaces/ns/leases/source.json").0,
        b"lease"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// Removing the emptied directories is best-effort: a directory the delete
/// cannot remove, here below a parent that is not writable, stays, and the
/// delete of the object succeeds.
#[tokio::test]
async fn local_store_delete_succeeds_when_an_emptied_directory_cannot_be_removed() {
    let root = scratch("unremovable-directory");
    let store = LocalStore::open(&root).unwrap();
    let object = at(&store, "namespaces/ns/leases/source.json");
    store.put(&object, b"{}".to_vec().into()).await.unwrap();
    let parent = root.join("namespaces/ns");
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o500)).unwrap();
    let deleted = store.delete(&object).await;
    std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(0o700)).unwrap();
    deleted.unwrap();
    assert!(!root.join("namespaces/ns/leases/source.json").exists());
    // Root may remove it anyway; any other user cannot.
    if !rustix::process::geteuid().is_root() {
        assert!(root.join("namespaces/ns/leases").exists());
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A cleanup batch prunes emptied directories only after it let go of the
/// descriptors it held: under a descriptor limit that leaves room for the batch
/// and one chain, it deletes in more directories than a flush holds and finishes.
#[test]
fn cleanup_batch_prunes_after_it_lets_its_descriptors_go() {
    let root = scratch("cleanup-limit");
    LocalStore::open(&root).unwrap();
    let dataset = root.join("namespaces/ns/dataset.lance");
    std::fs::create_dir_all(dataset.join("_versions")).unwrap();
    std::fs::write(dataset.join("_versions/1.manifest"), b"kept").unwrap();
    for n in 0..CLEANUP_DIRECTORIES + 44 {
        std::fs::create_dir_all(dataset.join(format!("_indices/{n}"))).unwrap();
        std::fs::write(dataset.join(format!("_indices/{n}/part.idx")), b"retired").unwrap();
    }
    let status = child(&root, "cleanup-limit", &[]).wait().unwrap();
    assert!(status.success(), "{status}");
    assert!(!dataset.join("_indices").exists());
    assert!(dataset.join("_versions/1.manifest").exists());
    std::fs::remove_dir_all(root).unwrap();
}

/// A delete that unlinked the last object of a directory and was killed before
/// it synced that directory leaves the unlink to the page cache. The delete run
/// again finds the object gone and must still sync the directory before it
/// answers, or a power loss could bring the object back after a success.
#[test]
fn local_store_delete_run_again_after_its_unlink_syncs_the_directory() {
    let root = scratch("delete-again");
    let store = LocalStore::open(&root).unwrap();
    put(&store, b"retired", PutMode::Create).unwrap();
    let file = store.inner.path_to_filesystem(&object(&store)).unwrap();
    let directory = file.parent().unwrap().to_owned();
    let marker = root.join("removed");
    let mut process = child(
        &root,
        "delete",
        &[("FYRR_TEST_LOCAL_PAUSE_REMOVED", marker.as_os_str())],
    );
    reached(&marker, &mut process);
    process.kill().unwrap();
    process.wait().unwrap();
    assert!(!file.exists() && directory.exists());
    take_synced();
    store.delete_blocking(&object(&store)).unwrap();
    let synced = take_synced();
    assert!(
        synced
            .iter()
            .any(|path| path.ends_with(directory.strip_prefix(&root).unwrap())),
        "the directory of the unlink was not synced: {synced:?}"
    );
    // A delete of an object that is gone and was synced so is still a success.
    store.delete_blocking(&object(&store)).unwrap();
    // In a cleanup batch the delete run again owes the directory to the batch's
    // sync, as an unlink does.
    put(&store, b"retired", PutMode::Create).unwrap();
    std::fs::remove_file(&marker).unwrap();
    let mut process = child(
        &root,
        "delete",
        &[("FYRR_TEST_LOCAL_PAUSE_REMOVED", marker.as_os_str())],
    );
    reached(&marker, &mut process);
    process.kill().unwrap();
    process.wait().unwrap();
    assert!(!file.exists() && directory.exists());
    let location = object(&store);
    let batch = store.cleanup_batch();
    batch.delete_blocking(&location).unwrap();
    let owed = batch
        .cleanup_directories
        .as_ref()
        .unwrap()
        .lock()
        .unwrap()
        .len();
    assert_eq!(
        owed, 1,
        "the directory of the unlink is not owed to the batch"
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(batch.finish_cleanup()).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A cleanup batch syncs the directory that holds a path when it flushes, not one
/// removed from there since: a delete of a missing object records the directory,
/// another process removes it with its last object and a put makes it again, and
/// the batch then deletes in the new directory.
#[test]
fn cleanup_batch_syncs_a_directory_made_again_after_it_recorded_it() {
    let root = scratch("cleanup-remade");
    let store = LocalStore::open(&root).unwrap();
    put_at(&store, "namespaces/ns/x/last", b"x", PutMode::Create).unwrap();
    let directory = store
        .inner
        .path_to_filesystem(&at(&store, "namespaces/ns/x/last"))
        .unwrap()
        .parent()
        .unwrap()
        .to_owned();
    let batch = store.clone().cleanup_batch();
    batch
        .delete_blocking(&at(&store, "namespaces/ns/x/missing"))
        .unwrap();
    store
        .delete_blocking(&at(&store, "namespaces/ns/x/last"))
        .unwrap();
    assert!(!directory.exists(), "the emptied directory is removed");
    put_at(&store, "namespaces/ns/x/again", b"x", PutMode::Create).unwrap();
    batch
        .delete_blocking(&at(&store, "namespaces/ns/x/again"))
        .unwrap();
    let identity = |metadata: std::fs::Metadata| (metadata.dev(), metadata.ino());
    let held = {
        let directories = batch.cleanup_directories.as_ref().unwrap().lock().unwrap();
        let (_, held) = directories
            .iter()
            .find(|(path, _)| path.ends_with("namespaces/ns/x"))
            .expect("the directory is owed to the batch");
        identity(held.metadata().unwrap())
    };
    assert_eq!(
        held,
        identity(std::fs::metadata(&directory).unwrap()),
        "the batch holds a directory no longer at the path"
    );
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(batch.finish_cleanup()).unwrap();
    std::fs::remove_dir_all(root).unwrap();
}

/// A conditional delete of `head.json`, as `namespace delete` makes, that finds
/// it gone in a directory that is there, as after a delete killed between its
/// unlink and the sync of the directory, syncs the directory before it answers
/// the head missing (which a run again takes for deleted).
#[tokio::test]
async fn local_store_conditional_delete_of_a_missing_object_syncs_the_directory() {
    let root = scratch("conditional-again");
    let store = LocalStore::open(&root).unwrap();
    put(&store, b"{}", PutMode::Create).unwrap();
    put_at(&store, "namespaces/ns/kept.json", b"{}", PutMode::Create).unwrap();
    let tag = current(&store);
    let file = store.inner.path_to_filesystem(&object(&store)).unwrap();
    // The unlink of the killed delete, which no sync of the directory followed.
    std::fs::remove_file(&file).unwrap();
    take_synced_below(&root);
    let deleted = store.delete_if_match(object(&store), tag).await;
    assert!(
        matches!(deleted, Err(Error::NotFound { .. })),
        "{deleted:?}"
    );
    let synced = take_synced_below(&root);
    assert!(
        synced.iter().any(|path| path.ends_with("namespaces/ns")),
        "the directory was not synced: {synced:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A listing whose caller stopped waiting, as a request past its deadline does,
/// stops between entries: it does not go on holding the only blocking thread
/// that another request's read waits for.
#[test]
fn local_store_listing_stops_once_its_caller_went_away() {
    type Gate = Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>;
    let root = scratch("abandoned-listing");
    let store = LocalStore::open(&root).unwrap();
    for name in ["namespaces/a/head.json", "namespaces/b/head.json"] {
        put_at(&store, name, b"{}", PutMode::Create).unwrap();
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .build()
        .unwrap();
    let directory = |name: &str| {
        store
            .inner
            .path_to_filesystem(&at(&store, &format!("namespaces/{name}")))
            .unwrap()
    };
    // The check of the first prefix, whichever it is, waits until the caller
    // went away; the check of the other one is recorded.
    let (entered, entering) = std::sync::mpsc::channel();
    let (go, going) = std::sync::mpsc::channel::<()>();
    let first: Arc<std::sync::Mutex<Gate>> =
        Arc::new(std::sync::Mutex::new(Some((entered, going))));
    let checked = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let hook = |first: Arc<std::sync::Mutex<Gate>>, checked: Arc<std::sync::atomic::AtomicBool>| {
        Box::new(move || {
            let waiting = first.lock().unwrap().take();
            match waiting {
                Some((entered, going)) => {
                    entered.send(()).unwrap();
                    going.recv().unwrap();
                }
                None => checked.store(true, std::sync::atomic::Ordering::SeqCst),
            }
        }) as Box<dyn FnOnce() + Send>
    };
    DIRECTORY_HOOKS.lock().unwrap().extend([
        (directory("a"), hook(first.clone(), checked.clone())),
        (directory("b"), hook(first, checked.clone())),
    ]);
    let listing = {
        let store = store.clone();
        runtime.spawn(async move {
            let prefix = at(&store, "namespaces");
            store.list_with_delimiter(Some(&prefix)).await
        })
    };
    entering.recv_timeout(Duration::from_secs(30)).unwrap();
    listing.abort();
    assert!(runtime.block_on(listing).unwrap_err().is_cancelled());
    go.send(()).unwrap();
    // The one blocking thread runs this once the listing let it go.
    runtime.block_on(store.blocking(|_| Ok(()))).unwrap();
    assert!(
        !checked.load(std::sync::atomic::Ordering::SeqCst),
        "the listing went on after its caller went away"
    );
    let (a, b) = (directory("a"), directory("b"));
    DIRECTORY_HOOKS
        .lock()
        .unwrap()
        .retain(|(path, _)| path != &a && path != &b);
    std::fs::remove_dir_all(root).unwrap();
}
