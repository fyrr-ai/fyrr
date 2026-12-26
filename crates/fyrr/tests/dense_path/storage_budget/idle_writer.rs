//! The storage requests of an idle writer service: each tick, after a purge
//! or a publication, with a directory, held-back content and many namespaces.
use super::*;

/// A running writer service, stopped when dropped, also when a check fails.
struct Service(std::process::Child, Arc<AtomicBool>);
impl Drop for Service {
    fn drop(&mut self) {
        // Mark teardown before the service is stopped mid-observation.
        self.1.store(true, std::sync::atomic::Ordering::SeqCst);
        let _ = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status();
        let _ = self.0.wait();
    }
}

/// Publications made before the writer service starts. Work that grows with
/// the history shows as storage requests that grow with this number.
/// They, the namespace's first publication and the one `writer maintain`
/// makes form a history of six.
const PUBLICATIONS: usize = 4;
/// Seconds after the service settled that it is watched for sync workers:
/// past the minute after the last worker ended, when one used to be started
/// again whatever its intervals.
const RESPAWN_WINDOW_SECS: u64 = 70;

/// Idle ticks of the committer measured once the service has settled: more
/// than `IDLE_TICK_BUDGET`, so that one more request per tick exceeds the tick
/// the budget adds.
const TICKS: usize = 20;
/// Storage requests of one idle committer tick, other than reads of
/// publication manifests: the head, the envelope listing and one HEAD of the
/// manifest of the version after the served one (3 measured; 9 while each tick
/// opened the dataset and asked for its latest version, 11 before the policy
/// and the identity were kept by digest). None of them writes. A service
/// with sources also watches the head (one more read per tick, passed as
/// `held`).
const IDLE_TICK_BUDGET: usize = 3;
/// Reads of publication manifests by one idle tick: none, the served manifest
/// is kept once read (1 before). A walk of the history would read
/// `PUBLICATIONS` or more.
const IDLE_TICK_MANIFESTS: usize = 0;

/// Watches a running writer service: waits until it has written nothing for
/// two seconds in a row, after its first seconds, then follows it for `TICKS`
/// seconds and at least `TICKS` idle ticks of the committer. Returns when it settled, where the window
/// starts in `seen`, the window's requests, the ticks its budget covers, and
/// the committer's published ticks in it.
fn watch_idle(
    child: &mut std::process::Child,
    seen: &Seen,
    log: &Path,
) -> (std::time::Instant, usize, Vec<String>, usize, usize) {
    // Startup runs a sync worker per source, which finds nothing due. The
    // service is idle once, after its first seconds, two seconds in a row
    // write nothing.
    let started = std::time::Instant::now();
    let (mut quiet, mut mark) = (0, None);
    wait_until(
        "the service settles",
        Duration::from_secs(120),
        Duration::from_secs(1),
        || {
            assert!(
                child.try_wait().unwrap().is_none(),
                "the writer service exited"
            );
            let writes = mark.map(|mark| {
                let writes: Vec<_> = seen
                    .all(mark)
                    .into_iter()
                    .filter(|request| writes_storage(request))
                    .collect();
                (writes, seen.len() > mark)
            });
            quiet = match &writes {
                Some((writes, read)) if writes.is_empty() && *read => quiet + 1,
                _ => 0,
            };
            mark = Some(seen.len());
            if quiet >= 2 && started.elapsed() >= Duration::from_secs(5) {
                Ok(())
            } else {
                Err((writes, std::fs::read_to_string(log).unwrap_or_default()))
            }
        },
    );
    let events = |event: &str| {
        std::fs::read_to_string(log)
            .unwrap()
            .matches(&format!("writer_service event={event}"))
            .count()
    };
    let (settled, mark, idle_before, published_before) = (
        std::time::Instant::now(),
        seen.len(),
        events("idle"),
        events("published"),
    );
    // The window lasts `TICKS` seconds. A loaded host ticks late, so it ends
    // only after the service logged `TICKS` idle ticks.
    std::thread::sleep(Duration::from_secs(u64::try_from(TICKS).unwrap()));
    wait_until(
        &format!("the committer ticks idle {TICKS} times or publishes"),
        Duration::from_secs(120).saturating_sub(settled.elapsed()),
        Duration::from_millis(100),
        || {
            // Requests first: a tick logged after them only adds to the budget.
            let requests = seen.all(mark);
            let window = settled.elapsed();
            let (idle, published) = (
                events("idle") - idle_before,
                events("published") - published_before,
            );
            assert!(
                child.try_wait().unwrap().is_none(),
                "the writer service exited"
            );
            if idle < TICKS && published == 0 {
                return Err(idle);
            }
            // The budget follows the window's length, not the logged ticks:
            // the 1 s coalescing timer starts a tick per second of it, one
            // more may be under way at its start, and the service's watch of
            // the head reads it every second whatever the committer does. A
            // committer that ticks faster than its timer exceeds it.
            let seconds = usize::try_from(window.as_secs()).unwrap();
            Ok((settled, mark, requests, seconds + 1, published))
        },
    )
}

/// The budget of an idle window of `ticks`: no write, the ticks' reads, `held`
/// more of each, and one manifest read per tick.
fn assert_idle_window(requests: Vec<String>, ticks: usize, published: usize, held: usize) {
    let (manifests, rest): (Vec<_>, Vec<_>) = requests
        .into_iter()
        .partition(|request| request.starts_with("GET publications/"));
    assert_eq!(published, 0, "an idle service committed");
    let writes: Vec<_> = rest
        .iter()
        .filter(|request| writes_storage(request))
        .collect();
    assert!(writes.is_empty(), "an idle service wrote {writes:?}");
    within(
        "idle writer, manifest reads",
        (0, manifests),
        IDLE_TICK_MANIFESTS * ticks,
        0,
    );
    within(
        "idle writer, other requests",
        (0, rest),
        (IDLE_TICK_BUDGET + held) * ticks,
        0,
    );
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_stays_within_its_storage_request_budget() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    // Before the first of the sources.
    let (head, sources) = text.split_once("[[sources]]").unwrap();
    let text = format!("{head}[writer.commit]\ncoalescing_timer = \"1s\"\n[[sources]]{sources}");
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut texts = Vec::new();
    for i in 0..PUBLICATIONS {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        success(&config, &["writer", "commit"]);
    }
    // The service maintains a namespace that was never maintained, which is not
    // idle; it is measured once that is done.
    success(&config, &["writer", "maintain"]);

    // Give the service a real permissions cursor to observe on startup.
    let metrics = free_address();
    let input = root.join("input.json");
    std::fs::write(&input, r#"{"epoch":0}"#).unwrap();
    let text = format!(
        "{text}\n[writer.serve]\nmetrics_listen='{metrics}'\n\
        [[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n\
        intervals={{ permissions='5m' }}\nscope={{ fixture='{}' }}\n",
        input.display()
    );
    std::fs::write(&config, &text).unwrap();
    super::super::hosts::worker_sync(&config, &["incremental"]);

    // Only the service runs behind the observer.
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let log = root.join("service.log");
    let mut service = Service(
        super::super::hosts::worker_command(&service)
            .args(["writer", "serve", "--jobs", "1"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop.clone(),
    );
    let child = &mut service.0;
    let (settled, mark, requests, ticks, published) = watch_idle(child, &seen, &log);
    // Scraping repeatedly must stay within the same
    // budget as the idle ticks alone, including the head watch.
    let client = reqwest::Client::new();
    for _ in 0..32 {
        let probe = client
            .get(format!("http://{metrics}/healthz"))
            .send()
            .await
            .unwrap();
        assert_eq!(probe.status(), 200);
        let body = client
            .get(format!("http://{metrics}/metrics"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert!(
            body.contains("fyrr_writer_missing_source_reads{kind=\"permissions\"} 0\n"),
            "{body}"
        );
    }
    let scraped = seen.all(mark);
    let elapsed = usize::try_from(settled.elapsed().as_secs()).unwrap();
    assert_idle_window(scraped, elapsed + 1, published, 1);
    // Past the minute after which a sync worker used to be started again
    // whatever its intervals: a source with nothing due starts none, and the
    // service writes nothing. A worker reads its cursors first.
    std::thread::sleep(
        (settled + Duration::from_secs(RESPAWN_WINDOW_SECS))
            .saturating_duration_since(std::time::Instant::now()),
    );
    let all = seen.all(mark);
    assert!(
        child.try_wait().unwrap().is_none(),
        "the writer service exited"
    );
    drop(service);
    let workers: Vec<_> = all
        .iter()
        .filter(|request| request.contains(" cursors/"))
        .cloned()
        .collect();
    within(
        "idle writer, sync workers past the first minute",
        (0, workers),
        0,
        0,
    );
    let writes: Vec<_> = all
        .iter()
        .filter(|request| writes_storage(request))
        .cloned()
        .collect();
    within(
        "idle writer, writes over the whole window",
        (0, writes),
        0,
        0,
    );

    // The service has sources, so its head watch reads the head once a tick.
    assert_idle_window(requests, ticks, published, 1);
    std::fs::remove_dir_all(root).unwrap();
}

/// The idle window of a committer without workers.
fn idle_committer(commit: &Path, root: &Path) -> (Vec<String>, usize, usize) {
    let seen = Seen::default();
    let text = std::fs::read_to_string(commit).unwrap();
    let text = text.split("[[sources]]").next().unwrap().replace_exactly(
        "[writer.commit]\n",
        "[writer.serve]\nmaintenance=false\n[writer.commit]\ncoalescing_timer='1s'\n",
        1,
    );
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let log = root.join("service.log");
    let mut service = Service(
        Command::new(crate::common::binary())
            .arg("--config")
            .arg(&service)
            .args(["writer", "serve", "--jobs", "1"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop.clone(),
    );
    let (_, _, requests, ticks, published) = watch_idle(&mut service.0, &seen, &log);
    drop(service);
    (requests, ticks, published)
}

/// A writer service without sources and with its committer off has no worker
/// to wake on a new head: once started, it asks storage for nothing.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_service_without_sources_or_committer_reads_nothing() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    success(&config, &["writer", "namespace", "create"]);
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.split("[[sources]]").next().unwrap().to_owned()
        + "[writer.serve]\ncommitter=false\n[writer.commit]\ncoalescing_timer='1s'\n";
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let log = root.join("service.log");
    let service = Service(
        Command::new(crate::common::binary())
            .arg("--config")
            .arg(&service)
            .args(["writer", "serve", "--jobs", "1"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop.clone(),
    );
    wait_until(
        "the service starts",
        Duration::from_secs(120),
        Duration::from_millis(100),
        || {
            let text = std::fs::read_to_string(&log).unwrap();
            if text.contains("writer_service event=started") {
                Ok(())
            } else {
                Err(text)
            }
        },
    );
    let mark = seen.len();
    std::thread::sleep(Duration::from_secs(u64::try_from(TICKS).unwrap()));
    let requests = seen.since(mark);
    drop(service);
    within("writer without sources or committer", requests, 0, 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer service of the write API without sources reads the head once an idle
/// tick, for its committer: no watch of the head wakes workers it does not have.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_without_sources_reads_the_head_once_a_tick() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1)
        + "[writer.serve]\nmaintenance=false\n";
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt"]);
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    drop(writer);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;
    let log = root.join("service.stderr");
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    let heads = requests.iter().filter(|r| *r == "GET head.json").count();
    within(
        "idle writer without sources, head reads",
        (heads, Vec::new()),
        0,
        ticks,
    );
    assert_idle_window(requests, ticks, published, 0);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A service that publishes while it keeps the dataset of the version served
/// before stays idle afterwards: its next ticks look at the new version, take
/// no lease and write nothing. A dataset kept under the namespace alone would
/// see the new version as one no head published.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_stays_idle_after_it_publishes_a_new_version() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1)
        + "[writer.serve]\nmaintenance=false\n";
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt", "red hat"]);
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    drop(writer);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;
    let log = root.join("service.stderr");
    // Idle ticks first: the service now keeps the served version's dataset.
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_idle_window(requests, ticks, published, 0);
    let before = std::fs::read_to_string(&log)
        .unwrap()
        .matches("writer_service event=published")
        .count();
    let body = json!({"upserts": [{"id": "b", "text": "red hat"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    wait_until(
        "the service publishes",
        Duration::from_secs(120),
        Duration::from_millis(100),
        || {
            let text = std::fs::read_to_string(&log).unwrap();
            let published = text.matches("writer_service event=published").count();
            if published == before {
                Err(text)
            } else {
                Ok(())
            }
        },
    );
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_idle_window(requests, ticks, published, 0);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// On S3, an idle tick asks the dataset one thing: whether the version after
/// the served one exists, by one HEAD of its manifest. It lists no versions,
/// and under an unchanged head opens no dataset again.
#[tokio::test]
#[ignore = "real executable and real S3; scripts/ci"]
async fn an_idle_writer_service_probes_one_manifest_a_tick_on_real_s3() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::S3);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1)
        + "[writer.serve]\nmaintenance=false\n";
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt"]);
    let writer = Writer::start(&config, &root, address).await;
    let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &body).await.0, 200);
    drop(writer);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;
    let log = root.join("service.stderr");
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_eq!(published, 0, "an idle service committed");
    // A listing's prefix is in its query, percent-encoded.
    let dataset: Vec<String> = requests
        .iter()
        .filter(|r| r.contains("dataset.lance/") || r.contains("dataset.lance%2F"))
        .cloned()
        .collect();
    let listings: Vec<&String> = dataset
        .iter()
        .filter(|r| r.starts_with("LIST") || r.contains("list-type=2"))
        .collect();
    assert!(
        listings.is_empty(),
        "an idle tick listed versions: {listings:?}"
    );
    within(
        "idle writer on S3, dataset requests",
        (0, dataset),
        ticks,
        0,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// After a purge an idle tick reads no envelope of the sources that are left: the
/// log is listed, and an ID states its source.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_after_a_purge_stays_within_its_storage_request_budget() {
    use super::hosts::{command, worker_sync};
    use super::incremental_source::{doc, fixture, input, publish, publish_initial, small_groups};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for epoch in 2..7 {
        let content = [[doc("c", &format!("r{epoch}"), "fixture document 2")]];
        input(&root, json!({"epoch":epoch,"content":content}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    }
    command(
        &commit,
        &["writer", "source", "purge", "allowed", "--confirm"],
    );
    publish(&commit);
    small_groups(&[&commit]);
    let status = success(&commit, &["writer", "status"]);
    assert!(status["envelopes"].as_u64() > Some(6), "{status}");
    let (requests, ticks, published) = idle_committer(&commit, &root);
    let bodies = requests.iter().filter(|r| r.contains(" envelopes/env-"));
    assert_eq!(bodies.count(), 0, "{requests:#?}");
    // The members of the source, and the listing for what a worker of the purged
    // source put late.
    assert_idle_window(requests, ticks, published, 2);
    std::fs::remove_dir_all(root).unwrap();
}

/// Reads of identity inputs, policies and identities by one idle tick of a
/// namespace with a directory and a source whose members are published: none.
/// The served identity names them, and nothing pending can change it.
const IDLE_IDENTITY_READS: [&str; 5] = [
    "GET policy",
    "GET identity",
    "GET directory",
    "GET members",
    "GET grants",
];

/// An idle tick of a namespace with a snapshot directory and a members source
/// reads neither them nor the policy and identity it serves.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_with_a_directory_reads_no_identity_input() {
    use super::hosts::worker_sync;
    use super::incremental_source::{fixture, input, publish, publish_initial};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let mut directory = super::directory::snapshot(&loaded.config, "snapshot");
    directory.hashing = super::directory::artifact(&commit).await.1.hashing;
    directory.users.push(super::directory::user(
        &loaded.config,
        "fixture@example.test",
    ));
    let file = root.join("directory-snapshot.json");
    std::fs::write(&file, fyrr_core::write_contract(&directory)).unwrap();
    let text = std::fs::read_to_string(&commit).unwrap();
    // The service's committer ticks by `[writer.commit]`, which this fixture has not.
    assert!(!text.contains("[writer.commit]"));
    // Before the first of the sources: `idle_committer` reads only what precedes them.
    let (head, sources) = text.split_once("[[sources]]").unwrap();
    let text = format!(
        "{head}[identity.directory]\nprovider='snapshot'\nsnapshot_file='{}'\n[writer.commit]\n[[sources]]{sources}",
        file.display()
    );
    std::fs::write(&commit, text).unwrap();
    success(&commit, &["writer", "sync", "--directory"]);
    input(
        &root,
        json!({"epoch":2,"members":[
            {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]},
            {"last":true,"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    publish(&commit);
    let identity = super::directory::artifact(&commit).await.1;
    let inputs = identity.inputs.unwrap_or_default();
    assert!(inputs.len() >= 2, "{inputs:?}");
    let (requests, ticks, published) = idle_committer(&commit, &root);
    let kinds = by_kind(&requests);
    let read: Vec<_> = IDLE_IDENTITY_READS
        .iter()
        .map(|kind| (*kind, kinds.get(*kind).copied().unwrap_or(0)))
        .collect();
    assert_eq!(
        read,
        IDLE_IDENTITY_READS.map(|kind| (kind, 0)),
        "{ticks} ticks: {kinds:?}"
    );
    assert_idle_window(requests, ticks, published, 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// What one idle tick adds to `IDLE_TICK_BUDGET` while one content envelope is
/// held back by a permissions read of two parts that was rejected: the envelope,
/// the two cursors and the two parts (5 measured), and one more read of a dataset
/// with many versions. It does not follow what the log holds.
const HELD_BACK_TICK_BUDGET: usize = 6;

/// Content that a commit holds back is no work for a service: it takes no lease,
/// and of the log it reads the chains of that content, not what was applied.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_with_held_back_content_stays_within_its_storage_request_budget() {
    use super::hosts::worker_sync;
    use super::incremental_source::{
        doc, fixture, input, many_readers, publish, publish_initial, small_groups,
    };
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    small_groups(&[&commit]);
    let refused = json!([{"id":"a","revision":"p2","readers":many_readers()}]);
    input(&root, json!({"epoch":2,"permissions":[refused]}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":3,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (requests, ticks, published) = idle_committer(&commit, &root);
    let status = success(&commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 1, "{status}");
    assert_idle_window(requests, ticks, published, HELD_BACK_TICK_BUDGET);
    std::fs::remove_dir_all(root).unwrap();
}

/// Reads of a namespace nobody writes to on the first (cold) pass: its head and the manifest that
/// it serves. Subsequent passes while the immutable manifest pointer is unchanged read only the head.
const SWEEP_COLD_NAMESPACE_READS: [&str; 2] = ["head.json", "publications/"];
const SWEEP_WARM_NAMESPACE_READS: [&str; 1] = ["head.json"];
/// Both local deployments fit in a single directory batch.
const SWEEP_LISTINGS: usize = 1;

/// Once per `VERSION_GRACE` a writer service lists its deployment and reads the head and the served
/// manifest of each namespace that nobody writes to, and writes nothing where no maintenance is
/// due. Between two looks they cost nothing.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_reads_one_idle_namespace_once_an_hour() {
    sweep_stays_within_its_budget(1).await;
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_reads_each_of_100_idle_namespaces_once_an_hour() {
    sweep_stays_within_its_budget(100).await;
}

async fn sweep_stays_within_its_budget(idle: usize) {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    use object_store::ObjectStoreExt;
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
    std::fs::write(&config, &text).unwrap();
    embed(&root, &["blue shirt"]);
    let writer = Writer::start(&config, &root, address).await;
    for name in ["dense-fixture", "shop-0"] {
        let body = json!({"upserts": [{"id": "a", "text": "blue shirt"}]});
        assert_eq!(writer.post(WRITE_KEY, name, &body).await.0, 200);
    }
    let log = root.join("service.stderr");
    wait_until(
        "the service maintains both namespaces",
        Duration::from_secs(120),
        Duration::from_millis(100),
        || {
            let text = std::fs::read_to_string(&log).unwrap();
            if text.matches("event=maintained").count() >= 2 {
                Ok(())
            } else {
                Err(text)
            }
        },
    );
    drop(writer);
    // The look at a namespace reads nothing else of it. `put`: a local object has a tag.
    let mut of = fyrr_core::config::load(&config).unwrap().config;
    of.namespace.name = "shop-0".into();
    let (store, root_of) = fyrr_storage::namespace_store(&of).unwrap();
    let published = fyrr_storage::optional_head(&of).await.unwrap();
    let manifest = published.unwrap().content.unwrap().manifest;
    for object in ["head.json", &manifest] {
        let from = object_store::path::Path::from(format!("{root_of}/{object}"));
        let bytes = store.get(&from).await.unwrap().bytes().await.unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        for n in 1..idle {
            let name = format!("shop-{n}");
            let to = from.as_ref().replace("/shop-0/", &format!("/{name}/"));
            let text = text.replace_exactly("\"shop-0\"", &format!("\"{name}\""), 1);
            store.put(&to.into(), text.into()).await.unwrap();
        }
    }

    // By namespace and method: what `Seen` shows names no namespace.
    let swept = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = Seen::default();
    let hook: BoundaryHook = {
        let (swept, also) = (swept.clone(), seen.hook());
        Arc::new(move |request, body, after| {
            let line = request.lines().next().unwrap_or_default();
            let of_deployment = line.contains("LISTDIR") || line.contains("/namespaces/shop-");
            if !after && of_deployment {
                swept.lock().unwrap().push(line.to_owned());
            }
            also(request, body, after)
        })
    };
    let text = std::fs::read_to_string(&config).unwrap();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, hook);
    let mut writer = Writer::start(&service, &root, address).await;
    let take = || std::mem::take(&mut *swept.lock().unwrap());
    let assert_one_look = |requests: Vec<String>, expected_reads: &[&str]| {
        let listings = requests.iter().filter(|r| r.contains("LISTDIR")).count();
        assert_eq!(listings, SWEEP_LISTINGS, "{requests:#?}");
        assert_eq!(
            requests.len(),
            SWEEP_LISTINGS + expected_reads.len() * idle,
            "{requests:#?}"
        );
        for n in 0..idle {
            for read in expected_reads {
                let path = format!("/namespaces/shop-{n}/{read}");
                let reads = requests
                    .iter()
                    .filter(|r| r.starts_with("GET ") && r.contains(&path));
                assert_eq!(reads.count(), 1, "{path}");
            }
        }
    };
    // The look at the start (cold manifest cache), and a window in which there is none.
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_one_look(take(), &SWEEP_COLD_NAMESPACE_READS);
    assert_idle_window(requests, ticks, published, 0);
    let (mark, began) = (seen.len(), std::time::Instant::now());
    fyrr_core::clock::advance(fyrr_core::limits::VERSION_GRACE).unwrap();
    let (_, _, _, _, published) = watch_idle(&mut writer.child, &seen, &log);
    let requests = seen.all(mark);
    let ticks = usize::try_from(began.elapsed().as_secs()).unwrap() + 1;
    assert_eq!(published, 0);
    let writes: Vec<_> = requests.iter().filter(|r| writes_storage(r)).collect();
    assert!(writes.is_empty(), "it wrote {writes:?}");
    assert_one_look(take(), &SWEEP_WARM_NAMESPACE_READS);
    within(
        "idle writer with idle namespaces",
        (0, requests),
        (IDLE_TICK_BUDGET + IDLE_TICK_MANIFESTS) * ticks
            + SWEEP_LISTINGS
            + SWEEP_WARM_NAMESPACE_READS.len() * idle,
        0,
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer that wrote to many namespaces costs, idle, what one namespace costs: between two looks
/// at its deployment only the configured one is read, and nothing is written.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_idle_writer_service_that_wrote_to_many_namespaces_stays_within_the_budget_of_one() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("coalescing_timer='10m'", "coalescing_timer='1s'", 1);
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let mut writer = Writer::start(&service, &root, address).await;

    let names = ["dense-fixture", "shop-a", "shop-b", "shop-c", "shop-d"];
    let texts = [
        "blue shirt",
        "red hat",
        "green coat",
        "black scarf",
        "white sock",
    ];
    embed(&root, &texts);
    let api = &writer;
    let replies = futures::future::join_all(names.iter().zip(texts).map(|(name, text)| {
        let body = json!({"upserts": [{"id": "a", "text": text}]});
        async move { api.post(WRITE_KEY, name, &body).await }
    }))
    .await;
    for reply in replies {
        assert_eq!(reply, (200, json!({"upserted": 1, "deleted": 0})));
    }

    let log = root.join("service.stderr");
    let (_, _, requests, ticks, published) = watch_idle(&mut writer.child, &seen, &log);
    assert_idle_window(requests, ticks, published, 0);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_started_during_a_storage_outage_publishes_after_recovery() {
    let (config, root) = setup_sized(Backend::Local, 2);
    success(&config, &["writer", "namespace", "create"]);
    hosts::worker_sync(&config, &["allowed"]);
    let text =
        std::fs::read_to_string(&config).unwrap() + "\n[writer.commit]\ncoalescing_timer='1s'\n";
    let down = Arc::new(AtomicBool::new(true));
    let outage = down.clone();
    let (path, stop, _observer) = behind(
        root.join("service.toml"),
        &text,
        Arc::new(move |request, _, after| {
            !after && request.contains("/head.json ") && outage.load(Ordering::SeqCst)
        }),
    );
    let log = root.join("service.log");
    let mut service = Service(
        hosts::worker_command(&path)
            .args(["writer", "serve", "--jobs", "1"])
            .stdout(Stdio::null())
            .stderr(std::fs::File::create(&log).unwrap())
            .spawn()
            .unwrap(),
        stop,
    );
    for event in [
        "event=commit_failed code=storage_unavailable",
        "event=published",
    ] {
        wait_until(
            event,
            Duration::from_secs(60),
            Duration::from_millis(100),
            || {
                let text = std::fs::read_to_string(&log).unwrap();
                assert!(service.0.try_wait().unwrap().is_none(), "{text}");
                text.contains(event).then_some(()).ok_or(text)
            },
        );
        down.store(false, Ordering::SeqCst);
    }
    drop(service);
    assert!(
        !incremental_source::source_roots(&config, "allowed")
            .await
            .is_empty()
    );
    std::fs::remove_dir_all(root).unwrap();
}
