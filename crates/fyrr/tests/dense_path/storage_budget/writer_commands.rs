//! The storage requests of writer commands: syncs, status and receipts,
//! maintenance runs and source commands.
use super::*;

/// Requests of `fyrr writer sync SRC --due` of a source of four kinds with
/// nothing due, by kind: each kind's head and cursor, the policy once, and the
/// served manifest (main: 14 heads and 10 policies).
const NOT_DUE_REQUESTS: [(&str, usize); 4] = [
    ("GET cursors", 4),
    ("GET head.json", 8),
    ("GET policy", 1),
    ("GET publications", 1),
];

/// Requests of `fyrr writer sync SRC --kind content` of the same source, whose
/// provider sends what is published: one due content kind with no pending
/// envelope, measured on main.
const DUE_CONTENT_REQUESTS: [(&str, usize); 10] = [
    ("GET .namespace-delete.json", 2),
    ("GET cursors", 1),
    ("GET dataset.lance", 13),
    ("GET head.json", 5),
    ("GET policy", 1),
    ("GET publications", 2),
    ("HEAD dataset.lance", 3),
    ("LIST envelopes", 1),
    ("PUT cursors", 4),
    ("PUT envelopes", 1),
];

/// A sync of a source with nothing due, which is what a writer service's idle
/// wake of the source runs, reads the head and the policy once, not once per
/// helper of each kind. One due content kind with no pending envelope stays
/// within what was measured. The first kind a worker reads runs in the host
/// that discovered its provider, and every other kind in one of its own.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_sync_worker_stays_within_its_storage_request_budget() {
    use super::hosts::{earlier_release, worker_command};
    use super::incremental_source::{fixture, publish_initial};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // The first run reads what is due since the fixture, its listing too.
    let first = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--due"])
        .output()
        .unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let seen = Seen::default();
    let text = unrenewed(&worker);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    // Every provider host appends a line as it starts.
    let log = root.join("hosts.log");
    let logged = earlier_release(&worker, &format!("open({log:?}, 'a').write('host\\n')"));
    let started = || std::fs::read_to_string(&log).unwrap().lines().count();
    let output = worker_command(&observed)
        .env("PYTHONPATH", &logged)
        .args(["writer", "sync", "incremental", "--due"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    for kind in report["kinds"].as_array().unwrap() {
        assert_eq!(kind["skipped"], "interval_not_due", "{report}");
    }
    // Each kind reads its head after its cursor: a rejection published in
    // between, which rewinds the cursor, is seen.
    let requests = seen.all(0);
    let mut after_cursor = false;
    for request in &requests {
        if request.starts_with("GET cursors/") {
            assert!(
                !after_cursor,
                "a cursor without a head after it: {requests:?}"
            );
            after_cursor = true;
        } else if request == "GET head.json" {
            after_cursor = false;
        }
    }
    assert!(
        !after_cursor,
        "a cursor without a head after it: {requests:?}"
    );
    let kinds = by_kind(&requests);
    assert_eq!(
        kinds.into_iter().collect::<Vec<_>>(),
        NOT_DUE_REQUESTS
            .iter()
            .map(|(kind, n)| ((*kind).to_owned(), *n))
            .collect::<Vec<_>>(),
        "{report}"
    );
    // The command's inventory worker, a metadata worker for each of the two
    // providers the configuration names, then the source's worker.
    assert_eq!(started(), 4);
    let mark = seen.len();
    let output = worker_command(&observed)
        .env("PYTHONPATH", &logged)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", super::report(&output));
    as_measured(
        "one due content kind, no pending envelope",
        &seen.all(mark),
        &DUE_CONTENT_REQUESTS,
    );
    assert_eq!(started(), 4 + 4, "one due kind reads in the discovery host");
    let output = worker_command(&observed)
        .env("PYTHONPATH", &logged)
        .args(["writer", "sync", "incremental"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", super::report(&output));
    // Reconcile, not asked for by name, is not due: three kinds are read.
    assert_eq!(started(), 8 + 6, "one host for each kind that is read");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
}

/// Pending envelopes of the source in
/// `a_content_kind_with_pending_envelopes_stays_within_its_storage_request_budget`.
const PENDING: usize = 100;

/// Requests of `fyrr writer sync SRC --kind content` of a source with
/// `PENDING` envelopes of its content waiting, whose provider sends one new
/// document, measured on main: each pending envelope is read twice (2 × P,
/// not the "up to 4 × P" the review derived), once by the listing and once
/// by the summary of what waits; with nothing sent, once.
const PENDING_CONTENT_REQUESTS: [(&str, usize); 12] = [
    ("GET .namespace-delete.json", 2),
    ("GET cursors", 1),
    ("GET dataset.lance", 9),
    ("GET envelopes", 2 * PENDING),
    ("GET head.json", 5),
    ("GET policy", 1),
    ("GET publications", 2),
    ("HEAD dataset.lance", 3),
    ("LIST envelopes", 1),
    ("PUT cursors", 4),
    ("PUT dataset.lance", 1),
    ("PUT envelopes", 1),
];

/// A due content kind of a source whose content waits in `PENDING` envelopes
/// stays within what was measured: the envelopes are read where the review
/// derived "up to 4 × P" reads, each exactly twice. They are read several at
/// a time, as the committer reads them, and never more than 8 at once.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_content_kind_with_pending_envelopes_stays_within_its_storage_request_budget() {
    use super::hosts::{command, worker_command};
    use super::incremental_source::{doc, fixture, input, publish_initial};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // One envelope per page: `PENDING` of them wait for the committer. The
    // texts are the fixture's, which its provider embeds.
    let pages = (0..PENDING)
        .map(|n| {
            json!([doc(
                &format!("p{n}"),
                "r1",
                &format!("fixture document {}", n + 2)
            )])
        })
        .collect::<Vec<_>>();
    input(&root, json!({"epoch": 2, "content": pages}));
    let first = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let status = command(&worker, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], PENDING, "{status}");
    // What the run reads of them when its provider sends one new document.
    input(
        &root,
        json!({"epoch": 3, "content": [[doc("q", "r1", "fixture document 300")]]}),
    );
    let seen = Seen::default();
    let text = unrenewed(&worker);
    // The envelope reads that wait at once now, and at most, of the listing
    // (an envelope's first read) and of the summary (its second); each waits
    // 5 ms so that reads sent together are seen together.
    let reads: Arc<[[std::sync::atomic::AtomicUsize; 2]; 2]> = Arc::default();
    let times = Arc::new(Mutex::new(
        std::collections::BTreeMap::<String, usize>::new(),
    ));
    let (inner, counted, timed) = (seen.hook(), reads.clone(), times.clone());
    let hook: super::boundary::BoundaryHook = Arc::new(move |request, body, after| {
        let line = request.lines().next().unwrap_or_default();
        // An envelope's GET, not the listing of them.
        if line.starts_with("GET ") && line.contains("/envelopes/") && !line.contains("list-type=")
        {
            let read = {
                let mut times = timed.lock().unwrap();
                let read = times.entry(line.to_owned()).or_default();
                if !after {
                    *read += 1;
                }
                *read
            };
            let pass = &counted[usize::from(read > 1)];
            if after {
                pass[0].fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            } else {
                let now = pass[0].fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                pass[1].fetch_max(now, std::sync::atomic::Ordering::SeqCst);
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        inner(request, body, after)
    });
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let output = worker_command(&observed)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    as_measured(
        &format!("one due content kind, {PENDING} pending envelopes"),
        &seen.all(0),
        &PENDING_CONTENT_REQUESTS,
    );
    // Each pending envelope is asked of storage twice: by the listing and by
    // the summary, which asks again rather than taking the listing's body.
    let times = times.lock().unwrap();
    assert_eq!(times.len(), PENDING, "{times:?}");
    assert!(times.values().all(|read| *read == 2), "{times:?}");
    for (pass, reads) in ["listing", "summary"].iter().zip(reads.iter()) {
        let most = reads[1].load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            (2..=8).contains(&most),
            "{most} envelope reads of the {pass} at once"
        );
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
}

/// Requests of `writer sync --directory` with the snapshot provider by method
/// and kind, measured on main: a pull that publishes a changed directory, the
/// `writer commit` after that publication, with nothing pending, and the same
/// pull again, which changes nothing.
const DIRECTORY_REQUESTS: [(&str, &[(&str, usize)]); 3] = [
    (
        "a changed directory pull",
        &[
            ("GET head.json", 3),
            ("GET identity", 1),
            ("GET members", 1),
            ("GET policy", 1),
            ("PUT directory", 1),
            ("PUT head.json", 3),
            ("PUT identity", 1),
        ],
    ),
    (
        "the commit after a directory publication",
        &[
            ("GET dataset.lance", 1),
            ("GET directory", 1),
            ("GET head.json", 1),
            ("GET identity", 1),
            ("GET members", 1),
            ("GET policy", 1),
            ("GET publications", 1),
            ("HEAD dataset.lance", 3),
            ("LIST envelopes", 1),
        ],
    ),
    (
        "an unchanged directory pull",
        &[
            ("GET directory", 1),
            ("GET head.json", 3),
            ("GET identity", 1),
            ("GET policy", 1),
            ("PUT head.json", 2),
        ],
    ),
];

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_directory_pull_and_the_commit_after_it_stay_within_their_budget() {
    use super::incremental_source::{fixture, publish_initial};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let mut directory = super::directory::snapshot(&loaded.config, "snapshot");
    directory.hashing = super::directory::artifact(&commit).await.1.hashing;
    directory.users.push(super::directory::user(
        &loaded.config,
        "fixture@example.test",
    ));
    let seen = Seen::default();
    let text = unrenewed(&commit);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    let observed = super::directory::snapshot_config(&observed, &directory);
    let mut steps = Vec::new();
    for args in [
        &["writer", "sync", "--directory"][..],
        &["writer", "commit"],
        &["writer", "sync", "--directory"],
    ] {
        let mark = seen.len();
        steps.push((success(&observed, args), seen.all(mark)));
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(steps[0].0["changed"], true, "{}", steps[0].0);
    assert_eq!(steps[2].0["changed"], false, "{}", steps[2].0);
    for ((what, measured), (_, requests)) in DIRECTORY_REQUESTS.iter().zip(&steps) {
        as_measured(what, requests, measured);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// A commit step reads the stored state of its envelopes once (#1096): eight
/// one-document envelopes that replace published documents read the data files
/// published before them as often as one such envelope does: 5 reads each.
/// Main read them again for each envelope, 5 reads for one and 19 for eight.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_commit_step_reads_the_stored_state_once_on_storage() {
    use super::hosts::worker_sync;
    use super::incremental_source::{doc, fixture, input, publish};
    use super::write_service::objects;
    let (worker, commit, root) = fixture();
    let text = |n: usize| format!("fixture document {n}");
    let all: Vec<_> = (0..16)
        .map(|n| doc(&format!("d{n}"), "r1", &text(n)))
        .collect();
    input(&root, json!({"epoch": 1, "content": [all]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let seen = Seen::default();
    let (observed, stop, _observer) =
        behind(root.join("observed.toml"), &unrenewed(&commit), seen.hook());
    let mut reads = Vec::new();
    for (epoch, replaced) in [(2, 0..1), (3, 1..9)] {
        let published: std::collections::BTreeSet<_> = objects(&commit, "dataset.lance/data")
            .into_iter()
            .map(|name| format!("GET dataset.lance/data/{name}"))
            .collect();
        let envelopes: Vec<_> = replaced
            .map(|n| json!([doc(&format!("d{n}"), "r2", &text(n + 100))]))
            .collect();
        input(&root, json!({"epoch": epoch, "content": envelopes}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let mark = seen.len();
        success(&observed, &["writer", "commit"]);
        let requests = seen.all(mark);
        reads.push(requests.iter().filter(|r| published.contains(*r)).count());
    }
    stop.store(true, Ordering::SeqCst);
    let [one, eight] = reads[..] else {
        unreachable!()
    };
    assert!(one > 0, "reads of published data files: {reads:?}");
    assert_eq!(eight, one, "reads of published data files: {reads:?}");
    std::fs::remove_dir_all(root).unwrap();
}

/// Publications a namespace has when a sync worker is first measured, and
/// when it is measured again after its history has grown.
const HISTORY: [usize; 2] = [4, 12];
/// Reads of publication manifests by one `writer sync` run (4 measured): the
/// newest manifest, again and again. A walk of the history would read one
/// more for every publication.
const SYNC_MANIFESTS: usize = 4;

#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_sync_worker_reads_no_more_manifests_as_the_history_grows() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);

    // Only the sync workers run behind the observer.
    let seen = Seen::default();
    let (worker, stop, _observer) = behind(root.join("worker.toml"), &text, seen.hook());

    let mut texts = Vec::new();
    for history in HISTORY {
        while texts.len() < history {
            texts.push((
                format!("{}.txt", texts.len()),
                format!("ledger entry {}", texts.len()),
            ));
            let shown: Vec<_> = texts
                .iter()
                .map(|(n, t)| (n.as_str(), t.as_str()))
                .collect();
            sync_texts(&config, &root, &shown);
            success(&config, &["writer", "commit"]);
        }
        // New worker processes: nothing they know survives from the last run.
        let mark = seen.len();
        let sync = run(&worker, &["writer", "sync"]);
        assert!(sync.status.success(), "{}", report(&sync));
        let manifests: Vec<_> = seen
            .all(mark)
            .into_iter()
            .filter(|request| request.starts_with("GET publications/"))
            .collect();
        within(
            &format!("sync workers, {history} publications"),
            (0, manifests),
            SYNC_MANIFESTS,
            0,
        );
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);

    // Maintenance deletes the manifests that are not retained, and only those: more
    // than the 64 deletes between two revocation boundaries.
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let publications = namespace.clone().join("publications");
    let named: Vec<_> = store.list(Some(&publications)).try_collect().await.unwrap();
    let strays: Vec<_> = (0..130)
        .map(|i| publications.clone().join(format!("pub-{i:032x}.json")))
        .collect();
    for stray in &strays {
        store.put(stray, "{}".into()).await.unwrap();
    }
    success(&config, &["writer", "maintain"]);
    for stray in &strays {
        assert!(matches!(
            store.head(stray).await,
            Err(object_store::Error::NotFound { .. })
        ));
    }
    for kept in named {
        store.head(&kept.location).await.unwrap();
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// Listings of the envelope log, and reads of an envelope, of the first read of a
/// source among 128 waiting envelopes of others: its check and its preparation list
/// once each and read only envelopes of the source, the check those of its kind, twice
/// for a lost cursor, and the preparation those that wait. A permissions read that is refused because its
/// cursor is lost reads at most one of them, and after a publication neither lists
/// nor reads the log.
const FIRST_READS: [(&str, [usize; 2]); 6] = [
    ("content, nothing of its own in the log", [2, 0]),
    ("permissions, three content envelopes wait", [2, 3]),
    ("permissions, its cursor lost before a publication", [1, 1]),
    ("content, its cursor lost, three of six wait", [3, 15]),
    ("permissions, its cursor lost after a publication", [0, 0]),
    ("three kinds in one command, four envelopes wait", [3, 4]),
];

#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_first_read_of_a_source_reads_no_envelope_of_another_source() {
    let setup = setup_sized(Backend::Local, 8);
    let (worker, commit, root) =
        incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let template = incremental_source::envelopes(&worker)
        .await
        .swap_remove(0)
        .1;
    let others = (0..128).map(|n| {
        let mut envelope = template.clone();
        envelope.source_id = "other".into();
        envelope.sequence = n + 1;
        envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
            &envelope.namespace,
            &envelope.source_id,
            envelope.kind,
            envelope.sequence,
            envelope.rejection_generation,
            envelope.cursor.start.as_deref(),
            envelope.lease_generation,
        );
        let path = ns.clone().join("envelopes");
        let path = path.join(format!("{}.json", envelope.envelope_id));
        (path, write_contract(&envelope))
    });
    fyrr_storage::test_store::seed_local_fixture(&loaded.config, others.collect()).unwrap();

    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    let observed = boundary::proxied(&worker, &proxy);
    let mut found = Vec::new();
    // `error` is what refuses the read.
    let mut sync = |kinds: &[&str], error: Option<&str>| {
        let mark = seen.len();
        let output = hosts::worker_command(&observed)
            .args(["writer", "sync", "incremental"])
            .args(kinds.iter().flat_map(|kind| ["--kind", kind]))
            .output()
            .unwrap();
        assert_eq!(
            output.status.success(),
            error.is_none(),
            "{}",
            report(&output)
        );
        if let Some(error) = error {
            assert!(report(&output).contains(error), "{}", report(&output));
        }
        let requests = seen.all(mark);
        let count = |part: &str| requests.iter().filter(|r| r.starts_with(part)).count();
        found.push([count("LIST envelopes"), count("GET envelopes/")]);
    };
    let content = |epoch: u64| {
        let text = format!("fixture document {epoch}");
        let content = json!([[incremental_source::doc("a", &format!("r{epoch}"), &text)]]);
        incremental_source::input(&root, json!({"epoch":epoch,"content":content}));
    };
    let permissions = |epoch: u64| {
        let readers = if epoch.is_multiple_of(2) {
            "grp:even"
        } else {
            "grp:odd"
        };
        let root_rights = json!({"id":"a","revision":format!("p{epoch}"),"readers":[readers]});
        incremental_source::input(&root, json!({"epoch":epoch,"permissions":[[root_rights]]}));
    };
    let plain = |kind| hosts::worker_sync(&worker, &["incremental", "--kind", kind]);
    let cursor = |kind| {
        ns.clone()
            .join("cursors")
            .join(format!("incremental-{kind}.json"))
    };
    let lost = async |kind| {
        let bytes = store
            .get(&cursor(kind))
            .await
            .unwrap()
            .bytes()
            .await
            .unwrap();
        store.delete(&cursor(kind)).await.unwrap();
        bytes
    };

    content(1);
    sync(&["content"], None);
    for epoch in [2, 3] {
        content(epoch);
        plain("content");
    }
    permissions(4);
    sync(&["permissions"], None);
    for epoch in [5, 6] {
        permissions(epoch);
        plain("permissions");
    }
    let kept = lost("permissions").await;
    sync(&["permissions"], Some("permission_cursor_lost"));
    store
        .put(&cursor("permissions"), kept.into())
        .await
        .unwrap();
    incremental_source::publish(&commit);
    for epoch in [7, 8, 9] {
        content(epoch);
        plain("content");
    }
    // A content envelope of the publication is in the log, too.
    lost("content").await;
    content(10);
    sync(&["content"], None);
    let kept = lost("permissions").await;
    sync(&["permissions"], Some("permission_cursor_lost"));
    store
        .put(&cursor("permissions"), kept.into())
        .await
        .unwrap();
    incremental_source::input(&root, json!({"epoch":10}));
    sync(&["content", "permissions", "members"], None);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(
        found,
        FIRST_READS.map(|(_, budget)| budget),
        "[listings, reads] of {:?}",
        FIRST_READS.map(|(read, _)| read)
    );
    incremental_source::publish(&commit);
    let rows = incremental_source::rows(&worker).await;
    let revisions = fyrr_writer::apply::strings(&rows, "source_revision").unwrap();
    assert_eq!(revisions.value(0), "r10");
    std::fs::remove_dir_all(root).unwrap();
}

/// A permissions read whose batches change nothing writes the cursor three times: to
/// take its lease, with the end of the read, and to give the lease back.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn a_permissions_read_that_changes_nothing_writes_its_cursor_three_times() {
    let setup = setup_sized(Backend::Local, 8);
    let (worker, commit, root) =
        incremental_source::fixture_host_at(8, true, "dense-fixture", setup);
    incremental_source::publish_initial(&worker, &commit, &root);
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    incremental_source::input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    hosts::worker_sync(
        &boundary::proxied(&worker, &proxy),
        &["incremental", "--kind", "permissions"],
    );
    let mut writes = seen.all(0);
    writes.retain(|request| writes_storage(request));
    assert_eq!(writes, ["PUT cursors/incremental-permissions.json"; 3]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("cursors").join("incremental-permissions.json");
    let cursor: fyrr_core::connector::CursorState =
        fyrr_storage::read_contract(store.as_ref(), &path)
            .await
            .unwrap();
    assert_eq!(cursor.cursor.as_deref(), Some("2-0"));
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
}

/// Counts refer to the served documents and to confirmed content history.
/// A source can finish without producing an envelope.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn status_distinguishes_empty_missing_and_unread_sources() {
    use super::hosts::{command, worker_sync};
    use super::incremental_source::{doc, fixture_host_at, input, publish};
    let (worker, commit, root) =
        fixture_host_at(4, true, "dense-fixture", setup_sized(Backend::Local, 4));
    let seen = Seen::default();
    let (observed, stop, _observer) = behind(
        root.join("status.toml"),
        &std::fs::read_to_string(&commit).unwrap(),
        seen.hook(),
    );
    let status = || {
        let mark = seen.len();
        let report = command(&observed, &["writer", "status", "--sources"]);
        assert!(seen.all(mark).iter().all(|r| !writes_storage(r)));
        assert!(!report.to_string().contains("private-account"));
        report["sources"]["incremental"].clone()
    };
    let default = command(&observed, &["writer", "status"]);
    assert!(default.get("sources").is_none());
    assert_eq!(status()["content_read"], "never");
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let mark = seen.len();
    publish(&observed);
    assert!(seen.all(mark).iter().all(|r| !writes_storage(r)));
    let empty = status();
    assert_eq!(empty["content_read"], "completed");
    assert!(empty["last_read_at"].is_string() && empty["age_ms"].is_u64());
    assert_eq!(empty["documents"], 0);
    assert_eq!(empty["quarantine_entries"], json!({}));
    assert!(empty["unlinked_accounts"].is_null());

    let cursor = super::write_service::storage(&worker).join("cursors/incremental-content.json");
    let stale = std::fs::read(&cursor).unwrap();
    let text = std::fs::read_to_string(&worker).unwrap();
    std::fs::write(&worker, text + "\n[writer]\ndocument_max_bytes='64KiB'\n").unwrap();
    input(
        &root,
        json!({
            "epoch":1,
            "content":[[
                {"id":"two","revision":"r1","texts":["fixture document 0","fixture document 1"],
                 "section_readers":[["grp:group"],["grp:group"]]},
                doc("big","r1",&"x".repeat(70*1024))
            ]],
            "permissions":[[{"id":"two","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[
                {"id":"private-account","active":true},
                {"id":"linked","active":true,"email":"fixture@example.test",
                 "email_verification":"verified_corporate"}
            ]}]
        }),
    );
    worker_sync(
        &worker,
        &[
            "incremental",
            "--kind",
            "content",
            "--kind",
            "permissions",
            "--kind",
            "members",
        ],
    );
    // Lose the cursor before the first publication of this source, then
    // restore an older, valid cursor after the publication takes the skip.
    let broken = || {
        let report = command(&observed, &["writer", "status", "--sources"]);
        assert_eq!(report["blocked_sources"], json!(["incremental"]));
        let row = &report["sources"]["incremental"];
        json!([
            row["content_read"],
            row["last_read_at"],
            row["age_ms"],
            row["quarantine_history"],
            row["quarantine_entries"]
        ])
    };
    let current = std::fs::read(&cursor).unwrap();
    let saved = cursor.with_extension("saved");
    std::fs::rename(&cursor, &saved).unwrap();
    let lost = broken();
    std::fs::rename(&saved, &cursor).unwrap();
    let published = publish(&commit);
    std::fs::write(&cursor, stale).unwrap();
    let restored = broken();
    std::fs::write(&cursor, current).unwrap();
    let unknown = json!(["unknown", null, null, "incomplete", null]);
    assert_eq!([lost, restored], [unknown.clone(), unknown]);

    let read = status();
    assert_eq!(read["documents"], 1, "{read} {published}");
    assert_eq!(read["unlinked_accounts"], 1);
    assert_eq!(read["quarantine_entries"], json!({"document_oversized":1}));

    // Move the watermark past the skip so maintenance can prune it.
    input(
        &root,
        json!({"epoch":2,"content":[[doc("two","r2","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(status()["quarantine_entries"], read["quarantine_entries"]);
    fyrr_core::clock::advance(Duration::from_secs(4 * 24 * 3600)).unwrap();
    command(&commit, &["writer", "maintain"]);
    let missing = status();
    assert_eq!(missing["content_read"], "completed");
    assert_eq!(missing["quarantine_history"], "incomplete");
    assert!(missing["quarantine_entries"].is_null());
    assert_eq!(missing["documents"], 1);
    stop.store(true, Ordering::SeqCst);
}

/// What `writer status` and `writer commit --receipt` read of the publication
/// chain, on a namespace with four retained publications.
/// Each manifest is named by its place in the chain, `p0` the served one.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn status_and_receipts_read_the_chain_no_more_than_main() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let seen = Seen::default();
    let (proxied, stop, _observer) = behind(root.join("proxied.toml"), &text, seen.hook());
    let mut texts = Vec::new();
    let mut ids = Vec::new();
    for i in 0..4 {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        let committed = success(&config, &["writer", "commit"]);
        ids.push(committed["envelope_ids"][0].as_str().unwrap().to_owned());
    }
    // Status walks the whole chain for its warning, so it names every manifest.
    let mut names = Vec::<String>::new();
    let mut read = |args: &[&str]| {
        let mark = seen.len();
        let out = run(&proxied, args);
        assert!(out.status.success(), "{}", super::report(&out));
        seen.all(mark)
            .into_iter()
            .filter_map(|request| {
                if let Some(path) = request.strip_prefix("GET publications/") {
                    let at = names
                        .iter()
                        .position(|name| name == path)
                        .unwrap_or_else(|| {
                            names.push(path.to_owned());
                            names.len() - 1
                        });
                    Some(format!("p{at}"))
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
    };
    let status = read(&["writer", "status"]);
    let newest = read(&["writer", "commit", "--receipt", &ids[3]]);
    let oldest = read(&["writer", "commit", "--receipt", &ids[0]]);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    // Status: the served manifest, and the walk of the purge check.
    assert_eq!(
        [status.join(" "), newest.join(" "), oldest.join(" ")],
        ["p0 p1 p2 p3", "p0", "p0 p1 p2 p3"],
        "writer status, the newest receipt, the oldest receipt"
    );
}

/// What `writer status` reads of the publication chain and its cut when no envelope is
/// stored.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn status_without_envelopes_reads_the_chain_no_more_than_main() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut texts = Vec::new();
    for i in 0..4 {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        success(&config, &["writer", "commit"]);
    }
    // A copy has the rows of its source and none of its envelopes.
    let copy = super::namespaces::elsewhere(&config, "copy", None);
    super::namespaces::copied(&config, &copy);
    for _ in 0..2 {
        success(&copy, &["writer", "maintain"]);
    }
    for source in ["allowed", "denied"] {
        success(&config, &["writer", "source", "purge", source, "--confirm"]);
    }
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, _observer) = proxy_at_boundary(endpoint.clone(), stop.clone(), seen.hook());
    // GETs of one status: the served manifest, the most of any older one and the cut.
    let read = |config: &Path| {
        let mark = seen.len();
        let status = success(
            &super::boundary::proxied(config, &observed),
            &["writer", "status"],
        );
        assert_eq!(status["envelopes"], 0);
        assert_eq!(status["pending_envelopes"], 0);
        let requests = seen.all(mark);
        let mut manifests = std::collections::BTreeMap::<_, usize>::new();
        let mut first = None;
        for request in &requests {
            if let Some(path) = request.strip_prefix("GET publications/") {
                first.get_or_insert(path);
                *manifests.entry(path).or_default() += 1;
            }
        }
        // Status reads the served manifest first.
        let served = manifests.remove(first.unwrap()).unwrap();
        let older = manifests.into_values().max().unwrap_or(0);
        let count = |part: &str| requests.iter().filter(|r| r.starts_with(part)).count();
        [served, older, count("GET history-cut.json")]
    };
    let intact = read(&copy);
    let purged = read(&config);
    fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
    for config in [&copy, &config] {
        for _ in 0..2 {
            success(config, &["writer", "maintain"]);
        }
    }
    let trimmed = read(&copy);
    let trimmed_purged = read(&config);
    for config in [&copy, &config] {
        let loaded = fyrr_core::config::load(config).unwrap();
        let (store, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
        let cut = fyrr_storage::history_cut(store.as_ref(), &namespace).await;
        assert!(cut.unwrap().is_some(), "maintenance trimmed the chain");
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    // The served manifest once, then the purge check, which walks the chain
    // once.
    assert_eq!(
        [intact, purged, trimmed, trimmed_purged],
        [[1, 1, 1]; 4],
        "[served, an older one, cut] GETs: intact, purged, trimmed, trimmed and purged"
    );
}

/// The storage requests of one `writer maintain` of a namespace with `publications`
/// publications, by kind, of its first run and of a second, settled one.
#[derive(Debug, Clone, Copy, PartialEq)]
struct Maintained {
    /// `GET publications/`.
    manifests: usize,
    /// The most `GET`s of one of them.
    most_of_one: usize,
    /// `LIST envelopes/`.
    envelope_listings: usize,
    /// `GET dataset.lance/_versions/`: the dataset opened, and older versions read.
    versions: usize,
    /// Every `DELETE` but of a sidecar.
    deletes: usize,
    /// `DELETE pages/`: of the old sidecar no publication lists.
    sidecar_deletes: usize,
}

/// Puts two sidecars two hours old into the namespace of `config`: one of a
/// file of 1 MiB or less the served publication lists, and one of a file none
/// lists. Maintenance deletes both: only larger files have sidecars, and the
/// fixture has none. That it keeps the sidecar of a larger file a kept
/// publication lists is `cleanup::tests`. Their keys.
async fn old_sidecars(config: &std::path::Path) -> [String; 2] {
    let loaded = fyrr_core::config::load(config).unwrap().config;
    let (store, namespace) = fyrr_storage::namespace_store(&loaded).unwrap();
    let head = fyrr_storage::optional_head(&loaded).await.unwrap().unwrap();
    let served = &head.content.unwrap().manifest;
    let manifest = fyrr_storage::read_manifest(store.as_ref(), &namespace, served)
        .await
        .unwrap();
    let file = &manifest.files[0];
    assert!(file.size_bytes <= fyrr_core::pages::SIDECAR_MIN_BYTES);
    let orphan = fyrr_core::pages::digest(b"no publication lists it");
    let keys = [
        fyrr_core::pages::sidecar_key(&file.path, &file.digest).unwrap(),
        fyrr_core::pages::sidecar_key("data/orphan.lance", &orphan).unwrap(),
    ];
    let Some(fyrr_core::config::StorageBackend::Local { root }) = loaded.storage.backend() else {
        panic!("local fixture");
    };
    let directory = root.join("namespaces").join(&loaded.namespace.name);
    let at = fyrr_core::clock::now() - chrono::Duration::hours(2);
    for key in &keys {
        let location = object_store::path::Path::from(format!("{namespace}/{key}"));
        store.put(&location, "x".into()).await.unwrap();
        let file = std::fs::File::open(directory.join(key)).unwrap();
        file.set_modified(at.into()).unwrap();
    }
    keys
}

async fn maintain_requests(publications: usize) -> [Maintained; 2] {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    let mut texts = Vec::new();
    for i in 0..publications {
        texts.push((format!("{i}.txt"), format!("ledger entry {i}")));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        success(&config, &["writer", "commit"]);
    }
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, _observer) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    let proxied = super::boundary::proxied(&config, &observed);
    let run = || {
        let mark = seen.len();
        success(&proxied, &["writer", "maintain"]);
        let requests = seen.all(mark);
        let count = |part: &str| requests.iter().filter(|r| r.starts_with(part)).count();
        let mut manifests = std::collections::BTreeMap::<_, usize>::new();
        for request in &requests {
            if let Some(path) = request.strip_prefix("GET publications/") {
                *manifests.entry(path.to_owned()).or_default() += 1;
            }
        }
        Maintained {
            manifests: count("GET publications/"),
            most_of_one: manifests.into_values().max().unwrap_or(0),
            envelope_listings: count("LIST envelopes/"),
            versions: count("GET dataset.lance/_versions/"),
            deletes: count("DELETE ") - count("DELETE pages/"),
            sidecar_deletes: count("DELETE pages/"),
        }
    };
    let mut runs = Vec::new();
    for _ in 0..2 {
        let [small, orphan] = old_sidecars(&config).await;
        runs.push(run());
        let loaded = fyrr_core::config::load(&config).unwrap().config;
        let (store, namespace) = fyrr_storage::namespace_store(&loaded).unwrap();
        let at = |key: &str| object_store::path::Path::from(format!("{namespace}/{key}"));
        assert!(store.head(&at(&small)).await.is_err(), "{small} deleted");
        assert!(store.head(&at(&orphan)).await.is_err(), "{orphan} deleted");
    }
    let runs = [runs[0], runs[1]];
    stop.store(true, Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    runs
}

/// What one `writer maintain` asks of storage at two history lengths (#756), measured
/// on main after #862, #882 and #893. Raise a figure only on purpose.
///
/// - The publication chain is read once: each further publication adds one `GET
///   publications/` (main walked it twice), and no manifest is read more than three
///   times in a run (the served one: before #893 maintenance read back each
///   manifest it wrote).
/// - The envelope listings do not grow with the history.
/// - A settled run deletes nothing, and the merge phase opens no index with one
///   segment (#882): its version reads stay at what the history costs.
/// - Sidecars older than an hour, of a small served file and an orphan, cost no
///   further read of a manifest (#105): the orphan step knows the files of what
///   the run read.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_maintenance_run_reads_each_publication_once_on_storage() {
    let [short_first, short_settled] = maintain_requests(4).await;
    let [long_first, long_settled] = maintain_requests(12).await;
    let all = [short_first, short_settled, long_first, long_settled];
    for (first, settled) in [(short_first, short_settled), (long_first, long_settled)] {
        assert!(first.deletes > 0 && settled.deletes == 0, "{all:?}");
    }
    for (short, long) in [(short_first, long_first), (short_settled, long_settled)] {
        assert!(long.manifests <= short.manifests + (12 - 4), "{all:?}");
        assert_eq!(long.envelope_listings, short.envelope_listings, "{all:?}");
    }
    assert!(all.iter().all(|run| run.most_of_one <= 3), "{all:?}");
    assert!(all.iter().all(|run| run.sidecar_deletes == 2), "{all:?}");
    // Measured: 26, 27, 34 and 35 manifests; 300, 94, 354 and 143 version reads.
    // One manifest read of each is the sidecar scan's (#105): a new process
    // reads the served manifest once to find files without a sidecar.
    assert!(
        short_first.manifests <= 26 && long_settled.manifests <= 35,
        "{all:?}"
    );
    assert!(
        short_first.versions <= 300 && long_first.versions <= 354,
        "{all:?}"
    );
    assert!(
        short_settled.versions <= 94 && long_settled.versions <= 143,
        "{all:?}"
    );
}

/// `writer source purge` reads only the envelopes of the source it plans for (an
/// envelope's ID states its source), and `writer source retire` of a configured
/// source reads none (#912).
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_source_command_reads_only_the_envelopes_of_its_source_on_storage() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    success(&config, &["writer", "namespace", "create"]);
    // Envelopes of both sources, `allowed` and `denied`, wait.
    sync_texts(
        &config,
        &root,
        &[("a.txt", "ledger entry a"), ("b.txt", "ledger entry b")],
    );
    let seen = Seen::default();
    let stop = Arc::new(AtomicBool::new(false));
    let (observed, _observer) = proxy_at_boundary(endpoint, stop.clone(), seen.hook());
    let proxied = super::boundary::proxied(&config, &observed);
    let envelopes = |args: &[&str]| {
        let mark = seen.len();
        success(&proxied, args);
        seen.all(mark)
            .into_iter()
            .filter_map(|request| request.strip_prefix("GET envelopes/").map(str::to_owned))
            .collect::<Vec<_>>()
    };
    let planned = envelopes(&["writer", "source", "purge", "denied"]);
    let retired = envelopes(&["writer", "source", "retire", "allowed"]);
    stop.store(true, Ordering::SeqCst);
    std::fs::remove_dir_all(root).unwrap();
    assert!(!planned.is_empty(), "the plan reads the source's envelopes");
    assert!(
        planned.iter().all(|path| path.starts_with("env-denied-")),
        "{planned:?}"
    );
    assert_eq!(retired, Vec::<String>::new());
}

/// Reads of index files by a cold `writer commit` of one more text, the first after the
/// commit that built the indexes (30 measured).
const COLD_COMMIT_INDEX_READS: usize = 30;

/// More reads of index files by each later commit, as each of the 12 indexes gains a segment
/// a commit (5 measured): one of each older vector segment, which Lance's commit reads to check
/// that the index keeps one metric and type (`validate_committed_vector_segments`), and the
/// lookup files of the older segments of a B-tree and three bitmap indexes, which the commit reads
/// outside its appends. The appends open the newest segment of each index alone: one that opened
/// the older segments of the scalar and full-text indexes as well, as Lance's unsplit append
/// does, would read 18 more each commit, and one that opened the older vector segments 28 more.
const COLD_COMMIT_INDEX_GROWTH: usize = 5;

/// A commit in a new process appends to the vector index against its newest segment and opens
/// no older one: of the vector segments' auxiliary files it reads the newest one's and the one it
/// writes only, however many segments the index has (12 commits; the last appends to an index of
/// 11).
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_cold_commit_opens_no_older_vector_segment_as_the_index_grows() {
    let (config, root) = setup_on(Backend::Local);
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    std::fs::write(&config, &text).unwrap();
    let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
    root.embedding.insert_both("ledger", vector);
    success(&config, &["writer", "namespace", "create"]);
    // Only the commits run behind the observer, each in a new process.
    let seen = Seen::default();
    let (worker, stop, _observer) = behind(root.join("worker.toml"), &text, seen.hook());
    // The vector segments in storage: the index directories with an auxiliary file.
    let indexes = super::write_service::storage(&config).join("dataset.lance/_indices");
    let vector_segments = || -> std::collections::BTreeSet<String> {
        std::fs::read_dir(&indexes)
            .into_iter()
            .flatten()
            .map(Result::unwrap)
            .filter(|entry| entry.path().join("auxiliary.idx").exists())
            .map(|entry| entry.file_name().into_string().unwrap())
            .collect()
    };
    let mut texts = Vec::new();
    let (mut reads, mut auxiliary, mut older) = (Vec::new(), Vec::new(), Vec::new());
    // The vector segment the last commit wrote, the newest before the next one.
    let mut newest = std::collections::BTreeSet::new();
    for _ in 0..12 {
        texts.push((
            format!("{}.txt", texts.len()),
            format!("ledger entry {}", texts.len()),
        ));
        let shown: Vec<_> = texts
            .iter()
            .map(|(n, t)| (n.as_str(), t.as_str()))
            .collect();
        sync_texts(&config, &root, &shown);
        let (mark, before) = (seen.len(), vector_segments());
        let commit = run(&worker, &["writer", "commit"]);
        assert!(commit.status.success(), "{}", report(&commit));
        let written: std::collections::BTreeSet<_> =
            vector_segments().difference(&before).cloned().collect();
        let requests: Vec<_> = seen
            .all(mark)
            .into_iter()
            .filter(|request| request.starts_with("GET dataset.lance/_indices/"))
            .collect();
        let read: Vec<_> = requests
            .iter()
            .filter_map(|request| {
                request
                    .strip_prefix("GET dataset.lance/_indices/")?
                    .strip_suffix("/auxiliary.idx")
            })
            .collect();
        reads.push(requests.len());
        auxiliary.push(read.len());
        older.push(
            read.into_iter()
                .filter(|&uuid| !written.contains(uuid) && !newest.contains(uuid))
                .map(str::to_owned)
                .collect::<Vec<_>>(),
        );
        newest = written;
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(
        auxiliary.iter().all(|&read| read <= 2),
        "GET auxiliary.idx per commit: {auxiliary:?}"
    );
    assert!(
        older.iter().all(Vec::is_empty),
        "auxiliary.idx of an older vector segment per commit: {older:?}"
    );
    assert!(
        (0..).zip(&reads[1..]).all(
            |(older, &read)| read <= COLD_COMMIT_INDEX_READS + COLD_COMMIT_INDEX_GROWTH * older
        ),
        "GET _indices/ per commit: {reads:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}
