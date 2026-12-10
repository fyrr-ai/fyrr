//! A listing counts once its cursor write confirmed it (#331). An unconfirmed
//! one deletes nothing, and neither does one its chain does not hold whole.
use super::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

/// `a` and `b` of `incremental`, published.
pub(super) fn published() -> (PathBuf, PathBuf, FixtureRoot) {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    publish_initial(&worker, &commit, &root);
    (worker, commit, root)
}

fn complete(roots: &[&str]) -> Value {
    json!([{"last":true,"complete":true,"roots":roots}])
}

/// The listing parts of the source, under the listing ID `epoch`.
fn listing(root: &Path, epoch: u64, parts: Value) {
    input(root, json!({"epoch":epoch,"listing":parts}));
}

fn read(worker: &Path) -> std::process::Output {
    worker_command(worker)
        .args(["writer", "sync", "incremental", "--kind", "reconcile"])
        .output()
        .unwrap()
}

fn read_ok(worker: &Path) {
    let output = read(worker);
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
}

/// A read that storage refuses every write of its cursor after the first
/// `writes`: the first takes the lease, and each part is confirmed by one.
fn read_dies(worker: &Path, writes: usize) {
    let seen = AtomicUsize::new(0);
    let hook: crate::dense_path::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        !after
            && request.starts_with("PUT ")
            && request.contains("/cursors/incremental-reconcile.json")
            && seen.fetch_add(1, Ordering::SeqCst) >= writes
    });
    let (endpoint, proxy) = crate::dense_path::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let output = read(&crate::dense_path::boundary::proxied(worker, &endpoint));
    drop(proxy);
    assert!(!output.status.success(), "the cursor write was to fail");
    assert!(
        String::from_utf8_lossy(&output.stdout).contains("sync_lease_lost"),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    expire(worker);
}

/// Ends the cursor lease of a worker that died, as its time would.
fn expire(worker: &Path) {
    let loaded = fyrr_core::config::load(worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    tokio::task::block_in_place(|| {
        tokio::runtime::Handle::current().block_on(async {
            let path = ns.join("cursors").join("incremental-reconcile.json");
            let mut state: fyrr_core::connector::CursorState =
                fyrr_reader::storage::read_contract(store.as_ref(), &path)
                    .await
                    .unwrap();
            state.lease.as_mut().unwrap().expires_at = chrono::DateTime::UNIX_EPOCH;
            store
                .put(&path, write_contract(&state).into())
                .await
                .unwrap();
        });
    });
}

/// The listing envelopes of `incremental`, oldest first.
async fn listings(config: &Path) -> Vec<PreparedEnvelope> {
    let mut found: Vec<_> = envelopes(config)
        .await
        .into_iter()
        .map(|(_, envelope)| envelope)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Reconcile)
        .collect();
    found.sort_by_key(|e| (e.sequence, e.lease_generation));
    found
}

/// A complete listing of `roots`, put as a worker would put it, that no cursor
/// confirmed. Without `lease_generation` it is one of an earlier release.
pub(super) async fn put_listing(
    config: &Path,
    sequence: u64,
    previous: Option<String>,
    lease_generation: u64,
    roots: &[&str],
) -> String {
    let loaded = fyrr_core::config::load(config).unwrap();
    let mut envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
        "../../../../../fixtures/contracts/prepared-envelope/reconcile.json"
    ))
    .unwrap();
    envelope.namespace.clone_from(&loaded.config.namespace.name);
    envelope.source_id = "incremental".into();
    envelope.sequence = sequence;
    envelope.created_at = fyrr_core::clock::now();
    envelope.previous = previous;
    envelope.lease_generation = lease_generation;
    let EnvelopePayload::Reconcile(payload) = &mut envelope.payload else {
        unreachable!()
    };
    payload.part = 0;
    payload.watermark = u64::MAX;
    payload.root_ids = roots.iter().map(|r| (*r).to_owned()).collect();
    put_unconfirmed(config, envelope).await
}

/// Puts `envelope`, under the ID of what it holds, without a cursor write.
pub(super) async fn put_unconfirmed(config: &Path, mut envelope: PreparedEnvelope) -> String {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &envelope.namespace,
        &envelope.source_id,
        envelope.kind,
        envelope.sequence,
        envelope.rejection_generation,
        envelope.cursor.start.as_deref(),
        envelope.lease_generation,
    );
    store
        .put(
            &ns.join("envelopes")
                .join(format!("{}.json", envelope.envelope_id)),
            write_contract(&envelope).into(),
        )
        .await
        .unwrap();
    envelope.envelope_id
}

async fn lose_cursor(config: &Path) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-reconcile.json"))
        .await
        .unwrap();
}

async fn pending_listings(config: &Path) -> Vec<String> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == SyncKind::Reconcile)
        .map(|e| e.envelope_id)
        .collect()
}

async fn documents(config: &Path) -> Vec<String> {
    source_roots(config, "incremental").await
}

/// What `fyrr writer status` says of the source and what waits.
fn settled(commit: &Path, blocked: Value) {
    let status = command(commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], blocked, "{status}");
    if blocked == json!([]) {
        assert_eq!(status["pending_envelopes"], 0, "{status}");
    }
}

pub(super) type Requests = std::collections::BTreeMap<String, usize>;

/// The requests of a command run at `config`, by method and kind of object.
pub(super) fn counted(config: &Path, run: impl FnOnce(&Path) -> std::process::Output) -> Requests {
    let (requests, output) = counted_with(config, run, |_, _| {});
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    requests
}

/// [`counted`], calling `before` with the method and kind of each request, and its
/// request line, before it is sent, and whatever the command answers.
pub(super) fn counted_with(
    config: &Path,
    run: impl FnOnce(&Path) -> std::process::Output,
    before: impl Fn(&str, &str) + Send + Sync + 'static,
) -> (Requests, std::process::Output) {
    let requests = Arc::new(Mutex::new(Requests::new()));
    let seen = requests.clone();
    let hook: crate::dense_path::boundary::BoundaryHook = Arc::new(move |request, _, after| {
        let line = request.lines().next().unwrap_or_default();
        if !after {
            let method = if line.contains("list-type=2") {
                "LIST"
            } else {
                line.split(' ').next().unwrap_or_default()
            };
            let kind = match line.split_once("/namespaces/listings/") {
                Some((_, path)) => path.split(['/', ' ', '?', '&']).next().unwrap(),
                None => "other",
            };
            let name = format!("{method} {kind}");
            before(&name, line);
            *seen.lock().unwrap().entry(name).or_default() += 1;
        }
        false
    });
    let (endpoint, proxy) = crate::dense_path::boundary::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let output = run(&crate::dense_path::boundary::proxied(config, &endpoint));
    drop(proxy);
    let requests = requests.lock().unwrap().clone();
    (requests, output)
}

pub(super) fn of(requests: &Requests, name: &str) -> usize {
    requests.get(name).copied().unwrap_or_default()
}

pub(super) fn commit_at(config: &Path) -> std::process::Output {
    host_command(config)
        .args(["writer", "commit"])
        .output()
        .unwrap()
}

pub(super) fn status_at(config: &Path) -> std::process::Output {
    host_command(config)
        .args(["writer", "status"])
        .output()
        .unwrap()
}

/// A worker that died before the cursor write leaves a listing that deletes
/// nothing, also when the listing read again has the same ID and parts; one that
/// died after it leaves a listing that counts. Cleanup removes the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_counts_once_its_cursor_write_confirmed_it_on_storage() {
    let (worker, commit, root) = published();
    // Every document is missing from the listing that is not confirmed.
    listing(&root, 2, complete(&[]));
    read_dies(&worker, 1);
    let dead = listings(&worker).await[0].envelope_id.clone();
    assert!(pending_listings(&worker).await.is_empty());
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
    // The same listing read again: the same ID, sequence and position.
    listing(&root, 2, complete(&["a", "b"]));
    read_ok(&worker);
    let read = listings(&worker).await;
    assert_eq!(read.len(), 2);
    assert_eq!(read[0].sequence, read[1].sequence);
    assert_eq!(
        pending_listings(&worker).await,
        [read[1].envelope_id.clone()]
    );
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    assert_eq!(resolved(&commit, &dead).await, (false, false));
    assert_eq!(resolved(&commit, &read[1].envelope_id).await, (true, false));
    // The worker dies after the write that confirms it, before the one that
    // stamps the read.
    listing(&root, 3, complete(&["a"]));
    read_dies(&worker, 2);
    assert_eq!(pending_listings(&worker).await.len(), 1);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
    // The next listing follows it, and a document that is back is not deleted.
    input(
        &root,
        json!({"epoch":4,"content":[[doc("b","r2","fixture document 1")]],"listing":complete(&["a","b"])}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    read_ok(&worker);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    command(&commit, &["writer", "maintain"]);
    let left: Vec<_> = listings(&worker)
        .await
        .into_iter()
        .map(|e| e.envelope_id)
        .collect();
    assert!(
        !left.contains(&dead),
        "cleanup removes what nothing confirms"
    );
}

/// A listing in two parts whose last part was not confirmed deletes nothing.
/// Read again under the same listing ID, it takes its parts from its own chain,
/// never the parts of the read that failed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_takes_its_parts_from_its_chain_on_storage() {
    let (worker, commit, root) = published();
    let parts = |first: &[&str], last: &[&str]| {
        json!([
            {"last":false,"complete":false,"roots":first},
            {"last":true,"complete":true,"roots":last},
        ])
    };
    // The first part is put and not confirmed, then confirmed without the last.
    listing(&root, 2, parts(&["a"], &[]));
    read_dies(&worker, 1);
    read_dies(&worker, 2);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"], "a partial listing");
    listing(&root, 2, parts(&["b"], &["a"]));
    read_ok(&worker);
    // A part still pending is taken from what the commit read, not read again
    // for the listing (#1097): the read of the pending envelopes reads each of
    // them the same number of times, and the part is read no more often.
    let read = Arc::new(Mutex::new(Vec::new()));
    let seen = read.clone();
    let (_, output) = counted_with(&commit, commit_at, move |name, line| {
        if name == "GET envelopes" {
            seen.lock()
                .unwrap()
                .push(line.split(' ').nth(1).unwrap().to_owned());
        }
    });
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let mut reads = std::collections::BTreeMap::<String, usize>::new();
    for key in read.lock().unwrap().iter() {
        *reads.entry(key.clone()).or_default() += 1;
    }
    let counts: std::collections::BTreeSet<_> = reads.values().collect();
    assert!(reads.len() > 1 && counts.len() == 1, "{reads:?}");
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
    // A part that is published before the last one is read is still a part.
    listing(&root, 3, parts(&["a"], &[]));
    read_ok(&worker);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
    settled(&commit, json!([]));
    // A last part that does not follow the part before it, of its own listing
    // and head, deletes nothing: it is refused.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let changes: [fn(&mut fyrr_core::envelope::ReconcilePayload); 3] = [
        |part| part.part = 1,
        |part| part.watermark += 1,
        |part| part.listing_id.push('x'),
    ];
    for (epoch, change) in (4..).zip(changes) {
        listing(&root, epoch, parts(&["a"], &[]));
        read_ok(&worker);
        let read = listings(&worker).await;
        let [.., first, last] = &read[..] else {
            unreachable!()
        };
        let mut first = first.clone();
        let EnvelopePayload::Reconcile(payload) = &mut first.payload else {
            unreachable!()
        };
        payload.root_ids = Vec::new();
        change(payload);
        store
            .put(
                &ns.clone()
                    .join("envelopes")
                    .join(format!("{}.json", first.envelope_id)),
                write_contract(&first).into(),
            )
            .await
            .unwrap();
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a"], "listing {epoch}");
        for part in [&first, last] {
            assert_eq!(resolved(&commit, &part.envelope_id).await, (false, true));
        }
        settled(&commit, json!([]));
    }
}

/// Runs `maintain` twice, once `days` are over, and gives the listing parts left.
async fn maintained(worker: &Path, commit: &Path, days: u64) -> Vec<String> {
    fyrr_core::clock::advance(std::time::Duration::from_secs(days * 86_400)).unwrap();
    command(commit, &["writer", "maintain"]);
    command(commit, &["writer", "maintain"]);
    let left = listings(worker).await;
    left.into_iter().map(|part| part.envelope_id).collect()
}

/// Maintenance keeps the parts of a listing that a publication took until the last
/// one is there, which deletes what they do not name; then they go (#543).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_keeps_the_parts_of_an_open_listing_on_storage() {
    let (worker, commit, root) = published();
    let rest = [vec!["x"], vec!["y"]];
    list_late(&worker, &root, &rest, 2, async || {
        publish(&commit);
        let parts = listings(&worker).await;
        assert_eq!(parts.len(), 2);
        for part in &parts {
            age(&worker, &part.envelope_id, 4).await;
        }
        maintained(&worker, &commit, 0).await;
    })
    .await;
    publish(&commit);
    assert_eq!(
        documents(&worker).await,
        ["a"],
        "its deletes are carried out"
    );
    let last = listings(&worker).await.pop().unwrap().envelope_id;
    assert_eq!(resolved(&commit, &last).await, (true, false));
    settled(&commit, json!([]));
    assert_eq!(maintained(&worker, &commit, 4).await, [last]);
}

/// A listing that never ends keeps its parts until the next one is taken, and one
/// that is refused or purged none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintain_keeps_no_part_of_a_replaced_listing_on_storage() {
    let (worker, commit, root) = published();
    let open = json!([
        {"last":false,"complete":false,"roots":["a"]},
        {"last":false,"complete":false,"roots":["b"]},
    ]);
    let ids = |parts: &[PreparedEnvelope]| -> Vec<_> {
        parts.iter().map(|e| e.envelope_id.clone()).collect()
    };
    let parts = listed(&worker, &root, 2, open.clone()).await;
    publish(&commit);
    for _ in 0..2 {
        assert_eq!(maintained(&worker, &commit, 4).await, ids(&parts));
    }
    // Read again under the same listing ID, it keeps the parts of this read alone.
    let parts = listed(&worker, &root, 2, open.clone()).await;
    publish(&commit);
    assert_eq!(maintained(&worker, &commit, 4).await, ids(&parts));
    // The next listing is not taken yet, and then it is.
    let whole = listed(&worker, &root, 3, complete(&["a"])).await;
    assert_eq!(
        maintained(&worker, &commit, 0).await,
        [ids(&parts), ids(&whole)].concat()
    );
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
    assert_eq!(maintained(&worker, &commit, 4).await, ids(&whole));
    // A refused one: the watermark alone stays.
    let refused = listed(&worker, &root, 4, open.clone()).await;
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    publish(&commit);
    for part in &refused {
        assert_eq!(resolved(&commit, &part.envelope_id).await, (false, true));
    }
    assert_eq!(maintained(&worker, &commit, 4).await, ids(&refused[1..]));
    // A retired source keeps the watermark of an open listing, a purged one nothing.
    let parts = listed(&worker, &root, 5, open).await;
    publish(&commit);
    assert_eq!(maintained(&worker, &commit, 4).await, ids(&parts));
    command(&commit, &["writer", "source", "retire", "incremental"]);
    assert_eq!(maintained(&worker, &commit, 4).await, ids(&parts[1..]));
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert!(listings(&worker).await.is_empty());
}

/// A listing of which a part is gone is refused, never taken without its deletes;
/// the schedule reads it again before its interval, and that one deletes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_without_one_of_its_parts_is_read_again_on_storage() {
    // The part that is gone, and how many landed before it went.
    for (gone, landed) in [(0, 2), (1, 2), (0, 1)] {
        let (worker, commit, root) = published();
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let rest = [vec!["x"], vec!["y"]];
        list_late(&worker, &root, &rest, landed, async || {
            publish(&commit);
            let part = listings(&worker).await.remove(gone).envelope_id;
            // At the watermark the chain ends, whatever the log holds of it.
            let path = ns.clone().join("envelopes").join(format!("{part}.json"));
            store.delete(&path).await.unwrap();
        })
        .await;
        // What is judged together is refused together, what was taken before stays.
        let late = listings(&worker).await.split_off(landed - 1);
        assert_eq!(late.len(), 3 - landed);
        let last = late.last().unwrap().clone();
        publish(&commit);
        for part in &late {
            assert_eq!(resolved(&commit, &part.envelope_id).await, (false, true));
        }
        assert_eq!(
            documents(&worker).await,
            ["a", "b"],
            "part {gone} of {landed}"
        );
        settled(&commit, json!([]));
        listing(&root, 3, two_parts(&["a"], &["x"]));
        worker_sync(&worker, &["incremental", "--kind", "reconcile", "--due"]);
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a"], "part {gone} of {landed}");
        let read = listings(&worker).await.pop().unwrap();
        assert!(read.rejection_generation > last.rejection_generation);
        assert_eq!(resolved(&commit, &read.envelope_id).await, (true, false));
        settled(&commit, json!([]));
        // Not due again: the refusal is over.
        let known = listings(&worker).await.len();
        worker_sync(&worker, &["incremental", "--kind", "reconcile", "--due"]);
        assert_eq!(
            listings(&worker).await.len(),
            known,
            "part {gone} of {landed}"
        );
    }
}

/// A connector that resumes a listing from its cursor goes on under another head:
/// the listing is refused and read again from part 0, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_resumed_listing_that_is_refused_is_read_from_its_first_part_on_storage() {
    let (worker, commit, root) = published();
    let parts = two_parts(&["a"], &["c"]);
    let resume = |listing: Value| {
        input(&root, json!({"epoch":3,"resume":true,"listing":listing}));
    };
    resume(json!([parts[0]]));
    read_ok(&worker);
    publish(&commit);
    send(&worker, &root, 4, &["c"]);
    publish(&commit);
    let first = listings(&worker).await.remove(0).envelope_id;
    resume(parts.clone());
    read_ok(&worker);
    let read = listings(&worker).await;
    assert_eq!(read.len(), 2, "it resumes");
    publish(&commit);
    assert_eq!(resolved(&commit, &first).await, (true, false));
    assert_eq!(resolved(&commit, &read[1].envelope_id).await, (false, true));
    assert_eq!(documents(&worker).await, ["a", "b", "c"]);
    settled(&commit, json!([]));
    for _ in 0..3 {
        worker_sync(&worker, &["incremental", "--kind", "reconcile", "--due"]);
        publish(&commit);
    }
    let read = listings(&worker).await.split_off(2);
    assert_eq!(read.len(), 2, "read again once, whole");
    for part in &read {
        assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
    }
    assert_eq!(documents(&worker).await, ["a", "c"]);
    settled(&commit, json!([]));
}

/// A listing over the deletes of one publication stays pending until it has
/// made them all: the publication records it as the newest applied link then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_over_a_group_deletes_everything_in_steps_on_storage() {
    let (worker, commit, root) = published();
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2"),doc("d","r1","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(
        &commit,
        text.replace_exactly("[reader]", "# fyrr-test-group-rows = 2\n[reader]", 1),
    )
    .unwrap();
    listing(&root, 3, complete(&["a"]));
    read_ok(&worker);
    for _ in 0..4 {
        publish(&commit);
    }
    assert_eq!(documents(&worker).await, ["a"]);
    settled(&commit, json!([]));
    let applied = publication(&commit).await.1.chains["incremental"][&SyncKind::Reconcile].clone();
    assert_eq!(
        Some(applied),
        cursor_of(&worker, SyncKind::Reconcile).await.last
    );
}

/// A confirmed listing over the age of an envelope is rejected and deletes
/// nothing; the next read follows it and counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_confirmed_listing_rejected_for_its_age_deletes_nothing_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&[]));
    read_ok(&worker);
    let old = listings(&worker).await.pop().unwrap();
    age(&worker, &old.envelope_id, 4).await;
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    assert_eq!(resolved(&commit, &old.envelope_id).await, (false, true));
    settled(&commit, json!([]));
    listing(&root, 3, complete(&["a"]));
    read_ok(&worker);
    let new = listings(&worker).await.pop().unwrap();
    assert!(new.rejection_generation > old.rejection_generation);
    assert_eq!(new.previous.as_ref(), Some(&old.envelope_id));
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
    settled(&commit, json!([]));
}

/// Of two workers on one source one reads, and a late put of the one whose
/// lease was taken over is never confirmed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_listing_of_a_worker_that_lost_its_lease_deletes_nothing_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&["a", "b"]));
    read_ok(&worker);
    publish(&commit);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let old = fyrr_writer::sync_lease::CursorLease::acquire(
        &loaded.config,
        "incremental",
        SyncKind::Reconcile,
    )
    .await
    .unwrap();
    let held = old.state().await.unwrap();
    let busy = read(&worker);
    assert!(!busy.status.success());
    assert!(
        String::from_utf8_lossy(&busy.stdout).contains("sync_busy"),
        "{}",
        String::from_utf8_lossy(&busy.stdout)
    );
    expire(&worker);
    listing(&root, 3, complete(&["a", "b"]));
    read_ok(&worker);
    let late = put_listing(
        &worker,
        held.sequence + 1,
        held.last.clone().map(|last| last.id),
        held.lease.as_ref().unwrap().epoch,
        &[],
    )
    .await;
    let mut state = held;
    state.last = Some(fyrr_core::connector::LastEnvelope {
        sequence: state.sequence + 1,
        id: late.clone(),
    });
    assert!(
        old.write(state).await.is_err(),
        "the worker that lost its lease confirms nothing"
    );
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    assert_eq!(resolved(&commit, &late).await, (false, false));
    settled(&commit, json!([]));
}

/// A cursor put back as it was before a listing that a publication applied is
/// refused: no listing of its source is written, so that none deletes, and the
/// content and the rest of the source go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_cursor_moved_back_deletes_nothing_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&["a", "b"]));
    read_ok(&worker);
    let before = cursor_of(&worker, SyncKind::Reconcile).await;
    publish(&commit);
    listing(&root, 3, complete(&["a", "b"]));
    read_ok(&worker);
    publish(&commit);
    put_cursor(&worker, &before).await;
    listing(&root, 4, complete(&[]));
    let refused = read(&worker);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stdout).contains("cursor_behind"));
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
    input(
        &root,
        json!({"epoch":5,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b", "c"]);
}

/// A cursor that does not parse holds the listings of its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_invalid_listing_cursor_holds_the_listings_of_its_source_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&[]));
    read_ok(&worker);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("cursors").join("incremental-reconcile.json");
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, kept.slice(..kept.len() / 2).into())
        .await
        .unwrap();
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!(["incremental"]));
    let refused = read(&worker);
    assert!(!refused.status.success());
    assert!(String::from_utf8_lossy(&refused.stdout).contains("cursor_invalid"));
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    assert!(documents(&worker).await.is_empty());
}

/// A content chain that is broken, by its cursor or by an envelope that waits,
/// holds no listing of its source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_broken_content_chain_holds_no_listing_on_storage() {
    for waits in [false, true] {
        let (worker, commit, root) = published();
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let path = if waits {
            input(
                &root,
                json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
            );
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            let id = newest_content(&worker).await.envelope_id;
            ns.join("envelopes").join(format!("{id}.json"))
        } else {
            ns.join("cursors").join("incremental-content.json")
        };
        store.put(&path, "{".into()).await.unwrap();
        listing(&root, 3, complete(&["a"]));
        read_ok(&worker);
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a"]);
        settled(&commit, json!(["incremental"]));
    }
}

/// A lost cursor makes a new one that confirms what a publication applied: a
/// listing confirmed by the lost one is never applied, and the next one is read
/// from the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_listing_cursor_reads_again_and_deletes_nothing_else_on_storage() {
    let (worker, commit, root) = published();
    // Lost before any publication applied a listing, after two lease
    // generations put a first envelope.
    listing(&root, 2, complete(&[]));
    read_dies(&worker, 1);
    read_ok(&worker);
    let first = listings(&worker).await.pop().unwrap().envelope_id;
    lose_cursor(&worker).await;
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!(["incremental"]));
    listing(&root, 2, complete(&["a", "b"]));
    for _ in 0..2 {
        let met = read(&worker);
        assert!(
            String::from_utf8_lossy(&met.stdout).contains("immutable_object_conflict"),
            "{}",
            String::from_utf8_lossy(&met.stdout)
        );
    }
    read_ok(&worker);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    assert_eq!(resolved(&commit, &first).await, (false, false));
    settled(&commit, json!([]));
    // Lost after one, with a listing that it confirmed and nothing applied.
    listing(&root, 3, complete(&[]));
    read_ok(&worker);
    let second = listings(&worker).await.pop().unwrap().envelope_id;
    let applied = cursor_of(&worker, SyncKind::Reconcile).await;
    lose_cursor(&worker).await;
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!(["incremental"]));
    listing(&root, 4, complete(&["a"]));
    read_ok(&worker);
    let new = cursor_of(&worker, SyncKind::Reconcile).await;
    assert!(new.sequence > applied.sequence);
    assert!(new.lease.unwrap().epoch > applied.lease.unwrap().epoch);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"], "b is gone in the source");
    assert_eq!(resolved(&commit, &second).await, (false, false));
    settled(&commit, json!([]));
}

/// A listing cursor lost while the first publication of a listing is in flight
/// is made again only once it is published: the new cursor confirms what that
/// publication applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_listing_cursor_waits_for_a_publication_in_flight_on_storage() {
    use crate::dense_path::boundary::{RequestGate, proxied, proxy_at_boundary};
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&["a", "b"]));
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
    listing(&root, 3, complete(&["a"]));
    let refused = read(&worker);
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
    assert_eq!(documents(&worker).await, ["a"]);
    settled(&commit, json!([]));
}

/// A listing cursor lost while the first publication of a listing is in flight
/// for longer than its lease: the read that makes the cursor again takes the
/// namespace lease, so that the publication does not land.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_listing_cursor_fences_a_publication_that_outlasts_its_lease_on_storage()
{
    use crate::dense_path::boundary::{RequestGate, proxied, proxy_at_boundary};
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&["a", "b"]));
    read_ok(&worker);
    // The first write of the head takes the lease, the second publishes.
    let writes = AtomicUsize::new(0);
    let (gate, hook) = RequestGate::new(move |request, _, after| {
        !after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && writes.fetch_add(1, Ordering::SeqCst) == 1
    });
    let (endpoint, proxy) = proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let paused = proxied(&commit, &endpoint);
    let committer = std::thread::spawn(move || commit_at(&paused));
    gate.entered();
    fyrr_core::clock::advance(std::time::Duration::from_secs(120)).unwrap();
    lose_cursor(&worker).await;
    listing(&root, 3, complete(&["a"]));
    read_ok(&worker);
    gate.release();
    assert!(!committer.join().unwrap().status.success());
    drop(gate);
    drop(proxy);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
    settled(&commit, json!([]));
}

/// The cursor of a listing is read in place of a manifest: the commit of a
/// partial listing, and the idle commit while its source is blocked, read no
/// more cursors and manifests than before listings were chained. `writer
/// status` reads no cursor of a listing that does not wait.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_adds_no_read_to_commit_and_status_on_storage() {
    let (worker, commit, root) = published();
    let chains =
        |requests: &Requests| of(requests, "GET cursors") + of(requests, "GET publications");
    let before = counted(&commit, status_at);
    listing(
        &root,
        2,
        json!([{"last":true,"complete":false,"roots":["a"]}]),
    );
    read_ok(&worker);
    let partial = counted(&commit, commit_at);
    assert!(of(&partial, "PUT publications") > 0, "{partial:?}");
    // 9 before #658 reused the predecessor manifest the commit had already checked; 8 before
    // the served manifest was kept once read (its receipt read it again).
    assert_eq!(chains(&partial), 7, "{partial:?}");
    let after = counted(&commit, status_at);
    assert!(of(&before, "GET cursors") > 0, "{before:?}");
    assert_eq!(of(&before, "GET cursors"), of(&after, "GET cursors"));
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-permissions.json"))
        .await
        .unwrap();
    listing(&root, 3, complete(&["a"]));
    read_ok(&worker);
    let blocked = counted(&commit, commit_at);
    assert_eq!(of(&blocked, "PUT publications"), 0, "{blocked:?}");
    // 4 before the served manifest was kept once read (its receipt read it again).
    assert_eq!(chains(&blocked), 3, "{blocked:?}");
    assert_eq!(documents(&worker).await, ["a", "b"]);
}

/// Before the first content, listings of two sources wait: an idle commit reads
/// one cursor for each, as it read one permissions cursor before listings were
/// chained.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_waiting_listings_cost_one_cursor_read_each_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, false, "listings", setup);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    listing(&root, 2, complete(&["a", "b"]));
    for source in ["incremental", "second"] {
        worker_sync(&worker, &[source, "--kind", "reconcile"]);
    }
    publish(&commit);
    let idle = counted(&commit, commit_at);
    assert_eq!(of(&idle, "GET envelopes"), 2, "{idle:?}");
    assert_eq!(of(&idle, "GET cursors"), 2, "{idle:?}");
    assert_eq!(of(&idle, "PUT head.json"), 0, "{idle:?}");
    assert_eq!(pending_listings(&worker).await.len(), 2);
    input(
        &root,
        json!({"epoch":4,"content":[[doc("a","r1","fixture document 0"),doc("b","r1","fixture document 1")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
}

/// A listing of an earlier release, which no cursor confirmed as a link, is
/// never applied; cleanup removes it, and the next listing counts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_of_an_earlier_release_deletes_nothing_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&["a", "b"]));
    read_ok(&worker);
    publish(&commit);
    let state = cursor_of(&worker, SyncKind::Reconcile).await;
    let old = put_listing(&worker, state.sequence + 1, None, 0, &[]).await;
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
    listing(&root, 3, complete(&["a"]));
    read_ok(&worker);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
    age(&worker, &old, 4).await;
    command(&commit, &["writer", "maintain"]);
    assert!(
        !listings(&worker).await.iter().any(|e| e.envelope_id == old),
        "cleanup removes it"
    );
    // So is one whose cursor, of that release, names no link.
    lose_cursor(&worker).await;
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let mut blank =
        fyrr_writer::prepare::initial_cursor(&loaded.config, "incremental", SyncKind::Reconcile);
    blank.sequence = state.sequence + 1;
    put_cursor(&worker, &blank).await;
    put_listing(&worker, state.sequence + 1, None, 0, &[]).await;
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
}

/// An unreadable listing that its cursor confirmed blocks the listings of its
/// source, and no other source; a purge of the source deletes it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_listing_blocks_only_its_source_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&[]));
    read_ok(&worker);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let id = listings(&worker).await.pop().unwrap().envelope_id;
    let path = ns.join("envelopes").join(format!("{id}.json"));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, kept.slice(..kept.len() / 2).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document 2").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!(["incremental"]));
    let others = source_rows(&worker, "allowed").await;
    let row = roots(&others).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&others, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 2"
    );
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    publish(&commit);
    settled(&commit, json!([]));
    assert!(matches!(
        store.get(&path).await,
        Err(object_store::Error::NotFound { .. })
    ));
}

/// A purge reads the cursors of the namespace once, and once each the envelopes
/// whose ID names its source or none (#971): none of another source.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_reads_the_source_once_on_storage() {
    let (worker, commit, _root) = published();
    let all = envelopes(&worker).await;
    let envelopes = all
        .iter()
        .filter(|(path, _)| {
            path.filename()
                .and_then(|name| name.strip_suffix(".json"))
                .and_then(fyrr_core::envelope::chain_position)
                .is_none_or(|at| at.source_id == "incremental")
        })
        .count();
    assert!(envelopes < all.len(), "other sources have envelopes");
    let seen = counted(&commit, |config| {
        crate::dense_path::hosts::host_command(config)
            .args(["writer", "source", "purge", "incremental"])
            .output()
            .unwrap()
    });
    assert!(envelopes > 1);
    assert_eq!(of(&seen, "LIST envelopes"), 1, "{seen:?}");
    assert_eq!(of(&seen, "GET envelopes"), envelopes, "{seen:?}");
    assert_eq!(of(&seen, "HEAD cursors"), 4, "{seen:?}");
}

/// A listing read sees the content of its source that its cursor confirmed and
/// no publication applied, and lists and reads nothing else of the log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_read_sees_pending_content_and_lists_no_log_on_storage() {
    let (worker, commit, root) = published();
    listing(&root, 2, complete(&["a", "b"]));
    read_ok(&worker);
    publish(&commit);
    listing(&root, 3, complete(&["a", "b"]));
    let idle = counted(&worker, read);
    assert!(
        of(&idle, "GET cursors") > 0,
        "the observer saw nothing: {idle:?}"
    );
    assert_eq!(of(&idle, "LIST envelopes"), 0, "{idle:?}");
    assert_eq!(of(&idle, "GET envelopes"), 0, "{idle:?}");
    publish(&commit);
    // Two pages that wait, each a link of the content chain.
    input(
        &root,
        json!({"epoch":4,"content":[[doc("c","r1","fixture document 2")],[doc("d","r1","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    input(
        &root,
        json!({"epoch":5,"record_revisions":["c","d"],"listing":complete(&["a","b","c","d"])}),
    );
    let waiting = counted(&worker, read);
    assert_eq!(of(&waiting, "LIST envelopes"), 0, "{waiting:?}");
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    for id in ["c", "d"] {
        assert!(
            seen["lookup"].to_string().contains("r1")
                && seen["next"].to_string().contains(&format!("\"{id}\"")),
            "the pending {id} is part of the view: {seen}"
        );
    }
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b", "c", "d"]);
}

/// A members cursor put back to an older state: the read that puts an envelope
/// the lost state put fails, and the next one is published, not what was lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_stale_members_cursor_is_read_again_on_storage() {
    let (worker, commit, root) = published();
    let read = |epoch: u64| {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[],"groups":[{"id":format!("g{epoch}"),"members":[]}]}]}),
        );
        worker_command(&worker)
            .args(["writer", "sync", "incremental", "--kind", "members"])
            .output()
            .unwrap()
    };
    let stale = cursor_of(&worker, SyncKind::Members).await;
    let mut lost = Vec::new();
    for epoch in 2..4 {
        assert!(read(epoch).status.success());
        lost.extend(cursor_of(&worker, SyncKind::Members).await.last);
    }
    put_cursor(&worker, &stale).await;
    let conflict = read(4);
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stdout).contains("immutable_object_conflict"));
    assert!(read(4).status.success());
    let newest = cursor_of(&worker, SyncKind::Members).await.last.unwrap();
    publish(&commit);
    assert_eq!(resolved(&commit, &newest.id).await, (true, false));
    for link in lost {
        assert_eq!(resolved(&commit, &link.id).await, (false, false));
    }
    settled(&commit, json!([]));
}

/// `published`, and `ids` beside `a` and `b`.
fn published_with(ids: &[&str]) -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = published();
    send(&worker, &root, 2, ids);
    publish(&commit);
    (worker, commit, root)
}

/// Sends the content of `ids`, in the revision `epoch`.
fn send(worker: &Path, root: &Path, epoch: u64, ids: &[&str]) {
    let content: Vec<_> = ids
        .iter()
        .map(|id| doc(id, &format!("r{epoch}"), "fixture document 2"))
        .collect();
    input(root, json!({"epoch":epoch,"content":[content]}));
    worker_sync(worker, &["incremental", "--kind", "content"]);
}

/// Reads a listing of `parts` and gives its envelopes.
async fn listed(worker: &Path, root: &Path, epoch: u64, parts: Value) -> Vec<PreparedEnvelope> {
    let known = listings(worker).await.len();
    listing(root, epoch, parts);
    read_ok(worker);
    listings(worker).await.split_off(known)
}

fn two_parts(first: &[&str], last: &[&str]) -> Value {
    json!([
        {"last":false,"complete":false,"roots":first},
        {"last":true,"complete":true,"roots":last},
    ])
}

/// Of the listings that wait only the newest deletes, the others are resolved:
/// a document that only the newest names is kept, and one that it does not name
/// is deleted. The listings of another source supersede nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_newest_waiting_listing_applies_on_storage() {
    let (worker, commit, root) = published_with(&["c"]);
    let mut older = listed(&worker, &root, 3, complete(&["a"])).await;
    older.extend(listed(&worker, &root, 4, two_parts(&["c"], &[])).await);
    let newest = listed(&worker, &root, 5, two_parts(&["a"], &["b"])).await;
    publish(&commit);
    for envelope in older.iter().chain(&newest) {
        assert_eq!(
            resolved(&commit, &envelope.envelope_id).await,
            (true, false)
        );
    }
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));

    add_source(&worker, "second");
    let last = listed(&worker, &root, 6, complete(&["a"])).await.remove(0);
    for epoch in 7..14 {
        listing(&root, epoch, complete(&["a", "b"]));
        worker_sync(&worker, &["second", "--kind", "reconcile"]);
    }
    let newer = envelopes(&worker).await;
    assert!(
        newer
            .iter()
            .any(|(_, e)| e.source_id == "second" && e.sequence > last.sequence)
    );
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a"]);
}

/// A newer listing that is not complete, not whole, over age or over the bounds
/// supersedes nothing: the newest of the others applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_that_does_not_apply_supersedes_none_on_storage() {
    type Change = fn(&mut fyrr_core::envelope::ReconcilePayload);
    let (worker, commit, root) = published_with(&["c"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let whole = || two_parts(&["a", "b"], &["c"]);
    let over = || complete(&["a", "b", "c"]);
    let incomplete = json!([{"last":true,"complete":false,"roots":["a","b","c"]}]);
    let unfinished = json!([{"last":false,"complete":false,"roots":["a","b","c"]}]);
    let keep: Change = |_| {};
    let cases: [(&str, Value, Option<usize>, Change); 8] = [
        ("incomplete", incomplete, None, keep),
        ("its last part not there", unfinished, None, keep),
        ("its first part over age", whole(), Some(0), keep),
        ("its last part over age", whole(), Some(1), keep),
        ("no second part of three", whole(), None, |part| {
            part.part = 2
        }),
        ("a part of another head", whole(), None, |part| {
            part.watermark += 1
        }),
        ("a part of another listing", whole(), None, |part| {
            part.listing_id.push('x');
        }),
        ("over the bounds of a group", over(), None, keep),
    ];
    for ((name, parts, aged, change), epoch) in cases.into_iter().zip((10..).step_by(5)) {
        if name.starts_with("over the bounds") {
            let text = std::fs::read_to_string(&commit).unwrap();
            let bounds = "# fyrr-test-group-rows = 2\n[reader]";
            std::fs::write(&commit, text.replace_exactly("[reader]", bounds, 1)).unwrap();
        }
        let mut older = listed(&worker, &root, epoch, complete(&["a"])).await;
        older.extend(listed(&worker, &root, epoch + 1, complete(&["a", "b"])).await);
        let newest = listed(&worker, &root, epoch + 2, parts).await;
        if let Some(at) = aged {
            age(&worker, &newest[at].envelope_id, 4).await;
        }
        let mut last = newest.last().unwrap().clone();
        let EnvelopePayload::Reconcile(payload) = &mut last.payload else {
            unreachable!()
        };
        let before = payload.clone();
        change(payload);
        if *payload != before {
            let path = ns
                .clone()
                .join("envelopes")
                .join(format!("{}.json", last.envelope_id));
            store
                .put(&path, write_contract(&last).into())
                .await
                .unwrap();
        }
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a", "b"], "{name}");
        for envelope in older {
            assert_eq!(
                resolved(&commit, &envelope.envelope_id).await,
                (true, false),
                "{name}"
            );
        }
        settled(&commit, json!([]));
        send(&worker, &root, epoch + 3, &["c"]);
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a", "b", "c"], "{name}");
    }
}

/// A listing whose committer died with some of its deletes published, or with
/// none, makes no more of them when a newer one waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_superseded_listing_stops_its_deletes_on_storage() {
    for (at, served) in [("/_versions/", 5), ("/head.json ", 3)] {
        let (worker, commit, root) = published_with(&["c", "d", "e"]);
        let text = std::fs::read_to_string(&commit).unwrap();
        let bounds = "# fyrr-test-group-rows = 2\n[reader]";
        std::fs::write(&commit, text.replace_exactly("[reader]", bounds, 1)).unwrap();
        let older = listed(&worker, &root, 3, complete(&["a"])).await.remove(0);
        killed_commit(&commit, at).await;
        let left = documents(&worker).await;
        assert_eq!(left.len(), served, "{at}: {left:?}");
        assert_eq!(resolved(&commit, &older.envelope_id).await, (false, false));
        let kept = ["a", &left[1]];
        listed(&worker, &root, 4, complete(&kept)).await;
        publish(&commit);
        assert_eq!(documents(&worker).await, kept, "{at}");
        assert_eq!(resolved(&commit, &older.envelope_id).await, (true, false));
        settled(&commit, json!([]));
    }
}

/// The newer listing is rejected after the older one was resolved for it: nothing
/// is deleted until the replacement is applied.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_wait_for_the_replacement_of_a_rejected_newer_listing_on_storage() {
    let (worker, commit, root) = published_with(&["c"]);
    let older = listed(&worker, &root, 3, complete(&["a"])).await.remove(0);
    let newer = listed(&worker, &root, 4, complete(&["a", "b"]))
        .await
        .remove(0);
    killed_commit(&commit, "/head.json ").await;
    assert_eq!(resolved(&commit, &older.envelope_id).await, (true, false));
    assert_eq!(documents(&worker).await, ["a", "b", "c"]);
    age(&worker, &newer.envelope_id, 4).await;
    publish(&commit);
    assert_eq!(resolved(&commit, &newer.envelope_id).await, (false, true));
    assert_eq!(documents(&worker).await, ["a", "b", "c"]);
    settled(&commit, json!([]));
    let replacement = listed(&worker, &root, 5, complete(&["a", "b"]))
        .await
        .remove(0);
    assert!(replacement.rejection_generation > newer.rejection_generation);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["a", "b"]);
    settled(&commit, json!([]));
}

/// Publishes, with `b` in the revision that is served: no row changes.
fn publish_b_again(worker: &Path, commit: &Path, root: &Path, epoch: u64) {
    input(
        root,
        json!({"epoch":epoch,"content":[[doc("b","r1","fixture document 1")]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "content"]);
    publish(commit);
}

/// The content envelope of `incremental` with `sequence`: its ID and its path.
async fn content_link(config: &Path, sequence: u64) -> (String, object_store::path::Path) {
    let mut found = envelopes(config).await.into_iter();
    let link = found.find(|(_, e)| {
        (e.source_id.as_str(), e.kind, e.sequence) == ("incremental", SyncKind::Content, sequence)
    });
    let (path, envelope) = link.unwrap();
    (envelope.envelope_id, path)
}

/// A listing spares what was delivered after its read, also in the revision that
/// is served, and deletes what was delivered before it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_spares_what_was_delivered_after_its_read_on_storage() {
    for landed in [0, 1] {
        for at in [None, Some("/_versions/"), Some("/head.json ")] {
            let (worker, commit, root) = published_with(&["c"]);
            list_late(&worker, &root, &[vec![]], landed, async || {
                publish_b_again(&worker, &commit, &root, 4);
                // The delivery of `b` is not the end of the chain.
                send(&worker, &root, 5, &["d"]);
                publish(&commit);
            })
            .await;
            if let Some(at) = at {
                killed_commit(&commit, at).await;
            }
            publish(&commit);
            assert_eq!(documents(&worker).await, ["a", "b", "d"], "{landed} {at:?}");
            settled(&commit, json!([]));
            listing(&root, 6, complete(&["a"]));
            read_ok(&worker);
            publish(&commit);
            assert_eq!(documents(&worker).await, ["a"], "{landed} {at:?}");
            settled(&commit, json!([]));
        }
    }
}

/// A listing that cannot see what was delivered since its read, because the
/// manifest it was read against or a link of the chain is gone, deletes what it does
/// not name. A delivery after that brings a document back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_that_cannot_see_the_deliveries_deletes_on_storage() {
    for lost in ["manifest cut", "manifest", "link"] {
        let (worker, commit, root) = published_with(&["c"]);
        list_late(&worker, &root, &[vec![]], 0, async || {
            publish_b_again(&worker, &commit, &root, 4);
            send(&worker, &root, 5, &["d"]);
            publish(&commit);
        })
        .await;
        let parts = listings(&worker).await;
        assert_eq!(parts.len(), 2);
        let base = parts[1].base_head.clone().unwrap();
        let loaded = fyrr_core::config::load(&commit).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let manifest = ns
            .clone()
            .join("publications")
            .join(format!("{}.json", base.content_publication_id));
        let bytes = store.get(&manifest).await.unwrap().bytes().await.unwrap();
        match lost {
            "manifest cut" => {
                fyrr_core::clock::advance(std::time::Duration::from_secs(26 * 3600)).unwrap();
                command(&commit, &["writer", "maintain"]);
                assert!(store.head(&manifest).await.is_err(), "maintain kept it");
            }
            "manifest" => store.delete(&manifest).await.unwrap(),
            _ => {
                store
                    .delete(&content_link(&worker, 3).await.1)
                    .await
                    .unwrap();
            }
        }
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a", "d"], "{lost}");
        if lost == "manifest" {
            store.put(&manifest, bytes.into()).await.unwrap();
        }
        for part in &parts {
            let state = resolved(&commit, &part.envelope_id).await;
            assert_eq!(state, (true, false), "{lost}");
        }
        settled(&commit, json!([]));
        publish_b_again(&worker, &commit, &root, 6);
        assert_eq!(documents(&worker).await, ["a", "b", "d"], "{lost}");
        settled(&commit, json!([]));
    }
}

/// A delivery spares only the document it delivers: one whose ID is the digest
/// of another document's ID does not spare that other document.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_delivery_spares_only_its_own_document_on_storage() {
    let named = fyrr_core::limits::digest(b"a");
    let (worker, commit, root) = published_with(&["c"]);
    listing(&root, 3, complete(&["b", "c"]));
    read_ok(&worker);
    send(&worker, &root, 4, &[named.as_str()]);
    publish(&commit);
    assert_eq!(documents(&worker).await, ["b", "c", named.as_str()]);
    settled(&commit, json!([]));
}

/// Of what came after its read, a listing spares a document whose new revision was
/// quarantined, taken or waiting, and not one whose delete apply skipped, taken
/// or waiting. A waiting delete that states the revision it deletes spares it:
/// one without an order, or one with an order of a document stored without one.
/// The listing goes first and must leave the document to the delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_spares_a_quarantined_revision_and_no_skipped_delete_on_storage() {
    let ordered =
        json!({"id":"b","revision":"r2","texts":["fixture document 2"],"revision_order":7});
    let delete = json!({"id":"b","delete":true,"revision_order":7});
    let unordered = json!({"id":"b","delete":true,"expected_prior_revision":"r2"});
    let oversized = doc("b", "r3", &"x".repeat(2000));
    // Whether `b` is stored with an order before the listing is read.
    for (stored_ordered, change, taken, served) in [
        (true, delete.clone(), true, &["a"][..]),
        (true, delete.clone(), false, &["a"]),
        (false, delete, false, &["a"]),
        (true, unordered, false, &["a"]),
        (true, oversized.clone(), true, &["a", "b"]),
        (true, oversized, false, &["a", "b"]),
    ] {
        let (worker, commit, root) = published_with(&["c"]);
        if stored_ordered {
            input(&root, json!({"epoch":2,"content":[[ordered.clone()]]}));
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            publish(&commit);
        }
        let text = std::fs::read_to_string(&worker).unwrap();
        let text = text.replace_exactly(
            "[reader]",
            "[writer]\ndocument_max_bytes='1KiB'\n[reader]",
            1,
        );
        std::fs::write(&worker, text).unwrap();
        list_late(&worker, &root, &[vec![]], 0, async || {
            input(&root, json!({"epoch":4,"content":[[change.clone()]]}));
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            if taken {
                publish(&commit);
                assert_eq!(documents(&worker).await, ["a", "b", "c"]);
            }
        })
        .await;
        publish(&commit);
        assert_eq!(
            documents(&worker).await,
            served,
            "{change}: {stored_ordered} {taken}"
        );
        settled(&commit, json!([]));
        // No envelope was rejected, which `writer status` does not show.
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let rejected: Vec<_> =
            futures::TryStreamExt::try_collect(store.list(Some(&ns.join("rejections"))))
                .await
                .unwrap();
        assert!(
            rejected.is_empty(),
            "{change}: {stored_ordered} {rejected:?}"
        );
    }
}

/// A storage error while a listing looks for the deliveries fails the commit, and
/// the next one goes on with the listing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_outlasts_a_storage_error_on_storage() {
    use crate::dense_path::boundary::{proxied, proxy_at_boundary};
    for manifest in [true, false] {
        let (worker, commit, root) = published_with(&["c"]);
        list_late(&worker, &root, &[vec![]], 0, async || {
            publish_b_again(&worker, &commit, &root, 4);
            send(&worker, &root, 5, &["d"]);
            publish(&commit);
        })
        .await;
        let failing = if manifest {
            let base = listings(&worker).await.pop().unwrap().base_head.unwrap();
            format!("/publications/{}.json", base.content_publication_id)
        } else {
            format!("/envelopes/{}.json", content_link(&worker, 3).await.0)
        };
        let path = failing.clone();
        let (endpoint, proxy) = proxy_at_boundary(
            std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
            Arc::new(AtomicBool::new(false)),
            Arc::new(move |request, _, after| {
                !after && request.starts_with("GET ") && request.contains(&path)
            }),
        );
        let output = commit_at(&proxied(&commit, &endpoint));
        drop(proxy);
        assert!(!output.status.success(), "{failing}");
        assert_eq!(documents(&worker).await, ["a", "b", "c", "d"], "{failing}");
        fyrr_core::clock::advance(std::time::Duration::from_secs(120)).unwrap();
        publish(&commit);
        assert_eq!(documents(&worker).await, ["a", "b", "d"], "{failing}");
        settled(&commit, json!([]));
    }
}

/// A listing the SDK cuts at the bytes of a batch header (#598): with IDs whose
/// quotes JSON escapes, each part commits within the bound of a group, and the
/// document the listing leaves out is deleted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_of_escaped_ids_cut_at_the_header_bytes_deletes_on_storage() {
    let ids: Vec<String> = (0..256)
        .map(|n| format!("{n:03}{}", "\"".repeat(400)))
        .collect();
    let (worker, commit, root) =
        published_with(&ids.iter().map(String::as_str).collect::<Vec<_>>());
    super::equal_limits(&[&worker, &commit], "200KiB");
    let mut kept: Vec<String> = ["a", "b"].map(String::from).into();
    kept.extend(ids[1..].iter().cloned());
    input(&root, json!({"epoch":3,"split_listing":kept}));
    read_ok(&worker);
    assert!(listings(&worker).await.len() >= 2, "the listing has parts");
    publish(&commit);
    kept.sort();
    assert_eq!(documents(&worker).await, kept);
    settled(&commit, json!([]));
}
