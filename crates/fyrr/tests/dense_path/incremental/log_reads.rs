//! What a commit and a maintenance run read of the envelope log, and what they
//! do with an envelope that is deleted, replaced or taken while they run.
use super::*;

/// Requests for objects of the dataset by a commit of 60 or of 300 one-row envelopes
/// with distinct roots: 827 and 10,034 measured for new documents, 957 and 12,048 for
/// changed ones. From about 250 fragments on, the metadata that a session holds is read
/// again for each index. A scan of what the commit wrote for each envelope made 5,368 of
/// the first.
const MANY_ENVELOPES_REQUESTS: [(usize, usize); 2] = [(60, 1_000), (300, 14_000)];

/// A commit of many envelopes with distinct roots, also of more than 256, reads what
/// they change once, not once for each of them, and applies each of them to the revision
/// that the commit before it served.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_of_many_envelopes_stays_within_its_requests_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    let mut documents = 0;
    for (envelopes, budget) in MANY_ENVELOPES_REQUESTS {
        documents += envelopes;
        for (round, text) in [(1, 2), (2, 3), (3, 4)] {
            let content: Vec<_> = (0..envelopes)
                .map(|n| {
                    let (id, revision) = (format!("r{envelopes}-{n}"), format!("r{round}"));
                    let mut document = doc(&id, &revision, &format!("fixture document {text}"));
                    if round > 1 {
                        document["expected_prior_revision"] = format!("r{}", round - 1).into();
                    }
                    json!([document])
                })
                .collect();
            let epoch = format!("{envelopes}-{round}");
            input(&root, json!({"epoch":epoch,"content":content}));
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            let requests = listings::counted(&commit, |config| {
                host_command(config)
                    .args(["writer", "commit"])
                    .output()
                    .unwrap()
            });
            let dataset: usize = requests
                .iter()
                .filter(|(kind, _)| kind.ends_with(" dataset.lance"))
                .map(|(_, count)| count)
                .sum();
            assert!(
                dataset <= budget,
                "{epoch}: {dataset} requests: {requests:?}"
            );
            let batch = rows(&worker).await;
            let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
            let served = roots(&batch).into_iter().enumerate();
            let current = served
                .filter(|(_, root)| root.starts_with(&format!("r{envelopes}-")))
                .filter(|(row, _)| revisions.value(*row) == format!("r{round}"));
            assert_eq!(current.count(), envelopes, "{epoch}");
            assert_eq!(batch.num_rows(), documents, "{epoch}");
        }
    }
    let (_, manifest) = publication(&worker).await;
    assert!(manifest.open_rejections.is_empty(), "none is refused");
    std::fs::remove_dir_all(root).unwrap();
}

/// Envelopes that wait for one commit, and the applied ones one maintenance run walks.
const ENVELOPE_LOG: (usize, usize) = (50, 300);

/// What the commit and the maintenance run of `ENVELOPE_LOG` read of the log at most:
/// envelope `GET`s and `LIST`s. Measured on the RustFS fixture: the commit 50 and 3 (100
/// before the drain took what the idle check read), the maintenance run 304 and 48 (608
/// and 48 to 51 before the version cleanup skipped what is taken by name).
const ENVELOPE_LOG_READS: ((usize, usize), (usize, usize)) = ((50, 3), (304, 51));

/// What one commit over `ENVELOPE_LOG.0` waiting envelopes, and one maintenance run over
/// a log of `ENVELOPE_LOG.1` applied ones, read of the envelope log; the commit reads
/// envelopes at once, not one after another.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn incremental_envelope_log_reads_of_a_commit_and_a_maintenance_run_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    let (waiting, applied) = ENVELOPE_LOG;
    sync_envelopes(&worker, &root, "waiting", waiting);
    // The first envelope read is held until another starts, as it does when they are
    // read at once, or for at most 5 s.
    let reads = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let overlapped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (seen, overlap) = (reads.clone(), overlapped.clone());
    let started = std::time::Instant::now();
    let (committed, output) =
        listings::counted_with(&commit, listings::commit_at, move |request, _| {
            use std::sync::atomic::Ordering::SeqCst;
            if request != "GET envelopes" || seen.fetch_add(1, SeqCst) > 0 {
                return;
            }
            let held = std::time::Instant::now();
            while seen.load(SeqCst) < 2 && held.elapsed() < std::time::Duration::from_secs(5) {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            overlap.store(seen.load(SeqCst) >= 2, SeqCst);
        });
    let commit_ms = started.elapsed().as_millis();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        overlapped.load(std::sync::atomic::Ordering::SeqCst),
        "the envelopes were read one after another"
    );
    for round in 1..applied / waiting {
        sync_envelopes(&worker, &root, &format!("applied{round}"), waiting);
        publish(&commit);
    }
    let started = std::time::Instant::now();
    let maintained = listings::counted(&commit, |config| {
        host_command(config)
            .args(["writer", "maintain"])
            .output()
            .unwrap()
    });
    let maintain_ms = started.elapsed().as_millis();
    let envelope_reads = |requests: &listings::Requests| {
        (
            listings::of(requests, "GET envelopes"),
            listings::of(requests, "LIST envelopes"),
        )
    };
    let (commit_budget, maintain_budget) = ENVELOPE_LOG_READS;
    let (commit_reads, maintain_reads) = (envelope_reads(&committed), envelope_reads(&maintained));
    eprintln!(
        "commit {commit_reads:?} {commit_ms} ms; maintain {maintain_reads:?} {maintain_ms} ms"
    );
    assert!(
        commit_reads.0 <= commit_budget.0 && commit_reads.1 <= commit_budget.1,
        "{committed:?}"
    );
    assert!(
        maintain_reads.0 <= maintain_budget.0 && maintain_reads.1 <= maintain_budget.1,
        "{maintained:?}"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The objects of the envelope log.
async fn envelope_count(config: &Path) -> usize {
    let loaded = fyrr_core::config::load(config).unwrap();
    fyrr_writer::commit::envelope_objects(&loaded.config)
        .await
        .unwrap()
        .len()
}

/// What each envelope read waits in the cleanup case, as a remote store answers.
const ENVELOPE_READ_LATENCY: std::time::Duration = std::time::Duration::from_millis(20);

/// A maintenance run over a log of `ENVELOPE_LOG.1` applied envelopes past their age,
/// each read after `ENVELOPE_READ_LATENCY`, deletes them within a step of 2 s. Read one
/// after another, as before #737, the step failed as `maintenance_step_deadline`.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_cleanup_of_a_long_log_ends_within_its_step_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    let (waiting, applied) = ENVELOPE_LOG;
    for round in 0..applied / waiting {
        sync_envelopes(&worker, &root, &format!("applied{round}"), waiting);
        publish(&commit);
    }
    let logged = envelope_count(&commit).await;
    assert!(logged >= applied, "{logged}");
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(
        &commit,
        format!("{text}\n[writer.maintenance]\nstep_max_duration = '2s'\n"),
    )
    .unwrap();
    fyrr_core::clock::advance(fyrr_core::limits::MAX_ENVELOPE_AGE * 2).unwrap();
    let (_, output) = listings::counted_with(
        &commit,
        |config| {
            host_command(config)
                .args(["writer", "maintain"])
                .output()
                .unwrap()
        },
        |request, _| {
            if request == "GET envelopes" {
                std::thread::sleep(ENVELOPE_READ_LATENCY);
            }
        },
    );
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    // What the watermark holds stays.
    let left = envelope_count(&commit).await;
    assert!(left < logged / 10, "{left} of {logged} left");
    std::fs::remove_dir_all(root).unwrap();
}

/// The name of the envelope object that a request line asks for.
fn envelope_named(line: &str) -> Option<String> {
    let (_, rest) = line.split_once("/envelopes/")?;
    Some(rest.split([' ', '?']).next()?.to_owned())
}

/// Deletes the envelope object `name` of the namespace at `config`, from a thread with
/// no runtime of its own.
fn delete_envelope(config: &fyrr_core::config::Config, name: &str) {
    let (store, ns) = fyrr_storage::namespace_store(config).unwrap();
    tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(store.delete(&ns.join("envelopes").join(name)))
        .unwrap();
}

/// An envelope deleted after a commit listed the log and before the commit reads it fails
/// the commit as `storage_unavailable`, as on main.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_deleted_after_its_listing_fails_the_commit_on_storage() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "gone", 3);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let deleted = Arc::new(AtomicBool::new(false));
    let once = deleted.clone();
    let (_, output) = listings::counted_with(&commit, listings::commit_at, move |request, line| {
        if request == "GET envelopes" && !once.swap(true, Ordering::SeqCst) {
            delete_envelope(&config, &envelope_named(line).unwrap());
        }
    });
    assert!(deleted.load(Ordering::SeqCst));
    let answer = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(!output.status.success(), "{answer}");
    assert!(answer.contains("storage_unavailable"), "{answer}");
    std::fs::remove_dir_all(root).unwrap();
}

/// An object whose name states a taken ID is not read by the committer or by the version
/// cleanup, whatever it holds: an envelope stored under such a name is not published, and
/// a maintenance run reads that object once, for the envelope cleanup alone.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_under_a_taken_name_is_passed_over_on_storage() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "taken", 1);
    publish(&commit);
    sync_envelopes(&worker, &root, "adopted", 1);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, ns) = fyrr_storage::namespace_store(&config).unwrap();
    let log = ns.join("envelopes");
    let named = |sequence: u64| {
        let objects = envelope_objects_of(&config);
        async move {
            (objects.await.into_iter())
                .map(|object| object.location.filename().unwrap().to_owned())
                .find(|name| {
                    fyrr_core::envelope::chain_position(name.trim_end_matches(".json"))
                        .is_some_and(|at| at.source_id == "incremental" && at.sequence == sequence)
                })
                .unwrap()
        }
    };
    let (taken, adopted) = (named(1).await, named(2).await);
    // The waiting envelope, stored under the name of the taken one.
    let bytes = store
        .get(&log.clone().join(adopted.as_str()))
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    store
        .put(&log.clone().join(taken.as_str()), bytes.into())
        .await
        .unwrap();
    store
        .delete(&log.clone().join(adopted.as_str()))
        .await
        .unwrap();
    let before = taken_sequences(&commit).await;
    publish(&commit);
    assert_eq!(
        taken_sequences(&commit).await,
        before,
        "nothing more is published"
    );
    let reads = Arc::new(AtomicUsize::new(0));
    let (seen, name) = (reads.clone(), taken.clone());
    let (_, output) = listings::counted_with(
        &commit,
        |config| {
            host_command(config)
                .args(["writer", "maintain"])
                .output()
                .unwrap()
        },
        move |request, line| {
            if request == "GET envelopes" && envelope_named(line).as_deref() == Some(&name) {
                seen.fetch_add(1, Ordering::SeqCst);
            }
        },
    );
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(
        reads.load(Ordering::SeqCst),
        1,
        "read by the envelope cleanup alone"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// While a commit holds the lease, no other process deletes an envelope: a maintenance
/// run started once the commit has listed the log under its lease is refused as
/// `committer_busy`, and the commit publishes every envelope it listed. Between that
/// listing and the body the idle check read, the log keeps the envelope.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_no_envelope_is_deleted_under_a_commits_lease_on_storage() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "held", 10);
    let lists = Arc::new(AtomicUsize::new(0));
    let maintained = Arc::new(Mutex::new(None));
    let (other, seen, answer) = (commit.clone(), lists.clone(), maintained.clone());
    let (_, output) = listings::counted_with(&commit, listings::commit_at, move |request, _| {
        // The second listing is the drain's, under the lease.
        if request == "LIST envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 1 {
            let output = host_command(&other)
                .args(["writer", "maintain"])
                .output()
                .unwrap();
            *answer.lock().unwrap() = Some(output);
        }
    });
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    let maintained = maintained.lock().unwrap().take().expect("maintenance ran");
    let refusal = format!(
        "{}{}",
        String::from_utf8_lossy(&maintained.stdout),
        String::from_utf8_lossy(&maintained.stderr)
    );
    assert!(!maintained.status.success(), "{refusal}");
    assert!(refusal.contains("committer_busy"), "{refusal}");
    let published: Vec<u64> = (1..=10).collect();
    assert_eq!(taken_sequences(&commit).await, [vec![], published]);
    std::fs::remove_dir_all(root).unwrap();
}

/// The object name of the envelope of `sequence` of the source `incremental`.
async fn envelope_name_of(config: &fyrr_core::config::Config, sequence: u64) -> String {
    (envelope_objects_of(config).await.into_iter())
        .map(|object| object.location.filename().unwrap().to_owned())
        .find(|name| {
            fyrr_core::envelope::chain_position(name.trim_end_matches(".json"))
                .is_some_and(|at| at.source_id == "incremental" && at.sequence == sequence)
        })
        .unwrap()
}

/// An envelope the idle check read, deleted before the drain lists the log under the
/// lease, is not published from the body the idle check read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_deleted_before_the_drain_listing_is_not_published_on_storage() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    for victim in [1u64, 3] {
        let setup = setup_sized(Backend::selected(), 8);
        let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
        sync_envelopes(&worker, &root, "gone", 3);
        let config = fyrr_core::config::load(&commit).unwrap().config;
        let name = envelope_name_of(&config, victim).await;
        let lists = Arc::new(AtomicUsize::new(0));
        let (seen, hooked) = (lists.clone(), config.clone());
        listings::counted_with(&commit, listings::commit_at, move |request, _| {
            // The second listing is the drain's, under the lease.
            if request == "LIST envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 1 {
                delete_envelope(&hooked, &name);
            }
        });
        assert!(lists.load(Ordering::SeqCst) >= 2, "the drain listed");
        let taken = taken_sequences(&commit).await;
        assert!(
            !taken.iter().flatten().any(|sequence| *sequence == victim),
            "the deleted envelope was published: {taken:?}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}

/// An envelope the idle check read, replaced by another body of the same size before
/// the drain lists the log under the lease, is read again and judged by that body.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_replaced_before_the_drain_listing_is_read_again_on_storage() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "swap", 3);
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let name = envelope_name_of(&config, 2).await;
    let (store, ns) = fyrr_storage::namespace_store(&config).unwrap();
    let path = ns.join("envelopes").join(name.as_str());
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    // Another revision of its document, of the same length.
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    assert_eq!(
        text.matches("\"source_revision\": \"r1\"").count(),
        1,
        "{text}"
    );
    let replaced = text
        .replace("\"source_revision\": \"r1\"", "\"source_revision\": \"r9\"")
        .into_bytes();
    assert_eq!(replaced.len(), bytes.len());
    let (lists, reads) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (seen, read, hooked, target, body) = (
        lists.clone(),
        reads.clone(),
        config.clone(),
        name.clone(),
        replaced.clone(),
    );
    listings::counted_with(&commit, listings::commit_at, move |request, line| {
        if request == "GET envelopes" && envelope_named(line).as_deref() == Some(&target) {
            read.fetch_add(1, Ordering::SeqCst);
        }
        if request == "LIST envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 1 {
            let (store, ns) = fyrr_storage::namespace_store(&hooked).unwrap();
            let path = ns.join("envelopes").join(target.as_str());
            tokio::runtime::Runtime::new()
                .unwrap()
                .block_on(store.put(&path, body.clone().into()))
                .unwrap();
        }
    });
    assert_eq!(
        reads.load(Ordering::SeqCst),
        2,
        "the idle check and the drain each read the replaced object"
    );
    // What is judged of it is what the new body says: a revision its rows do not hold,
    // which is refused, as main refuses it. The body the idle check read was published.
    assert_eq!(taken_sequences(&commit).await, [vec![], vec![1, 3]]);
    std::fs::remove_dir_all(root).unwrap();
}

/// What one maintenance run reads of a log of 20 content envelopes that wait, with no
/// body held: 69, as on main, which kept the listing entry of each, read it once and
/// passed it over in every later listing of the turn (929 when each was read again).
const WAITING_MAINTENANCE_READS: usize = 69;

/// With room for at least five bodies and groups of one, the idle check reads
/// 20 and the first group reads at most 15. Each later group keeps at least
/// four waiting bodies, so it reads at most 15 down to 1 more.
const WAITING_COMMIT_READS: usize = 155;

/// A maintenance run reads no more of a log whose envelopes wait than main did, also
/// when no body fits the bound of what it keeps. A commit keeps the body of one that
/// waits in the room of each one it applied.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_maintenance_run_reads_waiting_envelopes_once_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "applied", 5);
    publish(&commit);
    sync_envelopes(&worker, &root, "waiting", 20);
    let text = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&commit, format!("# fyrr-test-envelope-bytes = 16\n{text}")).unwrap();
    let maintained = listings::counted(&commit, |config| {
        host_command(config)
            .args(["writer", "maintain"])
            .output()
            .unwrap()
    });
    let reads = listings::of(&maintained, "GET envelopes");
    assert!(
        reads <= WAITING_MAINTENANCE_READS,
        "{reads}: {maintained:?}"
    );
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let log = envelope_objects_of(&config).await;
    // Five bodies fit even when their sequence numbers grow a digit.
    let room = 5 * log.iter().map(|e| e.size).max().unwrap();
    let bounds = format!("# fyrr-test-envelope-bytes = {room}\n# fyrr-test-group-rows = 1\n");
    std::fs::write(&commit, format!("{bounds}{text}")).unwrap();
    let committed = listings::counted(&commit, listings::commit_at);
    let reads = listings::of(&committed, "GET envelopes");
    assert!(reads <= WAITING_COMMIT_READS, "{reads}: {committed:?}");
    assert_eq!(
        taken_sequences(&commit).await.concat(),
        (1..=25).collect::<Vec<_>>()
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A commit lists the envelope log more than once (the idle check, then the
/// drain under the lease) and reads each waiting envelope once: a listing that
/// shows an envelope with the e-tag of the GET that read it is not read again.
/// On S3 the listing's e-tag and the GET's are the same MD5; were they not,
/// each envelope would be read once a listing.
#[tokio::test]
#[ignore = "real CLI and real S3; scripts/ci"]
async fn incremental_a_commit_reads_each_waiting_envelope_once_on_real_s3() {
    let (worker, commit, root) = fixture_on(Backend::S3);
    for epoch in 1..=3u64 {
        input(
            &root,
            json!({"epoch":epoch,"content":[[doc(&format!("d{epoch}"),"r1",&format!("fixture document {epoch}"))]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
    }
    let waiting: BTreeSet<String> = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .map(|(path, _)| {
            fyrr_core::limits::digest(path.as_ref().as_bytes())
                .trim_start_matches("sha256:")
                .to_owned()
        })
        .collect();
    assert_eq!(waiting.len(), 3);
    let log = root.join("s3-commit-reads.jsonl");
    let output = super::hosts::host_command(&commit)
        .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
        .args(["writer", "commit"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let records: Vec<Value> = std::fs::read_to_string(&log)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (_, namespace) = fyrr_storage::namespace_store(&loaded.config).unwrap();
    let prefix = fyrr_core::limits::digest(namespace.join("envelopes").as_ref().as_bytes())
        .trim_start_matches("sha256:")
        .to_owned();
    let lists = records
        .iter()
        .filter(|r| r["method"] == "LIST" && r["key_sha256"] == prefix)
        .count();
    assert!(lists >= 2, "listings of the envelope log: {lists}");
    let reads: Vec<&Value> = records
        .iter()
        .filter(|r| waiting.contains(r["key_sha256"].as_str().unwrap()))
        .collect();
    assert!(reads.iter().all(|r| r["method"] == "GET"), "{reads:?}");
    assert_eq!(reads.len(), waiting.len(), "{lists} listings: {reads:?}");
}
