//! Incremental contracts through real executable processes and the owned RustFS.
use super::coordination::{
    command, committer_host, host_command, publication, worker_command, worker_sync,
};
use super::storage_budget::writes_storage;
use super::*;
use arrow_array::{Array, StringArray};
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
use object_store::ObjectStoreExt;
use std::collections::BTreeSet;

#[path = "incremental/inputs.rs"]
mod inputs;
#[path = "incremental/listings.rs"]
mod listings;
#[path = "incremental/members.rs"]
mod members;
#[path = "incremental/redelivery.rs"]
mod redelivery;
#[path = "incremental/replay.rs"]
mod replay;
#[path = "incremental/watermark.rs"]
mod watermark;

#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn incremental_unchanged_upsert_still_protects_pending_reconciliation_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "presence-fixture", setup);
    input(
        &root,
        json!({"epoch":1,"content":[[doc("present","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(roots(&rows(&worker).await), ["present"]);
    input(
        &root,
        json!({"epoch":2,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    // The connector observes the document after the listing started, unchanged.
    input(
        &root,
        json!({"epoch":3,"content":[[doc("present","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content", "--full"]);
    publish(&commit);
    assert_eq!(
        roots(&rows(&worker).await),
        ["present"],
        "an unchanged observed root must not be reconciled away"
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The documents of the connector fields cases: one with every field, one with
/// a team only.
fn field_documents(root: &Path) {
    input(
        root,
        json!({"epoch":1,
            "content":[[
                {"id":"a","revision":"r1","texts":["fixture document 0"],"title":"Alpha",
                    "team":"core","status":"open","labels":["bug","ui"],
                    "created_at":"2026-01-02T03:04:05.123456+00:00"},
                {"id":"b","revision":"r1","texts":["fixture document 1"],"team":"infra"},
            ]],
            "permissions":[[
                {"id":"a","revision":"p1","readers":["grp:group"]},
                {"id":"b","revision":"p1","readers":["grp:group"]},
            ]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test",
                    "email_verification":"verified_corporate","active":true}],
                "groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
}

/// The tools return a document's fields, filtering by `filter`.
fn read_fields(worker: &Path, filter: Value) {
    let mut client = super::tools::Mcp::open(worker);
    let found = client.call(
        "search",
        json!({"order":"updated_at","output":"metadata","filter":filter}),
    );
    let hits = found["structuredContent"]["hits"].as_array().unwrap();
    assert_eq!(hits.len(), 1, "{found}");
    let hit = &hits[0];
    assert_eq!(hit["root_id"], "a");
    assert_eq!(hit["title"], "Alpha");
    assert_eq!(hit["team"], "core");
    assert_eq!(hit["status"], "open");
    assert_eq!(hit["labels"], json!(["bug", "ui"]));
    assert_eq!(hit["created_at"], "2026-01-02T03:04:05.123456Z");
    let fetched = client.call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    let document = &fetched["structuredContent"]["documents"][0];
    for field in ["title", "team", "status", "labels", "created_at"] {
        assert_eq!(document[field], hit[field], "{field}");
    }
    let other = client.call("fetch", json!({"source_id":"incremental","root_id":"b"}));
    let other = &other["structuredContent"]["documents"][0];
    assert!(
        other["title"].is_null() && other["created_at"].is_null(),
        "{other}"
    );
    assert_eq!(other["labels"], json!([]));
}

fn sync_fields(worker: &Path) {
    worker_sync(
        worker,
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
}

/// A connector document's title, team, status, labels and creation time are
/// typed columns of its namespace, not part of its stored metadata. The tools
/// filter by them and return them as before.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn incremental_connector_fields_are_typed_columns_on_storage() {
    use arrow_array::{ListArray, TimestampMicrosecondArray};
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "typed-fixture", setup);
    field_documents(&root);
    sync_fields(&worker);
    publish(&commit);

    // The stored rows hold the fields in their own columns and no longer in
    // their metadata.
    let batch = rows(&worker).await;
    let row_of = |root: &str| roots(&batch).iter().position(|r| r == root).unwrap();
    let text = |column: &str, root: &str| {
        let array = fyrr_writer::apply::strings(&batch, column).unwrap();
        let row = row_of(root);
        (!array.is_null(row)).then(|| array.value(row).to_owned())
    };
    assert_eq!(text("title", "a").as_deref(), Some("Alpha"));
    assert_eq!(text("team", "a").as_deref(), Some("core"));
    assert_eq!(text("status", "a").as_deref(), Some("open"));
    assert_eq!(text("title", "b"), None);
    assert_eq!(text("team", "b").as_deref(), Some("infra"));
    let labels = batch
        .column_by_name("labels")
        .unwrap()
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let labels_of = |root: &str| {
        let items = labels.value(row_of(root));
        let items = items.as_any().downcast_ref::<StringArray>().unwrap();
        items
            .iter()
            .map(|v| v.unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert_eq!(labels_of("a"), ["bug", "ui"]);
    assert!(labels_of("b").is_empty());
    let created = batch
        .column_by_name("created_at")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    assert_eq!(created.value(row_of("a")), 1_767_323_045_123_456);
    assert!(created.is_null(row_of("b")));
    let metadata = fyrr_writer::apply::strings(&batch, "metadata_json").unwrap();
    assert!(
        !metadata.value(row_of("a")).contains("Alpha"),
        "the title is stored once, in its column"
    );
    let (_, manifest) = publication(&worker).await;
    assert_eq!(manifest.schema_version.to_string(), "6.0");

    read_fields(
        &worker,
        json!({"and":[
            {"field":"team","op":"eq","value":"core"},
            {"field":"labels","op":"contains","value":"bug"},
            {"field":"created_at","op":"gte","value":"2026-01-01T00:00:00Z"}]}),
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The title of a connector document has a full-text index, so a query ranks
/// by it with `query_attributes`: the document whose title matches comes up on
/// the text lane, and the ones with another or no title do not.
#[tokio::test]
#[ignore = "real worker, HTTP reader and local storage; scripts/ci"]
async fn incremental_connector_title_has_a_full_text_index_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let table = "\n[[identity.api_keys]]\nname='title'\nkey={env='FYRR_TEST_TITLE_KEY'}\nreaders=['grp:group']\n";
    let text = std::fs::read_to_string(&setup.0).unwrap();
    std::fs::write(&setup.0, format!("{text}{table}")).unwrap();
    let (worker, commit, root) = fixture_host_at(8, false, "title-fixture", setup);
    let key = format!("fyrr_key_{:064}", 77);
    let key = key.as_str();
    field_documents(&root);
    sync_fields(&worker);
    // The keys are in the configuration of the commit that binds them.
    let committed = host_command(&commit)
        .args(["writer", "commit"])
        .env("FYRR_TEST_TITLE_KEY", key)
        .output()
        .unwrap();
    assert!(committed.status.success(), "{committed:?}");

    let (_, manifest) = publication(&worker).await;
    assert!(
        manifest
            .indexes
            .iter()
            .any(|index| index.name == "attrfts_title_idx"),
        "the title has a full-text index"
    );

    super::write_api::embed(&root, &["alpha"]);
    let keys = host_command(&commit)
        .args(["writer", "keys"])
        .env("FYRR_TEST_TITLE_KEY", key)
        .output()
        .unwrap();
    assert!(keys.status.success(), "{keys:?}");
    let mut reader = super::http_mcp::Reader::start_http(&worker, &root).await;
    let response = reader
        .client
        .post(format!("{}/v1/namespaces/title-fixture/query", reader.base))
        .bearer_auth(key)
        .json(
            &json!({"query": "alpha", "output": "metadata", "consistency": "strong",
            "fields": {"scores": true},
            "query_attributes": [{"attribute": "title"}]}),
        )
        .send()
        .await
        .unwrap();
    let status = response.status();
    let answer: Value = response.json().await.unwrap_or(Value::Null);
    assert_eq!(status, 200, "{answer} {}", reader.stderr_text());
    let scored: Vec<(&str, f64)> = answer["hits"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|hit| {
            Some((
                hit["root_id"].as_str()?,
                hit.get("lexical_score")?.as_f64()?,
            ))
        })
        .collect();
    assert_eq!(scored.len(), 1, "{answer}");
    assert_eq!(scored[0].0, "a", "{answer}");
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A reader refuses a published namespace whose policy or manifest an earlier
/// fyrr wrote, by name: the policy 2.2 of v0.1.1, a current policy stamped 3.1
/// and a current manifest stamped 4.1.
#[tokio::test]
#[ignore = "real worker and local storage; scripts/ci"]
async fn incremental_reader_refuses_a_policy_of_an_earlier_fyrr_by_name_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, _commit, root) = fixture_host_at(8, true, "earlier-fixture", setup);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let Some(fyrr_core::config::StorageBackend::Local { root: storage }) =
        loaded.config.storage.backend()
    else {
        panic!("local storage")
    };
    let namespace = storage.join("namespaces/earlier-fixture");
    let head_path = namespace.join("head.json");
    let mut head: Value = serde_json::from_slice(&std::fs::read(&head_path).unwrap()).unwrap();
    let policy_path = namespace.join(head["policy"]["object"].as_str().unwrap());
    let current = std::fs::read(&policy_path).unwrap();
    let mut plain: Value = serde_json::from_slice(&current).unwrap();
    plain["schema_version"] = "3.1".into();
    let v011 = std::fs::read(
        crate::common::repo().join("fixtures/contracts/compat/v0.1.1-policy-artifact.json"),
    )
    .unwrap();
    // Overwritten in place: the store keeps the version tag the files carry.
    for bytes in [v011, serde_json::to_vec_pretty(&plain).unwrap()] {
        std::fs::write(&policy_path, &bytes).unwrap();
        head["policy"]["digest"] = fyrr_core::limits::digest(&bytes).into();
        std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
        let output = host_command(&worker)
            .args(["reader", "check"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("error: namespace_layout_old"), "{stderr}");
    }
    // The current policy again, over a manifest stamped with the plain major.
    std::fs::write(&policy_path, &current).unwrap();
    head["policy"]["digest"] = fyrr_core::limits::digest(&current).into();
    std::fs::write(&head_path, serde_json::to_vec_pretty(&head).unwrap()).unwrap();
    let manifest_path = namespace.join(head["content"]["manifest"].as_str().unwrap());
    let mut manifest: Value =
        serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
    manifest["schema_version"] = "4.1".into();
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest).unwrap(),
    )
    .unwrap();
    let output = host_command(&worker)
        .args(["reader", "check"])
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("error: namespace_layout_old"), "{stderr}");
    std::fs::remove_dir_all(root).unwrap();
}

pub(super) fn fixture() -> (PathBuf, PathBuf, FixtureRoot) {
    fixture_size(768)
}
pub(super) fn fixture_on(backend: Backend) -> (PathBuf, PathBuf, FixtureRoot) {
    fixture_host_at(768, true, "dense-fixture", setup_on(backend))
}
fn fixture_size(documents: usize) -> (PathBuf, PathBuf, FixtureRoot) {
    fixture_host(documents, true)
}
pub(super) fn fixture_host(
    documents: usize,
    publish_initial: bool,
) -> (PathBuf, PathBuf, FixtureRoot) {
    fixture_host_in_namespace(documents, publish_initial, "dense-fixture")
}
pub(super) fn fixture_host_in_namespace(
    documents: usize,
    publish_initial: bool,
    namespace: &str,
) -> (PathBuf, PathBuf, FixtureRoot) {
    fixture_host_at(documents, publish_initial, namespace, setup())
}

pub(super) fn fixture_host_at(
    documents: usize,
    publish_initial: bool,
    namespace: &str,
    setup: (PathBuf, FixtureRoot),
) -> (PathBuf, PathBuf, FixtureRoot) {
    let (config, root) = setup;
    for row in 768..documents {
        std::fs::write(
            root.join("sources").join(format!("{row}.txt")),
            format!("fixture document {}", row % 768),
        )
        .unwrap();
    }
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace(
            "name = \"dense-fixture\"",
            &format!("name = \"{namespace}\""),
        )
        .replace(
            "stdio_user = \"fixture-subject\"",
            "stdio_user = \"fixture@example.test\"",
        );
    std::fs::write(&config, format!("{text}\n[[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n[sources.scope]\nfixture='{}'\n", root.join("input.json").display())).unwrap();
    input(&root, json!({"epoch":0}));
    super::coordination::command(&config, &["writer", "namespace", "create"]);
    worker_sync(&config, &["allowed", "denied", "--full"]);
    let commit = committer_host(&config, &root);
    if publish_initial {
        publish(&commit);
    }
    (config, commit, root)
}

pub(super) fn input(root: &Path, value: Value) {
    std::fs::write(root.join("input.json"), serde_json::to_vec(&value).unwrap()).unwrap();
}
pub(super) fn doc(id: &str, revision: &str, text: &str) -> Value {
    json!({"id":id,"revision":revision,"texts":[text]})
}
pub(super) fn publish(config: &Path) -> Value {
    command(config, &["writer", "commit"])
}

pub(super) async fn rows(config: &Path) -> arrow_array::RecordBatch {
    source_rows(config, "incremental").await
}
/// The published rows of one source.
pub(super) async fn source_rows(config: &Path, source: &str) -> arrow_array::RecordBatch {
    let (head, _) = publication(config).await;
    source_rows_at(config, source, head.content.unwrap().lance_version).await
}
/// The rows of one source in the Lance version `version`.
async fn source_rows_at(config: &Path, source: &str, version: u64) -> arrow_array::RecordBatch {
    let loaded = fyrr_core::config::load(config).unwrap();
    let ds = fyrr_reader::storage::open_version(
        &fyrr_reader::storage::dataset_uri(&loaded.config),
        loaded
            .config
            .storage
            .object_store_options(&fyrr_core::config::ProcessEnvironment)
            .unwrap(),
        version,
        None,
    )
    .await
    .unwrap();
    ds.scan()
        .filter(&format!("source_id = '{source}'"))
        .unwrap()
        .try_into_batch()
        .await
        .unwrap()
}
pub(super) fn roots(batch: &arrow_array::RecordBatch) -> Vec<String> {
    batch
        .column_by_name("root_id")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap()
        .iter()
        .map(|v| v.unwrap().to_owned())
        .collect()
}
pub(super) async fn source_roots(config: &Path, source: &str) -> Vec<String> {
    let mut ids = roots(&source_rows(config, source).await);
    ids.sort();
    ids.dedup();
    ids
}
pub(super) async fn envelopes(config: &Path) -> Vec<(object_store::path::Path, PreparedEnvelope)> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let paths = fyrr_writer::commit::envelope_objects(&loaded.config)
        .await
        .unwrap()
        .into_iter()
        .map(|object| object.location);
    let mut out = Vec::new();
    for path in paths {
        let envelope = fyrr_reader::storage::read_contract(store.as_ref(), &path)
            .await
            .unwrap();
        out.push((path, envelope));
    }
    out
}
pub(super) fn initial(root: &Path) {
    input(
        root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0"),doc("b","r1","fixture document 1")]],"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],"members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
    );
}
pub(super) fn publish_initial(worker: &Path, commit: &Path, root: &Path) {
    initial(root);
    worker_sync(
        worker,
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
    publish(commit);
}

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

/// Writes `count` content envelopes of the epoch `epoch`, one document each.
fn sync_envelopes(worker: &Path, root: &Path, epoch: &str, count: usize) {
    let content: Vec<_> = (0..count)
        .map(|n| json!([doc(&format!("{epoch}-{n}"), "r1", "fixture document 2")]))
        .collect();
    input(root, json!({"epoch": epoch, "content": content}));
    worker_sync(worker, &["incremental", "--kind", "content"]);
}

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
    let (store, ns) = fyrr_reader::storage::namespace_store(config).unwrap();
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
    let (store, ns) = fyrr_reader::storage::namespace_store(&config).unwrap();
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
    let (store, ns) = fyrr_reader::storage::namespace_store(&config).unwrap();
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
            let (store, ns) = fyrr_reader::storage::namespace_store(&hooked).unwrap();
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

/// An unreadable envelope of one source has every chain walked, and the walk reads the
/// content of another source that waits; a maintenance run, which takes authorization
/// envelopes alone, publishes none of it, as before.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_maintenance_beside_an_unreadable_envelope_publishes_no_waiting_content_on_storage()
 {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    // The first content of `incremental` waits.
    sync_envelopes(&worker, &root, "waiting", 1);
    std::fs::write(root.join("sources/0.txt"), "fixture document 9").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    // The content envelope of `allowed` that waits is truncated on storage.
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let (store, _) = fyrr_reader::storage::namespace_store(&config).unwrap();
    let mut allowed: Vec<_> = (envelope_objects_of(&config).await.into_iter())
        .map(|object| object.location)
        .filter(|path| {
            path.filename()
                .is_some_and(|name| name.starts_with("env-allowed-content-"))
        })
        .collect();
    allowed.sort();
    let path = allowed.pop().unwrap();
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    let published =
        |taken: Vec<Vec<u64>>| -> BTreeSet<u64> { taken.into_iter().flatten().collect() };
    let before = published(taken_sequences(&commit).await);
    let maintain = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(
        maintain.status.success(),
        "writer maintain: {}",
        String::from_utf8_lossy(&maintain.stderr)
    );
    assert_eq!(published(taken_sequences(&commit).await), before);
    std::fs::remove_dir_all(root).unwrap();
}

/// What one maintenance run reads of a log of 20 content envelopes that wait, with no
/// body held: 69, as on main, which kept the listing entry of each, read it once and
/// passed it over in every later listing of the turn (929 when each was read again).
const WAITING_MAINTENANCE_READS: usize = 69;

/// A maintenance run reads no more of a log whose envelopes wait than main did, also
/// when no body fits the bound of what it keeps.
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
    std::fs::remove_dir_all(root).unwrap();
}

/// The objects of the envelope log of the namespace of `config`.
async fn envelope_objects_of(config: &fyrr_core::config::Config) -> Vec<object_store::ObjectMeta> {
    fyrr_writer::commit::envelope_objects(config).await.unwrap()
}

/// The envelope sequences of the source that each publication took, oldest first.
async fn taken_sequences(config: &Path) -> Vec<Vec<u64>> {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(config).await.0.content.unwrap();
    let mut history: Vec<_> =
        fyrr_reader::storage::manifest_chain(store, root, Some(head.manifest))
            .try_collect()
            .await
            .unwrap();
    history.reverse();
    history
        .into_iter()
        .map(|manifest| {
            (manifest.envelope_ids.iter())
                .filter_map(|id| fyrr_core::envelope::chain_position(id))
                .filter(|at| at.source_id == "incremental")
                .map(|at| at.sequence)
                .collect()
        })
        .collect()
}

/// The same commits on main and on a branch give the same publications: an envelope
/// that arrives while a commit reads the log, and a lease that another commit takes over
/// after the log is listed under it. What each publication took, in order, and whether
/// each commit succeeded, are fixed.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_envelopes_arriving_or_a_lease_lost_mid_pass_publish_as_on_main_on_storage() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "listings", setup);
    sync_envelopes(&worker, &root, "before", 20);
    // Five more arrive at the first envelope read.
    let arrived = Arc::new(AtomicUsize::new(0));
    let (late_worker, late_root, seen) = (worker.clone(), root.to_path_buf(), arrived.clone());
    let (_, first) = listings::counted_with(&commit, listings::commit_at, move |request, _| {
        if request == "GET envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 0 {
            sync_envelopes(&late_worker, &late_root, "during", 5);
        }
    });
    let after_arrival = taken_sequences(&commit).await;
    publish(&commit);
    let after_rest = taken_sequences(&commit).await;
    // Another commit takes the lease over once this one has listed the log under it.
    sync_envelopes(&worker, &root, "contested", 20);
    let lists = Arc::new(AtomicUsize::new(0));
    let (other, seen) = (commit.clone(), lists.clone());
    let (_, contested) = listings::counted_with(&commit, listings::commit_at, move |request, _| {
        if request == "LIST envelopes" && seen.fetch_add(1, Ordering::SeqCst) == 1 {
            fyrr_core::clock::advance(Duration::from_secs(150)).unwrap();
            assert!(listings::commit_at(&other).status.success());
        }
    });
    publish(&commit);
    let probe = json!({
        "first_succeeded": first.status.success(),
        "after_arrival": after_arrival,
        "after_rest": after_rest,
        "contested_succeeded": contested.status.success(),
        "final": taken_sequences(&commit).await,
    });
    // As on main: what arrived before the log was listed under the lease is taken with
    // the rest, in order; the commit that lost its lease publishes nothing, and the one
    // that took it over publishes what waited.
    let (first, contested): (Vec<u64>, Vec<u64>) = ((1..=25).collect(), (26..=45).collect());
    assert_eq!(
        probe,
        json!({
            "first_succeeded": true,
            "after_arrival": [[], first],
            "after_rest": [[], first],
            "contested_succeeded": false,
            "final": [[], first, contested],
        })
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// One commit of many envelopes of two sources: upserts, deletes, a document that a
/// later envelope names again, a refused and a quarantined one, with a permissions
/// read beside them, is served as each envelope says, in its order.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_one_commit_of_mixed_envelopes_is_served_as_each_says_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "mixed-fixture", setup);
    for config in [&worker, &commit] {
        add_source(config, "second");
        let text = std::fs::read_to_string(config).unwrap();
        let bound = "[writer]\ndocument_max_bytes='1KiB'\n[reader]";
        std::fs::write(config, text.replace("[reader]", bound)).unwrap();
    }
    let (one, two) = ("fixture document 2", "fixture document 3");
    let reads = |readers: &[&str]| -> Vec<Value> {
        ["kept", "gone", "twice", "refused", "long", "narrowed"]
            .iter()
            .map(|id| json!({"id":id,"revision":format!("p{}", readers.len()),"readers":readers}))
            .collect()
    };
    input(
        &root,
        json!({"epoch":1,"permissions":[reads(&["grp:group"])],"content":[
            [doc("kept", "r1", one), doc("gone", "r1", one), doc("twice", "r1", one)],
            [doc("refused", "r1", one), doc("long", "r1", one), doc("narrowed", "r1", one)],
        ]}),
    );
    let sync = |source: &str, kinds: &[&str]| {
        let mut arguments = vec![source];
        arguments.extend(kinds.iter().flat_map(|kind| ["--kind", kind]));
        worker_sync(&worker, &arguments);
    };
    for source in ["incremental", "second"] {
        sync(source, &["content", "permissions"]);
    }
    publish(&commit);

    let ordered = |id, revision, text, order: u32| {
        let mut document = doc(id, revision, text);
        document["revision_order"] = json!(order);
        document
    };
    let mut content = vec![
        json!([doc("kept", "r2", two)]),
        json!([{"id":"gone","delete":true,"revision":"r2"}]),
        json!([ordered("twice", "r2", one, 1)]),
        json!([ordered("twice", "r3", two, 2)]),
        json!([{"id":"new","delete":true,"revision":"r1"}, doc("new-b", "r1", one)]),
        json!([doc("new", "r2", two)]),
        json!([doc("long", "r2", &"x".repeat(2000))]),
        json!([{"id":"narrowed","revision":"r2","texts":[two],"readers":["grp:other"]}]),
    ];
    content.extend((0..20).map(|n| json!([doc(&format!("many-{n}"), "r1", one)])));
    let mut refused = doc("refused", "r2", two);
    refused["expected_prior_revision"] = json!("never");
    content.push(json!([refused]));
    input(
        &root,
        json!({"epoch":2,"content":content,"permissions":[reads(&["grp:group", "usr:u"])]}),
    );
    sync("incremental", &["content", "permissions"]);
    sync("second", &["content"]);
    publish(&commit);

    // The permissions read of the first source alone was published, before its
    // content, which states readers of its own and so narrows what the read stated.
    // Publication 5 is the one commit; what it does not change is of publication 3.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (_, manifest) = publication(&worker).await;
    let (group, nobody) = (&["grp:group"][..], &[][..]);
    for (source, read) in [
        ("incremental", &["grp:group", "usr:u"][..]),
        ("second", group),
    ] {
        let mut expected: Vec<_> = [
            ("kept", "r2", two, group, 5),
            ("long", "r1", one, read, 3),
            ("narrowed", "r2", two, nobody, 5),
            ("new", "r2", two, nobody, 5),
            ("new-b", "r1", one, group, 5),
            ("refused", "r1", one, read, 3),
            ("twice", "r3", two, group, 5),
        ]
        .map(|(id, revision, text, readers, at)| (id.to_owned(), revision, text, readers, at))
        .to_vec();
        expected.extend((0..20).map(|n| (format!("many-{n}"), "r1", one, group, 5)));
        expected.sort();
        let batch = source_rows(&worker, source).await;
        let column = |name| fyrr_writer::apply::strings(&batch, name).unwrap();
        let mut served: Vec<_> = (0..batch.num_rows()).collect();
        served.sort_by_key(|row| column("root_id").value(*row));
        assert_eq!(served.len(), expected.len(), "{source}");
        for (row, (id, revision, text, readers, at)) in served.into_iter().zip(expected) {
            let readers: Vec<_> = readers.iter().map(|r| (*r).to_owned()).collect();
            let rights =
                fyrr_writer::apply::permission_readers(&loaded.config, source, &readers, &[]);
            assert_eq!(column("root_id").value(row), id, "{source}");
            assert_eq!(column("source_revision").value(row), revision, "{id}");
            assert_eq!(column("searchable_text").value(row), text, "{id}");
            let mut tokens = fyrr_writer::apply::tokens(&batch, row).unwrap();
            tokens.sort();
            assert_eq!(tokens, rights.unwrap(), "{id}");
            let state = fyrr_writer::apply::state(&batch, row).unwrap();
            assert_eq!(state.publication_sequence, at, "{id}");
        }
        let deleted = source_rows(&worker, &fyrr_writer::apply::state_source(source)).await;
        assert_eq!(roots(&deleted), ["gone"], "{source}");
        let state = fyrr_writer::apply::state(&deleted, 0).unwrap();
        assert_eq!(
            (state.delete_sequence, state.publication_sequence),
            (Some(4), 5)
        );
        assert_eq!(manifest.chains[source][&SyncKind::Content].sequence, 31);
    }
    // Each source's refused envelope, its last, alone was rejected.
    let rejected: Vec<_> = (manifest.open_rejections.iter())
        .map(|id| fyrr_core::envelope::chain_position(id).unwrap())
        .map(|at| (at.source_id, at.sequence))
        .collect();
    assert_eq!(rejected, [("incremental", 31), ("second", 31)]);
    std::fs::remove_dir_all(root).unwrap();
}

/// A content read is refused while 1,000 content envelopes, or 16 GiB of content, of
/// its source wait, and taken again once a publication leaves less. The content of a
/// source whose permissions read was rejected waits, and the other sources go on
/// beside it. Permissions and a full read are never refused.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_is_refused_at_the_pending_bounds_on_storage() {
    let setup = setup_sized(Backend::selected(), 8);
    let (worker, commit, root) = fixture_host_at(8, true, "bounds-fixture", setup);
    add_source(&worker, "second");
    publish_initial(&worker, &commit, &root);
    let sync = |source: &str, epoch: usize, batches: usize, arguments: &[&str]| {
        let content: Vec<_> = (0..batches)
            .map(|n| json!([doc("c", &format!("r{epoch}-{n}"), "fixture document 2")]))
            .collect();
        input(
            &root,
            json!({"epoch":epoch,"content":content,
                "permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":["grp:group"]}]]}),
        );
        let output = worker_command(&worker)
            .args(["writer", "sync", source, "--kind"])
            .args(arguments)
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&output.stdout).into_owned();
        assert!(
            output.status.success() || said.contains("content_backpressure"),
            "{said}"
        );
        output.status.success()
    };
    // The read that would replace the rejected one is not run yet.
    assert!(sync("incremental", 2, 0, &["permissions"]));
    let rejected = permission_envelopes(&worker).await.pop().unwrap();
    age(&worker, &rejected.envelope_id, 4).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &rejected.envelope_id).await,
        (false, true)
    );
    assert!(sync("incremental", 3, 999, &["content"]));
    publish(&commit);
    assert!(sync("incremental", 4, 1, &["content"]), "999 wait");
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    assert!(!sync("incremental", 5, 1, &["content"]), "1,000 wait");
    assert!(
        sync("second", 6, 1, &["content"]),
        "what waits is another source's"
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "second").await, ["c"]);
    assert!(!sync("incremental", 7, 1, &["content"]), "1,000 still wait");
    assert!(sync("incremental", 8, 1, &["content", "--full"]));
    assert!(sync("incremental", 9, 0, &["permissions"]));

    assert!(sync("second", 10, 1, &["content"]));
    let (path, stored) = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "second")
        .max_by_key(|(_, e)| e.sequence)
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for (bytes, taken) in [
        (Some(16 << 30), false),
        (Some((16 << 30) - 1), true),
        (None, true),
    ] {
        let mut waiting = stored.clone();
        if let (Some(bytes), EnvelopePayload::Content(payload)) = (bytes, &mut waiting.payload) {
            payload.fragments.truncate(1);
            payload.fragments[0].files.truncate(1);
            payload.fragments[0].files[0].size_bytes = bytes;
        }
        store
            .put(&path, write_contract(&waiting).into())
            .await
            .unwrap();
        assert_eq!(sync("second", 11, 0, &["content"]), taken, "{bytes:?}");
    }
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b", "c"]);
    assert!(sync("incremental", 12, 1, &["content"]), "none wait");
    std::fs::remove_dir_all(root).unwrap();
}

/// A frozen namespace takes no content sync, whatever the source, and still
/// commits the envelope that was prepared before the switch; thawed, it syncs
/// again.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_read_only_namespace_refuses_syncs_and_commits_what_was_prepared_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    // An envelope that is prepared and not published when the namespace is frozen.
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "true"]),
        json!({"read_only":true,"changed":true})
    );
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "true"])["changed"],
        false,
        "freezing twice changes nothing"
    );

    // A content sync of any source is refused with one named error, before the
    // provider reads anything.
    input(
        &root,
        json!({"epoch":3,"content":[[doc("d","r1","fixture document 3")]]}),
    );
    let before = envelopes(&worker).await.len();
    for source in ["incremental", "allowed"] {
        let refused = worker_command(&worker)
            .args(["writer", "sync", source, "--kind", "content", "--full"])
            .output()
            .unwrap();
        assert!(!refused.status.success(), "{source}");
        assert!(
            String::from_utf8_lossy(&refused.stdout).contains("namespace_read_only"),
            "{source}: {}",
            String::from_utf8_lossy(&refused.stdout)
        );
    }
    assert_eq!(envelopes(&worker).await.len(), before, "nothing is written");

    // The envelope prepared before the switch is committed after it, and the
    // frozen namespace stays readable and maintainable.
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b", "c"]);
    command(&commit, &["writer", "maintain"]);
    let (head, _) = publication(&worker).await;
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, namespace_root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let policy: std::sync::Arc<fyrr_core::publication::PolicyArtifact> =
        fyrr_reader::storage::artifact(
            &loaded.config,
            store.as_ref(),
            &namespace_root,
            &head.incarnation,
            &head.policy,
        )
        .await
        .unwrap();
    assert!(policy.read_only);
    assert_eq!(policy.schema_version.to_string(), "5.0");

    // Thawed, the next sync prepares and commits.
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "false"]),
        json!({"read_only":false,"changed":true})
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "incremental").await,
        ["a", "b", "c", "d"]
    );
}

/// A confirmed envelope that does not parse blocks only its source: another
/// source still publishes, `writer status` names the blocked one (#370), and
/// `writer maintain` succeeds with that source blocked.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_envelope_blocks_only_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    // The envelope the cursor confirmed is truncated on storage.
    let last = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("envelopes").join(format!("{}.json", last.id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document other 1").unwrap();
    root.embedding.insert_both(
        "fixture document other 1",
        root.embedding.vector("fixture document 0"),
    );
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document other 1",
        "the other source publishes"
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    assert!(
        !row_readers(&rows(&worker).await, "b").is_empty(),
        "the blocked source keeps its rights"
    );
    // Maintenance blocks that source too, as the committer does, and succeeds.
    let maintain = host_command(&commit)
        .args(["writer", "maintain"])
        .output()
        .unwrap();
    assert!(
        maintain.status.success(),
        "writer maintain: {}",
        String::from_utf8_lossy(&maintain.stderr)
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// A cursor that does not parse blocks only its source: another source still
/// publishes, `writer status` names the blocked one, and a purge clears it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_invalid_cursor_blocks_only_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let rights = row_readers(&rows(&worker).await, "a");
    assert!(!rights.is_empty(), "`a` is readable before the revoke");
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    // The cursor that confirmed the pending envelope is truncated on storage.
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("cursors").join("incremental-permissions.json");
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document other 1").unwrap();
    root.embedding.insert_both(
        "fixture document other 1",
        root.embedding.vector("fixture document 0"),
    );
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document other 1",
        "the other source publishes"
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    assert_eq!(
        row_readers(&rows(&worker).await, "a"),
        rights,
        "the blocked revoke of `a` is not published"
    );
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// A purge of a source whose permissions cursor does not parse deletes the
/// unreadable envelope that its content chain names, and the namespace commits.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_with_an_invalid_cursor_deletes_its_unreadable_envelope_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let last = cursor_of(&worker, SyncKind::Content).await.last.unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let envelope = ns
        .clone()
        .join("envelopes")
        .join(format!("{}.json", last.id));
    for path in [
        envelope.clone(),
        ns.join("cursors").join("incremental-permissions.json"),
    ] {
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        store
            .put(&path, bytes.slice(..bytes.len() / 2).into())
            .await
            .unwrap();
    }
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(
        store.head(&envelope).await.is_err(),
        "the unreadable envelope is deleted"
    );
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// `writer status` names a source whose permissions cursor is lost from what
/// the publication applied, whether its configuration lists the source or not,
/// and counts its pending envelopes as the committer does: none, since the
/// committer holds its content on that chain (#431).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_status_names_a_lost_cursor_of_an_unlisted_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // The committer's configuration does not list `incremental`.
    let text = std::fs::read_to_string(&commit).unwrap();
    let block = format!(
        "[[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n[sources.scope]\nfixture='{}'\n",
        root.join("input.json").display()
    );
    assert!(text.contains(&block));
    std::fs::write(&commit, text.replace(&block, "")).unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-permissions.json"))
        .await
        .unwrap();
    // A content envelope of it, which the committer holds on that chain, is
    // not pending.
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// Purging the source that an unreadable envelope blocks deletes that envelope
/// too, which its chain names: the namespace commits again (#370).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_of_the_blocked_source_deletes_its_unreadable_envelope_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let last = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns.join("envelopes").join(format!("{}.json", last.id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(
        store.head(&path).await.is_err(),
        "the unreadable envelope is deleted"
    );
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // A second purge changes nothing and the namespace still commits.
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    publish(&commit);
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// Two envelopes of one chain that do not parse: the walk from the cursor stops
/// at the newer, so only the ID names the older. A purge of their source
/// deletes both, the namespace commits again, and an unreadable envelope of
/// another source whose ID starts the same stays (#966).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_deletes_every_unreadable_envelope_of_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut paths = Vec::new();
    for epoch in 2..4 {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let last = cursor_of(&worker, SyncKind::Permissions).await.last;
        paths.push(
            ns.clone()
                .join("envelopes")
                .join(format!("{}.json", last.unwrap().id)),
        );
    }
    for path in &paths {
        let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
        store
            .put(path, bytes.slice(..bytes.len() / 2).into())
            .await
            .unwrap();
    }
    let other = ns.clone().join("envelopes").join(format!(
        "{}.json",
        fyrr_core::envelope::envelope_id(
            &loaded.config.namespace.name,
            "incremental-x",
            SyncKind::Permissions,
            1,
            0,
            None,
        )
    ));
    store.put(&other, "{".into()).await.unwrap();
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    for path in &paths {
        assert!(store.head(path).await.is_err(), "{path} is left");
    }
    assert!(
        store.head(&other).await.is_ok(),
        "an envelope of another source is deleted"
    );
    store.delete(&other).await.unwrap();
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// A source that is retired while an envelope of it is unreadable, or its chain
/// is lost behind one, stops no other source, and its purge works (#425).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_retired_source_with_an_unreadable_envelope_stops_no_other_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut paths = Vec::new();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for epoch in 2..4 {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"a","revision":format!("p{epoch}"),"readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let last = cursor_of(&worker, SyncKind::Permissions).await.last;
        paths.push(
            ns.clone()
                .join("envelopes")
                .join(format!("{}.json", last.unwrap().id)),
        );
    }
    let cursor = ns
        .clone()
        .join("cursors")
        .join("incremental-permissions.json");
    let truncate = async |path: &object_store::path::Path| {
        let bytes = store.get(path).await.unwrap().bytes().await.unwrap();
        store
            .put(path, bytes.slice(..bytes.len() / 2).into())
            .await
            .unwrap();
        bytes
    };
    // The last link, then the one before it too, which the walk cannot reach,
    // then the cursor, which nothing replaces.
    truncate(&paths[1]).await;
    command(&commit, &["writer", "source", "retire", "incremental"]);
    let mut kept = Vec::new();
    for (damage, text) in [
        "fixture document 2",
        "fixture document 3",
        "fixture document 4",
    ]
    .into_iter()
    .enumerate()
    {
        if damage == 1 {
            kept.push((paths[0].clone(), truncate(&paths[0]).await));
        } else if damage == 2 {
            let bytes = store.get(&cursor).await.unwrap().bytes().await.unwrap();
            kept.push((cursor.clone(), bytes));
            store.delete(&cursor).await.unwrap();
        }
        std::fs::write(root.join("sources/0.txt"), text).unwrap();
        worker_sync(&worker, &["allowed", "--kind", "content"]);
        publish(&commit);
        let others = source_rows(&worker, "allowed").await;
        let row = roots(&others).iter().position(|id| id == "0.txt").unwrap();
        assert_eq!(
            fyrr_writer::apply::strings(&others, "searchable_text")
                .unwrap()
                .value(row),
            text,
            "the other source publishes, damage {damage}"
        );
        command(&commit, &["writer", "maintain"]);
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["blocked_sources"], json!([]), "{damage}: {status}");
        assert_eq!(status["pending_envelopes"], 0, "{damage}: {status}");
    }
    for (path, bytes) in kept {
        store.put(&path, bytes.into()).await.unwrap();
    }
    let purged = command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    assert_eq!(purged["purged"], true, "{purged}");
    assert!(store.head(&paths[1]).await.is_err());
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // One that no chain can hold, of a purged source neither, still fails.
    let stray = ns.join("envelopes").join("env-0.json");
    store.put(&stray, "{".into()).await.unwrap();
    for command in ["commit", "status"] {
        let refused = host_command(&commit)
            .args(["writer", command])
            .output()
            .unwrap();
        assert!(!refused.status.success(), "{command}");
        assert!(String::from_utf8_lossy(&refused.stderr).contains("publication_invalid"));
    }
}

/// An unreadable members envelope holds its source, which the configuration does
/// not list, also while a retired source has a broken chain that could hold it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_removal_holds_its_source_beside_a_retired_one_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit).unwrap();
    let block = format!(
        "[[sources]]\nid='incremental'\ntype='incremental-test'\npermissions='sync'\n[sources.intervals]\npermissions='5m'\nmembers='5m'\n[sources.scope]\nfixture='{}'\n",
        root.join("input.json").display()
    );
    assert!(text.contains(&block));
    std::fs::write(&commit, text.replace(&block, "")).unwrap();
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "members", "--kind", "content"],
    );
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    for (cursor, cut) in [
        ("incremental-members.json", true),
        // The retired source's chain is broken and names nothing unreadable.
        ("allowed-content.json", false),
    ] {
        let cursor: fyrr_core::connector::CursorState = fyrr_reader::storage::read_contract(
            store.as_ref(),
            &ns.clone().join("cursors").join(cursor),
        )
        .await
        .unwrap();
        let path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", cursor.last.unwrap().id));
        if cut {
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            store
                .put(&path, bytes.slice(..bytes.len() / 2).into())
                .await
                .unwrap();
        } else {
            store.delete(&path).await.unwrap();
        }
    }
    command(&commit, &["writer", "source", "retire", "allowed"]);
    publish(&commit);
    assert_eq!(
        source_roots(&worker, "incremental").await,
        ["a", "b"],
        "no content is published past the removal"
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// An unreadable envelope of one source does not stop the members snapshot nor
/// the complete listing of another (#370).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unreadable_envelope_leaves_members_and_listings_of_others_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    // A confirmed content envelope of `allowed` is truncated on storage.
    std::fs::write(root.join("sources/0.txt"), "fixture document other 1").unwrap();
    root.embedding.insert_both(
        "fixture document other 1",
        root.embedding.vector("fixture document 0"),
    );
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursor: fyrr_core::connector::CursorState = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.clone().join("cursors").join("allowed-content.json"),
    )
    .await
    .unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", cursor.last.unwrap().id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    // `incremental` has a members snapshot and a complete listing pending.
    let before = command(&commit, &["writer", "status"])["directory"]["identity_generation"]
        .as_u64()
        .unwrap();
    input(
        &root,
        json!({"epoch":2,
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}],
            "listing":[{"last":true,"complete":true,"roots":["a"]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!(["allowed"]), "{status}");
    assert!(
        status["directory"]["identity_generation"].as_u64().unwrap() > before,
        "the members snapshot is published: {status}"
    );
    assert_eq!(
        source_roots(&worker, "incremental").await,
        ["a"],
        "the listing is published"
    );
}

/// A frozen namespace still takes a revoke: a permission sync is prepared and
/// committed, and readers no longer see the document; content stays frozen
/// (#163).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_read_only_namespace_publishes_a_revoke_and_refuses_content_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let fetch = |root_id: &str| {
        super::tools::Mcp::open(&worker).call(
            "fetch",
            json!({"source_id":"incremental","root_id":root_id}),
        )
    };
    let readable = |result: &Value| {
        result["structuredContent"]["documents"]
            .as_array()
            .is_some_and(|d| !d.is_empty())
    };
    assert!(readable(&fetch("a")), "a is readable before the revoke");
    assert_eq!(
        command(&commit, &["writer", "namespace", "read-only", "true"]),
        json!({"read_only":true,"changed":true})
    );
    input(
        &root,
        json!({"epoch":2,
            "content":[[doc("c","r1","fixture document 2")]],
            "permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "the revoke is published"
    );
    assert!(!readable(&fetch("a")), "readers no longer see a");
    assert!(readable(&fetch("b")), "b keeps its readers");
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    assert!(
        String::from_utf8_lossy(&refused.stdout).contains("namespace_read_only"),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}

/// A permission read that takes the last reader off a row refuses the running
/// session pinned to the publication before it (`row_acl_sequence`), although
/// the identity did not change, until its next version check, up to 30 s later.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_row_revoke_refuses_the_session_pinned_before_it_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut client = super::tools::Mcp::open(&worker);
    let fetch = json!({"source_id":"incremental","root_id":"a"});
    let before = client.call("fetch", fetch.clone());
    assert_eq!(
        before["structuredContent"]["documents"][0]["root_id"], "a",
        "{before}"
    );
    let (head, _) = publication(&commit).await;

    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let answer = client.call("fetch", fetch);
    let (after, manifest) = publication(&commit).await;
    assert_eq!(after.identity, head.identity);
    let content = &answer["structuredContent"];
    // A check that came due meanwhile has switched the session.
    let switched = content["metadata"]["publication_id"] == manifest.publication_id;
    assert!(
        content["code"] == "authorization_unavailable" || switched,
        "{answer}"
    );
}

/// A member read that repeats the published snapshot writes no envelope and
/// publishes nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_idle_member_reread_publishes_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let before = publication(&commit).await;
    let staged = envelopes(&worker).await.len();
    let mut repeated: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    repeated["epoch"] = json!(2);
    input(&root, repeated);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    assert_eq!(envelopes(&worker).await.len(), staged, "no envelope");
    publish(&commit);
    let after = publication(&commit).await;
    assert_eq!(after.0.content, before.0.content);
    assert_eq!(after.0.identity, before.0.identity);
    assert_eq!(after.1.publication_id, before.1.publication_id);
}

/// A permission read that repeats the published rights, its documents and its
/// container grants, writes no envelope and publishes nothing; its cursor still
/// moves. A read that repeats only some of them writes the others.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_idle_permission_reread_publishes_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let read = |epoch: u64, readers: Value| {
        json!({"epoch":epoch,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":readers}]]})
    };
    // The documents repeat what is published, the grant is new.
    let staged = envelopes(&worker).await.len();
    input(&root, read(2, json!(["grp:group", "grp:child"])));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let written: Vec<_> = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.kind == SyncKind::Permissions)
        .filter_map(|(_, e)| match e.payload {
            fyrr_core::envelope::EnvelopePayload::Permissions(p) => Some(p),
            _ => None,
        })
        .filter(|p| !p.complete_read)
        .collect();
    assert_eq!(
        envelopes(&worker).await.len(),
        staged + 2,
        "a part and its end"
    );
    assert!(
        written
            .iter()
            .any(|p| p.documents.is_empty() && p.container_grants.len() == 1),
        "only the grant is written"
    );
    publish(&commit);
    let before = publication(&commit).await;
    let staged = envelopes(&worker).await.len();
    let cursor = cursor_of(&worker, SyncKind::Permissions).await;
    // The same read again, its grant readers in another order, changes nothing.
    input(
        &root,
        read(3, json!(["grp:child", "grp:group", "grp:child"])),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    assert_eq!(envelopes(&worker).await.len(), staged, "no envelope");
    let moved = cursor_of(&worker, SyncKind::Permissions).await;
    assert_ne!(moved.cursor, cursor.cursor, "the cursor moves");
    assert_eq!(moved.last, cursor.last);
    publish(&commit);
    let after = publication(&commit).await;
    assert_eq!(after.0.content, before.0.content);
    assert_eq!(after.0.identity, before.0.identity);
    assert_eq!(after.1.publication_id, before.1.publication_id);
}

/// A grant and its removal inside one read: the removal names the published
/// revision again, and still publishes, since it follows the grant.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_grant_removed_inside_one_read_publishes_the_removal_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p0","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert!(row_readers(&rows(&worker).await, "a").is_empty());
    input(
        &root,
        json!({"epoch":3,"permissions":[
            [{"id":"a","revision":"p1","readers":["grp:group"]}],
            [{"id":"a","revision":"p0","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "the removal is published"
    );
}

/// A removal after the envelopes of the reads before it were cleaned up: the
/// rights it is compared with are the published rows, not the log.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_removal_after_cleanup_publishes_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "a");
    let read = |epoch: u64, revision: &str, readers: Value| {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"a","revision":revision,"readers":readers}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        publish(&commit);
    };
    read(2, "p2", json!([]));
    assert!(row_readers(&rows(&worker).await, "a").is_empty());
    read(3, "p3", json!(["grp:group"]));
    assert_eq!(row_readers(&rows(&worker).await, "a"), granted);
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    command(&commit, &["writer", "maintain"]);
    read(4, "p2", json!([]));
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "the removal is published"
    );
}

/// Content that narrows the readers of a document leaves it without a
/// permission revision: a permission read that sends the same revision again
/// restores its rights.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_same_revision_restores_rights_narrowed_by_content_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "a");
    assert!(!granted.is_empty());
    // Readers that share none of the published ones narrow them to nobody.
    let mut narrowing = doc("a", "r2", "fixture document 0");
    narrowing["readers"] = json!(["grp:child"]);
    input(&root, json!({"epoch":2,"content":[[narrowing]]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert!(row_readers(&rows(&worker).await, "a").is_empty());
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    assert_eq!(
        row_readers(&rows(&worker).await, "a"),
        granted,
        "the rights are restored"
    );
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_sub_envelope_cursor_recovery_and_atomic_chunk_groups_on_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    for applied_without_response in [false, true] {
        let (worker, commit, root) = fixture();
        initial(&root);
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        for config in [&worker, &commit] {
            let text = std::fs::read_to_string(config)
                .unwrap()
                .replace("[reader]", "# fyrr-test-group-rows = 2\n[reader]");
            std::fs::write(config, text).unwrap();
        }
        let text = "A".repeat(16384) + &"B".repeat(1000);
        let vector = root.embedding.vector("fixture query");
        for chunk in fyrr_writer::chunk::chunks(&text) {
            root.embedding.insert_both(chunk, vector.clone());
        }

        input(
            &root,
            json!({"epoch":2,"content":[[doc("a","r2",&text),doc("b","r2","fixture document 2")]]}),
        );
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let hook: super::corrections::BoundaryHook = Arc::new(move |request, body, after| {
            request.starts_with("PUT ")
                && request.contains("/envelopes/")
                && after == applied_without_response
                && serde_json::from_slice::<PreparedEnvelope>(body)
                    .ok()
                    .is_some_and(|e| {
                        e.source_id == "incremental"
                            && e.kind == SyncKind::Content
                            && e.sequence == 3
                    })
        });
        let (proxy, thread) =
            super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
        let proxied = root.join("fault.toml");
        std::fs::write(
            &proxied,
            std::fs::read_to_string(&worker)
                .unwrap()
                .replace(&endpoint, &proxy),
        )
        .unwrap();
        let output = super::coordination::worker_command(&proxied)
            .args(["writer", "sync", "incremental", "--kind", "content"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        stop.store(true, Ordering::SeqCst);
        drop(thread);
        let values = envelopes(&worker).await;
        let first = values
            .iter()
            .find(|(_, e)| {
                e.source_id == "incremental" && e.sequence == 2 && e.kind == SyncKind::Content
            })
            .unwrap();
        assert!(!first.1.advances_cursor);
        assert_eq!(first.1.cursor.start.as_deref(), Some("1-0"));
        publish(&commit);
        let batch = rows(&worker).await;
        assert_eq!(
            roots(&batch).iter().filter(|r| r.as_str() == "a").count(),
            2,
            "the replacement is atomic at each publication"
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        let batch = rows(&worker).await;
        assert_eq!(batch.num_rows(), 3);
        assert!(
            batch
                .column_by_name("source_revision")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .all(|r| r == Some("r2"))
        );
        for (_, envelope) in envelopes(&worker).await.into_iter().filter(|(_, e)| {
            e.source_id == "incremental" && e.kind == SyncKind::Content && e.sequence > 1
        }) {
            let EnvelopePayload::Content(p) = envelope.payload else {
                unreachable!()
            };
            let work = p.fragments.iter().map(|f| f.rows).sum::<u64>()
                + p.documents
                    .iter()
                    .filter(|d| d.intent == fyrr_core::envelope::DocumentIntent::Delete)
                    .count() as u64;
            assert!(work <= 2);
        }
        input(
            &root,
            json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        publish(&commit);
        let mut publications = std::collections::BTreeSet::new();
        for (_, envelope) in envelopes(&worker)
            .await
            .into_iter()
            .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Permissions)
        {
            let EnvelopePayload::Permissions(p) = &envelope.payload else {
                unreachable!()
            };
            if p.documents.is_empty() {
                continue;
            }
            assert_eq!(p.documents.len(), 2, "two roots fit one envelope");
            let receipt = command(
                &commit,
                &["writer", "commit", "--receipt", &envelope.envelope_id],
            );
            publications.insert(receipt["publication_id"].as_str().unwrap().to_owned());
        }
        assert_eq!(
            publications.len(),
            1,
            "two-chunk and one-chunk permission replacements exceed one group, \
             and their read is published whole, its rows written in steps"
        );
    }
}

pub(super) fn row_readers(batch: &arrow_array::RecordBatch, root: &str) -> Vec<String> {
    let row = roots(batch).iter().position(|id| id == root).unwrap();
    let readers = batch
        .column_by_name("readers")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap()
        .value(row);
    let readers = readers.as_any().downcast_ref::<StringArray>().unwrap();
    readers.iter().map(|v| v.unwrap().to_owned()).collect()
}

/// The readers of the plain and of the restricted section of the two-section
/// documents below.
fn section_readers(batch: &arrow_array::RecordBatch, id: &str) -> [BTreeSet<String>; 2] {
    let texts = batch
        .column_by_name("searchable_text")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let acl = batch
        .column_by_name("readers")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    ["fixture document 5", "fixture document 6"].map(|text| {
        let row = (0..batch.num_rows())
            .find(|row| roots(batch)[*row] == id && texts.value(*row) == text)
            .unwrap();
        let readers = acl.value(row);
        let readers = readers.as_any().downcast_ref::<StringArray>().unwrap();
        readers
            .iter()
            .map(|v| v.unwrap().to_owned())
            .collect::<BTreeSet<_>>()
    })
}

/// A section with its own readers stays restricted to them within the
/// document's readers, whichever of content and permissions arrives first.
#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn incremental_section_readers_survive_a_later_permission_state_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let token = |reader: &str| {
        fyrr_writer::apply::reader_token(&loaded.config, "incremental", reader).unwrap()
    };
    let (group, other) = (token("grp:group"), token("grp:other"));
    let set = |tokens: &[&String]| tokens.iter().map(|t| (*t).clone()).collect::<BTreeSet<_>>();
    let content = |id: &str, revision: &str, prior: Option<&str>| {
        let mut change = json!({"id":id,"revision":revision,"readers":[],
            "texts":["fixture document 5","fixture document 6"],
            "section_readers":[null,["grp:other"]]});
        if let Some(prior) = prior {
            change["expected_prior_revision"] = json!(prior);
        }
        change
    };
    let permission = |id: &str, revision: &str, readers: Value| json!({"id":id,"revision":revision,"readers":readers});
    let apply = |epoch: u64, kind: &str, value: Value| {
        let mut data = json!({"epoch":epoch});
        data[kind] = json!([[value]]);
        input(&root, data);
        worker_sync(&worker, &["incremental", "--kind", kind]);
        publish(&commit);
    };

    // Content first in an empty namespace, with no permission state.
    apply(1, "content", content("s", "r1", None));
    let batch = rows(&worker).await;
    let metadata = batch
        .column_by_name("metadata_json")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(
        metadata
            .iter()
            .all(|row| !row.unwrap().contains("no_permission_statement")),
        "the staging marker is not published"
    );
    assert_eq!(section_readers(&batch, "s"), [set(&[]), set(&[])]);
    apply(
        2,
        "permissions",
        permission("s", "p1", json!(["grp:group", "grp:other"])),
    );
    let both = [set(&[&group, &other]), set(&[&other])];
    assert_eq!(
        section_readers(&rows(&worker).await, "s"),
        both,
        "the restricted section keeps its own readers"
    );
    // The document loses and regains the section's reader.
    apply(
        3,
        "permissions",
        permission("s", "p2", json!(["grp:group"])),
    );
    assert_eq!(
        section_readers(&rows(&worker).await, "s"),
        [set(&[&group]), set(&[])]
    );
    apply(
        4,
        "permissions",
        permission("s", "p3", json!(["grp:group", "grp:other"])),
    );
    assert_eq!(section_readers(&rows(&worker).await, "s"), both);
    // A content edit states nothing about permissions.
    apply(5, "content", content("s", "r2", Some("r1")));
    assert_eq!(section_readers(&rows(&worker).await, "s"), both);
    // Permissions first, then content.
    apply(
        6,
        "permissions",
        permission("t", "p1", json!(["grp:group", "grp:other"])),
    );
    apply(7, "content", content("t", "r1", None));
    assert_eq!(section_readers(&rows(&worker).await, "t"), both);
}

/// A sync provider without a permission stream states readers only in
/// content: there an empty reader set means nobody, and content never widens
/// the applied state again. Only a provider with a permission
/// stream makes no statement that way.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_only_provider_empty_readers_narrow_to_nobody_on_storage() {
    let (worker, commit, root) = fixture();
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        assert!(text.contains("type='incremental-test'"));
        std::fs::write(
            config,
            text.replace("type='incremental-test'", "type='incremental-content-only'"),
        )
        .unwrap();
    }
    let content = |epoch: u64, change: Value| {
        input(&root, json!({"epoch":epoch,"content":[[change]]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    };
    let step = |epoch: u64, revision: &str, prior: Option<&str>, readers: Option<Value>| {
        let mut change = doc("a", revision, "fixture document 0");
        if let Some(prior) = prior {
            change["expected_prior_revision"] = json!(prior);
        }
        if let Some(readers) = readers {
            change["readers"] = readers;
        }
        content(epoch, change);
    };
    step(1, "r1", None, None);
    assert_eq!(
        row_readers(&rows(&worker).await, "a").len(),
        1,
        "the reader stated in content"
    );
    step(2, "r2", Some("r1"), Some(json!([])));
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "empty content readers mean nobody"
    );
    step(3, "r3", Some("r2"), None);
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "content readers never widen the applied state"
    );
    // Nor what a delete ended.
    let returned = doc("b", "r1", "fixture document 1");
    content(4, returned.clone());
    assert_eq!(row_readers(&rows(&worker).await, "b").len(), 1);
    content(5, json!({"id":"b","delete":true,"revision":"gone"}));
    content(6, returned);
    assert!(row_readers(&rows(&worker).await, "b").is_empty());
}

async fn rejected_authorization(kind: SyncKind) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut late = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == kind)
        .min_by_key(|e| e.sequence)
        .unwrap();
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    input(
        &root,
        if kind == SyncKind::Permissions {
            json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]})
        } else {
            json!({"epoch":3,"members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":[]},{"id":"group","members":["grp:child"]}]}]})
        },
    );
    worker_sync(&worker, &["incremental", "--kind", kind.as_str()]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut rejected_id = String::new();
    let newest_members = envelopes(&worker)
        .await
        .iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Members)
        .map(|(_, e)| e.sequence)
        .max();
    for (path, mut envelope) in envelopes(&worker).await {
        if (kind == SyncKind::Permissions
            && matches!(&envelope.payload, EnvelopePayload::Permissions(p) if p.documents.iter().any(|d| d.permission_revision == "p2")))
            || (kind == SyncKind::Members
                && envelope.source_id == "incremental"
                && envelope.kind == kind
                && Some(envelope.sequence) == newest_members
                && matches!(&envelope.payload, EnvelopePayload::Members(p) if !p.complete_read))
        {
            rejected_id = envelope.envelope_id.clone();
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&path, fyrr_core::write_contract(&envelope).into())
                .await
                .unwrap();
        }
    }
    assert!(!rejected_id.is_empty());
    input(&root, json!({"epoch":4}));
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    assert_eq!(resolved(&commit, &rejected_id).await, (false, true));
    let batch = rows(&worker).await;
    assert!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .iter()
            .all(|r| r == Some("r1"))
    );
    // Re-fetch both kinds from the rewound generation, then separate partial and complete reads.
    // A first replacement attempt fails after the generation moved on. The
    // next one must still end with the completion envelope that consumes the marker.
    input(
        &root,
        json!({"epoch":41,"catch_revision_failure":"lookup_many"}),
    );
    let failed = super::coordination::worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
        .output()
        .unwrap();
    assert!(!failed.status.success(), "{kind:?}: failed attempt");
    // Failed because the worker refused the lookup, not for any other reason.
    assert_eq!(
        std::fs::read_to_string(root.join("revision-callback")).unwrap(),
        "caught",
        "{kind:?}"
    );
    let report: Value = serde_json::from_slice(&failed.stdout).unwrap();
    assert_eq!(
        report["kinds"][0]["error"], "host_callback_failed",
        "{kind:?}"
    );
    initial(&root);
    let mut repaired: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    repaired["epoch"] = json!(5);
    if kind == SyncKind::Permissions {
        repaired["permissions"][0][0]["revision"] = json!("p2");
        repaired["permissions"][0][0]["readers"] = json!([]);
    } else {
        repaired["members"][0]["groups"][0]["members"] = json!([]);
    }
    let before_repair: BTreeSet<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e.envelope_id)
        .collect();
    input(&root, repaired);
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    // Only the rejected kind replaces a rejection, so only it ends with a
    // terminal completion envelope. Keep it for the original completion control.
    let marker: fyrr_core::envelope::RejectionMarker = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.clone()
            .join("rejections")
            .join(format!("{rejected_id}.json")),
    )
    .await
    .unwrap();
    let mut terminals = Vec::new();
    let mut partial_ids = Vec::new();
    let mut tip = None;
    let content_id = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, envelope)| envelope)
        .filter(|envelope| {
            envelope.source_id == "incremental" && envelope.kind == SyncKind::Content
        })
        .max_by_key(|envelope| envelope.sequence)
        .unwrap()
        .envelope_id;
    for (path, envelope) in envelopes(&worker).await {
        if envelope.source_id != marker.source_id || before_repair.contains(&envelope.envelope_id) {
            continue;
        }
        if envelope.kind == kind {
            assert!(
                envelope.rejection_generation > marker.rejection_generation,
                "{kind:?}: replacement generation"
            );
        }
        if envelope.kind != kind {
            continue;
        }
        let complete = match &envelope.payload {
            EnvelopePayload::Permissions(payload) => payload.complete_read,
            EnvelopePayload::Members(payload) => payload.complete_read,
            _ => unreachable!(),
        };
        if complete {
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            terminals.push((path.clone(), bytes));
            store.delete(&path).await.unwrap();
            tip = Some(envelope.previous.clone());
        } else {
            partial_ids.push(envelope.envelope_id);
        }
    }
    // The cursor does not hold the terminal yet: the chain ends at the link before
    // it.
    let cursor_path = ns
        .clone()
        .join("cursors")
        .join(format!("incremental-{}.json", kind.as_str()));
    let confirmed: fyrr_core::connector::CursorState =
        fyrr_reader::storage::read_contract(store.as_ref(), &cursor_path)
            .await
            .unwrap();
    if let Some(previous) = tip {
        let mut held = confirmed.clone();
        held.last = match previous {
            Some(id) => {
                let sequence = envelopes(&worker)
                    .await
                    .iter()
                    .find(|(_, e)| e.envelope_id == id)
                    .map(|(_, e)| e.sequence)
                    .unwrap_or(held.sequence);
                Some(fyrr_core::connector::LastEnvelope { sequence, id })
            }
            None => None,
        };
        store
            .put(&cursor_path, write_contract(&held).into())
            .await
            .unwrap();
    }
    assert!(!terminals.is_empty(), "{kind:?}: terminal control");
    // A permission read is one envelope, which ends it: only a members read has
    // parts before its completion.
    assert!(
        kind == SyncKind::Permissions || !partial_ids.is_empty(),
        "{kind:?}: partial replacement"
    );
    assert!(envelopes(&worker).await.iter().all(|(_, envelope)| {
        envelope.source_id != marker.source_id
            || envelope.kind != kind
            || envelope.rejection_generation <= marker.rejection_generation
            || match &envelope.payload {
                EnvelopePayload::Permissions(payload) => !payload.complete_read,
                EnvelopePayload::Members(payload) => !payload.complete_read,
                _ => false,
            }
    }));
    publish(&commit);
    for id in &partial_ids {
        assert_eq!(
            resolved(&commit, id).await,
            (true, false),
            "{kind:?}: partial replacement must be durably applied"
        );
    }
    // A later drain must still refuse the affected content, while publishing another source.
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let receipt = host_command(&commit)
        .args(["writer", "commit", "--receipt", &content_id])
        .output()
        .unwrap();
    assert!(
        !receipt.status.success(),
        "{kind:?}: partial_replacement published affected content"
    );
    assert!(
        String::from_utf8_lossy(&receipt.stderr).contains("receipt_unpublished"),
        "{kind:?}: partial_replacement receipt"
    );
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r1",
        "{kind:?}: partial_replacement"
    );
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 3"
    );
    for (path, bytes) in terminals {
        store.put(&path, bytes.into()).await.unwrap();
    }
    store
        .put(&cursor_path, write_contract(&confirmed).into())
        .await
        .unwrap();
    std::fs::write(root.join("sources/0.txt"), "fixture document 4").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let receipt =
        super::coordination::command(&commit, &["writer", "commit", "--receipt", &content_id]);
    assert!(
        receipt.to_string().contains(&content_id),
        "{kind:?}: complete replacement receipt"
    );
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 4"
    );
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r2"
    );
    if kind == SyncKind::Permissions {
        assert!(fyrr_writer::apply::tokens(&batch, row).unwrap().is_empty());
    }
    let denied = super::tools::Mcp::open(&worker)
        .call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    assert_eq!(
        denied["structuredContent"]["documents"],
        json!([]),
        "{denied}"
    );
    if kind == SyncKind::Permissions {
        let allowed = super::tools::Mcp::open(&worker)
            .call("fetch", json!({"source_id":"incremental","root_id":"b"}));
        assert_eq!(
            allowed["structuredContent"]["documents"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
    }
    // A holder prepared under the rejected generation may finish after recovery.
    // Its old grant must not reapply, even though the rejection is now consumed.
    late.sequence = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == kind)
        .map(|e| e.sequence)
        .max()
        .unwrap()
        + 1;
    late.created_at = fyrr_core::clock::now();
    late.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &late.namespace,
        &late.source_id,
        late.kind,
        late.sequence,
        late.rejection_generation,
        late.cursor.start.as_deref(),
        late.lease_generation,
    );
    store
        .put(
            &ns.clone()
                .join("envelopes")
                .join(format!("{}.json", late.envelope_id)),
            fyrr_core::write_contract(&late).into(),
        )
        .await
        .unwrap();
    publish(&commit);
    // No cursor confirmed it: it is neither applied nor rejected, and inert.
    assert_eq!(resolved(&commit, &late.envelope_id).await, (false, false));
    let denied = super::tools::Mcp::open(&worker)
        .call("fetch", json!({"source_id":"incremental","root_id":"a"}));
    assert_eq!(denied["structuredContent"]["documents"], json!([]));
}

/// A non-content batch is a header with no rows and may be as large as the
/// configured envelope: one members part (at most 256 users and groups) whose
/// groups list a thousand members each is a header of over 2 MiB, which both
/// the dry run and a prepared run, in real workers with the real Python host,
/// accept.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_large_members_snapshot_passes_dry_run_and_a_prepared_run_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let users: Vec<Value> = (0..50)
        .map(|n| {
            json!({
                "id": format!("user-{n:06}"),
                "email": format!("person.number.{n:06}@example.test"),
                "active": true,
            })
        })
        .collect();
    let groups: Vec<Value> = (0..150)
        .map(|group| {
            let members: Vec<String> = (0..1000)
                .map(|member| format!("usr:user-{:06}", group * 1000 + member))
                .collect();
            json!({"id": format!("group-{group:03}"), "members": members})
        })
        .collect();
    let part = json!({"users": users, "groups": groups, "last": true});
    assert!(
        part.to_string().len() > 2 << 20,
        "the header must exceed 2 MiB"
    );
    input(&root, json!({"epoch": 3, "members": [part]}));

    let dry = super::coordination::worker_command(&worker)
        .args([
            "writer",
            "sync",
            "--dry-run",
            "incremental",
            "--kind",
            "members",
        ])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&dry.stdout);
    assert!(
        dry.status.success(),
        "{stdout}{}",
        String::from_utf8_lossy(&dry.stderr)
    );
    assert!(stdout.contains("users=50 groups=150"), "{stdout}");

    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let pending = envelopes(&worker).await;
    assert!(pending.iter().any(|(_, e)| matches!(
        &e.payload,
        EnvelopePayload::Members(p) if p.last
    )));
}

/// A prepared content run's provider asks the worker for stored revisions, in a
/// real worker with the real Python host, through both callbacks, and gets
/// answers: the second sync sees the revisions the first stored and published.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_provider_receives_stored_revisions_through_the_host_on_storage() {
    let (worker, commit, root) = fixture();
    let seen = || -> Value {
        serde_json::from_str(&std::fs::read_to_string(root.join("revisions-seen.json")).unwrap())
            .unwrap()
    };
    // More roots than one lookup message holds: the SDK splits the lookup, and
    // each part must stay within what the worker takes.
    let mut asked = vec![json!("a"), json!("b"), json!("missing")];
    asked.extend((0..257).map(|n| json!(format!("missing-{n}"))));
    let asked = Value::Array(asked);
    input(
        &root,
        json!({"epoch":1,"record_revisions":asked,"content":[[
            doc("a","r1","fixture document 0"),doc("b","r1","fixture document 1")
        ]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    assert_eq!(seen(), json!({"lookup": {}, "next": []}));
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"record_revisions":asked,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let second = seen();
    assert_eq!(second["lookup"], json!({"a": "r1", "b": "r1"}));
    let mut pages = second["next"].as_array().unwrap().clone();
    pages.sort_by_key(ToString::to_string);
    assert_eq!(pages, [json!(["a", "r1"]), json!(["b", "r1"])]);
}

/// A provider that catches a failed host revision callback still fails its read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_caught_revision_failure_fails_the_read_on_storage() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let mut outcomes = Vec::new();
    for kind in [SyncKind::Permissions, SyncKind::Members] {
        for callback in ["lookup", "next"] {
            let (worker, commit, root) = fixture();
            publish_initial(&worker, &commit, &root);
            input(
                &root,
                json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
            );
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            let staged = envelopes(&worker).await.len();
            input(&root, json!({"epoch":3,"catch_revision_failure":callback}));
            let marker = root.join("revision-callback");
            let marker_hook = marker.clone();
            let faults = Arc::new(AtomicUsize::new(0));
            let hook_faults = faults.clone();
            // Arm only when the provider calls the revision view, after admission
            // and recovery reads. The view reads the published rows, and a pending
            // content envelope that the kind's scan did not keep.
            let hook: super::corrections::BoundaryHook = Arc::new(move |request, _, after| {
                if !after
                    && (request.starts_with("GET ") || request.starts_with("HEAD "))
                    && (request.contains("/envelopes/") || request.contains("/data/"))
                    && marker_hook.exists()
                {
                    hook_faults.fetch_add(1, Ordering::SeqCst);
                    true
                } else {
                    false
                }
            });
            let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
            let (proxy, guard) = super::corrections::proxy_at_boundary(
                endpoint.clone(),
                Arc::new(AtomicBool::new(false)),
                hook,
            );
            let proxied = root.join("callback-fault.toml");
            std::fs::write(
                &proxied,
                std::fs::read_to_string(&worker)
                    .unwrap()
                    .replace(&endpoint, &proxy),
            )
            .unwrap();
            let output = super::coordination::worker_command(&proxied)
                .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
                .output()
                .unwrap();
            drop(guard);
            assert!(
                faults.load(Ordering::SeqCst) > 0,
                "fault was not exercised: {kind:?}/{callback}"
            );
            assert_eq!(std::fs::read_to_string(&marker).unwrap(), "caught");
            let report: Value = serde_json::from_slice(&output.stdout).unwrap();
            let unstaged = envelopes(&worker).await.len() == staged;
            publish(&commit);
            outcomes.push(json!({"kind":kind,"callback":callback,"failed":!output.status.success(),"error":report["kinds"][0]["error"],"unstaged":unstaged}));
            // The failed view must not poison a later complete read.
            input(&root, json!({"epoch":4}));
            worker_sync(&worker, &["incremental", "--kind", kind.as_str()]);
            publish(&commit);
        }
    }
    for outcome in outcomes {
        assert_eq!(outcome["failed"], true, "{outcome}");
        assert_eq!(outcome["error"], "storage_unavailable", "{outcome}");
        assert_eq!(outcome["unstaged"], true, "{outcome}");
    }
}

/// A provider that asks for more roots than allowed, catches the refusal and
/// finishes still fails its read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_caught_refused_revision_request_fails_the_read_on_storage() {
    for kind in [SyncKind::Permissions, SyncKind::Members] {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        let staged = envelopes(&worker).await.len();
        input(
            &root,
            json!({"epoch":3,"catch_revision_failure":"lookup_many"}),
        );
        let output = super::coordination::worker_command(&worker)
            .args(["writer", "sync", "incremental", "--kind", kind.as_str()])
            .output()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(root.join("revision-callback")).unwrap(),
            "caught",
            "{kind:?}"
        );
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert!(!output.status.success(), "{kind:?}: {report}");
        assert_eq!(report["kinds"][0]["error"], "host_callback_failed");
        assert_eq!(envelopes(&worker).await.len(), staged, "{kind:?}");
    }
}

#[tokio::test]
#[ignore = "real CLI and RustFS; scripts/ci"]
async fn incremental_rejected_authorization_requires_complete_replacement_on_storage() {
    for kind in [SyncKind::Permissions, SyncKind::Members] {
        rejected_authorization(kind).await;
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_damaged_rows_rejected_and_cleanup_retains_log_authority_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let entries = envelopes(&worker).await;
    let (_, pending) = entries
        .iter()
        .find(|(_, e)| e.source_id == "incremental" && e.sequence == 2)
        .unwrap();
    let EnvelopePayload::Content(payload) = &pending.payload else {
        unreachable!()
    };
    let file = &payload.fragments[0].files[0];
    let path = object_store::path::Path::from(format!("{ns}/dataset.lance/{}", file.path));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut damage = bytes.to_vec();
    let offset = damage.len() / 2;
    damage[offset] ^= 1;
    store.put(&path, damage.into()).await.unwrap();
    publish(&commit);
    assert_eq!(resolved(&commit, &pending.envelope_id).await, (false, true));
    let batch = rows(&worker).await;
    assert!(
        batch
            .column_by_name("source_revision")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .iter()
            .all(|r| r == Some("r1"))
    );
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    for (case, revision) in [("declared-count", "r3"), ("duplicate-records", "r4")] {
        input(
            &root,
            json!({"epoch":case,"content":[[doc("a",revision,"fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let values = envelopes(&worker).await;
        let (path, mut envelope) = values
            .into_iter()
            .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Content)
            .max_by_key(|(_, e)| e.sequence)
            .unwrap();
        let EnvelopePayload::Content(payload) = &mut envelope.payload else {
            unreachable!()
        };
        payload.documents[0].records += 1;
        if case == "duplicate-records" {
            payload.fragments.push(payload.fragments[0].clone());
        }
        store
            .put(&path, fyrr_core::write_contract(&envelope).into())
            .await
            .unwrap();
        publish(&commit);
        assert_eq!(
            resolved(&commit, &envelope.envelope_id).await,
            (false, true),
            "{case}"
        );
        assert_eq!(rows(&worker).await.num_rows(), 2);
        input(
            &root,
            json!({"epoch":format!("{case}-repair"),"content":[[doc("a",revision,"fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
    }
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_delta_genesis_undeclared_row_rejected_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let paths = fyrr_writer::commit::envelope_objects(&loaded.config)
        .await
        .unwrap()
        .into_iter()
        .map(|object| object.location);
    for path in paths {
        let mut envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &path)
                .await
                .unwrap();
        if envelope.source_id != "incremental" {
            continue;
        }
        let EnvelopePayload::Content(payload) = &mut envelope.payload else {
            continue;
        };
        assert_eq!(payload.documents.len(), 2);
        payload.documents.retain(|d| d.root_id == "a");
        store
            .put(&path, write_contract(&envelope).into())
            .await
            .unwrap();
    }
    let _ = ns;
    let result = publish(&commit);
    assert!(result["publication_id"].is_null());
    let after = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(head.content, after.content, "no staged row becomes visible");
    assert!(!after.rejected_envelope_ids.is_empty());
}

/// The stored cursor of the `incremental` source's `kind`.
async fn cursor_of(config: &Path, kind: SyncKind) -> fyrr_core::connector::CursorState {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.join("cursors")
            .join(format!("incremental-{}.json", kind.as_str())),
    )
    .await
    .unwrap()
}

/// The cursor of the permissions of `incremental`, or a blank one before any worker took it.
async fn cursor_or_blank(config: &Path) -> fyrr_core::connector::CursorState {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    match fyrr_reader::storage::read_contract(
        store.as_ref(),
        &ns.join("cursors").join("incremental-permissions.json"),
    )
    .await
    {
        Ok(state) => state,
        Err(_) => fyrr_writer::prepare::initial_cursor(
            &loaded.config,
            "incremental",
            SyncKind::Permissions,
        ),
    }
}

/// The permission envelopes of the `incremental` source, oldest first.
async fn permission_envelopes(config: &Path) -> Vec<PreparedEnvelope> {
    let mut found: Vec<_> = envelopes(config)
        .await
        .into_iter()
        .map(|(_, envelope)| envelope)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Permissions)
        .collect();
    found.sort_by_key(|e| (e.sequence, e.lease_generation));
    found
}

/// A permission envelope put as a worker would put it, but that no cursor
/// confirmed: `previous` and `lease_generation` as given, the roots in
/// `documents` revoked (no readers) under `revision`. Without
/// `lease_generation` it is one written before permissions envelopes were chained.
async fn put_permission_envelope(
    config: &Path,
    sequence: u64,
    previous: Option<String>,
    lease_generation: u64,
    documents: &[(&str, &str)],
) -> PreparedEnvelope {
    let documents = documents
        .iter()
        .map(
            |(root, revision)| fyrr_core::connector::DocumentPermission {
                root_id: (*root).into(),
                permission_revision: (*revision).into(),
                readers: Vec::new(),
                containers: Vec::new(),
            },
        )
        .collect();
    put_envelope_of(config, sequence, previous, lease_generation, documents).await
}

/// The same with the documents as they are.
async fn put_envelope_of(
    config: &Path,
    sequence: u64,
    previous: Option<String>,
    lease_generation: u64,
    documents: Vec<fyrr_core::connector::DocumentPermission>,
) -> PreparedEnvelope {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/prepared-envelope/permissions.json"
    ))
    .unwrap();
    envelope.namespace.clone_from(&loaded.config.namespace.name);
    envelope.source_id = "incremental".into();
    envelope.rejection_generation = 0;
    envelope.cursor.start = None;
    envelope.sequence = sequence;
    envelope.created_at = fyrr_core::clock::now();
    envelope.previous = previous;
    envelope.lease_generation = lease_generation;
    envelope.advances_cursor = true;
    let EnvelopePayload::Permissions(payload) = &mut envelope.payload else {
        unreachable!()
    };
    payload.complete_read = true;
    payload.documents = documents;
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
    envelope
}

/// Whether the committer applied or rejected `id`: a kept publication lists what it
/// applied, and what is taken and has a marker is rejected. A dead one is neither.
async fn resolved(config: &Path, id: &str) -> (bool, bool) {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let manifest = head
        .content
        .as_ref()
        .map(|content| content.manifest.clone());
    let chain = fyrr_reader::storage::manifest_chain(store.clone(), ns.clone(), manifest);
    let manifests: Vec<_> = chain.try_collect().await.unwrap();
    let listed = |m: &ContentManifest| m.envelope_ids.iter().any(|listed| listed == id);
    if manifests.iter().any(listed) {
        return (true, false);
    }
    let taken = fyrr_writer::commit::taken(&loaded.config, &head).await;
    let marker = ns.join("rejections").join(format!("{id}.json"));
    (
        false,
        taken.unwrap().contains(id) && store.head(&marker).await.is_ok(),
    )
}

/// A permission read is published whole or not at all: one that fails on a
/// later batch writes nothing and leaves the stored cursor, and the next read
/// publishes the whole change as one envelope that follows the one before.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_failed_permission_read_keeps_rights_and_the_next_read_publishes_whole_on_storage()
 {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let readers = row_readers(&rows(&worker).await, "a");
    assert_eq!(readers.len(), 1);
    let staged = permission_envelopes(&worker).await;
    let before = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        before.last.as_ref().map(|last| &last.id),
        staged.last().map(|e| &e.envelope_id)
    );
    let revoke = |epoch: u64, fail: Option<u64>| {
        let mut input = json!({"epoch":epoch,"permissions":[
            [{"id":"a","revision":"p2","readers":[]}],
            [{"id":"b","revision":"p2","readers":[]}]]});
        if let Some(batch) = fail {
            input["fail_permissions_at"] = json!(batch);
        }
        input
    };
    input(&root, revoke(2, Some(1)));
    let failed = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!failed.status.success());
    assert_eq!(permission_envelopes(&worker).await.len(), staged.len());
    let kept = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        (&kept.cursor, kept.sequence, &kept.last),
        (&before.cursor, before.sequence, &before.last)
    );
    publish(&commit);
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), readers);
    assert_eq!(row_readers(&batch, "b"), readers);

    input(&root, revoke(3, None));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let all = permission_envelopes(&worker).await;
    assert_eq!(
        all.len(),
        staged.len() + 2,
        "a part and the envelope that ends the read"
    );
    let [.., part, read] = &all[..] else {
        unreachable!()
    };
    assert_eq!(
        part_shape(&all[all.len() - 2..]),
        [(2, false, false), (0, true, true)]
    );
    assert_eq!(read.cursor.start, before.cursor);
    assert_eq!(part.previous.as_ref(), before.last.as_ref().map(|l| &l.id));
    assert_eq!(read.previous.as_ref(), Some(&part.envelope_id));
    let confirmed = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(confirmed.cursor.as_deref(), Some("3-1"));
    assert_eq!(confirmed.last.unwrap().id, read.envelope_id);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
    assert!(row_readers(&batch, "b").is_empty());
}

/// An envelope that no cursor confirmed is inert, however late it is put and
/// whatever it changes: a worker that lost its lease before an empty `--full`
/// read of a new one cannot publish, and nor can a crash between a put and the
/// cursor write leave an envelope that is applied.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_envelope_no_cursor_confirmed_is_inert_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let readers = row_readers(&rows(&worker).await, "b");
    assert_eq!(readers.len(), 1);
    // A worker takes the lease, prepares a revoke of `b`, and loses the lease
    // before it puts it.
    let old = fyrr_writer::sync_lease::CursorLease::acquire(
        &loaded.config,
        "incremental",
        SyncKind::Permissions,
    )
    .await
    .unwrap();
    let held = old.state().await.unwrap();
    old.release().await.unwrap();
    // A new worker reads nothing, with `--full`: it writes no envelope.
    input(&root, json!({"epoch":2}));
    worker_sync(&worker, &["incremental", "--kind", "permissions", "--full"]);
    let confirmed = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(confirmed.last, held.last);

    // The late put has the sequence a read of the new worker would take, its own
    // lease generation, and follows what the cursor held before.
    let late = put_permission_envelope(
        &worker,
        held.sequence + 1,
        held.last.as_ref().map(|last| last.id.clone()),
        held.lease.as_ref().unwrap().epoch,
        &[("b", "p9")],
    )
    .await;
    publish(&commit);
    assert_eq!(resolved(&commit, &late.envelope_id).await, (false, false));
    assert_eq!(row_readers(&rows(&worker).await, "b"), readers);

    // A crash between the put and the cursor write: the envelope that was put
    // is not the cursor's, and the repeated read writes its own beside it.
    let orphan = put_permission_envelope(
        &worker,
        confirmed.sequence + 1,
        confirmed.last.as_ref().map(|last| last.id.clone()),
        confirmed.lease.as_ref().map_or(1, |lease| lease.epoch),
        &[("b", "p8")],
    )
    .await;
    // An envelope no cursor confirmed is inert: it does not block its source.
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // Neither the late put nor the orphan is pending work, to status as to the
    // committer.
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let pending = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap();
    assert!(
        pending
            .iter()
            .all(|e| e.envelope_id != late.envelope_id && e.envelope_id != orphan.envelope_id)
    );
    assert_eq!(
        status["pending_envelopes"],
        json!(pending.len()),
        "{status}"
    );
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p4","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let next = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    assert_eq!(
        next.sequence,
        confirmed.sequence + 2,
        "a part and the envelope that ends the read"
    );
    let envelopes = permission_envelopes(&worker).await;
    let ending = envelopes.iter().find(|e| e.envelope_id == next.id).unwrap();
    let part = envelopes
        .iter()
        .find(|e| Some(&e.envelope_id) == ending.previous.as_ref())
        .unwrap();
    assert_eq!(part.sequence, orphan.sequence);
    assert_ne!(
        part.envelope_id, orphan.envelope_id,
        "the lease generation is in the ID"
    );
    publish(&commit);
    assert_eq!(resolved(&commit, &orphan.envelope_id).await, (false, false));
    assert_eq!(resolved(&commit, &next.id).await, (true, false));
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
    assert_eq!(row_readers(&batch, "b"), readers);
}

/// An empty read that replaces a rejection keeps the connector cursor.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_empty_replacement_keeps_the_connector_cursor_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let (path, mut aged) = envelopes(&worker)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Permissions)
        .max_by_key(|(_, e)| e.sequence)
        .unwrap();
    aged.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
    store
        .put(&path, write_contract(&aged).into())
        .await
        .unwrap();
    publish(&commit);
    assert!(
        resolved(&commit, &aged.envelope_id).await.1,
        "rejected for its age"
    );
    input(&root, json!({"epoch":4}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let replacement = permission_envelopes(&worker).await.pop().unwrap();
    let EnvelopePayload::Permissions(payload) = &replacement.payload else {
        unreachable!()
    };
    assert!(payload.documents.is_empty() && payload.complete_read);
    assert!(!replacement.advances_cursor);
    assert_eq!(replacement.previous.as_ref(), Some(&aged.envelope_id));
    let after = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        after.cursor, aged.cursor.start,
        "the connector position stays"
    );
    assert_ne!(after.cursor.as_deref(), Some("complete"));
    assert_eq!(after.last.unwrap().id, replacement.envelope_id);
    publish(&commit);
    assert_eq!(
        resolved(&commit, &replacement.envelope_id).await,
        (true, false)
    );
}

/// The shape of each permissions envelope of `parts`: its roots, whether it
/// ends the read, and whether it moves the connector cursor.
fn part_shape(parts: &[PreparedEnvelope]) -> Vec<(usize, bool, bool)> {
    parts
        .iter()
        .map(|e| match &e.payload {
            EnvelopePayload::Permissions(p) => (
                p.documents.len() + p.container_grants.len(),
                p.complete_read,
                e.advances_cursor,
            ),
            _ => unreachable!(),
        })
        .collect()
}

/// Publishes once, and checks that `parts`, a whole read, are all applied by
/// that one publication: one head compare-and-swap.
async fn published_in_one(commit: &Path, parts: &[PreparedEnvelope]) {
    let before = publication(commit).await.1.sequence;
    publish(commit);
    let (_, manifest) = publication(commit).await;
    assert_eq!(manifest.sequence, before + 1, "one publication");
    for part in parts {
        assert!(
            manifest.envelope_ids.contains(&part.envelope_id),
            "{} is applied by the same publication",
            part.envelope_id
        );
    }
    // Nothing of the read is left: the next round publishes nothing.
    publish(commit);
    assert_eq!(publication(commit).await.1.sequence, before + 1);
}

/// A permission read of more roots than an envelope holds is put in parts,
/// each within them, chained and confirmed by the cursor only with the envelope
/// that ends the read, and the committer publishes the read whole, in one
/// publication, though it is over the bounds of a group. The rows it rewrites
/// are the committer's to bound: two roots of two rows each, more than a group
/// together, and a root of three rows, more than a group alone, are each
/// published in one publication, written in steps.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_read_over_the_roots_of_an_envelope_publishes_whole_in_one_publication_on_storage()
 {
    let (worker, commit, root) = fixture();
    initial(&root);
    let text = "A".repeat(16384) + &"B".repeat(1000);
    let vector = root.embedding.vector("fixture query");
    // A root of three chunks, more rows than a group of two holds.
    let long = "A".repeat(16384) + &"B".repeat(16384) + &"C".repeat(1000);
    for chunk in fyrr_writer::chunk::chunks(&text)
        .into_iter()
        .chain(fyrr_writer::chunk::chunks(&long))
    {
        root.embedding.insert_both(chunk, vector.clone());
    }
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1",&text),doc("b","r1",&text),doc("c","r1",&long)]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]},{"id":"c","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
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
    publish(&commit);
    let granted = row_readers(&rows(&worker).await, "a");
    assert!(!granted.is_empty());

    // Two roots to an envelope, two rows to a group.
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config)
            .unwrap()
            .replace("[reader]", "# fyrr-test-group-rows = 2\n[reader]");
        std::fs::write(config, text).unwrap();
    }
    // Five roots of a marker row each are three envelopes.
    let before = permission_envelopes(&worker).await.len();
    let batches: Vec<Value> = (0..5)
        .map(|n| json!([{"id":format!("r{n}"),"revision":"p1","readers":[]}]))
        .collect();
    input(&root, json!({"epoch":2,"permissions":batches}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&parts),
        [
            (2, false, false),
            (2, false, false),
            (1, false, false),
            (0, true, true)
        ]
    );
    assert!(
        parts
            .windows(2)
            .all(|pair| pair[1].previous.as_ref() == Some(&pair[0].envelope_id))
    );
    assert!(
        parts
            .iter()
            .all(|e| e.cursor.start.as_deref() == Some("1-0"))
    );
    assert_eq!(
        cursor_of(&worker, SyncKind::Permissions)
            .await
            .last
            .unwrap()
            .id,
        parts[3].envelope_id
    );
    published_in_one(&commit, &parts).await;

    // `a` and `b` have two rows each: each fits a group, together they do not.
    // One batch revokes both, as one envelope; the revocation is published
    // once, whole, its rows written in two steps.
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(part_shape(&parts), [(2, false, false), (0, true, true)]);
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted);
    assert_eq!(row_readers(&batch, "b"), granted);
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());

    // `c` alone has more rows than a group: its rows are written in steps.
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"c","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(part_shape(&parts), [(1, false, false), (0, true, true)]);
    published_in_one(&commit, &parts).await;
    assert!(row_readers(&rows(&worker).await, "c").is_empty());
}

/// Runs a committer that is killed once it wrote its first Lance version, and
/// passes the lease it held: the head is as it was.
async fn crash_after_the_first_version(commit: &Path) {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let before = publication(commit).await.1.sequence;
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let stop = Arc::new(AtomicBool::new(false));
    let (gate, hook) = super::corrections::RequestGate::new(|request, _, after| {
        after && request.starts_with("PUT ") && request.contains("/_versions/")
    });
    let (proxy, guard) =
        super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let gate = gate; // Release a blocked request before joining the proxy on unwind.
    let proxied = commit.parent().unwrap().join("crash.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(commit)
            .unwrap()
            .replace(&endpoint, &proxy),
    )
    .unwrap();
    let mut process = super::coordination::CommitProcess::spawn_command(
        &proxied,
        &["writer", "commit"],
        Arc::new(AtomicBool::new(false)),
    );
    gate.entered();
    process.child().kill().unwrap();
    let killed = process.finish_bounded();
    gate.release();
    assert!(!killed.status.success(), "the committer was killed");
    stop.store(true, Ordering::SeqCst);
    drop(guard);
    let (head, manifest) = publication(commit).await;
    assert_eq!(manifest.sequence, before, "nothing was published");
    // The killed holder cannot release its lease: pass its deadline.
    let remaining = (head.lease.unwrap().expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    fyrr_core::clock::advance(remaining + std::time::Duration::from_millis(50)).unwrap();
}

/// A permission read over the bytes of an envelope (two pages of a root of
/// 1,700 readers each, which fit 256 KiB, an envelope and a group, apart and not
/// together) is put in two parts, and published whole in one publication; each
/// rewritten row, over the bytes of a group with its readers twice, is a step
/// of its own. A read that fails after its first part was put, as a worker that
/// dies between its parts, publishes none of it: the part is not confirmed by
/// the cursor, and the next read publishes the change; a committer that dies
/// after the first Lance version of the read publishes none of it. A root
/// whose readers alone are over the bytes of an envelope refuses its read.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_read_over_the_bytes_of_a_group_publishes_whole_or_none_on_storage()
{
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let granted = row_readers(&rows(&worker).await, "a");
    assert_eq!(granted.len(), 1);
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap().replace(
            "[reader]",
            "[writer]\ndocument_max_bytes='64KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
        );
        std::fs::write(config, text).unwrap();
    }
    let readers =
        |tag: &str| -> Vec<String> { (0..1700).map(|n| format!("grp:{tag}-{n:04}")).collect() };
    let read = |epoch: u64, fail: Option<u64>| {
        let mut value = json!({"epoch":epoch,"permissions":[
            [{"id":"a","revision":format!("p{epoch}"),"readers":readers("a")}],
            [{"id":"b","revision":format!("p{epoch}"),"readers":readers("b")}],
            []]});
        if let Some(at) = fail {
            value["fail_permissions_at"] = json!(at);
        }
        value
    };
    let before = permission_envelopes(&worker).await.len();
    let cursor = cursor_of(&worker, SyncKind::Permissions).await;
    input(&root, read(2, Some(2)));
    let failed = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!failed.status.success(), "the read was to fail");
    let put: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&put),
        [(1, false, false)],
        "its first part was put"
    );
    let kept = cursor_of(&worker, SyncKind::Permissions).await;
    assert_eq!(
        (&kept.cursor, kept.sequence, &kept.last),
        (&cursor.cursor, cursor.sequence, &cursor.last)
    );
    publish(&commit);
    assert_eq!(resolved(&commit, &put[0].envelope_id).await, (false, false));
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted);
    assert_eq!(row_readers(&batch, "b"), granted);

    input(&root, read(3, None));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker)
        .await
        .split_off(before + put.len());
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (1, false, false), (0, true, true)]
    );
    let loaded = fyrr_core::config::load(&commit).unwrap();
    for part in &parts {
        let bytes = write_contract(part).len() as u64;
        assert!(bytes <= loaded.config.writer.commit.group_max_bytes.as_u64());
    }
    // A committer that dies once it wrote the first Lance version of the read
    // publishes none of it: the rights stay, and the next commit publishes the
    // whole read once.
    crash_after_the_first_version(&commit).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted);
    assert_eq!(row_readers(&batch, "b"), granted);
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a").len(), 1700);
    assert_eq!(row_readers(&batch, "b").len(), 1700);
    assert!(!row_readers(&batch, "a").contains(&granted[0]), "revoked");
    assert_eq!(resolved(&commit, &put[0].envelope_id).await, (false, false));

    // A root of 3,400 readers: its entry alone is over the bytes of an envelope.
    let before = permission_envelopes(&worker).await.len();
    let mut many = readers("a");
    many.extend(readers("c"));
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"a","revision":"p4","readers":many}]]}),
    );
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let said = String::from_utf8_lossy(&refused.stdout).into_owned()
        + &String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("permission_root_oversized"), "{said}");
    assert_eq!(permission_envelopes(&worker).await.len(), before);
}

/// The rows a read rewrites, text and all, are the committer's to bound: two
/// roots of 150,000 characters each, whose rows fit a 256 KiB group apart, not
/// together, are one part, and the committer writes their rows in steps of one
/// publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permission_read_whose_rewritten_rows_are_over_a_group_publishes_in_steps_on_storage()
 {
    let (worker, commit, root) = published_large_rows(150_000).await;
    assert!(!row_readers(&rows(&worker).await, "a").is_empty());
    for config in [&worker, &commit] {
        let config_text = std::fs::read_to_string(config).unwrap().replace(
            "[reader]",
            "[writer]\ndocument_max_bytes='192KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
        );
        std::fs::write(config, config_text).unwrap();
    }
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]},{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(part_shape(&parts), [(2, false, false), (0, true, true)]);
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());
}

/// A content change writes a root over a group in steps too: a replacement of
/// `a` whose rows are over the bytes of the committer's group, its files
/// within them, publishes in one publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_replacement_of_a_root_over_a_group_publishes_in_steps_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    large_documents(&worker);
    small_group(&commit);
    replace_a(&worker, &commit, &root, 2, "r2", 'A').await;
}

/// Lets `config` prepare documents of 400,000 characters, whose files are small
/// (the text is one letter) and whose rows are over 256 KiB.
fn large_documents(config: &Path) {
    let text = std::fs::read_to_string(config).unwrap().replace(
        "[reader]",
        "[writer]\ndocument_max_bytes='512KiB'\n[writer.commit]\ngroup_max_bytes='1MiB'\n[reader]",
    );
    std::fs::write(config, text).unwrap();
}

/// Gives the committer of `config` a group of 256 KiB.
fn small_group(config: &Path) {
    let text = std::fs::read_to_string(config).unwrap().replace(
        "[reader]",
        "[writer]\ndocument_max_bytes='64KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
    );
    std::fs::write(config, text).unwrap();
}

/// Replaces `a` at `revision` with 400,000 `letter`s, 25 records, in one
/// publication; gives its ID.
async fn replace_a(
    worker: &Path,
    commit: &Path,
    root: &FixtureRoot,
    epoch: u64,
    revision: &str,
    letter: char,
) -> String {
    let text = letter.to_string().repeat(400_000);
    let vector = root.embedding.vector("fixture query");
    for chunk in fyrr_writer::chunk::chunks(&text) {
        root.embedding.insert_both(chunk, vector.clone());
    }
    input(
        root,
        json!({"epoch":epoch,"content":[[doc("a",revision,&text)]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "content"]);
    let before = publication(commit).await.1.sequence;
    publish(commit);
    let (_, manifest) = publication(commit).await;
    assert_eq!(manifest.sequence, before + 1, "one publication");
    assert_eq!(revisions(&rows(worker).await, "a"), [revision; 25]);
    manifest.publication_id
}

/// The revision of each row of `root`.
fn revisions(batch: &arrow_array::RecordBatch, root: &str) -> Vec<String> {
    let revisions = batch
        .column_by_name("source_revision")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    roots(batch)
        .iter()
        .enumerate()
        .filter(|(_, id)| *id == root)
        .map(|(row, _)| revisions.value(row).to_owned())
        .collect()
}

/// A source of `a` and `b`, one row of `chars` characters each, read by
/// `grp:group`, published once.
async fn published_large_rows(chars: usize) -> (PathBuf, PathBuf, FixtureRoot) {
    let (worker, commit, root) = fixture();
    let vector = root.embedding.vector("fixture query");
    for c in ["A", "B"] {
        for chunk in fyrr_writer::chunk::chunks(&c.repeat(chars)) {
            root.embedding.insert_both(chunk, vector.clone());
        }
    }
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1",&"A".repeat(chars)),doc("b","r1",&"B".repeat(chars))]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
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
    publish(&commit);
    (worker, commit, root)
}

/// A root named twice in a split read, back to the revision that is published
/// (`a`: p1, then p2, then p1), with a revocation on `b`, at 256 KiB: the first
/// part sets `a` to p2, the next sets it back and revokes `b`. The committer
/// rewrites what each part changes, in steps, and publishes the read once,
/// the revocation with it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_root_named_twice_in_a_split_read_publishes_with_its_revocation_on_storage() {
    let (worker, commit, root) = published_large_rows(3000).await;
    let granted = row_readers(&rows(&worker).await, "a");
    assert!(!granted.is_empty());
    equal_limits(&[&worker, &commit], "256KiB");
    let others = |tag: &str, count: usize| -> Vec<String> {
        (0..count).map(|n| format!("grp:{tag}-{n:04}")).collect()
    };
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":2,"permissions":[
            [{"id":"a","revision":"p2","readers":others("a", 2000)}],
            [{"id":"b","revision":"p2","readers":others("b", 1300)}],
            [{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (2, false, false), (0, true, true)]
    );
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a"), granted, "back to p1");
    let b = row_readers(&batch, "b");
    assert_eq!(b.len(), 1300);
    assert!(!b.contains(&granted[0]), "revoked");
}

/// Before the first publication the committer writes the permissions of the
/// content it publishes in steps too: two documents of 150,000 characters at
/// 256 KiB, with the read that grants them, are one first publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_first_publication_writes_the_rows_of_a_permission_read_in_steps_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    let vector = root.embedding.vector("fixture query");
    for c in ["A", "B"] {
        for chunk in fyrr_writer::chunk::chunks(&c.repeat(150_000)) {
            root.embedding.insert_both(chunk, vector.clone());
        }
    }
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config)
            .unwrap()
            .replace(
                "[reader]",
                "[writer]\ndocument_max_bytes='192KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
            );
        std::fs::write(config, text).unwrap();
    }
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1",&"A".repeat(150_000))],[doc("b","r1",&"B".repeat(150_000))]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"child","members":["usr:u"]},{"id":"group","members":["grp:child"]}]}]}),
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
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let receipt = publish(&commit);
    assert!(receipt["publication_id"].is_string(), "{receipt}");
    assert_eq!(resolved(&commit, &read.id).await, (true, false));
    let batch = rows(&worker).await;
    let a = row_readers(&batch, "a");
    assert!(!a.is_empty());
    assert_eq!(row_readers(&batch, "b"), a);
}

/// The configuration of `configs` with an envelope and a group of `limit`.
fn equal_limits(configs: &[&PathBuf], limit: &str) {
    for config in configs {
        let text = std::fs::read_to_string(config).unwrap().replace(
            "[reader]",
            &format!(
                "[writer]\ndocument_max_bytes='8KiB'\n[writer.commit]\ngroup_max_bytes='{limit}'\n[reader]"
            ),
        );
        std::fs::write(config, text).unwrap();
    }
}

/// Cursors count: with an envelope and a group of 256 KiB and connector cursors
/// of 16,000 bytes, two roots that fit a part, start cursor and all, apart and
/// not together are two parts, which carry no end cursor; the envelope that
/// ends the read carries both cursors and no root. Each is within the bound as
/// it encodes, and the read is published in one publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_read_with_long_cursors_is_split_as_it_encodes_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    equal_limits(&[&worker, &commit], "256KiB");
    let readers =
        |tag: &str| -> Vec<String> { (0..1500).map(|n| format!("grp:{tag}-{n:04}")).collect() };
    // A read that leaves a long cursor, from which the next one starts.
    input(
        &root,
        json!({"epoch":"x".repeat(15998),"permissions":[[{"id":"a","revision":"p2","readers":readers("x")}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let before = permission_envelopes(&worker).await.len();
    input(
        &root,
        json!({"epoch":"y".repeat(15998),"permissions":[
            [{"id":"a","revision":"p3","readers":readers("a")}],
            [{"id":"b","revision":"p3","readers":readers("b")}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts: Vec<_> = permission_envelopes(&worker).await.split_off(before);
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (1, false, false), (0, true, true)]
    );
    assert!(
        parts[0].cursor.end.is_empty()
            && parts[1].cursor.end.is_empty()
            && parts[2].cursor.end.len() >= 16000
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    for part in &parts {
        assert!(part.cursor.start.as_ref().unwrap().len() >= 16000);
        assert!(
            write_contract(part).len() as u64 <= loaded.config.writer.envelope_max_bytes().as_u64()
        );
    }
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a").len(), 1500);
    assert_eq!(row_readers(&batch, "b").len(), 1500);
}

/// The requests of `rounds` commits of `commit` that write to storage, before the
/// first publication.
fn observed_writes(commit: &Path, rounds: usize) -> Vec<String> {
    let (proxied, requests, _proxy) = observed(commit);
    for _ in 0..rounds {
        let receipt = publish(&proxied);
        assert!(receipt["publication_id"].is_null(), "{receipt}");
    }
    let mut writes = requests.lock().unwrap().clone();
    writes.retain(|request| writes_storage(request));
    writes
}

/// The configuration `commit` behind an observer between the committer and its
/// storage, and the requests that the observer sees.
fn observed(
    commit: &Path,
) -> (
    PathBuf,
    std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    super::corrections::ProxyGuard,
) {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let requests = Arc::new(Mutex::new(Vec::new()));
    let seen = requests.clone();
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, _, after| {
        let line = request.lines().next().unwrap_or_default();
        if !after {
            seen.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let (proxy, guard) = super::corrections::proxy_at_boundary(
        endpoint.clone(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    (super::corrections::proxied(commit, &proxy), requests, guard)
}

/// Before the first content, permissions envelopes wait for rows to be checked
/// against: a commit with nothing else to do writes nothing to storage, however
/// often it runs. One that is to be rejected, over the bytes of the
/// committer's group, is judged with the others: its rejection is published
/// once, and the commits after it write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_only_waiting_permissions_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    let waiting = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    assert_eq!(
        resolved(&commit, &waiting.id).await,
        (false, false),
        "it waits"
    );

    // A newer read, 270 KB under the worker's bounds, over the committer's 256 KiB.
    let readers: Vec<String> = (0..3300).map(|n| format!("grp:wide-{n:04}")).collect();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"b","revision":"p1","readers":readers}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let over = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    equal_limits(&[&commit], "256KiB");
    publish(&commit);
    assert!(
        resolved(&commit, &over.id).await.1,
        "its rejection is published"
    );
    let writes = observed_writes(&commit, 2);
    assert!(
        writes.is_empty(),
        "a commit after the rejection wrote {writes:?}"
    );

    // A read that replaces it waits too, beside a members snapshot that is
    // over the age of an envelope: the snapshot is rejected in the same commit.
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p2","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
        object_store::ObjectStore::list(store.as_ref(), Some(&ns.join("envelopes"))),
    )
    .await
    .unwrap();
    let mut members = None;
    for object in listed {
        let mut envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if envelope.kind == SyncKind::Members && envelope.source_id == "incremental" {
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&object.location, write_contract(&envelope).into())
                .await
                .unwrap();
            members = Some(envelope.envelope_id);
        }
    }
    let members = members.expect("a members envelope");
    publish(&commit);
    assert!(
        resolved(&commit, &members).await.1,
        "the old snapshot is rejected"
    );
    let writes = observed_writes(&commit, 2);
    assert!(
        writes.is_empty(),
        "a commit after the rejections wrote {writes:?}"
    );
}

/// Waiting permissions keep no other kind from being committed before the
/// first content: a valid members snapshot behind them is applied, its input
/// in the identity the head serves. (Before the first content no manifest
/// records it as applied: it stays pending, as on main.)
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_members_behind_waiting_permissions_are_applied_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    assert!(
        !identity_inputs_of(&commit)
            .await
            .contains(&"incremental".to_owned())
    );
    publish(&commit);
    assert!(
        identity_inputs_of(&commit)
            .await
            .contains(&"incremental".to_owned()),
        "the snapshot is applied"
    );
}

/// Before the first content a members snapshot stays pending, so a commit
/// takes all that wait, whatever a group holds: the newest is served, and the
/// commits after it write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_bounded_member_groups_reach_the_newest_snapshot_before_first_content_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    one_row_groups(&commit);
    for (epoch, id) in [(1, "old"), (2, "new")] {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[{"id":id,"email":format!("{id}@example.test"),
                "email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "members"]);
    }
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let mut snapshots: Vec<_> = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.kind == SyncKind::Members)
        .collect();
    snapshots.sort_by_key(|e| e.sequence);
    assert_eq!(snapshots.len(), 2);
    let mut served = Vec::new();
    for _ in 0..3 {
        let receipt = publish(&commit);
        assert!(receipt["publication_id"].is_null());
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
            fyrr_reader::storage::artifact(
                &loaded.config,
                store.as_ref(),
                &ns,
                &head.incarnation,
                &head.identity,
            )
            .await
            .unwrap();
        let input = identity
            .inputs
            .iter()
            .flatten()
            .find(|i| i.id == "incremental")
            .unwrap();
        let snapshot = snapshots
            .iter()
            .position(|e| e.created_at == input.read_at)
            .unwrap();
        served.push(snapshot + 1);
    }
    assert_eq!(
        served.last(),
        Some(&2),
        "snapshots served after three commits: {served:?}"
    );
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
}

/// A waiting members snapshot keeps no content from being committed before the
/// first content: deletes alone are published in the first commit, which
/// applies the snapshot too.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_behind_a_waiting_members_snapshot_are_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "content":[[{"id":"gone","delete":true,"revision":"r1"}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "members"],
    );
    let receipt = publish(&commit);
    assert_eq!(
        receipt["envelope_ids"].as_array().map(Vec::len),
        Some(2),
        "{receipt}"
    );
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
}

/// The groups of one row, and envelopes of one, that the cases here commit with.
fn one_row_groups(commit: &Path) {
    let config = std::fs::read_to_string(commit)
        .unwrap()
        .replace("[reader]", "# fyrr-test-group-rows = 1\n[reader]");
    std::fs::write(commit, config).unwrap();
}

/// Adds `id`, a source as `incremental` is, to the worker's configuration.
fn add_source(worker: &Path, id: &str) {
    let config = std::fs::read_to_string(worker).unwrap();
    let source = config
        .split("[[sources]]")
        .find(|s| s.contains("id='incremental'"))
        .unwrap()
        .replace("id='incremental'", &format!("id='{id}'"));
    std::fs::write(worker, format!("{config}\n[[sources]]{source}")).unwrap();
}

/// Before the first content a commit reads each waiting envelope twice (idle
/// check and group), however many snapshots of however many sources wait, and
/// an idle one once: only the newest snapshot of a source is assembled, from
/// the group itself.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_waiting_members_snapshots_are_read_twice_per_commit_on_storage() {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    one_row_groups(&commit);
    let requests = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = requests.clone();
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, _, after| {
        if !after {
            let line = request.lines().next().unwrap_or_default();
            seen.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, guard) =
        super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let observed = commit.parent().unwrap().join("observed.toml");
    let config = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&observed, config.replace(&endpoint, &proxy)).unwrap();
    let counted = || {
        requests.lock().unwrap().clear();
        assert!(publish(&observed)["publication_id"].is_null());
        let seen = requests.lock().unwrap();
        let reads = seen
            .iter()
            .filter(|r| r.starts_with("GET ") && r.contains("/envelopes/") && r.contains(".json "))
            .count();
        let writes = seen
            .iter()
            .filter(|r| !r.starts_with("GET ") && !r.starts_with("HEAD "))
            .count();
        (reads, writes)
    };
    let (mut commits, mut idle) = (Vec::new(), Vec::new());
    let mut waiting = 0;
    for (epoch, source) in [
        (1, "incremental"),
        (2, "incremental"),
        (3, "second"),
        (4, "incremental"),
        (5, "second"),
        (6, "second"),
    ] {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[{"id":format!("u{epoch}"),
                "email":format!("u{epoch}@example.test"),"email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &[source, "--kind", "members"]);
        waiting += 1;
        let (reads, writes) = counted();
        assert!(writes > 0, "snapshot {epoch} is served");
        commits.push((waiting, reads));
        idle.push((waiting, counted()));
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(guard);
    assert!(
        commits.iter().all(|(n, reads)| reads <= &(2 * n)),
        "(waiting, envelope GETs) per commit: {commits:?}"
    );
    assert!(
        idle.iter().all(|(n, seen)| *seen == (*n, 0)),
        "(waiting, (envelope GETs, writes)) per idle commit: {idle:?}"
    );
}

/// A snapshot whose parts are over the rows of a group is applied whole, in one
/// group.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_snapshot_over_two_groups_is_whole_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    one_row_groups(&commit);
    let parts = json!([
        {"last":false,"users":[{"id":"žofie","email":"zofie@example.test","email_verification":"verified_corporate","active":true}]},
        {"last":true,"users":[{"id":"new","email":"new@example.test","email_verification":"verified_corporate","active":true}]}]);
    input(&root, json!({"epoch":2,"members":parts}));
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let receipt = publish(&commit);
    assert_eq!(
        receipt["envelope_ids"].as_array().map(Vec::len),
        Some(2),
        "{receipt}"
    );
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
    // The same read again writes nothing: the published snapshot equals it.
    let read = json!({"epoch":3,"members":parts});
    input(&root, read);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
}

/// Before the first content a listing of another source, which finds no rows
/// to delete, keeps no content from being committed: deletes alone are
/// published, with the waiting members snapshots, and the listing after them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_behind_a_waiting_listing_are_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "list-only");
    input(
        &root,
        json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["list-only", "--kind", "reconcile", "--full"]);
    one_row_groups(&commit);
    for epoch in [1, 2] {
        input(
            &root,
            json!({"epoch":epoch,"members":[{"users":[{"id":format!("u{epoch}"),
                "email":format!("u{epoch}@example.test"),"email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "members"]);
    }
    input(
        &root,
        json!({"epoch":3,"content":[[{"id":"gone","delete":true,"revision":"r1"}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let receipt = publish(&commit);
    let pending = command(&commit, &["writer", "status"])["pending_envelopes"].clone();
    assert!(
        !receipt["publication_id"].is_null(),
        "pending={pending}: {receipt}"
    );
    assert_eq!(pending, 0);
}

/// The envelopes that wait at `config`, in sequence order.
async fn pending_envelopes(config: &Path) -> Vec<PreparedEnvelope> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let mut found = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap();
    found.sort_by_key(|e| e.sequence);
    found
}

/// A content read that finds nothing writes an envelope that publishes nothing:
/// before the first content it waits as permissions do. The newest members
/// snapshot is served beside both, the commits after write nothing, and the
/// first publication, of deletes alone, applies the empty envelope before them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_empty_content_and_permissions_keep_no_members_snapshot_back_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    one_row_groups(&commit);
    let user = |id: &str| {
        json!([{"users":[{"id":id,"email":format!("{id}@example.test"),
            "email_verification":"verified_corporate","active":true}]}])
    };
    let mut read = json!({"epoch":1,"members":user("old"),"content":[[]],
        "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]});
    input(&root, read.clone());
    worker_sync(
        &worker,
        &["incremental", "--kind", "members", "--kind", "permissions"],
    );
    assert!(publish(&commit)["publication_id"].is_null());
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    read["epoch"] = json!(2);
    read["members"] = user("new");
    input(&root, read);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let waiting = pending_envelopes(&commit).await;
    let newest = waiting
        .iter()
        .rfind(|e| e.kind == SyncKind::Members)
        .unwrap()
        .created_at;
    let empty = waiting
        .iter()
        .find(|e| matches!(&e.payload, EnvelopePayload::Content(p) if p.documents.is_empty()))
        .unwrap();
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut served = Vec::new();
    for _ in 0..3 {
        assert!(publish(&commit)["publication_id"].is_null());
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
            fyrr_reader::storage::artifact(
                &loaded.config,
                store.as_ref(),
                &ns,
                &head.incarnation,
                &head.identity,
            )
            .await
            .unwrap();
        served.push(
            identity
                .inputs
                .iter()
                .flatten()
                .any(|i| i.id == "incremental" && i.read_at == newest),
        );
    }
    assert_eq!(served, [true; 3], "the newest snapshot is served");
    let writes = observed_writes(&commit, 2);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    input(
        &root,
        json!({"epoch":3,"content":[[{"id":"gone","delete":true,"revision":"r1"}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let deletes = cursor_of(&worker, SyncKind::Content).await.last.unwrap();
    let receipt = publish(&commit);
    assert!(!receipt["publication_id"].is_null(), "{receipt}");
    for id in [&empty.envelope_id, &deletes.id] {
        assert_eq!(resolved(&commit, id).await, (true, false));
    }
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
    // The chain goes on from the deletes.
    input(
        &root,
        json!({"epoch":4,"content":[[doc("a","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        0
    );
}

/// Before the first content, envelopes over the age are rejected in the first
/// commit beside a content envelope that publishes nothing: a listing, and then
/// that envelope itself. The commits after write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_empty_content_keeps_no_rejection_back_before_first_content_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "list-only");
    input(
        &root,
        json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}],"content":[[]]}),
    );
    worker_sync(&worker, &["list-only", "--kind", "reconcile", "--full"]);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let waiting = pending_envelopes(&commit).await;
    for kind in [SyncKind::Reconcile, SyncKind::Content] {
        let aged = waiting.iter().find(|e| e.kind == kind).unwrap();
        expire(&commit, aged).await;
        publish(&commit);
        assert_eq!(
            resolved(&commit, &aged.envelope_id).await,
            (false, true),
            "{kind:?} over the age"
        );
        let writes = observed_writes(&commit, 2);
        assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
    }
}

/// Makes `envelope`, stored at `config`, older than the age of an envelope.
async fn expire(config: &Path, envelope: &PreparedEnvelope) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut aged = envelope.clone();
    aged.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", aged.envelope_id));
    store
        .put(&path, write_contract(&aged).into())
        .await
        .unwrap();
}

/// Before the first content an envelope of deletes over the rows of a group is
/// published, behind an empty envelope of its source or alone, beside another
/// source's empty envelope, and a listing over the age is rejected in the same
/// commit.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_over_group_rows_after_empty_content_are_published_on_storage() {
    for empty_source in ["second", "incremental"] {
        let (worker, commit, root) = fixture_host(768, false);
        drop_other_sources(&worker).await;
        add_source(&worker, "second");
        add_source(&worker, "list-only");
        one_row_groups(&commit);
        input(
            &root,
            json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}]}),
        );
        worker_sync(&worker, &["list-only", "--kind", "reconcile", "--full"]);
        input(&root, json!({"epoch":1,"content":[[]]}));
        worker_sync(&worker, &[empty_source, "--kind", "content"]);
        input(
            &root,
            json!({"epoch":2,"content":[[{"id":"g1","delete":true,"revision":"r1"},{"id":"g2","delete":true,"revision":"r1"}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let waiting = pending_envelopes(&commit).await;
        assert_eq!(waiting.len(), 3);
        let listing = waiting.iter().find(|e| e.kind == SyncKind::Reconcile);
        expire(&commit, listing.unwrap()).await;
        let receipt = publish(&commit);
        assert!(
            !receipt["publication_id"].is_null(),
            "empty content of {empty_source}: {receipt}"
        );
        for e in &waiting {
            let rejected = e.kind == SyncKind::Reconcile;
            assert_eq!(
                resolved(&commit, &e.envelope_id).await,
                (!rejected, rejected),
                "{:?} of {}",
                e.kind,
                e.source_id
            );
        }
    }
}

/// Before the first content, deletes are published in the first commit although
/// the envelopes before them, which publish nothing, leave them no room within
/// the bytes of a group: those are applied with them.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_after_empty_content_over_group_bytes_are_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    for (epoch, source) in [
        (1, "incremental"),
        (2, "second"),
        (3, "incremental"),
        (4, "incremental"),
        (5, "second"),
    ] {
        // Quarantined, with a non-ASCII ID: documents without text.
        let textless: Vec<_> = (0..100)
            .map(|n| json!({"id":format!("ž{epoch}-{n}"),"revision":"r1","texts":[""]}))
            .collect();
        input(&root, json!({"epoch":epoch,"content":[textless]}));
        worker_sync(&worker, &[source, "--kind", "content"]);
    }
    let deletes: Vec<_> = (0..150)
        .map(|n| json!({"id":format!("{n:0>500}"),"delete":true,"revision":"r1"}))
        .collect();
    input(&root, json!({"epoch":6,"content":[deletes]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let waiting = pending_envelopes(&commit).await;
    let sizes: Vec<_> = waiting.iter().map(|e| write_contract(e).len()).collect();
    assert!(
        sizes.len() == 6 && sizes.iter().sum::<usize>() > 200 * 1024,
        "{sizes:?}"
    );
    equal_limits(&[&commit], "200KiB");
    let receipt = publish(&commit);
    assert!(!receipt["publication_id"].is_null(), "{receipt}");
    for e in &waiting {
        assert_eq!(
            resolved(&commit, &e.envelope_id).await,
            (true, false),
            "{} of {}",
            e.sequence,
            e.source_id
        );
    }
}

/// A commit reads no rejection marker, the idle check before it included: the IDs
/// of the head tell what is rejected. Here empty content of three sources over
/// the age, one after the other.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_reads_no_rejection_marker_on_storage() {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    add_source(&worker, "second");
    add_source(&worker, "third");
    let reads = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen = reads.clone();
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, _, after| {
        let line = request.lines().next().unwrap_or_default();
        if !after && line.starts_with("GET ") && line.contains("/rejections/") {
            seen.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let stop = Arc::new(AtomicBool::new(false));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, guard) =
        super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let observed = commit.parent().unwrap().join("observed.toml");
    let config = std::fs::read_to_string(&commit).unwrap();
    std::fs::write(&observed, config.replace(&endpoint, &proxy)).unwrap();
    for (n, source) in ["incremental", "second", "third"].into_iter().enumerate() {
        input(&root, json!({"epoch":n + 1,"content":[[]]}));
        worker_sync(&worker, &[source, "--kind", "content"]);
        let waiting = pending_envelopes(&commit).await;
        expire(&commit, &waiting[0]).await;
        reads.lock().unwrap().clear();
        publish(&observed);
        assert_eq!(
            resolved(&commit, &waiting[0].envelope_id).await,
            (false, true)
        );
        assert_eq!(*reads.lock().unwrap(), [""; 0]);
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(guard);
}

/// Before the first content, waiting permissions and a members snapshot change
/// nothing a commit publishes once the identity is: the commits after the
/// first take no lease and write nothing, and the envelopes stay pending.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_waiting_permissions_and_members_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "permissions", "--kind", "members"],
    );
    publish(&commit);
    assert!(
        identity_inputs_of(&commit)
            .await
            .contains(&"incremental".to_owned()),
        "the snapshot is applied to the identity"
    );
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
}

/// A content envelope that only deletes waits behind the rejection of the
/// permissions of its source, before the first content: once the rejection is
/// published, the commits after it take no lease and write nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_only_waiting_deletes_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"content":[[{"id":"gone","delete":true,"revision":"r1"}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let readers: Vec<String> = (0..3300).map(|n| format!("grp:wide-{n:04}")).collect();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"b","revision":"p1","readers":readers}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let over = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    equal_limits(&[&commit], "256KiB");
    publish(&commit);
    assert!(
        resolved(&commit, &over.id).await.1,
        "the envelope over the bounds is rejected"
    );
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");

    // Older than an envelope may be, the deletes still wait for the read that
    // replaces the rejected one: nothing in a commit changes.
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
        object_store::ObjectStore::list(store.as_ref(), Some(&ns.join("envelopes"))),
    )
    .await
    .unwrap();
    for object in listed {
        let mut envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if envelope.kind == SyncKind::Content {
            envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
            store
                .put(&object.location, write_contract(&envelope).into())
                .await
                .unwrap();
        }
    }
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "a commit past the age wrote {writes:?}");
}

/// A complete listing waits for the first content, which it reconciles
/// against: commits write nothing after the first.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_with_only_a_waiting_listing_writes_nothing_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    publish(&commit);
    let writes = observed_writes(&commit, 3);
    assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
}

/// A content envelope that only deletes, beside waiting permissions and one
/// over the committer's 256 KiB group, before the first content: the envelope
/// over the bounds is rejected in the first commit. (The deletes then wait for
/// a read that replaces the rejected one, as a rejection of the permissions of
/// a source holds its content; without the rejection they are published with
/// the waiting permissions in the first commit.)
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_deletes_beside_waiting_permissions_keep_no_rejection_back_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "content":[[{"id":"gone","delete":true,"revision":"r1"}]],
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let readers: Vec<String> = (0..3300).map(|n| format!("grp:wide-{n:04}")).collect();
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"b","revision":"p1","readers":readers}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let over = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    equal_limits(&[&commit], "256KiB");
    publish(&commit);
    assert!(
        resolved(&commit, &over.id).await.1,
        "the envelope over the bounds is rejected"
    );
}

/// Waiting permissions are judged whatever else is chosen: before the first
/// content, beside a members snapshot over the committer's one-row group, a
/// permissions part of two roots, over it too, is rejected in the first
/// commit.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_waiting_permissions_are_judged_beside_an_oversized_snapshot_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,
            "permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]],
            "members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],"groups":[{"id":"group","members":["usr:u"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    let text = std::fs::read_to_string(&commit)
        .unwrap()
        .replace("[reader]", "# fyrr-test-group-rows = 1\n[reader]");
    std::fs::write(&commit, text).unwrap();
    publish(&commit);
    assert!(
        resolved(&commit, &read.id).await.1,
        "the read over the group is rejected in the first commit"
    );
}

/// The bound of an envelope is the committer's, inclusive, on the envelope as
/// it is put, and a root is judged when it is seen by the largest part of its
/// read: a `previous` and a sequence of the most digits. Two roots seen in one
/// batch, before any part of the read, each fit that bound exactly: the first
/// part has no `previous`, the second has one, and both are put and publish.
/// At one byte less the read is refused when the first root is seen, and
/// nothing is put.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_permission_envelope_of_exactly_the_bound_publishes_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    equal_limits(&[&worker, &commit], "1MiB");
    // Roots of the same size: the same revision, ids and readers of one length.
    let readers = |tag: &str| -> Vec<String> {
        (0..2500)
            .map(|n| format!("grp:exact-{tag}-{n:04}"))
            .collect()
    };
    let entry = |id: &str| json!({"id":id,"revision":"p2","readers":readers(id)});
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = |id: &str| ns.clone().join("envelopes").join(format!("{id}.json"));
    let cursor = ns
        .clone()
        .join("cursors")
        .join("incremental-permissions.json");
    // The parts of the read the cursor ends, oldest first, and the ending.
    let read = || async {
        let mut id = cursor_of(&worker, SyncKind::Permissions)
            .await
            .last
            .map(|last| last.id);
        let mut chain = Vec::new();
        while let Some(next) = id {
            let envelope: PreparedEnvelope =
                fyrr_reader::storage::read_contract(store.as_ref(), &path(&next))
                    .await
                    .unwrap();
            id = envelope.previous.clone();
            chain.push(envelope);
        }
        chain.reverse();
        chain
    };
    // The largest part of a read with one root: the part a first read puts,
    // with a `previous` and a sequence of the most digits.
    input(&root, json!({"epoch":2,"permissions":[[entry("a")]]}));
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let first = read().await;
    let mut largest = first[0].clone();
    largest.sequence = u64::MAX;
    largest.previous = Some(first[1].envelope_id.clone());
    let bound = write_contract(&largest).len();
    // The read is undone, and made again under bounds of that size.
    for envelope in &first {
        store.delete(&path(&envelope.envelope_id)).await.unwrap();
    }
    store.delete(&cursor).await.unwrap();
    let limit = |limit: usize| {
        for config in [&worker, &commit] {
            let text = std::fs::read_to_string(config).unwrap();
            let text = text
                .lines()
                .map(|line| {
                    if line.starts_with("group_max_bytes=") {
                        format!("group_max_bytes='{limit}B'")
                    } else {
                        line.to_owned()
                    }
                })
                .collect::<Vec<_>>()
                .join("\n");
            std::fs::write(config, text + "\n").unwrap();
        }
    };
    input(
        &root,
        json!({"epoch":3,"permissions":[[entry("a"), entry("b")]]}),
    );
    limit(bound - 1);
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "permissions"])
        .output()
        .unwrap();
    assert!(!refused.status.success(), "one byte less refuses the read");
    let said = String::from_utf8_lossy(&refused.stdout).into_owned()
        + &String::from_utf8_lossy(&refused.stderr);
    assert!(said.contains("permission_root_oversized"), "{said}");
    let listed: Vec<_> = futures::TryStreamExt::try_collect::<Vec<_>>(
        object_store::ObjectStore::list(store.as_ref(), Some(&ns.clone().join("envelopes"))),
    )
    .await
    .unwrap();
    for object in listed {
        let envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        assert!(
            envelope.source_id != "incremental" || envelope.kind != SyncKind::Permissions,
            "nothing of the refused read is put"
        );
    }
    limit(bound);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let parts = read().await;
    assert_eq!(
        part_shape(&parts),
        [(1, false, false), (1, false, false), (0, true, true)]
    );
    assert!(parts[0].previous.is_none() && parts[1].previous.is_some());
    for part in &parts {
        assert!(write_contract(part).len() <= bound);
    }
    published_in_one(&commit, &parts).await;
    let batch = rows(&worker).await;
    assert_eq!(row_readers(&batch, "a").len(), 2500);
    assert_eq!(row_readers(&batch, "b").len(), 2500);
}

/// A missing cursor is not an empty one: a source whose cursor is gone while
/// envelopes it chained wait, before the first publication, is blocked, its
/// content waits for the permission change, and `writer status` lists it; a
/// worker that starts meanwhile makes no new cursor. The supported recovery,
/// a purge and a fresh sync under a new source ID, publishes. After a
/// publication, a cursor that goes blocks its source in `writer status` with
/// nothing pending, a worker refuses it and writes nothing, and purging the
/// source ends the block.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_missing_cursor_blocks_its_source_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    initial(&root);
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursor = |source: &str| {
        ns.clone()
            .join("cursors")
            .join(format!("{source}-permissions.json"))
    };
    store.delete(&cursor("incremental")).await.unwrap();
    // The envelopes in the log, before any publication too.
    let logged = async || {
        use futures::TryStreamExt;
        let listed: Vec<_> = store
            .list(Some(&ns.clone().join("envelopes")))
            .try_collect()
            .await
            .unwrap();
        listed.len()
    };
    let blocked = |source: &str| {
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["blocked_sources"], json!([source]), "{status}");
    };
    blocked("incremental");
    // A worker refuses the source: it makes no new cursor and writes nothing,
    // and the source stays blocked.
    let refused = |source: &str| {
        let output = worker_command(&worker)
            .args(["writer", "sync", source, "--kind", "permissions"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let said = String::from_utf8_lossy(&output.stdout).into_owned()
            + &String::from_utf8_lossy(&output.stderr);
        assert!(said.contains("permission_cursor_lost"), "{said}");
    };
    let before = logged().await;
    refused("incremental");
    assert!(
        store.head(&cursor("incremental")).await.is_err(),
        "no cursor stands in for the lost one"
    );
    assert_eq!(logged().await, before);
    blocked("incremental");
    publish(&commit);
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert!(
        head.content.is_none(),
        "the content waits for its permissions"
    );
    // The recovery: purge the source and sync it afresh under a new ID.
    command(
        &commit,
        &["writer", "source", "purge", "incremental", "--confirm"],
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config).unwrap();
        assert!(text.contains("id='incremental'"));
        std::fs::write(config, text.replace("id='incremental'", "id='fresh'")).unwrap();
    }
    worker_sync(
        &worker,
        &["fresh", "--kind", "content", "--kind", "permissions"],
    );
    publish(&commit);
    assert!(!row_readers(&source_rows(&worker, "fresh").await, "a").is_empty());
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    // After a publication, with nothing pending.
    store.delete(&cursor("fresh")).await.unwrap();
    blocked("fresh");
    let before = logged().await;
    refused("fresh");
    assert!(
        store.head(&cursor("fresh")).await.is_err(),
        "no cursor is made"
    );
    assert_eq!(logged().await, before);
    // Purging the source ends the block.
    command(
        &commit,
        &["writer", "source", "purge", "fresh", "--confirm"],
    );
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// A new cursor follows every lease generation of the log: after the cursor of
/// a source whose read was rejected is gone, with no chain left to confirm, a
/// read again takes a generation above the old one, so its envelopes are never
/// those of the old chain, and is put.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_new_cursor_follows_the_lease_generations_of_the_log_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    input(
        &root,
        json!({"epoch":1,"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]},{"id":"b","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let old = cursor_of(&worker, SyncKind::Permissions).await;
    let old_generation = old.lease.as_ref().unwrap().epoch;
    let text = std::fs::read_to_string(&commit)
        .unwrap()
        .replace("[reader]", "# fyrr-test-group-rows = 1\n[reader]");
    std::fs::write(&commit, text).unwrap();
    publish(&commit);
    let old_last = old.last.unwrap();
    assert!(
        resolved(&commit, &old_last.id).await.1,
        "the read is rejected"
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-permissions.json"))
        .await
        .unwrap();
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let new = cursor_of(&worker, SyncKind::Permissions).await;
    assert!(
        new.lease.as_ref().unwrap().epoch > old_generation,
        "{} after {old_generation}",
        new.lease.as_ref().unwrap().epoch
    );
    let new_last = new.last.unwrap();
    assert!(new_last.sequence > old_last.sequence);
    let waiting = pending_envelopes(&commit).await;
    assert!(waiting.iter().any(|e| e.envelope_id == new_last.id));
}

/// A copy has no chain and nothing applied: its sources read again from the start.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_copy_clears_the_chain_of_the_cursors_on_storage() {
    let (worker, commit, root) = fixture();
    // A namespace with identity inputs, which members make, is not copied.
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]],"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    publish(&commit);
    assert!(
        cursor_of(&worker, SyncKind::Permissions)
            .await
            .last
            .is_some()
    );
    assert!(!publication(&commit).await.1.chains.is_empty());
    let to = super::namespace_copy::elsewhere(&worker, "chain-copy", None);
    super::namespace_copy::copied(&worker, &to);
    let copied = cursor_of(&to, SyncKind::Permissions).await;
    assert!(copied.last.is_none() && copied.cursor.is_none());
    assert!(copied.sequence > 0, "the numeric sequence is kept");
    assert!(publication(&to).await.1.chains.is_empty());
    let _ = root;
}

/// The cursor of the `incremental` source's `kind`, changed by `change` and
/// written back as it was before a worker held it.
async fn change_cursor(
    config: &Path,
    kind: SyncKind,
    change: impl FnOnce(&mut fyrr_core::connector::CursorState),
) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("cursors")
        .join(format!("incremental-{}.json", kind.as_str()));
    let mut state = cursor_of(config, kind).await;
    change(&mut state);
    store
        .put(&path, write_contract(&state).into())
        .await
        .unwrap();
}

/// `id` as old as `days`.
async fn age(config: &Path, id: &str, days: i64) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let (path, mut envelope) = envelopes(config)
        .await
        .into_iter()
        .find(|(_, e)| e.envelope_id == id)
        .unwrap();
    envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(days);
    store
        .put(&path, write_contract(&envelope).into())
        .await
        .unwrap();
}

/// A source whose chain is broken holds its content too: a revision does not
/// publish with rights that a missing link may have revoked, and it does once
/// the chain is whole.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_broken_chain_holds_the_content_of_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let links = permission_envelopes(&worker).await;
    let [.., first, _second] = &links[..] else {
        unreachable!()
    };
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .clone()
        .join("envelopes")
        .join(format!("{}.json", first.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    input(
        &root,
        json!({"epoch":4,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .iter()
            .all(|r| r == Some("r1")),
        "the content waits for the chain"
    );
    assert!(!row_readers(&batch, "a").is_empty());

    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r2"
    );
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());
}

/// Cleanup keeps what the committer walks: the chain the cursor held when
/// cleanup read it, and an envelope confirmed after that. An envelope off the
/// chain, of an older lease generation, goes.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_cleanup_keeps_the_chain_and_what_a_cursor_confirmed_after_it_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for (epoch, id) in [(2, "a"), (3, "b")] {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":id,"revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    }
    let links = permission_envelopes(&worker).await;
    let [.., first, second] = &links[..] else {
        unreachable!()
    };
    let cursor = cursor_of(&worker, SyncKind::Permissions).await;
    assert!(second.lease_generation >= cursor.lease.as_ref().unwrap().epoch);
    // The cursor as cleanup read it, before the worker confirmed the second.
    let held = first.clone();
    change_cursor(&worker, SyncKind::Permissions, |state| {
        state.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: held.sequence,
            id: held.envelope_id.clone(),
        });
    })
    .await;
    let dead = put_permission_envelope(&worker, cursor.sequence + 5, None, 1, &[("b", "p7")]).await;
    for id in [&first.envelope_id, &second.envelope_id, &dead.envelope_id] {
        age(&worker, id, 4).await;
    }
    command(&commit, &["writer", "maintain"]);
    let left: Vec<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e.envelope_id)
        .collect();
    assert!(
        left.contains(&first.envelope_id),
        "on the walk of the cursor"
    );
    assert!(
        left.contains(&second.envelope_id),
        "of the lease generation of the cursor"
    );
    assert!(
        !left.contains(&dead.envelope_id),
        "off the chain, of an older generation"
    );
}

/// A source with content pending is checked against its cursor before its first
/// permissions envelope is applied too: the revoke that its cursor confirmed is
/// not there, and the content does not publish with the rights it may have revoked.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_confirmed_revoke_before_any_envelope_was_applied_on_storage()
 {
    let (worker, commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]],
            "permissions":[[{"id":"a","revision":"p1","readers":[]}]]}),
    );
    worker_sync(
        &worker,
        &["incremental", "--kind", "content", "--kind", "permissions"],
    );
    let revoke = permission_envelopes(&worker).await.pop().unwrap();
    assert!(
        publication(&commit)
            .await
            .1
            .chains
            .get("incremental")
            .is_none_or(|kinds| !kinds.contains_key(&SyncKind::Permissions))
    );
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", revoke.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    publish(&commit);
    assert!(
        source_roots(&worker, "incremental").await.is_empty(),
        "the content waits for the revoke its cursor confirmed"
    );
    // What waits behind a chain with no tail is not pending work: status says what
    // the committer does.
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        command(&commit, &["writer", "status"])["pending_envelopes"],
        fyrr_writer::commit::pending(&loaded.config, &head)
            .await
            .unwrap()
            .len()
    );
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
}

/// A source whose chain is broken holds its listings too: a listing that does
/// not name a document does not delete it, and does once the chain is whole.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_broken_chain_holds_the_listings_of_its_source_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for (epoch, id) in [(2, "a"), (3, "b")] {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":id,"revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    }
    let first = permission_envelopes(&worker)
        .await
        .into_iter()
        .rev()
        .nth(1)
        .unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", first.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    input(
        &root,
        json!({"epoch":4,"listing":[{"last":true,"complete":true,"roots":[]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile", "--full"]);
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    assert!(source_roots(&worker, "incremental").await.is_empty());
}

/// An envelope that is refused contributes nothing: a permission read whose row
/// is over the bytes of a group is rejected before its container grants or rows
/// are prepared, so the commit publishes none of its ACL, and goes on.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_refused_permission_envelope_publishes_none_of_its_grants_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    small_groups(&[&commit]);
    // Readers that, as the row of `a` states them, are over the bytes of a group.
    let readers = many_readers();
    input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p2","readers":readers}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = permission_envelopes(&worker).await.pop().unwrap();
    let before = publication(&commit).await.0.identity;
    publish(&commit);
    assert!(
        resolved(&commit, &read.envelope_id).await.1,
        "refused with a marker"
    );
    let (head, _) = publication(&commit).await;
    assert_eq!(
        head.identity, before,
        "none of its container grants was published"
    );
    assert!(!row_readers(&rows(&worker).await, "a").is_empty());
    // The commit goes on: another source publishes.
    std::fs::write(root.join("sources/0.txt"), "fixture document 6").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 6"
    );
}

/// Content waits for a source whose chain has a tail that is not there, even
/// when no permissions envelope of it is pending: the cursor holds an envelope
/// that is not yet visible, and a revision does not publish with its rights.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_chain_whose_tail_is_missing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let tail = permission_envelopes(&worker).await.pop().unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", tail.envelope_id));
    let kept = store.get(&path).await.unwrap().bytes().await.unwrap();
    store.delete(&path).await.unwrap();
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .iter()
            .all(|r| r == Some("r1")),
        "the content waits for the tail"
    );
    store.put(&path, kept.into()).await.unwrap();
    publish(&commit);
    let batch = rows(&worker).await;
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&batch, "source_revision")
            .unwrap()
            .value(row),
        "r2"
    );
    assert!(row_readers(&batch, "a").is_empty());
}

/// The same on the first publication, which has no dataset to check before the
/// envelopes are prepared: the refused permissions envelope contributes none of
/// its container grants, and the commit goes on without it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_permission_envelope_refused_in_the_first_publication_publishes_no_grant_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    small_groups(&[&commit]);
    let readers = many_readers();
    input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p2","readers":readers}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    // The first round publishes the rejection alone; the next, the rest.
    publish(&commit);
    publish(&commit);
    assert!(resolved(&commit, &read.id).await.1, "refused with a marker");
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(&commit).await.0;
    let identity: fyrr_core::identity::IdentityArtifact = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{ns}/{}", head.identity.object)),
    )
    .await
    .unwrap();
    assert!(
        !identity
            .inputs
            .iter()
            .flatten()
            .any(|input| input.id == "permissions:incremental"),
        "none of its container grants was published"
    );
    // The commit went on: the other sources are published, and the content of
    // this one waits for a read that replaces the refused one.
    assert!(!source_roots(&worker, "allowed").await.is_empty());
}

/// A cursor that lost its `last` while the manifest has a chain holds the
/// content of its source, and does not open it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_cursor_that_lost_its_chain_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let kept = cursor_of(&worker, SyncKind::Permissions).await.last;
    assert!(kept.is_some());
    change_cursor(&worker, SyncKind::Permissions, |state| state.last = None).await;
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let revision = |batch: &arrow_array::RecordBatch| {
        let row = roots(batch).iter().position(|id| id == "a").unwrap();
        fyrr_writer::apply::strings(batch, "source_revision")
            .unwrap()
            .value(row)
            .to_owned()
    };
    assert_eq!(revision(&rows(&worker).await), "r1", "the content waits");
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
    change_cursor(&worker, SyncKind::Permissions, |state| state.last = kept).await;
    publish(&commit);
    assert_eq!(revision(&rows(&worker).await), "r2");
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// The envelopes of the sources other than `incremental` are removed from the
/// log of a namespace that has no publication, which leaves it one source.
async fn drop_other_sources(config: &Path) {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let listed: Vec<_> = store
        .list(Some(&ns.clone().join("envelopes")))
        .try_collect()
        .await
        .unwrap();
    for object in listed {
        let envelope: PreparedEnvelope =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if envelope.source_id != "incremental" {
            store.delete(&object.location).await.unwrap();
        }
    }
    // The cursors that confirmed them go too: their chains are whole, and empty.
    for source in ["allowed", "denied"] {
        for kind in ["content", "permissions", "members", "reconcile"] {
            let path = ns
                .clone()
                .join("cursors")
                .join(format!("{source}-{kind}.json"));
            let _ = store.delete(&path).await;
        }
    }
}

/// The identity inputs of the head of a namespace, whether or not it has a publication.
async fn identity_inputs_of(config: &Path) -> Vec<String> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let identity: fyrr_core::identity::IdentityArtifact = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{ns}/{}", head.identity.object)),
    )
    .await
    .unwrap();
    identity
        .inputs
        .into_iter()
        .flatten()
        .map(|input| input.id)
        .collect()
}

/// Readers that, as the row of `a` states them, are over the bytes of a group.
pub(super) fn many_readers() -> Vec<String> {
    (0..4000).map(|n| format!("grp:reader-{n:05}")).collect()
}

/// The configuration that makes `many_readers` a row over the bytes of a group,
/// for the committer: the worker, under the default bounds, writes the envelope
/// that the committer refuses, as one prepared under larger bounds.
pub(super) fn small_groups(configs: &[&PathBuf]) {
    for config in configs {
        let text = std::fs::read_to_string(config).unwrap().replace(
            "[reader]",
            "[writer]\ndocument_max_bytes='64KiB'\n[writer.commit]\ngroup_max_bytes='256KiB'\n[reader]",
        );
        std::fs::write(config, text).unwrap();
    }
}

/// A source alone in a namespace without a publication: the permissions envelope
/// of its first read is refused, and a valid replacement still lets the first
/// publication happen, with the content that waited for it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_valid_replacement_lets_the_first_publication_of_a_lone_source_happen_on_storage()
 {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    initial(&root);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    small_groups(&[&commit]);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":many_readers()}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let refused = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    publish(&commit);
    publish(&commit);
    assert!(resolved(&commit, &refused.id).await.1);
    assert!(
        fyrr_reader::storage::optional_head(&fyrr_core::config::load(&commit).unwrap().config)
            .await
            .unwrap()
            .unwrap()
            .content
            .is_none(),
        "the content waits for a replacement"
    );
    input(
        &root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p3","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    publish(&commit);
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty());
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}

/// Permissions that arrive before the first content have no rows to be checked
/// against: their container grants are not published, and are not once the
/// envelope is refused at the first publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_container_grant_before_the_first_content_is_not_published_on_storage() {
    let (worker, commit, root) = fixture_host(768, false);
    drop_other_sources(&worker).await;
    initial(&root);
    small_groups(&[&commit]);
    input(
        &root,
        json!({"epoch":2,
            "permissions":[[{"id":"a","revision":"p2","readers":many_readers()}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = cursor_of(&worker, SyncKind::Permissions)
        .await
        .last
        .unwrap();
    publish(&commit);
    assert!(
        !identity_inputs_of(&commit)
            .await
            .contains(&"permissions:incremental".to_owned()),
        "no grant before there are rows to check"
    );
    // The content arrives, and the envelope is refused when its rows are written.
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r1","fixture document 0")]],
            "permissions":[[{"id":"a","revision":"p2","readers":many_readers()}]],
            "container_grants":[[{"container_id":"folder","container_kind":"folder","permission_revision":"c1","readers":["grp:group"]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    publish(&commit);
    assert!(resolved(&commit, &read.id).await.1, "refused with a marker");
    assert!(
        !identity_inputs_of(&commit)
            .await
            .contains(&"permissions:incremental".to_owned())
    );
}

/// The rejection marker of `envelope`, as a committer writes it.
async fn put_marker(config: &Path, envelope: &PreparedEnvelope) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let marker = fyrr_core::envelope::RejectionMarker {
        schema_version: fyrr_core::envelope::ENVELOPE_CONTRACT_VERSION,
        envelope_id: envelope.envelope_id.clone(),
        source_id: envelope.source_id.clone(),
        kind: envelope.kind,
        sequence: envelope.sequence,
        rejection_generation: envelope.rejection_generation,
        start_cursor: envelope.cursor.start.clone(),
        reason: "authorization_rewind_required".into(),
    };
    store
        .put(
            &ns.join("rejections")
                .join(format!("{}.json", envelope.envelope_id)),
            write_contract(&marker).into(),
        )
        .await
        .unwrap();
}

/// Every link that a cursor confirmed is taken once or waits, and the watermarks
/// tell which: what is at or below one was applied by the publication that first
/// had it there, and by no other, or the head names that it was refused; nothing
/// above it was, and no commit is to take anything below. What a retired source
/// left is refused, named or not.
async fn assert_prefixes(config: &Path) {
    use futures::TryStreamExt;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = fyrr_reader::storage::optional_head(&loaded.config)
        .await
        .unwrap()
        .unwrap();
    let served = fyrr_writer::commit::taken(&loaded.config, &head)
        .await
        .unwrap();
    let waiting: BTreeSet<_> = fyrr_writer::commit::pending(&loaded.config, &head)
        .await
        .unwrap()
        .into_iter()
        .map(|e| e.envelope_id)
        .collect();
    // The oldest first.
    let mut manifests: Vec<_> = fyrr_reader::storage::manifest_chain(
        store.clone(),
        ns.clone(),
        head.content.as_ref().map(|p| p.manifest.clone()),
    )
    .try_collect()
    .await
    .unwrap();
    manifests.reverse();
    // At most two open rejections of a chain, with a position each.
    let mut open = std::collections::BTreeMap::new();
    for id in &served.open_rejections {
        let at = fyrr_core::envelope::chain_position(id).unwrap();
        *open.entry((at.source_id, at.kind)).or_insert(0) += 1;
    }
    assert!(open.values().all(|count| *count <= 2), "{open:?}");
    let policy: std::sync::Arc<fyrr_core::publication::PolicyArtifact> =
        fyrr_reader::storage::artifact(
            &loaded.config,
            store.as_ref(),
            &ns,
            &head.incarnation,
            &head.policy,
        )
        .await
        .unwrap();
    let cursors: Vec<_> = store
        .list(Some(&ns.clone().join("cursors")))
        .try_collect()
        .await
        .unwrap();
    for object in cursors {
        let cursor: fyrr_core::connector::CursorState =
            fyrr_reader::storage::read_contract(store.as_ref(), &object.location)
                .await
                .unwrap();
        if policy.retired_sources.contains_key(&cursor.source_id) {
            continue;
        }
        let mut next = cursor.last.clone().map(|last| last.id);
        let mut above = true;
        while let Some(id) = next.take() {
            let at = fyrr_core::envelope::chain_position(&id).unwrap();
            assert_eq!(
                (at.source_id, at.kind),
                (cursor.source_id.as_str(), cursor.kind)
            );
            let taken = served.contains(&id);
            assert!(taken || above, "{id} waits below one that is taken");
            above = !taken;
            let first = manifests.iter().position(|manifest| {
                let end = manifest.chains.get(at.source_id);
                end.and_then(|kinds| kinds.get(&at.kind))
                    .is_some_and(|end| at.sequence <= end.sequence)
            });
            let applied: Vec<_> = (0..manifests.len())
                .filter(|n| manifests[*n].envelope_ids.contains(&id))
                .collect();
            assert!(
                applied.is_empty() || applied == [first.unwrap()],
                "{id} is applied by {applied:?}, at the watermark of {first:?}"
            );
            assert_eq!(taken, !waiting.contains(&id), "{id} is taken, or waits");
            // The publication that took it, the head before the first one, names the
            // rejections of the chain that it left open, or a newer read it applied.
            let at_position = |id: &String| {
                let other = fyrr_core::envelope::chain_position(id)?;
                ((other.source_id, other.kind) == (at.source_id, at.kind))
                    .then_some((other.rejection_generation, other.sequence))
            };
            let here = (at.rejection_generation, at.sequence);
            let (open, newer): (&[String], &[String]) = match first {
                Some(n) => (&manifests[n].open_rejections, &manifests[n].envelope_ids),
                None => (&head.rejected_envelope_ids, &[]),
            };
            let open: Vec<_> = open.iter().filter_map(at_position).collect();
            let named = open.iter().any(|(generation, _)| *generation > here.0)
                || open.iter().min() <= Some(&here) && Some(&here) <= open.iter().max()
                || newer
                    .iter()
                    .filter_map(at_position)
                    .any(|other| other.0 > here.0);
            // What was taken before the kept history is not told.
            let cut = first == Some(0) && manifests[0].previous_publication_id.is_some();
            let marker = ns.clone().join("rejections").join(format!("{id}.json"));
            assert!(
                !taken || cut || !applied.is_empty() || named && store.head(&marker).await.is_ok(),
                "{id} is neither applied nor refused"
            );
            // Cleanup deletes the links that are taken, the oldest first.
            let path = ns.clone().join("envelopes").join(format!("{id}.json"));
            let link: PreparedEnvelope = match store.get(&path).await {
                Ok(object) => fyrr_core::parse_contract(&object.bytes().await.unwrap()).unwrap(),
                Err(object_store::Error::NotFound { .. }) if taken => break,
                Err(error) => panic!("{id}: {error}"),
            };
            next = link.previous;
        }
    }
}

/// Two content envelopes of `incremental` that wait before the first publication:
/// `first`, then one whose data file is gone, which a commit refuses.
async fn content_before_a_refused_one(
    worker: &Path,
    root: &Path,
    first: Value,
) -> [PreparedEnvelope; 2] {
    let second = json!([doc("c", "r1", "fixture document 2")]);
    for (epoch, page) in [(1, first), (2, second)] {
        input(root, json!({"epoch":epoch,"content":[page]}));
        worker_sync(worker, &["incremental", "--kind", "content"]);
    }
    let mut waiting = pending_envelopes(worker).await;
    waiting.retain(|e| e.source_id == "incremental" && e.kind == SyncKind::Content);
    let [older, refused] = waiting.try_into().unwrap();
    assert_eq!(refused.previous.as_ref(), Some(&older.envelope_id));
    let EnvelopePayload::Content(payload) = &refused.payload else {
        unreachable!()
    };
    let loaded = fyrr_core::config::load(worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&object_store::path::Path::from(format!(
            "{ns}/dataset.lance/{}",
            payload.fragments[0].files[0].path
        )))
        .await
        .unwrap();
    [older, refused]
}

/// A permissions read of `incremental` that the committer refuses: the content
/// of the source then waits for a replacement.
fn refused_permissions(worker: &Path, commit: &PathBuf, root: &Path) {
    small_groups(&[commit]);
    input(
        root,
        json!({"epoch":3,"permissions":[[{"id":"a","revision":"p1","readers":many_readers()}]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "permissions"]);
}

/// The replacement of that read, and what it lets publish.
fn replaced_permissions(worker: &Path, commit: &Path, root: &Path) {
    input(
        root,
        json!({"epoch":6,"permissions":[[{"id":"a","revision":"p2","readers":["grp:group"]}]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "permissions"]);
    publish(commit);
}

/// The first publication is of other sources: a permissions read of this one is
/// refused in it, which holds back its content, and none of that is refused past
/// the one that waits, also when a commit died before its head. The replacement
/// publishes the content, and the refused one is rejected then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_first_publication_refuses_no_content_past_one_it_holds_back_on_storage() {
    for killed in [false, true] {
        let (worker, commit, root) = fixture_host(768, false);
        let first = json!([
            doc("a", "r1", "fixture document 0"),
            doc("b", "r1", "fixture document 1")
        ]);
        let [held, refused] = content_before_a_refused_one(&worker, &root, first).await;
        refused_permissions(&worker, &commit, &root);
        if killed {
            killed_commit(&commit, "/publications/").await;
            assert_prefixes(&commit).await;
        }
        publish(&commit);
        assert!(!source_roots(&worker, "allowed").await.is_empty());
        assert!(source_roots(&worker, "incremental").await.is_empty());
        assert_prefixes(&commit).await;
        for e in [&held, &refused] {
            assert_eq!(resolved(&commit, &e.envelope_id).await, (false, false));
        }
        replaced_permissions(&worker, &commit, &root);
        assert_eq!(resolved(&commit, &held.envelope_id).await, (true, false));
        assert_eq!(resolved(&commit, &refused.envelope_id).await, (false, true));
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
        assert_prefixes(&commit).await;
    }
}

/// Content that a commit holds back is no work: while the authorization of its
/// source is refused, or cannot be read, a tick takes no lease and writes nothing,
/// whether the content is valid or one that would be refused. Content of another
/// source and the members of this one are published meanwhile, and the next commit
/// after the authorization is there takes what was held back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_tick_with_only_held_back_content_writes_nothing_on_storage() {
    for (unread, valid) in [(false, true), (false, false), (true, true), (true, false)] {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        let readers = if unread {
            vec!["grp:group".to_owned()]
        } else {
            small_groups(&[&commit]);
            many_readers()
        };
        input(
            &root,
            json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":readers}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let read = permission_envelopes(&worker).await.pop().unwrap();
        let path = ns
            .clone()
            .join("envelopes")
            .join(format!("{}.json", read.envelope_id));
        let stored = store.get(&path).await.unwrap().bytes().await.unwrap();
        if unread {
            store.delete(&path).await.unwrap();
        } else {
            publish(&commit);
            assert_eq!(resolved(&commit, &read.envelope_id).await, (false, true));
        }
        let (proxied, requests, _proxy) = observed(&commit);
        let tick = || {
            requests.lock().unwrap().clear();
            publish(&proxied);
            let requests = requests.lock().unwrap();
            let writes: Vec<_> = requests.iter().filter(|r| writes_storage(r)).collect();
            assert!(writes.is_empty(), "an idle commit wrote {writes:?}");
        };
        input(
            &root,
            json!({"epoch":3,"content":[[doc("c","r1","fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let held = newest_content(&worker).await;
        if !valid {
            let EnvelopePayload::Content(payload) = &held.payload else {
                unreachable!()
            };
            store
                .delete(&object_store::path::Path::from(format!(
                    "{ns}/dataset.lance/{}",
                    payload.fragments[0].files[0].path
                )))
                .await
                .unwrap();
        }
        tick();
        std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
        worker_sync(&worker, &["allowed", "--kind", "content"]);
        let mut other = pending_envelopes(&worker).await;
        other.retain(|e| e.source_id == "allowed");
        publish(&commit);
        assert_eq!(
            resolved(&commit, &other[0].envelope_id).await,
            (true, false)
        );
        input(
            &root,
            json!({"epoch":4,"members":[{"users":[{"id":"v","email":"other@example.test","email_verification":"verified_corporate","active":true}]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "members"]);
        let members = cursor_of(&worker, SyncKind::Members).await.last.unwrap();
        publish(&commit);
        assert_eq!(resolved(&commit, &members.id).await, (true, false));
        assert_eq!(resolved(&commit, &held.envelope_id).await, (false, false));
        tick();
        if unread {
            store.put(&path, stored.into()).await.unwrap();
            publish(&commit);
        } else {
            replaced_permissions(&worker, &commit, &root);
        }
        assert_eq!(resolved(&commit, &held.envelope_id).await, (valid, !valid));
        assert_prefixes(&commit).await;
    }
}

/// No read replaces a rejected one of a retired source, so nothing holds back its
/// content: the next commit rejects all that waits of it, before the first content
/// and after it, whether its permissions are refused in that commit or were before
/// the source was retired, and the tick after it writes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_commit_rejects_all_that_waits_of_a_retired_source_on_storage() {
    let authorized = ["permissions", "content"].as_slice();
    let others = ["members", "reconcile"].as_slice();
    for (published, alone, held_before, kinds) in [
        (false, false, false, authorized),
        (false, true, false, authorized),
        (false, true, true, authorized),
        (true, false, false, authorized),
        (true, false, true, authorized),
        (false, true, false, others),
        (true, false, false, others),
    ] {
        let (worker, commit, root) = fixture_host(768, false);
        if alone {
            drop_other_sources(&worker).await;
        }
        if published {
            publish(&commit);
        }
        if held_before {
            refused_permissions(&worker, &commit, &root);
            publish(&commit);
        }
        input(
            &root,
            json!({"epoch":4,"content":[[doc("a","r1","fixture document 0")]],"permissions":[[{"id":"a","revision":"p1","readers":["grp:group"]}]],"members":[{"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]}]}),
        );
        for kind in kinds.iter().filter(|k| !held_before || **k == "content") {
            worker_sync(&worker, &["incremental", "--kind", kind]);
        }
        let mut waiting = pending_envelopes(&worker).await;
        waiting.retain(|e| e.source_id == "incremental");
        assert!(!waiting.is_empty());
        let case = format!("{published} {alone} {held_before} {kinds:?}");
        if held_before {
            publish(&commit);
            let held = resolved(&commit, &waiting[0].envelope_id).await;
            assert_eq!(held, (false, false), "{case}");
        }
        command(&worker, &["writer", "source", "retire", "incremental"]);
        publish(&commit);
        for e in &waiting {
            let resolved = resolved(&commit, &e.envelope_id).await;
            assert_eq!(resolved, (false, true), "{case}: {:?}", e.kind);
        }
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(status["pending_envelopes"], 0, "{case}: {status}");
        assert_prefixes(&commit).await;
        let (proxied, requests, _proxy) = observed(&commit);
        publish(&proxied);
        let requests = requests.lock().unwrap();
        let writes: Vec<_> = requests.iter().filter(|r| writes_storage(r)).collect();
        assert!(writes.is_empty(), "{case}: an idle commit wrote {writes:?}");
    }
}

/// Before the first content an empty content read waits, and a refused one after
/// it is rejected: the empty one is rejected with it, the next link and those of
/// other sources are not, also by a commit after one that died between the
/// markers, and nothing is written again. The first publication, of another source
/// while the content of this one is held back, takes no link past one that waits,
/// and the source is read again from where the empty read started.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_refused_behind_empty_content_before_the_first_content_takes_it_along_on_storage()
 {
    for killed in [false, true] {
        let (worker, commit, root) = fixture_host(768, false);
        drop_other_sources(&worker).await;
        let [empty, refused] = content_before_a_refused_one(&worker, &root, json!([])).await;
        add_source(&worker, "second");
        input(&root, json!({"epoch":3,"content":[[]]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        worker_sync(&worker, &["second", "--kind", "content"]);
        let mut others = pending_envelopes(&worker).await;
        others.retain(|e| ![&empty.envelope_id, &refused.envelope_id].contains(&&e.envelope_id));
        assert_eq!(others.len(), 2, "the next link, and that of another source");
        if killed {
            killed_commit(&commit, "/rejections/").await;
            assert_prefixes(&commit).await;
            assert_eq!(
                resolved(&commit, &refused.envelope_id).await,
                (false, false)
            );
        }
        publish(&commit);
        assert_eq!(resolved(&commit, &refused.envelope_id).await, (false, true));
        assert_prefixes(&commit).await;
        assert_eq!(resolved(&commit, &empty.envelope_id).await, (false, true));
        for e in &others {
            assert_eq!(resolved(&commit, &e.envelope_id).await, (false, false));
        }
        let writes = observed_writes(&commit, 2);
        assert!(writes.is_empty(), "an idle commit wrote {writes:?}");

        refused_permissions(&worker, &commit, &root);
        input(
            &root,
            json!({"epoch":4,"content":[[doc("s","r1","fixture document 3")]]}),
        );
        worker_sync(&worker, &["second", "--kind", "content"]);
        publish(&commit);
        assert_eq!(source_roots(&worker, "second").await, ["s"]);
        assert_prefixes(&commit).await;

        input(
            &root,
            json!({"epoch":5,"content":[[doc("a","r1","fixture document 0")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        let replacement = envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .find(|e| e.kind == SyncKind::Content && e.rejection_generation == 1)
            .unwrap();
        assert_eq!(replacement.cursor.start, empty.cursor.start);
        replaced_permissions(&worker, &commit, &root);
        assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
        assert_prefixes(&commit).await;
    }
}

/// The reads of a source are committed oldest first, whatever their age: a
/// newer read that is over the age of an envelope never goes before the older
/// one. With a group of one row the older is published alone, then the newer
/// is rejected, and the replacement starts where it did. (A group that holds
/// both rejects the newer and drops the older with it.)
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_newer_read_rejected_for_its_age_never_goes_before_the_older_one_on_storage()
{
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for config in [&worker, &commit] {
        let text = std::fs::read_to_string(config)
            .unwrap()
            .replace("[reader]", "# fyrr-test-group-rows = 1\n[reader]");
        std::fs::write(config, text).unwrap();
    }
    for (epoch, id) in [(2, "a"), (3, "b")] {
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":id,"revision":"p2","readers":[]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    }
    let links = permission_envelopes(&worker).await;
    // A part and the envelope that ends each read.
    let [.., older, _, newer, _] = &links[..] else {
        unreachable!()
    };
    // The newer is over the age of an envelope; the older read goes first.
    age(&worker, &newer.envelope_id, 4).await;
    publish(&commit);
    publish(&commit);
    assert_eq!(resolved(&commit, &older.envelope_id).await, (true, false));
    assert_eq!(resolved(&commit, &newer.envelope_id).await, (false, true));
    assert_prefixes(&commit).await;
    input(
        &root,
        json!({"epoch":4,"permissions":[[{"id":"a","revision":"p3","readers":[]}],[{"id":"b","revision":"p3","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let replacement = permission_envelopes(&worker)
        .await
        .into_iter()
        .rev()
        .nth(1)
        .unwrap();
    assert_eq!(
        replacement.cursor.start, newer.cursor.start,
        "the replacement starts where the rejected read did"
    );
    publish(&commit);
    let batch = rows(&worker).await;
    assert!(row_readers(&batch, "a").is_empty() && row_readers(&batch, "b").is_empty());
}

/// A replacement is committed after the older content of its source, never
/// before it. The next commit applies the older revisions of `a` and `b` and
/// the first part of the replacement in the order they were read: the reader
/// serves the newest revision of `a`, and the chain names the replacement.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_replacement_is_committed_after_the_older_content_of_its_source_on_storage() {
    let (worker, commit, _root, older, parts) = pending_content_replacement(false, &["a"]).await;
    publish(&commit);
    let mut states = Vec::new();
    for envelope in older.iter().chain(&parts) {
        states.push(resolved(&commit, &envelope.envelope_id).await);
    }
    assert_eq!(
        revisions(&rows(&worker).await, "a"),
        ["r8", "r8"],
        "applied, rejected: {states:?}"
    );
    assert_eq!(states, [(true, false); 3]);
    assert_eq!(
        publication(&commit).await.1.chains["incremental"][&SyncKind::Content].id,
        parts[0].envelope_id
    );
}

/// The content of a source is ordered by its oldest pending envelope, not by a
/// replacement behind it: a fresh permissions read that revokes the readers of
/// `b` is published before the older revision of `b`, never after it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_permissions_read_precedes_the_older_content_beside_a_replacement_on_storage()
{
    let (worker, commit, root, older, parts) = pending_content_replacement(false, &["a"]).await;
    let known: BTreeSet<_> = permission_envelopes(&worker)
        .await
        .into_iter()
        .map(|e| e.envelope_id)
        .collect();
    input(
        &root,
        json!({"epoch":6,"permissions":[[{"id":"b","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read: Vec<_> = permission_envelopes(&worker)
        .await
        .into_iter()
        .filter(|e| !known.contains(&e.envelope_id))
        .collect();
    assert!(!read.is_empty());
    // Groups of two rows: the content takes more than one.
    let text = std::fs::read_to_string(&commit)
        .unwrap()
        .replace("group-rows = 3", "group-rows = 2");
    std::fs::write(&commit, text).unwrap();
    publish(&commit);
    let at = applied_by(&commit).await;
    let revoked = read.iter().map(|e| at[&e.envelope_id]).max().unwrap();
    let content: Vec<_> = older
        .iter()
        .chain(&parts)
        .map(|e| at[&e.envelope_id])
        .collect();
    assert!(
        content.iter().all(|c| *c > revoked),
        "publications: content {content:?}, the permissions read {revoked}"
    );
}

/// A pending listing is published before ordinary content beside a
/// replacement: of the content of its source, ordered by its oldest pending
/// envelope, and of another source.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_precedes_the_content_beside_a_replacement_on_storage() {
    listing_precedes_content(false, &["a"]).await;
}

/// A group takes no content past a pending envelope of another kind that goes
/// first: beside the parts of a replacement, which go first, the content of
/// another source still waits behind a pending listing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_precedes_the_content_of_another_source_beside_replacement_parts_on_storage()
 {
    listing_precedes_content(true, &["a", "b"]).await;
}

async fn listing_precedes_content(publish_older: bool, replaced: &[&str]) {
    let (worker, commit, root, _, _) = pending_content_replacement(publish_older, replaced).await;
    std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    input(
        &root,
        json!({"epoch":6,"listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "reconcile"]);
    let newest = async |source: &str, kind: SyncKind| {
        envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| e.source_id == source && e.kind == kind)
            .max_by_key(|e| e.sequence)
            .unwrap()
    };
    let other = newest("allowed", SyncKind::Content).await;
    let listing = newest("incremental", SyncKind::Reconcile).await;
    publish(&commit);
    let at = applied_by(&commit).await;
    let (other, listing) = (at[&other.envelope_id], at[&listing.envelope_id]);
    assert!(
        listing < other,
        "publications: the listing {listing}, content of another source {other}"
    );
}

/// A content link that the commit refuses while it applies it is rejected and
/// never applied, also when it changed another document: the manifest lists it
/// only as rejected, and the watermark is that link: it was taken. The replacement
/// is applied, and the watermark moves on to it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_the_watermark_is_a_content_link_refused_during_apply_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let replace = |id: &str, prior: &str, revision: &str, text: &str| json!({"id":id,"revision":revision,"expected_prior_revision":prior,"texts":[text]});
    let mut queued = Vec::new();
    for (epoch, batch) in [
        (2, vec![replace("a", "r1", "r2", "fixture document 2")]),
        (
            3,
            vec![
                replace("a", "r1", "r3", "fixture document 2"),
                replace("b", "r1", "r3", "fixture document 3"),
            ],
        ),
    ] {
        input(&root, json!({"epoch":epoch,"content":[batch]}));
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        queued.push(newest_content(&worker).await);
    }
    let [older, newer] = queued.as_slice() else {
        unreachable!()
    };
    assert_eq!(newer.previous.as_ref(), Some(&older.envelope_id));

    publish(&commit);
    let stored = rows(&worker).await;
    assert_eq!(revisions(&stored, "a"), ["r2"]);
    assert_eq!(revisions(&stored, "b"), ["r3"]);
    let (_, manifest) = publication(&commit).await;
    assert!(manifest.envelope_ids.contains(&older.envelope_id));
    assert!(!manifest.envelope_ids.contains(&newer.envelope_id));
    assert_eq!(resolved(&commit, &newer.envelope_id).await, (false, true));
    assert_eq!(manifest.open_rejections, [newer.envelope_id.as_str()]);
    let end = &manifest.chains["incremental"][&SyncKind::Content];
    assert_eq!(
        (end.sequence, &end.id),
        (newer.sequence, &newer.envelope_id)
    );
    healthy(&commit);

    input(
        &root,
        json!({"epoch":4,"content":[[replace("a", "r2", "r4", "fixture document 4")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let replacement = newest_content(&worker).await;
    assert_eq!(replacement.previous.as_ref(), Some(&newer.envelope_id));
    publish(&commit);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r4"]);
    let (_, manifest) = publication(&commit).await;
    assert_eq!(manifest.envelope_ids, [replacement.envelope_id.as_str()]);
    assert_eq!(
        manifest.chains["incremental"][&SyncKind::Content].id,
        replacement.envelope_id
    );
}

/// Nothing waits and nothing is blocked.
fn healthy(commit: &Path) {
    let status = command(commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
}

/// `incremental` is blocked, as `writer status` reports it.
fn blocked(commit: &Path) {
    let status = command(commit, &["writer", "status"]);
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    assert_eq!(
        status["blocked_sources"],
        json!(["incremental"]),
        "{status}"
    );
}

/// Syncs a content link that changes the document `a` from `prior`, and answers
/// its ID. A `prior` that `a` does not have is refused while it is applied.
async fn change_a(worker: &Path, root: &Path, epoch: u64, prior: &str) -> String {
    input(
        root,
        json!({"epoch":epoch,"content":[[{"id":"a","revision":format!("x{epoch}"),
            "expected_prior_revision":prior,"texts":["fixture document 2"]}]]}),
    );
    worker_sync(worker, &["incremental", "--kind", "content"]);
    cursor_of(worker, SyncKind::Content).await.last.unwrap().id
}

/// What lies beside the chain of `incremental` while its refused links are
/// counted.
#[derive(Clone, Copy, PartialEq)]
enum Beside {
    Nothing,
    /// A content envelope of it whose worker died before its cursor write.
    Unconfirmed,
    /// An unreadable content envelope of another source, which blocks that one
    /// and makes every command walk every chain.
    Unreadable,
}

/// What a commit, an idle commit and `writer status` ask of storage does not
/// follow the content links refused during apply since the last applied one: no
/// commit reads the envelope of a refused link, and each asks no more than
/// `budget`: after 0, 1, 6 and 12 refused links, the (requests, GETs of refused
/// envelopes) of the commit that refuses one more, an idle commit and a status.
async fn refused_links_cost(beside: Beside, budget: [[(usize, usize); 3]; 4]) {
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let mut blocked = json!([]);
    match beside {
        Beside::Nothing => {}
        Beside::Unconfirmed => {
            let path = ns.join("cursors").join("incremental-content.json");
            let before = cursor_of(&worker, SyncKind::Content).await;
            input(
                &root,
                json!({"epoch":2,"content":[[doc("b","u2","fixture document 3")]]}),
            );
            worker_sync(&worker, &["incremental", "--kind", "content"]);
            // The cursor as the worker took it, before the write that failed.
            let state = fyrr_core::connector::CursorState {
                lease: cursor_of(&worker, SyncKind::Content).await.lease,
                ..before
            };
            store
                .put(&path, fyrr_core::write_contract(&state).into())
                .await
                .unwrap();
        }
        Beside::Unreadable => {
            std::fs::write(root.join("sources/0.txt"), "fixture document 3").unwrap();
            worker_sync(&worker, &["allowed", "--kind", "content"]);
            let (path, _) = envelopes(&worker)
                .await
                .into_iter()
                .filter(|(_, e)| e.kind == SyncKind::Content && e.source_id == "allowed")
                .max_by_key(|(_, e)| e.sequence)
                .unwrap();
            let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
            store
                .put(&path, bytes.slice(..bytes.len() / 2).into())
                .await
                .unwrap();
            blocked = json!(["allowed"]);
        }
    }
    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let log = seen.clone();
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, _, after| {
        if !after {
            let line = request.lines().next().unwrap_or_default();
            log.lock().unwrap().push(line.to_owned());
        }
        false
    });
    let (endpoint, _proxy) = super::corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let counted = super::corrections::proxied(&commit, &endpoint);
    let mut refused = Vec::<String>::new();
    let requests = |refused: &[String], action: &str| {
        seen.lock().unwrap().clear();
        let output = command(&counted, &["writer", action]);
        let seen = seen.lock().unwrap();
        let reads = seen
            .iter()
            .filter(|request| {
                request.starts_with("GET ")
                    && refused
                        .iter()
                        .any(|id| request.contains(&format!("/envelopes/{id}.json")))
            })
            .count();
        (output, (seen.len(), reads))
    };
    let mut costs = Vec::new();
    for n in 0..=12 {
        let idle = requests(&refused, "commit").1;
        let (status, status_cost) = requests(&refused, "status");
        assert_eq!(status["blocked_sources"], blocked, "{status}");
        assert_eq!(status["pending_envelopes"], 0, "{status}");
        let link = change_a(&worker, &root, n as u64 + 3, "r0").await;
        let refusing = requests(&refused, "commit").1;
        assert_eq!(resolved(&commit, &link).await, (false, true));
        refused.push(link);
        if [0, 1, 6, 12].contains(&n) {
            costs.push([refusing, idle, status_cost]);
        }
    }
    assert!(
        costs
            .iter()
            .flatten()
            .zip(budget.iter().flatten())
            .all(|(cost, budget)| cost.0 <= budget.0 && cost.1 <= budget.1),
        "{costs:?}"
    );
    // The commit that applies the next link, past thirteen refused ones.
    let link = change_a(&worker, &root, 20, "r1").await;
    let (_, (_, reads)) = requests(&refused, "commit");
    assert_eq!(resolved(&commit, &link).await, (true, false));
    assert_eq!(reads, 0, "a refused envelope was read again");
    let (_, manifest) = publication(&commit).await;
    assert_eq!(manifest.chains["incremental"][&SyncKind::Content].id, link);
}

/// Of each refused link a commit reads nothing, and a status its envelope and, once,
/// its publication.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_cost_no_envelope_read_on_storage() {
    let budget = [
        [(63, 0), (14, 0), (65, 0)],
        [(63, 0), (14, 0), (67, 1)],
        [(63, 0), (14, 0), (77, 6)],
        [(63, 0), (14, 0), (89, 12)],
    ];
    refused_links_cost(Beside::Nothing, budget).await;
}

/// Once the watermark is at its sequence, the envelope of the dead worker costs
/// a commit nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_cost_no_envelope_read_beside_a_dead_worker_on_storage() {
    let budget = [
        [(65, 0), (17, 0), (66, 0)],
        [(63, 0), (14, 0), (68, 1)],
        [(63, 0), (14, 0), (78, 6)],
        [(63, 0), (14, 0), (90, 12)],
    ];
    refused_links_cost(Beside::Unconfirmed, budget).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_cost_no_envelope_read_beside_an_unreadable_one_on_storage() {
    let budget = [
        [(83, 0), (22, 0), (69, 0)],
        [(83, 0), (22, 0), (71, 1)],
        [(83, 0), (22, 0), (81, 6)],
        [(83, 0), (22, 0), (93, 12)],
    ];
    refused_links_cost(Beside::Unreadable, budget).await;
}

/// A content cursor put back to a refused link after later links were applied
/// blocks the source, also after cleanup deleted one of their envelopes: its
/// next read is refused, and `writer status` reports it.
async fn cursor_put_back_to_a_refused_link(cleaned: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let cursor = ns.join("cursors").join("incremental-content.json");
    let refused = change_a(&worker, &root, 2, "r0").await;
    publish(&commit);
    assert_eq!(resolved(&commit, &refused).await, (false, true));
    let older = store.get(&cursor).await.unwrap().bytes().await.unwrap();
    let mut applied = Vec::new();
    for (epoch, revision) in [(3, "r3"), (4, "r4")] {
        input(
            &root,
            json!({"epoch":epoch,"content":[[doc("a",revision,"fixture document 2")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        let link = newest_content(&worker).await.envelope_id;
        assert_eq!(resolved(&commit, &link).await, (true, false));
        applied.push(link);
    }
    if cleaned {
        fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
        command(&commit, &["writer", "maintain"]);
        command(&commit, &["writer", "maintain"]);
    }
    let stored: BTreeSet<_> = envelopes(&worker)
        .await
        .into_iter()
        .map(|(_, e)| e.envelope_id)
        .collect();
    assert_eq!(!stored.contains(&applied[0]), cleaned);
    healthy(&commit);

    store.put(&cursor, older.into()).await.unwrap();
    blocked(&commit);
    for (epoch, id, revision) in [(5, "b", "r5"), (6, "a", "r6")] {
        input(
            &root,
            json!({"epoch":epoch,"content":[[doc(id,revision,"fixture document 5")]]}),
        );
        let synced = worker_command(&worker)
            .args(["writer", "sync", "incremental", "--kind", "content"])
            .output()
            .unwrap();
        assert!(String::from_utf8_lossy(&synced.stdout).contains("cursor_behind"));
        assert_eq!(
            cursor_of(&worker, SyncKind::Content).await.last.unwrap().id,
            refused
        );
        publish(&commit);
        blocked(&commit);
    }
    let stored = rows(&worker).await;
    assert_eq!(revisions(&stored, "a"), ["r4"]);
    assert_eq!(revisions(&stored, "b"), ["r1"]);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_cursor_put_back_to_a_refused_link_blocks_its_source_on_storage() {
    cursor_put_back_to_a_refused_link(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_cursor_put_back_to_a_refused_link_blocks_after_cleanup_on_storage() {
    cursor_put_back_to_a_refused_link(true).await;
}

/// A content link refused before it was applied (more rows than a commit takes)
/// was taken as any other: the walk of the chain ends at it, and its envelope,
/// truncated or deleted, blocks nothing.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_link_refused_before_apply_blocks_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit)
        .unwrap()
        .replace("[reader]", "# fyrr-test-group-rows = 3\n[reader]");
    std::fs::write(&commit, text).unwrap();
    let over: Vec<_> = ["c", "d", "e", "f"]
        .iter()
        .enumerate()
        .map(|(n, id)| doc(id, "r2", &format!("fixture document {}", 10 + n)))
        .collect();
    input(&root, json!({"epoch":2,"content":[over]}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let refused = newest_content(&worker).await;
    publish(&commit);
    let manifest = publication(&commit).await.1;
    assert_eq!(
        manifest.chains["incremental"][&SyncKind::Content].id,
        refused.envelope_id
    );

    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r3","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let next = newest_content(&worker).await;
    assert_eq!(next.previous.as_ref(), Some(&refused.envelope_id));
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("envelopes")
        .join(format!("{}.json", refused.envelope_id));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    store.delete(&path).await.unwrap();
    let next_before = newest_content(&worker).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &next_before.envelope_id).await,
        (true, false)
    );
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r3"]);
    healthy(&commit);
}

/// A content link refused during apply is where the walk of its chain ends, so
/// its envelope, deleted or truncated, blocks nothing, also while the envelope
/// of a worker that died waits: what it held is settled.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_link_refused_during_apply_blocks_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let refused = change_a(&worker, &root, 2, "r0").await;
    publish(&commit);
    let before = cursor_of(&worker, SyncKind::Content).await;
    input(
        &root,
        json!({"epoch":3,"content":[[doc("b","u3","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let state = fyrr_core::connector::CursorState {
        lease: cursor_of(&worker, SyncKind::Content).await.lease,
        ..before
    };
    store
        .put(
            &ns.clone().join("cursors").join("incremental-content.json"),
            fyrr_core::write_contract(&state).into(),
        )
        .await
        .unwrap();
    let path = ns.join("envelopes").join(format!("{refused}.json"));
    let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
    store
        .put(&path, bytes.slice(..bytes.len() / 2).into())
        .await
        .unwrap();
    healthy(&commit);
    store.delete(&path).await.unwrap();
    healthy(&commit);
    input(
        &root,
        json!({"epoch":4,"content":[[doc("b","r4","fixture document 4")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    healthy(&commit);
    assert_eq!(revisions(&rows(&worker).await, "b"), ["r4"]);
}

/// A content cursor lost behind refused links confirms the newest one, where
/// the walk ends: the source is not blocked, the next link is applied, and the
/// refused ones never are, also after cleanup.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_refused_links_survive_a_lost_cursor_and_cleanup_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let mut refused = Vec::new();
    let mut prior = "r1".to_owned();
    for (round, epochs) in [(0, 2..=4), (1, 6..=7), (2, 9..=9)] {
        for epoch in epochs {
            let link = change_a(&worker, &root, epoch, "r0").await;
            publish(&commit);
            assert_eq!(resolved(&commit, &link).await, (false, true));
            refused.push(link);
        }
        let applied = publication(&commit).await.1;
        assert_eq!(
            Some(&applied.chains["incremental"][&SyncKind::Content].id),
            refused.last()
        );
        match round {
            0 => lose_content_cursor(&worker).await,
            1 => {
                fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
                command(&commit, &["writer", "maintain"]);
                command(&commit, &["writer", "maintain"]);
            }
            _ => {}
        }
        let epoch = [5, 8, 10][round];
        let next = change_a(&worker, &root, epoch, &prior).await;
        prior = format!("x{epoch}");
        let link = newest_content(&worker).await;
        assert_eq!(link.envelope_id, next);
        assert_eq!(link.previous.as_ref(), refused.last());
        publish(&commit);
        assert_eq!(resolved(&commit, &next).await, (true, false));
        assert_eq!(revisions(&rows(&worker).await, "a"), [prior.as_str()]);
        healthy(&commit);
    }
    let applied = applied_by(&commit).await;
    for id in &refused {
        assert!(!applied.contains_key(id));
        let receipt = host_command(&commit)
            .args(["writer", "commit", "--receipt", id])
            .output()
            .unwrap();
        // Those before the kept history are expired.
        let stderr = String::from_utf8_lossy(&receipt.stderr);
        assert!(stderr.contains("receipt_unpublished") || stderr.contains("receipt_expired"));
    }
}

/// An applied, a refused and an applied link in one group each: every one is
/// resolved once, and a later commit takes none again.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_refused_link_between_applied_ones_in_bounded_groups_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let config = std::fs::read_to_string(&commit)
        .unwrap()
        .replace("[reader]", "# fyrr-test-group-rows = 1\n[reader]");
    std::fs::write(&commit, config).unwrap();
    let first = change_a(&worker, &root, 2, "r1").await;
    // Expects the revision that the link before it replaced by then.
    let refused = change_a(&worker, &root, 3, "r1").await;
    input(
        &root,
        json!({"epoch":4,"content":[[doc("b","r4","fixture document 3")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let last = newest_content(&worker).await.envelope_id;
    publish(&commit);
    let stored = rows(&worker).await;
    assert_eq!(revisions(&stored, "a"), ["x2"]);
    assert_eq!(revisions(&stored, "b"), ["r4"]);
    assert_eq!(resolved(&commit, &refused).await, (false, true));
    let (settled, manifest) = publication(&commit).await;
    assert_eq!(manifest.chains["incremental"][&SyncKind::Content].id, last);
    let applied = applied_by(&commit).await;
    assert!(!applied.contains_key(&refused));
    assert!(applied[&first] < applied[&last]);
    healthy(&commit);
    publish(&commit);
    assert_eq!(publication(&commit).await.0.content, settled.content);
}

/// A source whose only content link was refused has that one as its watermark: its
/// lost cursor is reported, and heals.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_cursor_of_a_source_with_only_a_refused_link_is_reported_on_storage() {
    let (worker, commit, root) = fixture();
    let refused = change_a(&worker, &root, 1, "r0").await;
    publish(&commit);
    let manifest = publication(&commit).await.1;
    assert_eq!(
        manifest.chains["incremental"][&SyncKind::Content].id,
        refused
    );
    healthy(&commit);
    lose_content_cursor(&worker).await;
    blocked(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    assert_eq!(
        newest_content(&worker).await.previous.as_ref(),
        Some(&refused)
    );
    publish(&commit);
    assert_eq!(revisions(&rows(&worker).await, "a"), ["r2"]);
    healthy(&commit);
}

/// A commit returns while content waits for the replacement of a rejected
/// permissions read. The parts of a content replacement, alone pending, go
/// first, but the content of their source waits for a publication that
/// applies the pending permissions replacement: the commit applies it, then
/// the content.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_content_waits_for_a_pending_permissions_replacement_and_the_commit_returns_on_storage()
 {
    let (worker, commit, root, _, parts) = pending_content_replacement(true, &["a"]).await;
    let new_permissions = async |epoch: u64, revision: &str| {
        let known: BTreeSet<_> = permission_envelopes(&worker)
            .await
            .into_iter()
            .map(|e| e.envelope_id)
            .collect();
        input(
            &root,
            json!({"epoch":epoch,"permissions":[[{"id":"b","revision":revision,"readers":["grp:group"]}]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        let read: Vec<_> = permission_envelopes(&worker)
            .await
            .into_iter()
            .filter(|e| !known.contains(&e.envelope_id))
            .collect();
        assert!(!read.is_empty());
        read
    };
    // A read over the age of an envelope is rejected; the content waits.
    let expired = new_permissions(6, "p2").await;
    for e in &expired {
        age(&worker, &e.envelope_id, 4).await;
    }
    publish(&commit);
    for e in &expired {
        assert_eq!(resolved(&commit, &e.envelope_id).await, (false, true));
    }
    assert_eq!(
        resolved(&commit, &parts[0].envelope_id).await,
        (false, false)
    );
    let replacement = new_permissions(7, "p3").await;
    let mut committing = host_command(&commit)
        .args(["writer", "commit"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let started = std::time::Instant::now();
    let status = loop {
        if let Some(status) = committing.try_wait().unwrap() {
            break Some(status);
        }
        if started.elapsed() > std::time::Duration::from_secs(90) {
            committing.kill().unwrap();
            committing.wait().unwrap();
            break None;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };
    let mut states = Vec::new();
    for e in replacement.iter().chain(&parts) {
        states.push(resolved(&commit, &e.envelope_id).await);
    }
    assert!(
        status.is_some_and(|s| s.success()),
        "writer commit: {status:?}; applied, rejected: {states:?}"
    );
    assert!(states.iter().all(|s| *s == (true, false)), "{states:?}");
}

/// Content of `incremental` beside a replacement that failed. A read whose
/// first batch is over the rows of a group goes on while the committer
/// rejects that batch alone, and puts a revision of `a` and one of `b` behind
/// it: `older`, which `publish_older` publishes. The replacement of the
/// rejected batch writes a newer revision of each of `replaced`, a part each
/// (`parts`), then fails on a document that cannot be embedded, so the
/// rejection stays to be replaced.
async fn pending_content_replacement(
    publish_older: bool,
    replaced: &[&str],
) -> (
    PathBuf,
    PathBuf,
    FixtureRoot,
    Vec<PreparedEnvelope>,
    Vec<PreparedEnvelope>,
) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let text = std::fs::read_to_string(&commit)
        .unwrap()
        .replace("[reader]", "# fyrr-test-group-rows = 3\n[reader]");
    std::fs::write(&commit, text).unwrap();
    let before = newest_content(&worker).await.sequence;
    let over = ["c", "d", "e", "f"]
        .iter()
        .enumerate()
        .map(|(n, id)| doc(id, "r2", &format!("fixture document {}", 10 + n)))
        .collect::<Vec<_>>();
    input(
        &root,
        json!({"epoch":2,"pause_content_at":1,"content":[over,
            [doc("a","r6","fixture document 6")],[doc("b","r7","fixture document 7")]]}),
    );
    let mut reading = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .spawn()
        .unwrap();
    let paused = root.join("paused");
    let started = std::time::Instant::now();
    while !paused.exists() || newest_content(&worker).await.sequence == before {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            reading.kill().unwrap();
            panic!(
                "the read did not pause after its first batch: paused {}, newest {}",
                paused.exists(),
                newest_content(&worker).await.sequence
            );
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let rejected = newest_content(&worker).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &rejected.envelope_id).await,
        (false, true)
    );
    std::fs::remove_file(&paused).unwrap();
    assert!(reading.wait().unwrap().success());
    let content = async || {
        let mut content: Vec<_> = envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| {
                e.source_id == "incremental"
                    && e.kind == SyncKind::Content
                    && e.sequence > rejected.sequence
            })
            .collect();
        content.sort_by_key(|e| e.sequence);
        content
    };
    let older = content().await;
    assert_eq!(older.len(), 2);
    if publish_older {
        publish(&commit);
    }
    // Document `n` of `replaced` has `n + 2` sections, one more than the
    // envelope beside the one before can hold: a part each. A batch holds as
    // many documents as an envelope holds rows.
    let rows = replaced.len() + 1;
    let text = std::fs::read_to_string(&worker).unwrap().replace(
        "[reader]",
        &format!("# fyrr-test-group-rows = {rows}\n[reader]"),
    );
    std::fs::write(&worker, text).unwrap();
    let mut documents: Vec<_> = replaced
        .iter()
        .enumerate()
        .map(|(n, id)| {
            let texts: Vec<_> = (0..n + 2)
                .map(|s| format!("fixture document {}", 5 + 3 * s + 20 * n))
                .collect();
            json!({"id":id,"revision":"r8","texts":texts,"section_readers":vec![["grp:group"]; n + 2]})
        })
        .collect();
    documents.push(doc("y", "r8", "unregistered text"));
    input(&root, json!({"epoch":5,"content":[documents]}));
    let failed = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(!failed.status.success(), "the replacement was to fail");
    let parts = content().await.split_off(2);
    assert_eq!(
        parts.len(),
        replaced.len(),
        "{}",
        String::from_utf8_lossy(&failed.stdout)
    );
    assert!(
        parts.iter().all(|e| {
            e.rejection_generation > rejected.rejection_generation && !e.advances_cursor
        })
    );
    assert_eq!(parts[0].previous.as_ref(), Some(&older[1].envelope_id));
    (worker, commit, root, older, parts)
}

/// The sequence of the first publication that applied each envelope.
async fn applied_by(config: &Path) -> std::collections::BTreeMap<String, u64> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let head = publication(config).await.0;
    let manifests: Vec<_> = futures::TryStreamExt::try_collect(
        fyrr_reader::storage::manifest_chain(store, ns, Some(head.content.unwrap().manifest)),
    )
    .await
    .unwrap();
    let mut at = std::collections::BTreeMap::new();
    for manifest in manifests {
        for id in manifest.envelope_ids {
            let first = at.entry(id).or_insert(manifest.sequence);
            *first = (*first).min(manifest.sequence);
        }
    }
    at
}

/// The content envelope of `incremental` with the highest sequence.
async fn newest_content(config: &Path) -> PreparedEnvelope {
    envelopes(config)
        .await
        .into_iter()
        .map(|(_, e)| e)
        .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Content)
        .max_by_key(|e| e.sequence)
        .unwrap()
}

/// The head decides what is rejected, not a marker on storage: the marker of an
/// envelope that no publication names, as a committer that lost its lease or
/// died before it published may leave, rejects nothing. The envelope is
/// applied as its commit judges it.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_marker_no_publication_names_rejects_nothing_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = permission_envelopes(&worker).await.pop().unwrap();
    put_marker(&worker, &read).await;
    publish(&commit);
    assert_eq!(
        resolved(&commit, &read.envelope_id).await,
        (true, false),
        "applied, not rejected"
    );
    assert!(
        row_readers(&rows(&worker).await, "a").is_empty(),
        "its revoke was published"
    );
}

/// A rejection that a commit wrote and did not live to publish stands: the next
/// commit, which would reject the envelope for another reason, finds the marker
/// and goes on.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_rejection_marker_written_before_a_crash_is_reused_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"permissions":[[{"id":"a","revision":"p2","readers":[]}]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    let read = permission_envelopes(&worker).await.pop().unwrap();
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let path = ns
        .join("rejections")
        .join(format!("{}.json", read.envelope_id));
    let written = fyrr_core::envelope::RejectionMarker {
        schema_version: fyrr_core::envelope::ENVELOPE_CONTRACT_VERSION,
        envelope_id: read.envelope_id.clone(),
        source_id: read.source_id.clone(),
        kind: read.kind,
        sequence: read.sequence,
        rejection_generation: read.rejection_generation,
        start_cursor: read.cursor.start.clone(),
        reason: "authorization_rewind_required".into(),
    };
    store
        .put(&path, write_contract(&written).into())
        .await
        .unwrap();
    age(&worker, &read.envelope_id, 4).await;
    publish(&commit);
    assert!(resolved(&commit, &read.envelope_id).await.1);
    let kept: fyrr_core::envelope::RejectionMarker =
        fyrr_reader::storage::read_contract(store.as_ref(), &path)
            .await
            .unwrap();
    assert_eq!(kept.reason, "authorization_rewind_required");
}

/// A permissions envelope without its lease generation, as 0.1 wrote it, is not
/// on a chain: it is never applied, and it does not stop the commit, in which
/// another source still publishes.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_unchained_permissions_envelope_is_inert_and_blocks_no_commit_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let readers = row_readers(&rows(&worker).await, "a");
    let sequence = cursor_of(&worker, SyncKind::Permissions).await.sequence;
    let debris = put_permission_envelope(&worker, sequence + 1, None, 0, &[("a", "p5")]).await;
    std::fs::write(root.join("sources/0.txt"), "fixture document 7").unwrap();
    worker_sync(&worker, &["allowed", "--kind", "content"]);
    publish(&commit);
    assert_eq!(resolved(&commit, &debris.envelope_id).await, (false, false));
    assert_eq!(row_readers(&rows(&worker).await, "a"), readers);
    let control = source_rows(&worker, "allowed").await;
    let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
    assert_eq!(
        fyrr_writer::apply::strings(&control, "searchable_text")
            .unwrap()
            .value(row),
        "fixture document 7",
        "another source publishes in the same commit"
    );
}

// ---- The schedule test of the permissions pipeline (#325) ----------------------
//
// Short schedules, drawn from a seed, run the real worker, committer, reader and
// cleanup on local storage. A small oracle, independent of the writer, knows what
// each completed read states; after every publication the rights a reader sees are
// checked against it, and what the committer needs of the log must be there.

/// The readers that the `i`th change of the source states: odd changes are of
/// `a`, even ones of `b`, and no two prefixes of the log state the same rights.
const COUNTS: [usize; 16] = [0, 0, 1, 1, 0, 2, 1, 3, 0, 4, 2, 0, 3, 1, 2, 2];

/// The rights after the first `length` changes of the source: the readers of
/// `a` and of `b`, which the content of the documents states, five each, until a
/// change does.
fn states_of(length: usize) -> (usize, usize) {
    let (mut a, mut b) = (5, 5);
    for (index, count) in COUNTS.iter().enumerate().take(length) {
        if index % 2 == 0 {
            a = *count;
        } else {
            b = *count;
        }
    }
    (a, b)
}

/// The reader tokens a reader sees of `a` and of `b`, sorted.
type Rights = (Vec<String>, Vec<String>);

/// A deterministic generator: the same seed, the same schedule.
struct Dice(u64);
impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

#[derive(Clone, Copy, Debug)]
enum Step {
    ReadOk,
    ReadFails,
    ReadCrashAfterCursor,
    CrashAfterPut,
    CrashAfterRejection,
    Debris,
    Takeover,
    LatePut,
    Oversize,
    AgeAndClean,
    Copy,
    OtherContent,
    Publish,
    /// A content read of the source, published.
    ContentRead,
    /// A content read whose worker dies before the cursor write that confirms
    /// its envelope: it never publishes, and the next read, of the same
    /// revisions, publishes them.
    ContentCrashAfterPut,
    /// A listing of both documents, in two parts, published.
    ListingRead,
    /// A listing without a document, whose worker dies before the cursor write
    /// that confirms it: it deletes nothing.
    ListingCrashAfterPut,
    /// The same put late, by a worker whose lease another took over.
    ListingLatePut,
    /// A members read, in two parts, published.
    MembersRead,
    /// A members read whose worker dies before the cursor write that confirms
    /// it: it changes no rights.
    MembersCrashAfterPut,
    /// The first part of one, put late by a worker whose lease another took over,
    /// as a whole snapshot.
    MembersLatePut,
}

const STEPS: [(Step, u64); 13] = [
    (Step::ReadOk, 4),
    (Step::ReadFails, 1),
    (Step::ReadCrashAfterCursor, 1),
    (Step::CrashAfterPut, 1),
    (Step::CrashAfterRejection, 1),
    (Step::Debris, 1),
    (Step::Takeover, 1),
    (Step::LatePut, 1),
    (Step::Oversize, 2),
    (Step::AgeAndClean, 1),
    (Step::Copy, 1),
    (Step::OtherContent, 1),
    (Step::Publish, 3),
];

struct Run {
    seed: u64,
    genesis: bool,
    trace: Vec<String>,
    worker: PathBuf,
    commit: PathBuf,
    root: FixtureRoot,
    epoch: u64,
    content: u32,
    other: u32,
    /// The changes of the source so far, as the readers each states.
    log: Vec<usize>,
    /// How much of the log the newest read that completed covers, and the oldest
    /// prefix that may still be visible: rights never go back.
    completed: usize,
    seen: usize,
    /// The prefixes of the log that a read ended at, when it completed: a read
    /// is published whole, so no other prefix is ever visible.
    ends: Vec<usize>,
    /// The sequence of the newest publication checked.
    checked: u64,
    /// Which of `a` and `b` a checked publication had.
    shown: std::cell::Cell<[bool; 2]>,
    /// Whether the cursor holds a read last, that nothing has resolved.
    last_valid: bool,
    /// Where that read ends, when it is one of `ends`.
    last_end: Option<usize>,
    /// The documents maintenance purged, until their content is fetched again.
    purged: [bool; 2],
    held: Option<fyrr_core::connector::CursorState>,
    /// The content, listing and members envelopes that no cursor confirmed: no
    /// publication names them.
    lost: Vec<String>,
    /// The snapshot ID of the newest members read that was confirmed.
    members: Option<String>,
    /// The parts of the listing the source gives.
    listing: Value,
    /// Whether the next content read repeats the revisions of a lost one.
    redo: bool,
}

impl Drop for Run {
    #[allow(clippy::print_stderr)]
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!(
                "schedule seed {} (genesis: {}) failed; trace:\n  {}",
                self.seed,
                self.genesis,
                self.trace.join("\n  ")
            );
        }
    }
}

impl Run {
    fn append(&mut self) {
        let index = self.log.len();
        self.log.push(COUNTS[index]);
    }

    /// Writes the source: its log of changes, and its documents. `oversize` is a
    /// change whose readers, this once, make a row over the bytes of a group.
    fn input(&mut self, oversize: Option<usize>, fail_at: Option<u64>) {
        self.epoch += 1;
        let revision = format!("r{}", self.content);
        let log: Vec<Value> = self
            .log
            .iter()
            .enumerate()
            .map(|(index, count)| {
                let (id, tag) = if index % 2 == 0 { ("a", "ra") } else { ("b", "rb") };
                let big = oversize == Some(index);
                json!({"id":id,
                    "revision":format!("p{index}-{}", if big { "big".to_owned() } else { count.to_string() }),
                    "readers": if big { many_readers() } else { (0..*count).map(|n| format!("grp:{tag}{n}")).collect() }})
            })
            .collect();
        let mut value = json!({"epoch":self.epoch,
            "content":[[
                {"id":"a","revision":&revision,"texts":["fixture document 0"],"readers":(0..5).map(|n| format!("grp:ra{n}")).collect::<Vec<_>>()},
                {"id":"b","revision":&revision,"texts":["fixture document 1"],"readers":(0..5).map(|n| format!("grp:rb{n}")).collect::<Vec<_>>()}]],
            "permission_log":log,
            "members":[
                {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}]},
                {"last":true,"groups":[{"id":format!("g{}", self.epoch),"members":["usr:u"]}]}],
            "listing":self.listing});
        if let Some(at) = fail_at {
            value["fail_permissions_at"] = json!(at);
        }
        input(&self.root, value);
    }

    fn read(&mut self, label: &str) {
        self.append();
        self.trace
            .push(format!("{label} change {}", self.log.len()));
        self.input(None, None);
        worker_sync(&self.worker, &["incremental", "--kind", "permissions"]);
        self.completed = self.log.len();
        self.ends.push(self.completed);
        self.last_valid = true;
        self.last_end = Some(self.completed);
    }

    /// One round of the committer, and the invariants after it.
    async fn publish(&mut self) {
        publish(&self.commit);
        self.check().await;
    }

    async fn published(&self) -> bool {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .is_some_and(|head| head.content.is_some())
    }

    async fn step(&mut self, step: Step) {
        let published = self.published().await;
        match step {
            Step::ReadOk => self.read("read_ok"),
            Step::ReadCrashAfterCursor => {
                self.read("read_ok_then_crash_after_the_cursor");
                // The worker dies before the write that stamps the read.
                change_cursor(&self.worker, SyncKind::Permissions, |state| {
                    state.updated_at = chrono::DateTime::UNIX_EPOCH;
                })
                .await;
            }
            Step::ReadFails => {
                self.trace.push("read_fails_midway".into());
                if self.log.len() + 2 <= COUNTS.len() {
                    self.append();
                    self.append();
                }
                self.input(None, Some(1));
                let output = worker_command(&self.worker)
                    .args(["writer", "sync", "incremental", "--kind", "permissions"])
                    .output()
                    .unwrap();
                assert!(!output.status.success(), "the read was to fail");
            }
            Step::Oversize => {
                self.trace.push("read_with_a_row_over_the_group".into());
                self.append();
                self.input(Some(self.log.len() - 1), None);
                worker_sync(&self.worker, &["incremental", "--kind", "permissions"]);
                // The cursor holds it, and nothing has resolved it yet.
                self.last_valid = true;
                self.last_end = None;
            }
            Step::CrashAfterRejection => {
                // A commit rejected the newest read, as too old, wrote its marker
                // and died before it published: a retry rejects it again and
                // reuses the marker.
                let cursor = cursor_or_blank(&self.worker).await;
                let (true, Some(last)) = (self.last_valid, cursor.last) else {
                    self.trace
                        .push("crash_after_rejection (nothing to reject)".into());
                    return;
                };
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let head = fyrr_reader::storage::optional_head(&loaded.config)
                    .await
                    .unwrap()
                    .unwrap();
                let taken = fyrr_writer::commit::taken(&loaded.config, &head)
                    .await
                    .unwrap();
                if taken.contains(&last.id) {
                    self.trace
                        .push("crash_after_rejection (already resolved)".into());
                    return;
                }
                self.trace.push("crash_after_rejection".into());
                let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
                let path = ns.join("envelopes").join(format!("{}.json", last.id));
                let mut envelope: PreparedEnvelope =
                    fyrr_reader::storage::read_contract(store.as_ref(), &path)
                        .await
                        .unwrap();
                envelope.created_at = fyrr_core::clock::now() - chrono::Duration::days(4);
                store
                    .put(&path, write_contract(&envelope).into())
                    .await
                    .unwrap();
                put_marker(&self.worker, &envelope).await;
                self.last_valid = false;
                // A rejected read is never visible.
                if let Some(end) = self.last_end.take() {
                    self.ends.retain(|e| *e != end);
                }
            }
            Step::Debris => {
                self.trace
                    .push("envelope_of_0.1_without_its_lease_generation".into());
                let cursor = cursor_or_blank(&self.worker).await;
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let readers = (0..9)
                    .map(|n| {
                        fyrr_writer::apply::reader_token(
                            &loaded.config,
                            "incremental",
                            &format!("grp:debris{n}"),
                        )
                        .unwrap()
                    })
                    .collect();
                put_envelope_of(
                    &self.worker,
                    cursor.sequence + 1,
                    None,
                    0,
                    vec![fyrr_core::connector::DocumentPermission {
                        root_id: "a".into(),
                        permission_revision: "debris".into(),
                        readers,
                        containers: Vec::new(),
                    }],
                )
                .await;
            }
            Step::CrashAfterPut => {
                self.trace.push("crash_after_put_before_cursor".into());
                let cursor = cursor_or_blank(&self.worker).await;
                self.unconfirmed(
                    cursor.sequence + 1,
                    cursor.last.map(|last| last.id),
                    cursor.lease.map_or(1, |lease| lease.epoch),
                )
                .await;
            }
            Step::Takeover => {
                self.trace.push("lease_takeover".into());
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                let old = fyrr_writer::sync_lease::CursorLease::acquire(
                    &loaded.config,
                    "incremental",
                    SyncKind::Permissions,
                )
                .await
                .unwrap();
                self.held = Some(old.state().await.unwrap());
                old.release().await.unwrap();
            }
            Step::LatePut => {
                self.trace.push("late_put_of_the_old_worker".into());
                if let Some(held) = self.held.take() {
                    self.unconfirmed(
                        held.sequence + 1,
                        held.last.map(|last| last.id),
                        held.lease.map_or(1, |lease| lease.epoch),
                    )
                    .await;
                }
            }
            Step::AgeAndClean if published => {
                self.trace
                    .push("clock_passes_max_envelope_age_then_cleanup".into());
                // The rights before maintenance are those the oracle accepts.
                self.check().await;
                let before = self.visible().await;
                fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
                command(&self.commit, &["writer", "maintain"]);
                // Reads nothing published by now are expired and rejected, and
                // maintenance purges a document nobody may read, by design: a
                // later grant needs its content fetched again. A document the
                // oracle says somebody may read is never purged.
                let present = roots(&rows(&self.worker).await);
                for (index, root) in ["a", "b"].iter().enumerate() {
                    if !present.iter().any(|id| id == root) {
                        let readers = if index == 0 { &before.0 } else { &before.1 };
                        assert!(
                            readers.is_empty(),
                            "maintenance purged the document {root} that {} readers may read",
                            readers.len()
                        );
                        self.purged[index] = true;
                    }
                }
                self.last_valid = false;
                self.last_end = None;
                self.check().await;
            }
            Step::Copy if published => {
                self.trace.push("copy".into());
                self.check().await;
                self.epoch += 1;
                let to = super::namespace_copy::elsewhere(
                    &self.worker,
                    &format!("schedule-{}-{}", self.seed, self.epoch),
                    None,
                );
                super::namespace_copy::copied(&self.worker, &to);
                let here = self.visible().await;
                let batch = rows(&to).await;
                let readers = |root: &str| {
                    if roots(&batch).iter().any(|id| id == root) {
                        let mut readers = row_readers(&batch, root);
                        readers.sort();
                        readers
                    } else {
                        Vec::new()
                    }
                };
                assert_eq!(
                    (readers("a"), readers("b")),
                    here,
                    "the copy holds the rights that were published"
                );
                let copied = cursor_of(&to, SyncKind::Permissions).await;
                assert!(copied.last.is_none(), "a copy has no chain");
                std::fs::remove_dir_all(super::namespace_copy::storage_of(&to)).unwrap();
                std::fs::remove_file(&to).unwrap();
            }
            Step::OtherContent if published && !self.genesis => {
                self.trace.push("other_source_content".into());
                self.other += 1;
                std::fs::write(
                    self.root.join("sources/0.txt"),
                    format!("fixture document other {}", self.other),
                )
                .unwrap();
                worker_sync(&self.worker, &["allowed", "--kind", "content"]);
                self.publish().await;
                let control = source_rows(&self.worker, "allowed").await;
                let row = roots(&control).iter().position(|id| id == "0.txt").unwrap();
                assert_eq!(
                    fyrr_writer::apply::strings(&control, "searchable_text")
                        .unwrap()
                        .value(row),
                    format!("fixture document other {}", self.other),
                    "another source publishes whatever the permissions of this one are"
                );
                self.check().await;
            }
            Step::ContentRead => {
                if !std::mem::take(&mut self.redo) {
                    self.content += 1;
                }
                self.trace.push(format!("content_read r{}", self.content));
                self.input(None, None);
                worker_sync(&self.worker, &["incremental", "--kind", "content"]);
                self.publish().await;
                if self.published().await {
                    let batch = rows(&self.worker).await;
                    let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
                    for row in 0..batch.num_rows() {
                        assert_eq!(
                            revisions.value(row),
                            format!("r{}", self.content),
                            "the content read publishes"
                        );
                    }
                }
            }
            Step::ContentCrashAfterPut => {
                self.content += 1;
                self.trace.push(format!(
                    "content_crash_after_put_before_cursor r{}",
                    self.content
                ));
                self.input(None, None);
                let before = cursor_of(&self.worker, SyncKind::Content).await;
                let known = envelope_ids(&self.worker).await;
                worker_sync(&self.worker, &["incremental", "--kind", "content"]);
                let mut after = cursor_of(&self.worker, SyncKind::Content).await;
                let written: Vec<_> = envelope_ids(&self.worker)
                    .await
                    .into_iter()
                    .filter(|id| !known.contains(id))
                    .collect();
                assert!(!written.is_empty(), "the read wrote its content");
                self.lost.extend(written);
                after.sequence = before.sequence;
                after.cursor = before.cursor;
                after.last = before.last;
                after.updated_at = before.updated_at;
                put_cursor(&self.worker, &after).await;
                self.redo = true;
                self.publish().await;
            }
            Step::ListingRead => {
                self.trace.push("listing_read".into());
                self.input(None, None);
                worker_sync(&self.worker, &["incremental", "--kind", "reconcile"]);
                let cursor = cursor_of(&self.worker, SyncKind::Reconcile).await;
                self.publish().await;
                if self.published().await {
                    assert!(
                        resolved(&self.commit, &cursor.last.unwrap().id).await.0,
                        "the listing is applied"
                    );
                }
            }
            Step::ListingCrashAfterPut => {
                self.trace
                    .push("listing_crash_after_put_before_cursor".into());
                self.listing = json!([{"last":true,"complete":true,"roots":[]}]);
                self.input(None, None);
                self.listing = both_listed();
                // The worker takes its lease before it puts the listing.
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                fyrr_writer::sync_lease::CursorLease::acquire(
                    &loaded.config,
                    "incremental",
                    SyncKind::Reconcile,
                )
                .await
                .unwrap()
                .release()
                .await
                .unwrap();
                let before = cursor_of(&self.worker, SyncKind::Reconcile).await;
                let known = envelope_ids(&self.worker).await;
                worker_sync(&self.worker, &["incremental", "--kind", "reconcile"]);
                let mut after = cursor_of(&self.worker, SyncKind::Reconcile).await;
                let written: Vec<_> = envelope_ids(&self.worker)
                    .await
                    .into_iter()
                    .filter(|id| !known.contains(id))
                    .collect();
                assert!(!written.is_empty(), "the read wrote its listing");
                self.lost.extend(written);
                after.sequence = before.sequence;
                after.cursor = before.cursor;
                after.last = before.last;
                after.updated_at = before.updated_at;
                put_cursor(&self.worker, &after).await;
                self.publish().await;
            }
            Step::ListingLatePut => {
                self.trace.push("late_listing_of_the_old_worker".into());
                let cursor = cursor_of(&self.worker, SyncKind::Reconcile).await;
                self.lost.push(
                    listings::put_listing(
                        &self.worker,
                        cursor.sequence + 1,
                        cursor.last.map(|last| last.id),
                        cursor.lease.unwrap().epoch - 1,
                        &[],
                    )
                    .await,
                );
                self.publish().await;
            }
            Step::MembersRead => {
                self.trace.push("members_read".into());
                self.input(None, None);
                worker_sync(&self.worker, &["incremental", "--kind", "members"]);
                self.members = Some(self.epoch.to_string());
                self.publish().await;
                assert_eq!(self.served_members().await, self.members);
            }
            Step::MembersCrashAfterPut => {
                self.trace
                    .push("members_crash_after_put_before_cursor".into());
                self.input(None, None);
                // The worker takes its lease before it puts the snapshot.
                let loaded = fyrr_core::config::load(&self.worker).unwrap();
                fyrr_writer::sync_lease::CursorLease::acquire(
                    &loaded.config,
                    "incremental",
                    SyncKind::Members,
                )
                .await
                .unwrap()
                .release()
                .await
                .unwrap();
                let before = cursor_of(&self.worker, SyncKind::Members).await;
                let known = envelope_ids(&self.worker).await;
                worker_sync(&self.worker, &["incremental", "--kind", "members"]);
                let after = cursor_of(&self.worker, SyncKind::Members).await;
                let written: Vec<_> = envelope_ids(&self.worker)
                    .await
                    .into_iter()
                    .filter(|id| !known.contains(id))
                    .collect();
                assert_eq!(written.len(), 2, "the read wrote its snapshot");
                self.lost.extend(written);
                put_cursor(
                    &self.worker,
                    &fyrr_core::connector::CursorState {
                        lease: after.lease,
                        ..before
                    },
                )
                .await;
                self.publish().await;
            }
            Step::MembersLatePut => {
                self.trace.push("late_members_of_the_old_worker".into());
                let cursor = cursor_of(&self.worker, SyncKind::Members).await;
                let mut late = envelopes(&self.worker)
                    .await
                    .into_iter()
                    .map(|(_, e)| e)
                    .find(|e| {
                        matches!(&e.payload, EnvelopePayload::Members(p) if p.part == 0)
                            && e.source_id == "incremental"
                    })
                    .unwrap();
                let EnvelopePayload::Members(payload) = &mut late.payload else {
                    unreachable!()
                };
                payload.last = true;
                late.sequence = cursor.sequence + 1;
                late.previous = cursor.last.map(|last| last.id);
                late.lease_generation = cursor.lease.unwrap().epoch - 1;
                late.created_at = fyrr_core::clock::now();
                self.lost
                    .push(listings::put_unconfirmed(&self.worker, late).await);
                self.publish().await;
            }
            Step::Publish | Step::AgeAndClean | Step::Copy | Step::OtherContent => {
                self.trace.push("publish".into());
                self.publish().await;
            }
        }
    }

    /// The ID of the members snapshot that the served identity holds of the source.
    async fn served_members(&self) -> Option<String> {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        let identity: std::sync::Arc<fyrr_core::identity::IdentityArtifact> =
            fyrr_reader::storage::artifact(
                &loaded.config,
                store.as_ref(),
                &ns,
                &head.incarnation,
                &head.identity,
            )
            .await
            .unwrap();
        let input = identity
            .inputs
            .iter()
            .flatten()
            .find(|i| i.id == "incremental")?;
        let batch: fyrr_core::connector::ConnectorBatch = fyrr_writer::secrets::read(
            &loaded.config,
            store.as_ref(),
            &object_store::path::Path::from(format!("{ns}/{}", input.object)),
            fyrr_writer::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let fyrr_core::connector::BatchBody::PrincipalSnapshot(snapshot) = batch.body else {
            panic!("a members snapshot")
        };
        assert_eq!(
            (snapshot.users.len(), snapshot.groups.len()),
            (1, 1),
            "the snapshot is whole"
        );
        Some(snapshot.snapshot_id)
    }

    /// An envelope no cursor confirmed, that grants `a` nine readers.
    async fn unconfirmed(&mut self, sequence: u64, previous: Option<String>, generation: u64) {
        let loaded = fyrr_core::config::load(&self.worker).unwrap();
        let readers = (0..9)
            .map(|n| {
                fyrr_writer::apply::reader_token(
                    &loaded.config,
                    "incremental",
                    &format!("grp:unconfirmed{n}"),
                )
                .unwrap()
            })
            .collect();
        put_envelope_of(
            &self.worker,
            sequence,
            previous,
            generation,
            vec![fyrr_core::connector::DocumentPermission {
                root_id: "a".into(),
                permission_revision: format!("unconfirmed-{sequence}"),
                readers,
                containers: Vec::new(),
            }],
        )
        .await;
    }

    /// The reader tokens of `count` readers `grp:{tag}0`.., sorted: what the
    /// oracle expects a reader to see, whatever the writer wrote.
    fn tokens(&self, tag: &str, count: usize) -> Vec<String> {
        let loaded = fyrr_core::config::load(&self.worker).unwrap();
        let mut tokens: Vec<String> = (0..count)
            .map(|n| {
                fyrr_writer::apply::reader_token(
                    &loaded.config,
                    "incremental",
                    &format!("grp:{tag}{n}"),
                )
                .unwrap()
            })
            .collect();
        tokens.sort();
        tokens
    }

    /// The readers of `a` and of `b` that a state of `counts` readers each states.
    fn principals(&self, counts: (usize, usize)) -> Rights {
        (self.tokens("ra", counts.0), self.tokens("rb", counts.1))
    }

    async fn visible(&self) -> Rights {
        let (head, _) = publication(&self.worker).await;
        let (rights, unpublished) = self.visible_at(head.content.unwrap().lance_version).await;
        assert_eq!(unpublished, [false, false], "the documents are published");
        rights
    }

    /// The rights a reader of the Lance version `version` sees, and which of
    /// `a` and `b` no publication had yet, which nobody reads: a publication
    /// before the content of the source can hold its rights alone.
    async fn visible_at(&self, version: u64) -> (Rights, [bool; 2]) {
        let batch = source_rows_at(&self.worker, "incremental", version).await;
        let mut unpublished = [false; 2];
        let mut readers = |index: usize, root: &str| {
            let mut shown = self.shown.get();
            if roots(&batch).iter().any(|id| id == root) {
                assert!(!self.purged[index], "the purged document {root} is back");
                shown[index] = true;
                self.shown.set(shown);
                let mut readers = row_readers(&batch, root);
                readers.sort();
                readers
            } else {
                assert!(
                    self.purged[index] || !shown[index],
                    "the document {root} is not published: {:?}",
                    roots(&batch)
                );
                unpublished[index] = !self.purged[index];
                Vec::new()
            }
        };
        let rights = (readers(0, "a"), readers(1, "b"));
        (rights, unpublished)
    }

    /// Whether the rights seen are `wanted`, a purged document aside: it has no
    /// rights until its content is fetched again.
    fn same(&self, seen: &Rights, wanted: &Rights) -> bool {
        (self.purged[0] || seen.0 == wanted.0) && (self.purged[1] || seen.1 == wanted.1)
    }

    /// The invariants after a publication.
    async fn check(&mut self) {
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        // 1. The rights are the state after some read that completed, never one
        // older than what was seen, never a partial, unconfirmed or refused one.
        // Every publication since the last check is checked, not only the
        // last: one commit can publish several, and none may show a wrong state.
        if let Some(content) = &head.content {
            let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
            let mut chain =
                fyrr_reader::storage::manifest_chain(store, ns, Some(content.manifest.clone()));
            let mut published = Vec::new();
            while let Some(manifest) = futures::TryStreamExt::try_next(&mut chain).await.unwrap() {
                if manifest.sequence <= self.checked {
                    break;
                }
                for id in &self.lost {
                    assert!(
                        !manifest.envelope_ids.contains(id),
                        "publication {} names {id}, which no cursor confirmed",
                        manifest.sequence
                    );
                }
                // A publication of maintenance, with no envelope, changes no right.
                if !manifest.envelope_ids.is_empty() || manifest.sequence == content.sequence {
                    published.push((manifest.sequence, manifest.lance_version));
                }
            }
            for (sequence, lance_version) in published.into_iter().rev() {
                let (seen, unpublished) = self.visible_at(lance_version).await;
                let version = self
                    .ends
                    .iter()
                    .copied()
                    .filter(|v| *v >= self.seen)
                    .find(|v| {
                        let wanted = self.principals(states_of(*v));
                        (self.purged[0] || unpublished[0] || seen.0 == wanted.0)
                            && (self.purged[1] || unpublished[1] || seen.1 == wanted.1)
                    });
                let version = version.unwrap_or_else(|| {
                    panic!(
                        "publication {sequence}: the rights {seen:?} are not those after a completed read of {:?}, from {} changes",
                        self.ends, self.seen
                    )
                });
                self.seen = version;
            }
            self.checked = content.sequence;
        }
        // 2. What the committer needs of the log is there: every link of the chain
        // from the cursor back to the envelope that was applied.
        let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let cursor = cursor_or_blank(&self.worker).await;
        let applied = match &head.content {
            Some(_) => publication(&self.commit)
                .await
                .1
                .chains
                .get("incremental")
                .and_then(|kinds| kinds.get(&SyncKind::Permissions))
                .map(|end| end.id.clone()),
            None => None,
        };
        let mut next = cursor.last.map(|last| last.id);
        while let Some(id) = next.take() {
            if applied.as_ref() == Some(&id) {
                break;
            }
            let link: PreparedEnvelope = fyrr_reader::storage::read_contract(
                store.as_ref(),
                &ns.clone().join("envelopes").join(format!("{id}.json")),
            )
            .await
            .unwrap_or_else(|_| panic!("the link {id} of the chain is not in the log"));
            next = link.previous;
        }
        // The members served are those of the newest read that was confirmed.
        assert_eq!(self.served_members().await, self.members);
        // So is every link of the content chain, of the members and of the listings.
        for kind in [SyncKind::Content, SyncKind::Members, SyncKind::Reconcile] {
            let applied = match &head.content {
                Some(_) => publication(&self.commit)
                    .await
                    .1
                    .chains
                    .get("incremental")
                    .and_then(|kinds| kinds.get(&kind))
                    .map(|end| end.id.clone()),
                None => None,
            };
            let cursor: Option<fyrr_core::connector::CursorState> =
                fyrr_reader::storage::read_contract(
                    store.as_ref(),
                    &ns.clone()
                        .join("cursors")
                        .join(format!("incremental-{}.json", kind.as_str())),
                )
                .await
                .ok();
            let mut next = cursor.and_then(|state| state.last).map(|last| last.id);
            while let Some(id) = next.take() {
                if applied.as_ref() == Some(&id) {
                    break;
                }
                let link: PreparedEnvelope = fyrr_reader::storage::read_contract(
                    store.as_ref(),
                    &ns.clone().join("envelopes").join(format!("{id}.json")),
                )
                .await
                .unwrap_or_else(|_| panic!("the {} link {id} is not in the log", kind.as_str()));
                next = link.previous;
            }
        }
        // No link of any chain was resolved before an older one.
        assert_prefixes(&self.commit).await;
        // 4. `writer status` counts what the committer has pending.
        let status = command(&self.commit, &["writer", "status"]);
        let pending = fyrr_writer::commit::pending(&loaded.config, &head)
            .await
            .unwrap()
            .len();
        assert_eq!(
            status["pending_envelopes"].as_u64().unwrap() as usize,
            pending,
            "writer status and the committer disagree on what is pending"
        );
    }

    /// 3. Once the faults stop, a valid read unblocks the source.
    async fn recover(&mut self) {
        // A rejection the commit made is seen by the worker only at its next
        // read: a valid read, repeated, always ends in the rights it states.
        let mut rounds = 0;
        loop {
            self.read("final_valid_read");
            for _ in 0..3 {
                self.publish().await;
            }
            rounds += 1;
            if self.published().await
                && self.same(
                    &self.visible().await,
                    &self.principals(states_of(self.completed)),
                )
            {
                break;
            }
            assert!(rounds < 3, "a valid re-read did not unblock the source");
        }
        self.check().await;
        // A document nobody may read stays purged: its content brings nothing back.
        let wanted = states_of(self.completed);
        self.purged = [
            self.purged[0] && wanted.0 == 0,
            self.purged[1] && wanted.1 == 0,
        ];
        self.content += 1;
        let revision = format!("r{}", self.content);
        self.input(None, None);
        worker_sync(&self.worker, &["incremental", "--kind", "content"]);
        for _ in 0..3 {
            self.publish().await;
        }
        let batch = rows(&self.worker).await;
        let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
        for row in 0..batch.num_rows() {
            assert_eq!(
                revisions.value(row),
                revision,
                "the content of the source publishes"
            );
        }
        assert_eq!(
            self.visible().await,
            self.principals(wanted),
            "a document purged comes back with the rights of the source"
        );
        self.check().await;
        let loaded = fyrr_core::config::load(&self.commit).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config)
            .await
            .unwrap()
            .unwrap();
        assert!(
            fyrr_writer::commit::pending(&loaded.config, &head)
                .await
                .unwrap()
                .is_empty(),
            "nothing is left pending"
        );
    }
}

/// The steps the dice of `seed` pick.
fn dealt(seed: u64, length: usize) -> Vec<Step> {
    let mut dice = Dice(seed);
    let total: u64 = STEPS.iter().map(|(_, weight)| weight).sum();
    (0..length)
        .map(|_| {
            let mut pick = dice.below(total);
            STEPS
                .iter()
                .find(|(_, weight)| {
                    let hit = pick < *weight;
                    pick = pick.saturating_sub(*weight);
                    hit
                })
                .map(|(step, _)| *step)
                .unwrap()
        })
        .collect()
}

/// The listing of a source that holds both documents.
fn both_listed() -> Value {
    json!([
        {"last":false,"complete":false,"roots":["a"]},
        {"last":true,"complete":true,"roots":["b"]},
    ])
}

async fn schedule(seed: u64, genesis: bool, steps: &[Step], purge: bool) {
    let (worker, commit, root) = if genesis {
        fixture_host(768, false)
    } else {
        fixture()
    };
    if genesis {
        drop_other_sources(&worker).await;
    }
    let mut run = Run {
        seed,
        genesis,
        trace: Vec::new(),
        worker,
        commit,
        root,
        epoch: 0,
        content: 0,
        other: 0,
        completed: 0,
        seen: 0,
        ends: vec![0],
        checked: 0,
        shown: Default::default(),
        log: Vec::new(),
        last_valid: false,
        last_end: None,
        purged: [false; 2],
        held: None,
        lost: Vec::new(),
        members: None,
        listing: both_listed(),
        redo: false,
    };
    small_groups(&[&run.commit.clone()]);
    // The publications before the schedule are of the fixture.
    if run.published().await {
        run.checked = publication(&run.commit).await.1.sequence;
    }
    // A namespace that is published has had a read: the first change of the source.
    if genesis {
        run.input(None, None);
        worker_sync(&run.worker, &["incremental", "--kind", "content"]);
    } else {
        run.append();
        run.input(None, None);
        worker_sync(
            &run.worker,
            &["incremental", "--kind", "content", "--kind", "permissions"],
        );
        run.completed = 1;
        run.seen = 1;
        run.ends.push(1);
        run.publish().await;
    }
    for step in steps {
        run.step(*step).await;
    }
    if purge {
        run.trace.push("purge".into());
        publish(&run.commit);
        if run.published().await {
            run.check().await;
        }
        command(
            &run.commit,
            &["writer", "source", "purge", "incremental", "--confirm"],
        );
        assert!(source_roots(&run.worker, "incremental").await.is_empty());
        if !genesis {
            assert!(!source_roots(&run.worker, "allowed").await.is_empty());
        }
    } else {
        run.recover().await;
    }
    // The storage of the fixture lives beside its root.
    let storage = super::namespace_copy::storage_of(&run.worker);
    std::fs::remove_dir_all(storage).unwrap();
    std::fs::remove_dir_all(&*run.root).unwrap();
}

/// Bounded schedules of reads that succeed, fail, crash or are refused, of lease
/// takeovers with late puts, of cleanup after the clock passes the age of an
/// envelope, of copy and of purge, over the real worker, committer and reader
/// (#325). A failure prints its seed and trace.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_scheduled_reads_faults_cleanup_and_copy_keep_the_rights_exact_on_storage() {
    for (seed, genesis, steps, purge) in SCRIPTS {
        schedule(seed, genesis, steps, purge).await;
    }
    for (seed, purge) in SCHEDULES {
        schedule(seed, seed % 2 == 1, &dealt(seed, 6), purge).await;
    }
}

/// The sequences each fault of the log needs, as one short schedule each.
#[rustfmt::skip]
const SCRIPTS: [(u64, bool, &[Step], bool); 17] = [
    // A revoke waits when a read after it is refused for a row over the group.
    (101, false, &[Step::ReadOk, Step::Oversize, Step::Publish], false),
    (102, true, &[Step::ReadOk, Step::Oversize, Step::Publish], false),
    // A commit wrote the marker of the read that was refused and died: the older
    // read, accepted, is dropped with it, though it is held back with the content.
    (108, true, &[Step::ReadOk, Step::Oversize, Step::CrashAfterRejection, Step::Publish], false),
    (109, false, &[Step::ReadOk, Step::Oversize, Step::CrashAfterRejection, Step::Publish], false),
    // A marker a commit wrote and died before it published.
    (103, false, &[Step::ReadOk, Step::CrashAfterRejection, Step::Publish, Step::ReadOk, Step::Publish], false),
    // An envelope of 0.1, that no chain confirms.
    (104, false, &[Step::Debris, Step::Publish, Step::ReadOk, Step::Publish], false),
    // Reads nobody published when the clock passes their age, and a purge.
    (105, false, &[Step::ReadOk, Step::ReadOk, Step::ReadFails, Step::AgeAndClean, Step::LatePut], false),
    (106, false, &[Step::ReadOk, Step::Takeover, Step::LatePut, Step::CrashAfterPut, Step::Publish, Step::ReadCrashAfterCursor, Step::Publish, Step::Copy], false),
    // Content that no cursor confirmed, then a read of the same revisions (#331).
    (110, false, &[Step::ContentCrashAfterPut, Step::Publish, Step::ContentRead, Step::ReadOk, Step::Publish], false),
    (111, true, &[Step::ContentCrashAfterPut, Step::ContentCrashAfterPut, Step::ContentRead, Step::Publish], false),
    (112, false, &[Step::ReadOk, Step::ContentCrashAfterPut, Step::CrashAfterPut, Step::ContentRead, Step::AgeAndClean, Step::ContentRead], false),
    // Listings that no cursor confirmed, then one of the same sequence (#331).
    (113, false, &[Step::ListingCrashAfterPut, Step::ListingRead, Step::ListingLatePut, Step::ListingCrashAfterPut, Step::ReadOk, Step::ListingRead], false),
    (114, true, &[Step::ListingCrashAfterPut, Step::ListingRead, Step::ReadOk, Step::Publish, Step::ListingLatePut, Step::ListingRead], false),
    (115, false, &[Step::ListingRead, Step::ListingCrashAfterPut, Step::ListingLatePut, Step::AgeAndClean, Step::ListingRead, Step::ContentRead], true),
    // Members that no cursor confirmed, then a read of the same sequence (#331).
    (116, false, &[Step::MembersCrashAfterPut, Step::MembersRead, Step::MembersLatePut, Step::MembersCrashAfterPut, Step::ReadOk, Step::MembersRead], false),
    (117, true, &[Step::MembersCrashAfterPut, Step::MembersRead, Step::ReadOk, Step::Publish, Step::MembersLatePut, Step::MembersRead], false),
    (118, false, &[Step::MembersRead, Step::MembersCrashAfterPut, Step::MembersLatePut, Step::AgeAndClean, Step::MembersRead, Step::ContentRead, Step::ListingRead], true),
];

const SCHEDULES: [(u64, bool); 4] = [(2, false), (3, false), (4, false), (5, true)];

/// The IDs of the envelopes in the log.
async fn envelope_ids(config: &Path) -> BTreeSet<String> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    futures::TryStreamExt::try_collect::<Vec<_>>(object_store::ObjectStore::list(
        store.as_ref(),
        Some(&ns.join("envelopes")),
    ))
    .await
    .unwrap()
    .into_iter()
    .filter_map(|object| {
        object
            .location
            .filename()
            .and_then(|name| name.strip_suffix(".json"))
            .map(str::to_owned)
    })
    .collect()
}

/// Puts `state` as the stored cursor of its source and kind, without its
/// lease: what a worker that died before a cursor write leaves.
async fn put_cursor(config: &Path, state: &fyrr_core::connector::CursorState) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .put(
            &ns.join("cursors")
                .join(format!("{}-{}.json", state.source_id, state.kind.as_str())),
            write_contract(state).into(),
        )
        .await
        .unwrap();
}

/// Removes the content cursor of `incremental`, as an operator who lost it.
async fn lose_content_cursor(config: &Path) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, ns) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    store
        .delete(&ns.join("cursors").join("incremental-content.json"))
        .await
        .unwrap();
}

/// A content cursor lost while a publication is in flight is made again only
/// once it is published: the new cursor confirms what that publication
/// applied, and the source is not blocked by a chain that misses it (#422).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_content_cursor_waits_for_a_publication_in_flight_on_storage() {
    let (worker, commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    // The committer stops once the manifest of r2 is written, before the head
    // names it, holding the namespace lease.
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (gate, hook) = super::corrections::RequestGate::new(|request, _, after| {
        after && request.starts_with("PUT /local/") && request.contains("/publications/")
    });
    let (proxied_endpoint, proxy) = super::corrections::proxy_at_boundary(
        endpoint,
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let proxied = super::corrections::proxied(&commit, &proxied_endpoint);
    let committer = std::thread::spawn(move || command(&proxied, &["writer", "commit"]));
    gate.entered();
    lose_content_cursor(&worker).await;
    input(
        &root,
        json!({"epoch":3,"content":[[doc("a","r3","fixture document 0")]]}),
    );
    let refused = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(
        !refused.status.success(),
        "the cursor is made under the namespace lease"
    );
    assert!(
        String::from_utf8_lossy(&refused.stdout).contains("committer_busy"),
        "{}",
        String::from_utf8_lossy(&refused.stdout)
    );
    gate.release();
    committer.join().unwrap();
    drop(gate);
    drop(proxy);
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    let status = command(&commit, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert_eq!(status["pending_envelopes"], 0, "{status}");
    let batch = rows(&worker).await;
    let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(revisions.value(row), "r3");
}

/// A content cursor lost after a read of it was rejected reads the source from
/// the start: the marker of the rejection does not rewind the new cursor to
/// where the rejected read started (#422).
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_lost_content_cursor_after_a_rejection_reads_from_the_start_on_storage() {
    let (worker, commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("a","r1","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("a","r2","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    publish(&commit);
    let (head, _) = publication(&commit).await;
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let taken = fyrr_writer::commit::taken(&loaded.config, &head)
        .await
        .unwrap();
    assert!(
        !taken.open_rejections.is_empty(),
        "the read of r2 is rejected as expired"
    );
    lose_content_cursor(&worker).await;
    input(
        &root,
        json!({"epoch":3,"capture_cursors":true,"content":[[doc("a","r3","fixture document 0")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let captured: Value =
        serde_json::from_slice(&std::fs::read(root.join("content-cursor.json")).unwrap()).unwrap();
    assert!(
        captured.is_null(),
        "a lost content cursor reads from the start: {captured}"
    );
    publish(&commit);
    let batch = rows(&worker).await;
    let revisions = fyrr_writer::apply::strings(&batch, "source_revision").unwrap();
    let row = roots(&batch).iter().position(|id| id == "a").unwrap();
    assert_eq!(revisions.value(row), "r3");
}

/// A members read in two parts whose first part is over age: the commit rejects
/// it, and the part that ends the read is rejected with it, never applied
/// without it. `permissions`: a fresh permissions read is pending beside it.
async fn members_part_over_age(permissions: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let members = async || {
        let mut found: Vec<_> = envelopes(&worker)
            .await
            .into_iter()
            .map(|(_, e)| e)
            .filter(|e| e.source_id == "incremental" && e.kind == SyncKind::Members)
            .collect();
        found.sort_by_key(|e| e.sequence);
        found
    };
    let known: BTreeSet<_> = members().await.into_iter().map(|e| e.envelope_id).collect();
    let mut read = json!({"epoch":2,"members":[
        {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],
         "groups":[{"id":"child","members":[]}]},
        {"last":true,"groups":[{"id":"group","members":["grp:child"]}]}]});
    if permissions {
        read["permissions"] = json!([[{"id":"b","revision":"p2","readers":["grp:group"]}]]);
    }
    input(&root, read);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let read: Vec<_> = members()
        .await
        .into_iter()
        .filter(|e| !known.contains(&e.envelope_id))
        .collect();
    assert_eq!(read.len(), 2, "{read:?}");
    age(&worker, &read[0].envelope_id, 4).await;
    let mut beside = Vec::new();
    if permissions {
        let before: BTreeSet<_> = permission_envelopes(&worker)
            .await
            .into_iter()
            .map(|e| e.envelope_id)
            .collect();
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
        beside = permission_envelopes(&worker)
            .await
            .into_iter()
            .filter(|e| !before.contains(&e.envelope_id))
            .collect();
        assert!(!beside.is_empty());
    }
    publish(&commit);
    let first = resolved(&commit, &read[0].envelope_id).await;
    let last = resolved(&commit, &read[1].envelope_id).await;
    let mut states = Vec::new();
    for e in &beside {
        states.push(resolved(&commit, &e.envelope_id).await);
    }
    assert_eq!(
        (first, last),
        ((false, true), (false, true)),
        "first part, last part; permissions read {states:?}"
    );
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_part_over_age_rejects_the_rest_of_its_read_on_storage() {
    members_part_over_age(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_part_over_age_rejects_the_rest_of_its_read_beside_permissions_on_storage()
 {
    members_part_over_age(true).await;
}

/// A part of a members read that is not there holds the read whole, also when the
/// other is over age: nothing of it is rejected or applied without the rest. Once
/// it is there the read is rejected whole, and its replacement is applied.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_members_read_waits_for_its_late_part_and_is_rejected_whole_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let members = async || {
        let mut found: Vec<_> = envelopes(&worker)
            .await
            .into_iter()
            .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Members)
            .collect();
        found.sort_by_key(|(_, e)| (e.rejection_generation, e.sequence));
        found
    };
    let known = members().await.len();
    input(
        &root,
        json!({"epoch":2,"members":[
        {"last":false,"users":[{"id":"u","email":"fixture@example.test","email_verification":"verified_corporate","active":true}],
         "groups":[{"id":"child","members":[]}]},
        {"last":true,"groups":[{"id":"group","members":["grp:child"]}]}]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let read = members().await.split_off(known);
    assert_eq!(read.len(), 2, "{read:?}");
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let (store, _) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    age(&worker, &read[0].1.envelope_id, 4).await;
    for (late, _) in &read {
        let bytes = store.get(late).await.unwrap().bytes().await.unwrap();
        store.delete(late).await.unwrap();
        publish(&commit);
        for (_, part) in &read {
            assert_eq!(
                resolved(&commit, &part.envelope_id).await,
                (false, false),
                "{late} is not there"
            );
        }
        let status = command(&commit, &["writer", "status"]);
        assert_eq!(
            status["blocked_sources"],
            json!(["incremental"]),
            "{status}"
        );
        store.put(late, bytes.into()).await.unwrap();
    }
    publish(&commit);
    for (_, part) in &read {
        assert_eq!(resolved(&commit, &part.envelope_id).await, (false, true));
    }
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    let replacement = members().await.split_off(known + 2);
    assert!(!replacement.is_empty());
    publish(&commit);
    for (_, part) in &replacement {
        assert!(part.rejection_generation > read[1].1.rejection_generation);
        assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
    }
}

/// The listing envelopes of the fixture source with their paths, in sequence order.
async fn listing_envelopes(config: &Path) -> Vec<(object_store::path::Path, PreparedEnvelope)> {
    let mut found: Vec<_> = envelopes(config)
        .await
        .into_iter()
        .filter(|(_, e)| e.source_id == "incremental" && e.kind == SyncKind::Reconcile)
        .collect();
    found.sort_by_key(|(_, e)| e.sequence);
    found
}

/// A listing of `parts`, the last of them complete, that names `a` alone.
fn list_a_in_parts(worker: &Path, root: &Path, epoch: u64, parts: usize) {
    let listing: Vec<_> = (0..parts)
        .map(|part| {
            let last = part + 1 == parts;
            json!({"last":last,"complete":last,"roots":if part == 0 { vec!["a"] } else { vec![] }})
        })
        .collect();
    input(root, json!({"epoch":epoch,"listing":listing}));
    worker_sync(worker, &["incremental", "--kind", "reconcile"]);
}

/// A listing with a part over age, the first, a middle or the last one, is
/// rejected whole in one commit and deletes nothing. A newer listing of the
/// source that waits beside it, the content and the permissions are applied,
/// and the replacement of the rejected listing deletes what it does not name.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_is_rejected_whole_when_one_of_its_parts_is_on_storage() {
    use futures::TryStreamExt;
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    for (at, epoch) in [(0, 10), (1, 20), (2, 30)] {
        let known = listing_envelopes(&worker).await.len();
        list_a_in_parts(&worker, &root, epoch, 3);
        let parts: Vec<_> = listing_envelopes(&worker).await.split_off(known);
        assert_eq!(parts.len(), 3);
        age(&worker, &parts[at].1.envelope_id, 4).await;
        // One listing more waits, whole, and content and permissions beside it.
        let revision = format!("r{epoch}");
        input(
            &root,
            json!({"epoch":epoch + 1,
                "listing":[{"last":true,"complete":true,"roots":["a","b"]}],
                "content":[[doc("a",&revision,"fixture document 0")]],
                "permissions":[[{"id":"b","revision":format!("p{epoch}"),"readers":["grp:group"]}]]}),
        );
        for kind in ["reconcile", "content", "permissions"] {
            worker_sync(&worker, &["incremental", "--kind", kind]);
        }
        let beside: Vec<_> = pending_envelopes(&worker)
            .await
            .into_iter()
            .map(|e| e.envelope_id)
            .filter(|id| parts.iter().all(|(_, part)| part.envelope_id != *id))
            .collect();
        assert!(beside.len() >= 3, "{beside:?}");
        publish(&commit);
        for (_, part) in &parts {
            assert_eq!(
                resolved(&commit, &part.envelope_id).await,
                (false, true),
                "part {at} over age: {part:?}"
            );
        }
        for id in &beside {
            assert_eq!(resolved(&commit, id).await, (true, false), "{id}");
        }
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
        // All parts in the same publication.
        let loaded = fyrr_core::config::load(&worker).unwrap();
        let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
        let served = publication(&commit).await.0.content.unwrap().manifest;
        let manifests: Vec<_> =
            fyrr_reader::storage::manifest_chain(store, namespace, Some(served))
                .try_collect()
                .await
                .unwrap();
        let before = manifests.iter().find_map(|manifest| {
            let end = manifest.chains["incremental"].get(&SyncKind::Reconcile);
            let end = end.map_or(0, |end| end.sequence);
            (end < parts.last().unwrap().1.sequence).then_some(end)
        });
        assert!(before.unwrap() < parts[0].1.sequence, "part {at} over age");
        // The worker reads the listing again whole, from no cursor, in a newer
        // generation, and that listing is applied.
        let known = listing_envelopes(&worker).await.len();
        list_a_in_parts(&worker, &root, epoch + 2, 2);
        let replacement: Vec<_> = listing_envelopes(&worker).await.split_off(known);
        assert_eq!(replacement.len(), 2);
        assert_eq!(replacement[0].1.cursor.start, None, "part {at} over age");
        assert!(
            replacement[0].1.rejection_generation > parts[0].1.rejection_generation,
            "part {at} over age"
        );
        publish(&commit);
        for (_, part) in &replacement {
            assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
        }
        assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
        // `b` is back for the next listing.
        input(
            &root,
            json!({"epoch":epoch + 3,"content":[[doc("b",&revision,"fixture document 1")]]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "content"]);
        publish(&commit);
        assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    }
}

/// Reads a listing of the parts `a`, then `rest`, the last of them complete; its
/// worker puts those after the first `landed` only after `meanwhile`.
async fn list_late(
    worker: &Path,
    root: &Path,
    rest: &[Vec<&str>],
    landed: usize,
    meanwhile: impl AsyncFnOnce(),
) {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    let mut listing = vec![json!({"last":false,"complete":false,"roots":["a"]})];
    for (at, roots) in rest.iter().enumerate() {
        let last = at + 1 == rest.len();
        listing.push(json!({"last":last,"complete":last,"roots":roots}));
    }
    input(root, json!({"epoch":2,"listing":listing}));
    let puts = AtomicUsize::new(0);
    let (gate, hook) = super::corrections::RequestGate::new(move |request, _, after| {
        !after
            && request.starts_with("PUT ")
            && request.contains("/envelopes/")
            && puts.fetch_add(1, Ordering::SeqCst) == landed
    });
    let (proxy, guard) = super::corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        std::sync::Arc::new(AtomicBool::new(false)),
        hook,
    );
    let gate = gate;
    let late = worker_command(&super::corrections::proxied(worker, &proxy))
        .args(["writer", "sync", "incremental", "--kind", "reconcile"])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    assert_eq!(listing_envelopes(worker).await.len(), landed);
    meanwhile().await;
    gate.release();
    let output = late.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    drop(guard);
}

/// The last part of a listing lands after the commit that rejected its first one
/// for its age, when `replaced` after the replacement listing too: it is refused
/// and deletes nothing, and the replacement is applied.
async fn late_listing_part(replaced: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    list_late(&worker, &root, &[vec![]], 1, async || {
        let first = listing_envelopes(&worker).await.remove(0).1.envelope_id;
        age(&worker, &first, 4).await;
        publish(&commit);
        assert_eq!(resolved(&commit, &first).await, (false, true));
    })
    .await;
    let late = listing_envelopes(&worker).await.pop().unwrap().1;
    let replace = async || {
        input(
            &root,
            json!({"epoch":3,"listing":[{"last":true,"complete":true,"roots":["a","b"]}]}),
        );
        worker_sync(&worker, &["incremental", "--kind", "reconcile"]);
        listing_envelopes(&worker).await.pop().unwrap().1
    };
    let mut replacement = None;
    if replaced {
        replacement = Some(replace().await);
    }
    publish(&commit);
    assert_eq!(
        resolved(&commit, &late.envelope_id).await,
        (false, true),
        "late part"
    );
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
    let replacement = match replacement {
        Some(replacement) => replacement,
        None => {
            let replacement = replace().await;
            publish(&commit);
            replacement
        }
    };
    assert!(replacement.rejection_generation > late.rejection_generation);
    assert_eq!(
        resolved(&commit, &replacement.envelope_id).await,
        (true, false),
        "replacement"
    );
    assert_eq!(source_roots(&worker, "incremental").await, ["a", "b"]);
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_part_of_a_rejected_listing_deletes_nothing_on_storage() {
    late_listing_part(false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_part_of_a_rejected_listing_spares_its_replacement_on_storage() {
    late_listing_part(true).await;
}

/// A commit killed after its first write of `at`; of `/head.json ` the one of its
/// first publication. Its lease is over.
async fn killed_commit(commit: &Path, at: &'static str) {
    use std::sync::{Arc, atomic::AtomicBool};
    let head = async || {
        let loaded = fyrr_core::config::load(commit).unwrap();
        let head = fyrr_reader::storage::optional_head(&loaded.config).await;
        head.unwrap().unwrap()
    };
    let before = head().await.content.map_or(0, |p| p.sequence);
    // A head before that of the first publication only takes or renews the lease.
    let (gate, hook) = super::corrections::RequestGate::new(move |request, body, after| {
        after
            && request.starts_with("PUT ")
            && request.contains(at)
            && (at != "/head.json "
                || serde_json::from_slice::<Value>(body)
                    .is_ok_and(|head| head["content"]["sequence"].as_u64() == Some(before + 1)))
    });
    let (proxy, guard) = super::corrections::proxy_at_boundary(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let gate = gate;
    let mut committer = super::coordination::CommitProcess::spawn_command(
        &super::corrections::proxied(commit, &proxy),
        &["writer", "commit"],
        Arc::new(AtomicBool::new(false)),
    );
    gate.entered();
    committer.child().kill().unwrap();
    assert!(!committer.finish_bounded().status.success());
    gate.release();
    drop(guard);
    let lease = head().await.lease.unwrap();
    let remaining = (lease.expires_at - fyrr_core::clock::now())
        .to_std()
        .unwrap_or_default();
    fyrr_core::clock::advance(remaining + std::time::Duration::from_millis(50)).unwrap();
}

/// The committer of a listing of two parts, whose deletes are over the rows of a
/// group, dies after `at` and the parts are over age when it runs again. With its
/// first part `published` the listing was accepted before the crash and is
/// finished; before that it is rejected whole and deletes nothing.
async fn interrupted_listing(at: &'static str, published: bool) {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    input(
        &root,
        json!({"epoch":2,"content":[[doc("c","r1","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    one_row_groups(&commit);
    list_a_in_parts(&worker, &root, 3, 2);
    let parts = listing_envelopes(&worker).await;
    killed_commit(&commit, at).await;
    fyrr_core::clock::advance(std::time::Duration::from_secs(4 * 86_400)).unwrap();
    let served = source_roots(&worker, "incremental").await;
    assert_eq!(served.len(), if published { 2 } else { 3 }, "{served:?}");
    publish(&commit);
    let mut states = Vec::new();
    for (_, part) in &parts {
        states.push(resolved(&commit, &part.envelope_id).await);
    }
    let roots = source_roots(&worker, "incremental").await;
    let expected: (_, &[&str]) = if published {
        ((true, false), &["a"])
    } else {
        ((false, true), &["a", "b", "c"])
    };
    assert_eq!(
        (states, roots),
        (
            vec![expected.0; 2],
            expected.1.iter().map(|id| id.to_string()).collect()
        ),
        "(applied, rejected) of the parts and the documents after {at}"
    );
    list_a_in_parts(&worker, &root, 4, 2);
    publish(&commit);
    assert_eq!(source_roots(&worker, "incremental").await, ["a"], "{at}");
}

/// Killed after the first delete, and after the manifest that no head names.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_interrupted_before_its_first_publication_deletes_nothing_on_storage()
{
    interrupted_listing("/_versions/", false).await;
    interrupted_listing("/publications/", false).await;
}

#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_listing_interrupted_between_its_publications_is_finished_on_storage() {
    interrupted_listing("/head.json ", true).await;
}

/// The other parts of a listing land after a commit applied the first one, over
/// age or over the bounds of a group: the listing is finished.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_late_part_of_a_begun_listing_is_finished_on_storage() {
    for aged in [true, false] {
        let (worker, commit, root) = fixture();
        publish_initial(&worker, &commit, &root);
        list_late(
            &worker,
            &root,
            &[vec!["x", "y"], vec!["x", "y"]],
            2,
            async || {
                publish(&commit);
            },
        )
        .await;
        let parts = listing_envelopes(&worker).await;
        for (_, part) in &parts[..2] {
            assert_eq!(resolved(&commit, &part.envelope_id).await, (true, false));
        }
        if aged {
            // Cleanup keeps the parts that are taken, which the last one needs.
            for (_, part) in &parts {
                age(&worker, &part.envelope_id, 4).await;
            }
            command(&commit, &["writer", "maintain"]);
            command(&commit, &["writer", "maintain"]);
        } else {
            one_row_groups(&commit);
        }
        publish(&commit);
        for (_, part) in &parts {
            assert_eq!(
                resolved(&commit, &part.envelope_id).await,
                (true, false),
                "aged: {aged}, {part:?}"
            );
        }
        assert_eq!(source_roots(&worker, "incremental").await, ["a"]);
    }
}

/// A prepared content batch through the provider boundary: documents of many
/// sections with their own vectors and documents too large to keep. The rows
/// are prepared once checked, the large ones quarantined, the cursor moves on
/// and the rest is published with the vectors the source gave.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_batch_of_sections_with_vectors_and_oversized_documents_on_storage() {
    let (worker, commit, root) = fixture();
    let text = std::fs::read_to_string(&worker).unwrap();
    let text = text.replace("[reader]", "[writer]\ndocument_max_bytes='64KiB'\n[reader]");
    std::fs::write(&worker, text).unwrap();
    let (kept, sections) = (24, 8);
    let mut docs: Vec<Value> = (0..kept)
        .map(|d| {
            let texts: Vec<String> = (0..sections)
                .map(|s| format!("document {d} section {s}"))
                .collect();
            let vectors: Vec<Vec<f32>> = (0..sections)
                .map(|s| {
                    (0..1024)
                        .map(|i| (((d * sections + s) * 1024 + i) as f32).sin())
                        .collect()
                })
                .collect();
            let readers: Vec<[&str; 1]> = (0..sections).map(|_| ["grp:group"]).collect();
            json!({"id": format!("m{d}"), "revision": "r1", "texts": texts,
                   "vectors": vectors, "section_readers": readers})
        })
        .collect();
    docs.extend((0..2).map(|d| doc(&format!("q{d}"), "r1", &"x".repeat(70 * 1024))));
    input(&root, json!({"epoch":5,"content":[docs]}));
    let output = super::coordination::worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    let stats = &result["kinds"][0]["stats"];
    assert_eq!(stats["upserts"], kept + 2, "{result}");
    assert_eq!(stats["sections"], kept * sections + 2, "{result}");
    assert_eq!(stats["quarantined"], 2, "{result}");
    assert_eq!(stats["cursor_advanced"], true, "{result}");
    // The vectors are the sections' own: none of them is embedded.
    assert_eq!(result["kinds"][0]["cache_misses"], 0, "{result}");
    assert_eq!(result["kinds"][0]["paid_calls"], 0, "{result}");
    publish(&commit);
    let served = source_roots(&commit, "incremental").await;
    for d in 0..kept {
        assert!(served.contains(&format!("m{d}")), "m{d}: {served:?}");
    }
    assert!(!served.iter().any(|id| id.starts_with('q')), "{served:?}");
}

/// A permissions envelope for many roots reads their rows a page of roots at a
/// time, not with a scan of its own for each: its commit makes fewer storage
/// reads than roots. Every record gets its own root's readers, those of a root
/// of more records than one step of a scan reads too, and a reader taken away
/// leaves every record of that root.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_permissions_of_many_roots_read_their_rows_in_pages_on_storage() {
    use arrow_array::cast::AsArray;
    let (n, records_of_p0) = (300, 129);
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let ids: Vec<usize> = (0..n).collect();
    let batches = |document: &dyn Fn(usize) -> Value| -> Vec<Vec<Value>> {
        ids.chunks(200)
            .map(|chunk| chunk.iter().map(|i| document(*i)).collect())
            .collect()
    };
    let vector =
        |i: usize| -> Vec<f32> { (0..1024).map(|d| ((i * 1024 + d) as f32).sin()).collect() };
    let content = batches(&|i| {
        // p0 holds `records` records, one a section; the rest one each.
        let sections = if i == 0 { records_of_p0 } else { 1 };
        let texts: Vec<String> = (0..sections)
            .map(|s| format!("document {i} section {s}"))
            .collect();
        let vectors: Vec<Vec<f32>> = (0..sections)
            .map(|s| vector(i * records_of_p0 + s))
            .collect();
        json!({"id": format!("p{i}"), "revision": "r1", "texts": texts, "vectors": vectors,
               "section_readers": vec![Value::Null; sections]})
    });
    input(&root, json!({"epoch":2,"content":content}));
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    publish(&commit);
    // What each root is granted at `epoch`: p0 loses a reader at 4, p1 has
    // another one throughout.
    let granted = |epoch: u64, i: usize| -> Vec<&'static str> {
        match (epoch, i) {
            (4, 0) => vec!["grp:group"],
            (_, 1) => vec!["grp:group", "usr:other"],
            _ => vec!["grp:group", "usr:extra"],
        }
    };
    let grant = |epoch: u64| {
        let permissions = batches(
            &|i| json!({"id": format!("p{i}"), "revision": format!("p{epoch}"), "readers": granted(epoch, i)}),
        );
        input(&root, json!({"epoch":epoch,"permissions":permissions}));
        worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    };
    let loaded = fyrr_core::config::load(&commit).unwrap().config;
    // Every record of every `p` root holds the tokens of what its root was granted.
    let check = async |epoch: u64| {
        let rows = rows(&commit).await;
        let roots = rows.column_by_name("root_id").unwrap().as_string::<i32>();
        let readers = rows.column_by_name("readers").unwrap().as_list::<i32>();
        let mut records = std::collections::BTreeMap::<usize, usize>::new();
        for row in 0..rows.num_rows() {
            let Some(at) = roots.value(row).strip_prefix('p') else {
                continue;
            };
            let at: usize = at.parse().unwrap();
            let tokens = readers.value(row);
            let tokens = tokens.as_string::<i32>();
            let tokens: std::collections::BTreeSet<String> = (0..tokens.len())
                .map(|t| tokens.value(t).to_owned())
                .collect();
            let expected: std::collections::BTreeSet<String> = granted(epoch, at)
                .into_iter()
                .map(|reader| {
                    fyrr_writer::apply::reader_token(&loaded, "incremental", reader).unwrap()
                })
                .collect();
            assert_eq!(tokens, expected, "p{at} at {epoch}");
            *records.entry(at).or_default() += 1;
        }
        assert_eq!(records.len(), n, "{epoch}");
        assert_eq!(records[&0], records_of_p0, "{epoch}");
    };
    grant(3);
    let log = root.join("objects.jsonl");
    let output = super::coordination::host_command(&commit)
        .args(["writer", "commit"])
        .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", report(&output));
    let text = std::fs::read_to_string(&log).unwrap();
    let gets = text
        .lines()
        .filter(|line| line.contains("\"method\":\"GET\""))
        .count();
    assert!(
        0 < gets && gets < n,
        "the commit of {n} roots' permissions made {gets} GETs"
    );
    check(3).await;
    grant(4);
    publish(&commit);
    check(4).await;
}

/// A content envelope that an earlier kind of the worker listed, and that is
/// gone when a later kind's provider asks for the revisions, is read from
/// storage as it is without the index: the read fails, nothing of it is handed
/// over, and the later kind's cursor moves to no position.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_gone_before_a_later_kind_reads_it_fails_that_kind_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    input(
        &root,
        json!({"epoch":2,"gate":"members","gate_revisions":["pending"],"content":[],
            "members":[{"users":[{"id":"u","email":"a@example.test","active":true}],"groups":[]}]}),
    );
    // The content kind lists the envelope; the members kind does not list.
    let mut child = worker_command(&worker)
        .args([
            "writer",
            "sync",
            "incremental",
            "--kind",
            "content",
            "--kind",
            "members",
            "--full",
        ])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let ready = root.join("gate-ready");
    let started = std::time::Instant::now();
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the worker ended early"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let (store, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    store.delete(&path).await.unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{report}");
    let members = report["kinds"]
        .as_array()
        .unwrap()
        .iter()
        .find(|k| k["kind"] == "members")
        .unwrap();
    assert_eq!(members["error"], "storage_unavailable", "{report}");
    assert!(!root.join("revisions-seen.json").exists(), "{report}");
    // The members read never completed: its cursor names no position.
    assert_eq!(cursor_of(&worker, SyncKind::Members).await.cursor, None);
}

/// A content envelope that this kind's scan listed, and that is gone when its
/// provider asks for the revisions, fails the read as its read from storage
/// does: nothing of it is handed over, and the next read, which no longer
/// lists it, asks the provider for that content again.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_gone_before_its_kind_reads_it_fails_that_kind_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let before = cursor_of(&worker, SyncKind::Content).await;
    input(
        &root,
        json!({"epoch":2,"gate":"content","gate_revisions":["pending"],"content":[]}),
    );
    let mut child = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let ready = root.join("gate-ready");
    let started = std::time::Instant::now();
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the worker ended early"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let (store, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    store.delete(&path).await.unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{report}");
    assert_eq!(
        report["kinds"][0]["error"], "storage_unavailable",
        "{report}"
    );
    assert!(!root.join("revisions-seen.json").exists(), "{report}");
    assert_eq!(
        cursor_of(&worker, SyncKind::Content).await.last,
        before.last
    );
}

/// The pending revisions read an envelope where they read it before: one that
/// is gone after the revisions were looked up, and before the next ones are
/// read, fails the read as it does without the index.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_gone_before_the_next_revisions_fails_that_kind_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let before = cursor_of(&worker, SyncKind::Content).await;
    input(
        &root,
        json!({"epoch":2,"gate_between":"content","gate_revisions":["pending"],"content":[]}),
    );
    let mut child = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let ready = root.join("gate-ready");
    let started = std::time::Instant::now();
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the worker ended early"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    let (store, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    store.delete(&path).await.unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(!output.status.success(), "{report}");
    assert_eq!(
        report["kinds"][0]["error"], "storage_unavailable",
        "{report}"
    );
    assert!(!root.join("revisions-seen.json").exists(), "{report}");
    assert_eq!(
        cursor_of(&worker, SyncKind::Content).await.last,
        before.last
    );
}

/// With a row limit, the row budget reads the pending envelopes before the
/// provider starts. One replaced under its key after that, before the provider
/// looks its revisions up, is seen in its new version by the lookup and by the
/// next revisions alike, as it is without the index.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_replaced_after_the_row_budget_is_seen_as_replaced_on_storage() {
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let text = std::fs::read_to_string(&worker).unwrap();
    assert!(text.contains("id='incremental'\n"));
    std::fs::write(
        &worker,
        text.replace("id='incremental'\n", "id='incremental'\nrow_error=100\n"),
    )
    .unwrap();
    input(
        &root,
        json!({"epoch":2,"gate":"content","gate_revisions":["pending"],"content":[]}),
    );
    let mut child = worker_command(&worker)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let ready = root.join("gate-ready");
    let started = std::time::Instant::now();
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the worker ended early"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    // The same envelope, its document at r3: another object under the key.
    let (store, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    let mut envelope: Value =
        serde_json::from_slice(&store.get(&path).await.unwrap().bytes().await.unwrap()).unwrap();
    for document in envelope["payload"]["documents"].as_array_mut().unwrap() {
        if document["root_id"] == "pending" {
            document["source_revision"] = json!("r3");
        }
    }
    store
        .put(&path, serde_json::to_vec(&envelope).unwrap().into())
        .await
        .unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(output.status.success(), "{report}");
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    assert_eq!(
        seen,
        json!({"lookup": {"pending": "r3"}, "next": [["pending", "r3"]]}),
        "{report}"
    );
}

/// With a row limit, the revisions are looked up (r2); then the pending envelope
/// is replaced under its key (r3), and deleted right after storage first
/// answers for it while the next revisions are read. That one answer is the
/// envelope's read, as without the index: the next revisions show r3, and the
/// read succeeds.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_an_envelope_replaced_then_gone_after_its_next_read_is_seen_as_read_on_storage()
{
    let (worker, _commit, root) = fixture();
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let text = std::fs::read_to_string(&worker).unwrap();
    assert!(text.contains("id='incremental'\n"));
    std::fs::write(
        &worker,
        text.replace("id='incremental'\n", "id='incremental'\nrow_error=100\n"),
    )
    .unwrap();
    input(
        &root,
        json!({"epoch":2,"gate_between":"content","gate_revisions":["pending"],"content":[]}),
    );
    let (retiring, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    let go = root.join("gate-go");
    let retiring_key = path.clone();
    let fired = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let observed = fired.clone();
    let hook: super::corrections::BoundaryHook = std::sync::Arc::new(move |request, _, after| {
        if after
            && go.exists()
            && request.contains(retiring_key.as_ref())
            && (request.starts_with("GET ") || request.starts_with("HEAD "))
            && !observed.swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(retiring.delete(&retiring_key)).unwrap();
        }
        false
    });
    let (endpoint, _proxy) = super::corrections::proxy_at_boundary(
        "local-storage".into(),
        std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        hook,
    );
    let proxied = super::corrections::proxied(&worker, &endpoint);
    let mut child = worker_command(&proxied)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let ready = root.join("gate-ready");
    let started = std::time::Instant::now();
    while !ready.exists() {
        assert!(
            child.try_wait().unwrap().is_none(),
            "the worker ended early"
        );
        assert!(started.elapsed() < std::time::Duration::from_secs(60));
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    // The same envelope, its document at r3: another object under the key.
    let (store, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    let mut envelope: Value =
        serde_json::from_slice(&store.get(&path).await.unwrap().bytes().await.unwrap()).unwrap();
    for document in envelope["payload"]["documents"].as_array_mut().unwrap() {
        if document["root_id"] == "pending" {
            document["source_revision"] = json!("r3");
        }
    }
    store
        .put(&path, serde_json::to_vec(&envelope).unwrap().into())
        .await
        .unwrap();
    std::fs::write(root.join("gate-go"), "").unwrap();
    let output = child.wait_with_output().unwrap();
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
    assert!(output.status.success(), "{report}");
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    assert_eq!(
        seen,
        json!({"lookup": {"pending": "r2"}, "next": [["pending", "r3"]]}),
        "{report}"
    );
}

/// On S3, the waiting envelopes a content kind listed are read where they were
/// read before, each in one GET, and none in any other request: as many as
/// without the index (the scan, the row budget with a row limit, the summary
/// and the next revisions, once each). Every GET but the scan's carries the
/// listing's e-tag, and S3 answers it with 304.
#[tokio::test]
#[ignore = "real CLI and real S3; scripts/ci"]
async fn incremental_waiting_envelopes_are_read_conditionally_on_real_s3() {
    let (worker, _commit, root) = fixture_on(Backend::S3);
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
    let k = waiting.len();
    assert_eq!(k, 3);
    let text = std::fs::read_to_string(&worker).unwrap();
    for (epoch, limit, reads) in [(10u64, None, 3), (11, Some(1000), 4)] {
        let config = root.join(format!("s3-reads-{epoch}.toml"));
        std::fs::write(
            &config,
            match limit {
                Some(limit) => text.replace(
                    "id='incremental'\n",
                    &format!("id='incremental'\nrow_error={limit}\n"),
                ),
                None => text.clone(),
            },
        )
        .unwrap();
        input(
            &root,
            json!({"epoch":epoch,"record_revisions":["d1"],"content":[]}),
        );
        let log = root.join(format!("s3-reads-{epoch}.jsonl"));
        let output = worker_command(&config)
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
            .args(["writer", "sync", "incremental", "--kind", "content"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stdout)
        );
        let records: Vec<Value> = std::fs::read_to_string(&log)
            .unwrap()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .filter(|r: &Value| waiting.contains(r["key_sha256"].as_str().unwrap()))
            .collect();
        let count = |method: &str, code: Option<&str>| {
            records
                .iter()
                .filter(|r| r["method"] == method && code.is_none_or(|c| r["error_code"] == c))
                .count()
        };
        let limit = format!("{limit:?}");
        assert_eq!(
            count("GET", None),
            reads * k,
            "GETs, row limit {limit}: {records:?}"
        );
        assert_eq!(
            count("HEAD", None),
            0,
            "HEADs, row limit {limit}: {records:?}"
        );
        assert_eq!(
            count("GET", Some("not_modified")),
            (reads - 1) * k,
            "304 answers, row limit {limit}: {records:?}"
        );
    }
}

/// A purge whose process dies at any write, or whose answer to it is lost, then
/// a lease another process takes, then a commit: a native version the purge
/// wrote and no head published is found and the published version restored,
/// as the commit's idle check sees it before any lease. No unpublished version
/// is left. What each cut leads to is written to `FYRR_TEST_CUT_LOG`, when it
/// is set, to compare builds.
#[tokio::test]
#[ignore = "real CLI and local storage; scripts/ci"]
async fn incremental_a_purge_cut_at_any_write_is_recovered_by_the_next_commit_on_storage() {
    use members::{Cut, cut};
    let log = std::env::var_os("FYRR_TEST_CUT_LOG");
    for kind in [Cut::Before, Cut::After] {
        for writes in 0.. {
            let (worker, commit, root) = fixture();
            publish_initial(&worker, &commit, &root);
            let before = publication(&commit).await;
            let (purge, hit) = cut(&commit, writes, kind, |config| {
                host_command(config)
                    .args(["writer", "source", "purge", "incremental", "--confirm"])
                    .output()
                    .unwrap()
            });
            if !hit {
                assert!(
                    purge.status.success(),
                    "{}",
                    String::from_utf8_lossy(&purge.stdout)
                );
                break;
            }
            let cut_head = publication(&commit).await;
            // Another process takes the lease the dead one held, and gives it up.
            let takeover = host_command(&commit)
                .args(["writer", "namespace", "read-only", "false"])
                .output()
                .unwrap();
            let committed = host_command(&commit)
                .args(["writer", "commit"])
                .output()
                .unwrap();
            assert!(
                committed.status.success(),
                "{kind:?} at {writes}: {}",
                String::from_utf8_lossy(&committed.stderr)
            );
            let (head, manifest) = publication(&commit).await;
            let loaded = fyrr_core::config::load(&commit).unwrap();
            let latest = fyrr_reader::storage::pinned(&loaded.config, &head)
                .await
                .unwrap()
                .latest_version_id()
                .await
                .unwrap();
            let served = head.content.as_ref().unwrap().lance_version;
            assert_eq!(
                latest, served,
                "{kind:?} at {writes}: a version left unpublished"
            );
            let outcome = json!({
                "cut": format!("{kind:?}"),
                "writes": writes,
                "purge_succeeded": purge.status.success(),
                "published_by_purge": cut_head.1.sequence != before.1.sequence,
                "takeover_succeeded": takeover.status.success(),
                "commit_published": manifest.sequence != cut_head.1.sequence,
                "recovered": manifest.lineage.recovery_version.is_some(),
                "served_version": served,
                "rows": rows(&commit).await.num_rows(),
            });
            if let Some(log) = &log {
                use std::io::Write;
                let mut file = std::fs::OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(log)
                    .unwrap();
                writeln!(file, "{outcome}").unwrap();
            }
        }
    }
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
    let output = super::coordination::host_command(&commit)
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
    let (_, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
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

/// On S3, an envelope that changes between the listing that shows it and the
/// read of it, then goes back to its first bytes, is seen as it is when its
/// revisions are asked for, as without the index: the kept body is the one its
/// read returned, so the e-tag the later GET asks with is that read's, which
/// the restored object no longer has.
///
/// Storage keeps the first bytes throughout. The proxy answers every plain GET
/// of the envelope (the reads that fill the index) with the changed bytes and
/// an e-tag of their own, as storage answers a read made while the object was
/// changed; the conditional GETs reach RustFS, which compares the e-tag they
/// ask with against the restored object. What is answered is decided per
/// request, on the proxy thread that carries it, so neither the order of the
/// worker's concurrent requests nor their timing plays a part.
#[tokio::test]
#[ignore = "real CLI and real S3; scripts/ci"]
async fn incremental_an_envelope_changed_and_restored_around_its_read_is_seen_restored_on_real_s3()
{
    use std::cell::Cell;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    let (worker, _commit, root) = fixture_on(Backend::S3);
    input(
        &root,
        json!({"epoch":1,"content":[[doc("pending","r2","fixture document 2")]]}),
    );
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let (path, _) = envelopes(&worker)
        .await
        .into_iter()
        .find(|(_, e)| e.kind == SyncKind::Content && e.source_id == "incremental")
        .unwrap();
    let (store, _) =
        fyrr_reader::storage::namespace_store(&fyrr_core::config::load(&worker).unwrap().config)
            .unwrap();
    let original = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut changed: Value = serde_json::from_slice(&original).unwrap();
    for document in changed["payload"]["documents"].as_array_mut().unwrap() {
        if document["root_id"] == "pending" {
            document["source_revision"] = json!("r2x");
        }
    }
    let changed = serde_json::to_vec(&changed).unwrap();
    input(
        &root,
        json!({"epoch":2,"record_revisions":["pending"],"content":[]}),
    );
    thread_local! {
        /// Whether the request this proxy thread carries is a plain GET of the
        /// envelope.
        static PLAIN: Cell<bool> = const { Cell::new(false) };
    }
    // The request names the key percent-encoded: its file name is plain.
    let key = format!("/{}", path.filename().unwrap());
    let is_envelope = {
        let key = key.clone();
        move |request: &str| request.starts_with("GET ") && request.contains(&key)
    };
    let (plain, conditional) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (hook_plain, hook_conditional) = (plain.clone(), conditional.clone());
    let hook_is_envelope = is_envelope.clone();
    // Before a GET is sent: its headers say whether it asks with an e-tag.
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, headers, after| {
        if !after && hook_is_envelope(request) {
            let asks = String::from_utf8_lossy(headers)
                .to_ascii_lowercase()
                .contains("\r\nif-none-match:");
            if asks {
                hook_conditional.fetch_add(1, Ordering::SeqCst);
            } else {
                hook_plain.fetch_add(1, Ordering::SeqCst);
            }
            PLAIN.with(|plain| plain.set(!asks));
        }
        false
    });
    // Once it is answered, on the same thread: a plain read gets the changed
    // bytes, under an e-tag the restored object does not have.
    let transform: super::corrections::ResponseTransform = Arc::new(move |request, response| {
        if !is_envelope(request) || !PLAIN.with(|plain| plain.replace(false)) {
            return;
        }
        let text = String::from_utf8_lossy(response).into_owned();
        let (head, _) = text.split_once("\r\n\r\n").unwrap();
        assert!(head.starts_with("HTTP/1.1 200"), "{head}");
        let mut rewritten = String::new();
        for line in head.split("\r\n") {
            let name = line
                .split(':')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            match name.as_str() {
                "content-length" => {
                    rewritten.push_str(&format!("content-length: {}\r\n", changed.len()));
                }
                "etag" => rewritten.push_str("etag: \"changed-while-read\"\r\n"),
                _ => {
                    rewritten.push_str(line);
                    rewritten.push_str("\r\n");
                }
            }
        }
        rewritten.push_str("\r\n");
        let mut bytes = rewritten.into_bytes();
        bytes.extend_from_slice(&changed);
        *response = bytes;
    });
    let (endpoint, _proxy) = super::corrections::proxy_transform(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        transform,
        Some(hook),
    );
    let proxied = super::corrections::proxied(&worker, &endpoint);
    let output = worker_command(&proxied)
        .args(["writer", "sync", "incremental", "--kind", "content"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    // The index was filled from a changed read, and the revisions were asked
    // for with an e-tag: else the case shows nothing.
    assert!(plain.load(Ordering::SeqCst) >= 1);
    assert!(conditional.load(Ordering::SeqCst) >= 1);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap(),
        original,
        "storage keeps the first bytes"
    );
    let seen: Value =
        serde_json::from_slice(&std::fs::read(root.join("revisions-seen.json")).unwrap()).unwrap();
    assert_eq!(
        seen,
        json!({"lookup": {"pending": "r2"}, "next": [["pending", "r2"]]})
    );
}
