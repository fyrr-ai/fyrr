//! The `incremental-test` source of a fixture: its input, its hosts and the
//! rows and envelopes they publish.
use super::hosts::{command, committer_host, publication, worker_sync};
use super::*;
use arrow_array::{Array, StringArray};
use fyrr_core::envelope::PreparedEnvelope;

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
    super::hosts::command(&config, &["writer", "namespace", "create"]);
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
pub(super) async fn source_rows_at(
    config: &Path,
    source: &str,
    version: u64,
) -> arrow_array::RecordBatch {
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
        let envelope = match fyrr_reader::storage::read_contract(store.as_ref(), &path).await {
            Ok(envelope) => envelope,
            // A writer service running beside the test deletes the envelopes it
            // is done with: one listed a moment ago may be gone.
            Err(error) => match store.head(&path).await {
                Err(object_store::Error::NotFound { .. }) => continue,
                _ => panic!("{path}: {error:?}"),
            },
        };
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
