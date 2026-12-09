//! The document write API of the real writer executable: documents written
//! over HTTP are published whole, searched, fetched and deleted.
use super::hosts::host_command;
use super::mcp::{Mcp, body};
use super::write_service::{
    ADMIN_KEY, READ_KEY, RECALL_KEY, SCOPED_KEY, WRITE_KEY, Writer, configure, embed, enqueued,
    held_lease, hits, objects, publish_keys, run_when_free, secret, staged, started, storage,
    stored, vector,
};
use super::*;
use std::time::{Duration, Instant};

#[path = "write_api/concurrent_writes.rs"]
mod concurrent_writes;
#[path = "write_api/documents.rs"]
mod documents;
#[path = "write_api/filters_and_conditions.rs"]
mod filters_and_conditions;
#[path = "write_api/leases.rs"]
mod leases;
#[path = "write_api/lost_answers.rs"]
mod lost_answers;
#[path = "write_api/namespace_lifecycle.rs"]
mod namespace_lifecycle;
#[path = "write_api/storage_failures.rs"]
mod storage_failures;
#[path = "write_api/vectors.rs"]
mod vectors;

/// Waits until no other data files than `before` are left: those of a refused
/// request are removed beside its answer.
async fn removed(config: &Path, before: &std::collections::BTreeSet<String>) {
    wait_until_async(
        "the rows are removed",
        Duration::from_secs(30),
        Duration::from_millis(20),
        async || {
            let left: Vec<_> = objects(config, "dataset.lance/data")
                .difference(before)
                .cloned()
                .collect();
            if left.is_empty() { Ok(()) } else { Err(left) }
        },
    )
    .await
}

/// Another process on the storage of the one that listens on `address`.
async fn another(config: &Path, root: &Path, address: std::net::SocketAddr, name: &str) -> Writer {
    let own = free_address();
    let text = std::fs::read_to_string(config).unwrap();
    let path = config.with_file_name(format!("{name}.toml"));
    std::fs::write(
        &path,
        text.replace_exactly(&address.to_string(), &own.to_string(), 1),
    )
    .unwrap();
    let logs = root.join(name);
    std::fs::create_dir_all(&logs).unwrap();
    Writer::start(&path, &logs, own).await
}

/// Waits until the provider holds `count` embedding calls.
/// Waits until the provider, which holds its calls, was asked for `text`:
/// another call, such as a check of the model, does not count.
async fn held(root: &FixtureRoot, text: &str) {
    let asked = || {
        root.embedding
            .state
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|request| {
                request["input"]
                    .as_array()
                    .is_some_and(|inputs| inputs.iter().any(|input| input == text))
            })
    };
    wait_until_async(
        &format!("an embedding of {text} is held"),
        Duration::from_secs(30),
        Duration::from_millis(20),
        async || {
            let held = root.embedding.held();
            (held > 0 && asked()).then_some(()).ok_or(held)
        },
    )
    .await
}

/// Every path and method that `schemas/openapi.json` gives the reader or the
/// writer is served by it (#1086). A served route answers anything but 404 and
/// 405. The reader's `/v1/` routes are built from `fyrr_reader::V1_ROUTES`,
/// which must equal the reader's `/v1/` operations in the document: a reader
/// route added to one and not the other fails here. The writer parses its
/// paths in code, so for it only the documented-to-served direction is
/// checked, and two `/v1/` paths outside the document answer 404 on both. The
/// reader is asked with a key that may read, list and measure recall, the
/// writer with one that may neither write nor freeze or delete the namespace.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn identity_the_documented_paths_are_the_served_ones_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let (address, writer_metrics, reader_metrics) =
        (free_address(), free_address(), free_address());
    configure(&config, &address, "");
    let mut text = std::fs::read_to_string(&config).unwrap();
    text.push_str(&format!(
        "[writer.serve]\nmetrics_listen='{writer_metrics}'\n"
    ));
    std::fs::write(&config, text).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    embed(&root, &["alpha"]);
    let document = json!({"upserts": [{"id": "a", "text": "alpha", "readers": ["usr:x"]}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &document).await,
        (200, json!({"upserted": 1, "deleted": 0}))
    );
    let reader = super::http_reader::Reader::start_appended(&config, &root, |address, base| {
        format!(
            "\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nmetrics_listen='{reader_metrics}'\n"
        )
    })
    .await;
    let ask = async |key: usize, base: &str, method: &str, path: &str| {
        let method = reqwest::Method::from_bytes(method.to_uppercase().as_bytes()).unwrap();
        let mut request = writer
            .client
            .request(method.clone(), format!("{base}{path}"))
            .bearer_auth(secret(key));
        if method != reqwest::Method::GET {
            request = request.json(&json!({}));
        }
        request.send().await.unwrap().status().as_u16()
    };
    let server = |tag: &str, path: &str| match (tag, path) {
        ("reader", "/metrics") => (RECALL_KEY, format!("http://{reader_metrics}")),
        ("writer", "/metrics") => (READ_KEY, format!("http://{writer_metrics}")),
        ("reader", _) => (RECALL_KEY, reader.base.clone()),
        ("writer", _) => (READ_KEY, writer.base.clone()),
        other => panic!("{other:?}: no server"),
    };
    let document: Value = serde_json::from_str(
        &std::fs::read_to_string(common::repo().join("schemas/openapi.json")).unwrap(),
    )
    .unwrap();
    let mut served = 0;
    let mut reader_routes = Vec::new();
    for (path, operations) in document["paths"].as_object().unwrap() {
        let concrete = path.replace("{namespace}", "dense-fixture");
        for (method, operation) in operations.as_object().unwrap() {
            for tag in operation["tags"].as_array().unwrap() {
                let tag = tag.as_str().unwrap();
                if tag == "reader" && path.starts_with("/v1/") {
                    reader_routes.push((method.to_uppercase(), path.clone()));
                }
                let (key, base) = server(tag, path);
                let status = ask(key, &base, method, &concrete).await;
                assert!(
                    status != 404 && status != 405,
                    "{tag}: {method} {path} answers {status}"
                );
                served += 1;
            }
        }
    }
    assert_eq!(served, 12, "the reader's and the writer's routes");
    let mut table: Vec<(String, String)> = fyrr_reader::V1_ROUTES
        .iter()
        .map(|(method, path)| ((*method).to_owned(), (*path).to_owned()))
        .collect();
    table.sort();
    reader_routes.sort();
    assert_eq!(table, reader_routes, "the reader's /v1/ routes");
    for (key, base) in [(RECALL_KEY, &reader.base), (READ_KEY, &writer.base)] {
        for (method, path) in [
            ("get", "/v1/unknown"),
            ("post", "/v1/namespaces/dense-fixture/unknown"),
        ] {
            assert_eq!(
                ask(key, base, method, path).await,
                404,
                "{base}: {method} {path}"
            );
        }
    }
}
