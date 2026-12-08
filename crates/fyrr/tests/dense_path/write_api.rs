//! The document write API of the real writer executable: documents written
//! over HTTP are published whole, searched, fetched and deleted.
use super::hosts::host_command;
use super::mcp::{Mcp, body};
use super::write_service::{
    ADMIN_KEY, READ_KEY, SCOPED_KEY, WRITE_KEY, Writer, configure, embed, enqueued, held_lease,
    hits, objects, publish_keys, run_when_free, secret, staged, started, storage, stored, vector,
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
