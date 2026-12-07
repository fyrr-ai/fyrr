//! Identity snapshots and artifacts of a fixture's directory.
use super::hosts::{host_command, publication};
use super::*;
use fyrr_core::directory::{AccountLink, DirectorySnapshot, DirectoryUser};
use fyrr_core::identity::{IdentityArtifact, IdentityInputKind};

pub(super) fn user(config: &fyrr_core::config::Config, email: &str) -> DirectoryUser {
    DirectoryUser {
        key: principal_hash(config, "key", email),
        token: principal_hash(config, "tok", &format!("usr:{email}")),
        active: true,
        aliases: Vec::new(),
        subjects: Vec::new(),
    }
}

pub(super) fn snapshot(config: &fyrr_core::config::Config, provider: &str) -> DirectorySnapshot {
    DirectorySnapshot {
        schema_version: <DirectorySnapshot as fyrr_core::Contract>::VERSION,
        namespace: config.namespace.name.clone(),
        provider: provider.into(),
        built_at: fyrr_core::clock::now(),
        hashing: fyrr_core::identity::HashingScheme {
            algorithm: "hmac-sha256".into(),
            key_id: "namespace-v1".into(),
        },
        users: Vec::new(),
        groups: Vec::new(),
        links: Vec::new(),
        state: None,
    }
}

pub(super) async fn link_account(config: &Path, source: &str, account: &str) {
    let loaded = fyrr_core::config::load(config).unwrap();
    let mut directory = snapshot(&loaded.config, &format!("{source}-test-directory"));
    directory.hashing = artifact(config).await.1.hashing;
    let principal = user(&loaded.config, "fixture-subject");
    directory.links.push(AccountLink {
        source: source.into(),
        user: principal_hash(&loaded.config, "key", account),
        principal: principal.key.clone(),
    });
    directory.users.push(principal);
    publish_held(config, &directory).await.unwrap();
}

/// Publishes a directory fixture as the pull and SCIM do, with no file.
pub(super) async fn publish_held(
    config: &Path,
    snapshot: &DirectorySnapshot,
) -> Result<Value, fyrr_writer::WriterError> {
    let loaded = fyrr_core::config::load(config).unwrap();
    let config = &loaded.config;
    fyrr_writer::lease::LeaseGuard::with(config, |lease| async move {
        fyrr_writer::directory::publish_held(config, snapshot, &lease).await
    })
    .await
}

/// `config` with the `snapshot` provider over a file that holds `snapshot`.
pub(super) fn snapshot_config(config: &Path, snapshot: &DirectorySnapshot) -> PathBuf {
    let file = config.with_file_name("directory-snapshot.json");
    std::fs::write(&file, write_contract(snapshot)).unwrap();
    let path = config.with_file_name("directory-snapshot.toml");
    let text = std::fs::read_to_string(config).unwrap();
    std::fs::write(
        &path,
        format!(
            "{text}\n[identity.directory]\nprovider='snapshot'\nsnapshot_file='{}'\n",
            file.display()
        ),
    )
    .unwrap();
    path
}

pub(super) fn pull(config: &Path, snapshot: &DirectorySnapshot) -> std::process::Output {
    host_command(&snapshot_config(config, snapshot))
        .args(["writer", "sync", "--directory"])
        .output()
        .unwrap()
}

pub(super) fn pulled(config: &Path, snapshot: &DirectorySnapshot) -> Value {
    let result = pull(config, snapshot);
    assert!(result.status.success(), "{}", report(&result));
    serde_json::from_slice(&result.stdout).unwrap()
}

pub(super) async fn artifact(config: &Path) -> (ServingHead, IdentityArtifact) {
    let (head, _) = publication(config).await;
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let identity = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &object_store::path::Path::from(format!("{root}/{}", head.identity.object)),
    )
    .await
    .unwrap();
    (head, identity)
}

/// The published directory snapshot.
pub(super) async fn published(config: &Path) -> DirectorySnapshot {
    let (_, identity) = artifact(config).await;
    let input = identity
        .inputs
        .iter()
        .flatten()
        .find(|i| i.kind == IdentityInputKind::Directory)
        .unwrap();
    stored(config, &input.object).await
}

pub(super) async fn stored(config: &Path, object: &str) -> DirectorySnapshot {
    let loaded = fyrr_core::config::load(config).unwrap();
    let (store, root) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    fyrr_writer::secrets::read(
        &loaded.config,
        store.as_ref(),
        &object_store::path::Path::from(format!("{root}/{object}")),
        fyrr_writer::secrets::DIRECTORY_READ_MAX,
    )
    .await
    .unwrap()
}
