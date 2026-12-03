//! Canonical identity snapshots through real writer commands, MCP and RustFS.
use super::coordination::{host_command, publication, worker_sync};
use super::incremental::{fixture, initial, input, publish, publish_initial};
use super::tools::Mcp;
use super::*;
use fyrr_core::directory::{
    AccountLink, DirectoryGroup, DirectorySnapshot, DirectoryStatePointer, DirectoryUser,
};
use fyrr_core::identity::{IdentityArtifact, IdentityInputKind};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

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

fn measured_publication(config: &Path, root: &Path, snapshot: &DirectorySnapshot) -> Value {
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let requests = Arc::new(AtomicUsize::new(0));
    let count = requests.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let hook: super::corrections::BoundaryHook = Arc::new(move |_, _, after| {
        if !after {
            count.fetch_add(1, Ordering::Relaxed);
        }
        false
    });
    let (proxy, thread) =
        super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let proxied = root.join("directory-measurement.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(config)
            .unwrap()
            .replace(&endpoint, &proxy),
    )
    .unwrap();
    let output = pull(&proxied, snapshot);
    stop.store(true, Ordering::Relaxed);
    drop(thread);
    assert!(output.status.success(), "{}", report(&output));
    let mut receipt: Value = serde_json::from_slice(&output.stdout).unwrap();
    receipt["s3_requests"] = json!(requests.load(Ordering::Relaxed));
    receipt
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

#[tokio::test]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_alias_collision_link_revoke_and_idempotence_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    let mut data: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    data["members"][0]["users"][0]["email"] = json!("ALIAS@example.test");
    input(&root, data);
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
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut directory = snapshot(config, "scim");
    let mut canonical = user(config, "fixture@example.test");
    canonical
        .aliases
        .push(principal_hash(config, "key", "alias@example.test"));
    canonical.subjects.push(
        fyrr_writer::directory::subject_key(config, "https://issuer.example", "subject-canary")
            .unwrap(),
    );
    directory.users.push(canonical.clone());
    let child = principal_hash(config, "tok", "grp:operator-child");
    let parent = principal_hash(config, "tok", "grp:operator-parent");
    directory.groups = vec![
        DirectoryGroup {
            token: child.clone(),
            members: vec![canonical.key.clone(), parent.clone()],
        },
        DirectoryGroup {
            token: parent.clone(),
            members: vec![child],
        },
    ];
    let (before, _) = artifact(&commit).await;
    let mut wrong_namespace = directory.clone();
    wrong_namespace.namespace = "another-namespace".into();
    assert!(!pull(&commit, &wrong_namespace).status.success());
    assert_eq!(artifact(&commit).await.0.identity, before.identity);
    let mut client = Mcp::open(&worker);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    // A file names no SCIM state: the pull drops it.
    directory.state = Some(DirectoryStatePointer {
        object: "directory/state-1-missing.json".into(),
        digest: format!("sha256:{}", "0".repeat(64)),
    });
    let receipt = pulled(&commit, &directory);
    assert_eq!(receipt["changed"], true);
    directory.state = None;
    assert_eq!(published(&commit).await.state, None);
    let (after, identity) = artifact(&commit).await;
    assert_eq!(
        after.content, before.content,
        "identity-only publication must not rewrite content"
    );
    assert_eq!(after.policy, before.policy);
    assert!(
        identity
            .inputs
            .iter()
            .flatten()
            .any(|input| input.kind == IdentityInputKind::Directory)
    );
    assert_eq!(identity.subjects.len(), 1);
    assert_eq!(
        identity.principals[0].groups.len(),
        4,
        "two directory and two source groups"
    );
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(pulled(&commit, &directory)["changed"], false);
    let (retry, _) = artifact(&commit).await;
    assert_eq!(retry.identity, after.identity);
    publish(&commit);
    let (rebuilt, rebuilt_identity) = artifact(&commit).await;
    assert_eq!(rebuilt.identity, after.identity);
    assert_eq!(identity, rebuilt_identity);
    let original = directory.clone();
    let mut conflicting = directory.clone();
    conflicting.users[0].active = false;
    conflicting.built_at = published(&commit).await.built_at;
    assert_eq!(
        publish_held(&commit, &conflicting).await,
        Err(fyrr_writer::WriterError::DirectorySnapshotStale),
        "a conflicting replay cannot replace a published input"
    );
    // An inactive alias owner still makes the match ambiguous.
    let mut collision = user(config, "inactive@example.test");
    collision.active = false;
    collision.aliases = canonical.aliases.clone();
    directory.users.push(collision);
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: canonical.key.clone(),
    });
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: directory.users[1].key.clone(),
    });
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        publish_held(&commit, &original).await,
        Err(fyrr_writer::WriterError::DirectorySnapshotStale),
        "stale directory cannot restore grants"
    );
    directory.users[0].active = false;
    pulled(&commit, &directory);
    assert_eq!(
        fixture_hits(&mut client)["structuredContent"]["code"],
        "authorization_unavailable"
    );
    let (_, revoked) = artifact(&commit).await;
    assert!(revoked.subjects.is_empty() && revoked.principals.is_empty());
    let bytes = write_contract(&revoked);
    assert!(!String::from_utf8(bytes).unwrap().contains("example.test"));

    // A file of a newer minor is stored as what this build knows of it, and the
    // next pull is not refused because of it.
    directory.schema_version.minor += 1;
    directory.users[0].active = true;
    pulled(&commit, &directory);
    directory.users[0].active = false;
    pulled(&commit, &directory);
    let version = <DirectorySnapshot as fyrr_core::Contract>::VERSION;
    assert_eq!(published(&commit).await.schema_version, version);
    // A snapshot that a newer release stored is not replaced.
    let (mut head, mut identity) = artifact(&commit).await;
    let (store, root) = fyrr_reader::storage::namespace_store(config).unwrap();
    let mut newer = serde_json::to_value(published(&commit).await).unwrap();
    newer["schema_version"] = format!("{}.{}", version.major, version.minor + 1).into();
    newer["of_a_newer_release"] = json!({"kept": true});
    for input in identity.inputs.iter_mut().flatten() {
        if input.kind == IdentityInputKind::Directory {
            input.object = "directory/newer.json".into();
            input.digest = digest(&serde_json::to_vec_pretty(&newer).unwrap());
        }
    }
    let path = object_store::path::Path::from(format!("{root}/directory/newer.json"));
    fyrr_writer::secrets::put(
        config,
        store.as_ref(),
        &path,
        &newer,
        fyrr_writer::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    head.identity.object = "identity/newer.json".into();
    head.identity.digest = digest(&write_contract(&identity));
    let path = object_store::path::Path::from(format!("{root}/{}", head.identity.object));
    fyrr_writer::prepare::put_immutable(store.as_ref(), &path, &identity)
        .await
        .unwrap();
    write_head(store.as_ref(), &root, &head).await;
    directory.users[0].active = true;
    let refused = pull(&commit, &directory);
    assert!(!refused.status.success());
    assert!(report(&refused).contains("newer_release_required"));
    let idle = host_command(&commit)
        .args(["writer", "commit"])
        .output()
        .unwrap();
    assert!(report(&idle).contains("newer_release_required"));
    assert_eq!(artifact(&commit).await.0.identity, head.identity);
}

#[tokio::test]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_large_grants_are_complete_and_over_limit_is_subject_local_on_storage() {
    let (worker, commit, root) = fixture();
    for path in [&worker, &commit] {
        let text = std::fs::read_to_string(path)
            .unwrap()
            .replace("stdio_readers = [\"grp:allow\"]", "stdio_readers = []");
        std::fs::write(path, text).unwrap();
    }
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut directory = snapshot(config, "scim");
    let large = user(config, "fixture@example.test");
    let other = user(config, "other@example.test");
    directory.users = vec![large.clone(), other.clone()];
    for size in [
        1,
        1000,
        5000,
        config.identity.max_tokens_per_user as usize + 1,
    ] {
        directory.groups = (0..size - 1)
            .map(|i| DirectoryGroup {
                token: principal_hash(config, "tok", &format!("grp:large-{i}")),
                members: vec![large.key.clone()],
            })
            .collect();
        directory.groups.push(DirectoryGroup {
            token: principal_hash(config, "tok", "grp:allow"),
            members: vec![other.key.clone()],
        });
        let receipt = measured_publication(&commit, &root, &directory);
        let (_, identity) = artifact(&commit).await;
        let principal = identity
            .principals
            .iter()
            .find(|p| p.key == large.key)
            .unwrap();
        assert_eq!(
            principal.tokens.len(),
            size,
            "never truncate an oversized grant set"
        );
        assert_eq!(principal.groups.len(), size - 1);
        let check = host_command(&worker)
            .args(["reader", "check"])
            .output()
            .unwrap();
        assert_eq!(
            check.status.success(),
            size <= config.identity.max_tokens_per_user as usize
        );
        if size > config.identity.max_tokens_per_user as usize {
            assert_eq!(receipt["over_limit_subjects"], 1);
            assert!(String::from_utf8_lossy(&check.stderr).contains("authorization_unavailable"));
        }
    }
    let other_config = root.join("other-reader.toml");
    std::fs::write(
        &other_config,
        std::fs::read_to_string(&worker)
            .unwrap()
            .replace("fixture@example.test", "other@example.test"),
    )
    .unwrap();
    let mut client = Mcp::open(&other_config);
    let result = client.call("search", json!({"query":"fixture query","limit":5}));
    assert_eq!(result["isError"], false);
    assert!(
        !result["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let (head, identity) = artifact(&commit).await;
    assert!(identity.directory);
    assert!(
        identity
            .inputs
            .iter()
            .flatten()
            .any(|i| i.kind == IdentityInputKind::Directory)
    );
    let lease = fyrr_writer::lease::LeaseGuard::acquire(config)
        .await
        .unwrap();
    let busy = pull(&commit, &directory);
    assert_eq!(busy.status.code(), Some(75));
    lease.release().await.unwrap();
    let (unchanged, _) = artifact(&commit).await;
    assert_eq!(head.identity, unchanged.identity);
}

#[tokio::test]
#[ignore = "real writer/MCP and local storage; scripts/ci"]
async fn identity_email_evidence_and_cross_issuer_bindings_on_storage() {
    let (worker, commit, root) = fixture();
    initial(&root);
    let mut data: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    data["members"][0]["users"][0]
        .as_object_mut()
        .unwrap()
        .remove("email_verification");
    input(&root, data.clone());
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
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let config = &loaded.config;
    let mut directory = snapshot(config, "scim");
    let mut first = user(config, "fixture@example.test");
    let mut second = user(config, "second@example.test");
    let issuer_a =
        fyrr_writer::directory::subject_key(config, "https://issuer-a.example", "same-subject")
            .unwrap();
    let issuer_b =
        fyrr_writer::directory::subject_key(config, "https://issuer-b.example", "same-subject")
            .unwrap();
    assert_ne!(issuer_a, issuer_b);
    first.subjects.push(issuer_a.clone());
    second.subjects.push(issuer_b.clone());
    directory.users = vec![first.clone(), second.clone()];
    pulled(&commit, &directory);
    let (_, identity) = artifact(&commit).await;
    assert!(
        identity
            .subjects
            .iter()
            .any(|s| s.subject == issuer_a && s.principal == first.key)
    );
    assert!(
        identity
            .subjects
            .iter()
            .any(|s| s.subject == issuer_b && s.principal == second.key)
    );
    let mut client = Mcp::open(&worker);
    let count = |client: &mut Mcp| {
        fixture_hits(client)["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .len()
    };
    assert_eq!(
        count(&mut client),
        0,
        "missing verification evidence must deny matching email"
    );
    for (epoch, evidence, expected) in [
        (2, "verified_corporate", 2),
        (3, "unverified", 0),
        (4, "verified_personal", 0),
    ] {
        data["epoch"] = json!(epoch);
        data["members"][0]["users"][0]["email_verification"] = json!(evidence);
        input(&root, data.clone());
        worker_sync(&worker, &["incremental", "--kind", "members"]);
        publish(&commit);
        assert_eq!(count(&mut client), expected, "email evidence: {evidence}");
    }
    directory.links.push(AccountLink {
        source: "incremental".into(),
        user: principal_hash(config, "key", "u"),
        principal: first.key.clone(),
    });
    // A collision within one issuer denies that binding; the other issuer remains independent.
    directory.users[1].subjects.push(issuer_a.clone());
    pulled(&commit, &directory);
    let (_, identity) = artifact(&commit).await;
    assert!(!identity.subjects.iter().any(|s| s.subject == issuer_a));
    assert!(
        identity
            .subjects
            .iter()
            .any(|s| s.subject == issuer_b && s.principal == second.key)
    );
    assert_eq!(
        count(&mut client),
        2,
        "explicit link permits personal email"
    );
    data["epoch"] = json!(5);
    data["members"][0]["users"][0]["email_verification"] = json!("unverified");
    input(&root, data);
    worker_sync(&worker, &["incremental", "--kind", "members"]);
    publish(&commit);
    assert_eq!(
        count(&mut client),
        2,
        "explicit link permits unverified email"
    );
}

#[tokio::test]
#[ignore = "slow real storage and RustFS; scripts/ci"]
async fn identity_directory_keeps_lease_alive_during_slow_storage_on_storage() {
    let (worker, commit, root) = fixture();
    publish_initial(&worker, &commit, &root);
    let loaded = fyrr_core::config::load(&commit).unwrap();
    let mut directory = snapshot(&loaded.config, "scim");
    directory
        .users
        .push(user(&loaded.config, "fixture@example.test"));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let delayed = Arc::new(AtomicBool::new(false));
    let delay = delayed.clone();
    let renewals = Arc::new(AtomicUsize::new(0));
    let writes = renewals.clone();
    let stop = Arc::new(AtomicBool::new(false));
    let hook: super::corrections::BoundaryHook = Arc::new(move |request, _, after| {
        if !after
            && request.starts_with("GET ")
            && request.contains("/identity/")
            && !delay.swap(true, Ordering::Relaxed)
        {
            std::thread::sleep(std::time::Duration::from_secs(5));
        }
        if !after && request.starts_with("PUT ") && request.contains("head.json") {
            writes.fetch_add(1, Ordering::Relaxed);
        }
        false
    });
    let (proxy, thread) =
        super::corrections::proxy_at_boundary(endpoint.clone(), stop.clone(), hook);
    let proxied = root.join("slow-directory.toml");
    std::fs::write(
        &proxied,
        std::fs::read_to_string(&commit)
            .unwrap()
            .replace(&endpoint, &proxy)
            .replace("[reader]", "# fyrr-test-lease-ttl = 3s\n[reader]"),
    )
    .unwrap();
    let (before, _) = artifact(&commit).await;
    let result = pull(&proxied, &directory);
    stop.store(true, Ordering::Relaxed);
    drop(thread);
    assert!(
        delayed.load(Ordering::Relaxed),
        "slow storage boundary exercised"
    );
    assert!(result.status.success(), "{}", report(&result));
    assert!(
        renewals.load(Ordering::Relaxed) >= 5,
        "acquire, renewal, publish and release writes"
    );
    let (after, _) = artifact(&commit).await;
    assert!(after.identity.generation > before.identity.generation);
    assert_eq!(after.content, before.content);
    assert_eq!(after.policy, before.policy);
    assert_eq!(pulled(&commit, &directory)["changed"], false);
}

/// Storing a credential again with the value it holds reads its object once:
/// one GET and no HEAD, and nothing is written. Another value replaces it.
#[tokio::test]
#[ignore = "real writer executable on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn a_repeated_credential_is_read_once_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    success(&config, &["writer", "namespace", "create"]);
    let value = format!(
        "credential-{}-{}",
        std::process::id(),
        fyrr_core::clock::now()
    );
    let store = |log: &Path, value: &str| -> Value {
        let output = host_command(&config)
            .args(["writer", "credential", "--name", "audit", "--from-env"])
            .arg("FYRR_TEST_CREDENTIAL")
            .env("FYRR_TEST_CREDENTIAL", value)
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", log)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", report(&output));
        serde_json::from_slice(&output.stdout).unwrap()
    };
    assert_eq!(store(&root.join("first.jsonl"), &value)["changed"], true);
    let log = root.join("second.jsonl");
    assert_eq!(store(&log, &value)["changed"], false);
    let other = format!("{value}-replaced");
    assert_eq!(store(&root.join("third.jsonl"), &other)["changed"], true);
    assert_eq!(store(&root.join("fourth.jsonl"), &other)["changed"], false);
    let loaded = fyrr_core::config::load(&config).unwrap().config;
    let (_, namespace) = fyrr_reader::storage::namespace_store(&loaded).unwrap();
    let name = fyrr_core::limits::digest(b"audit");
    let path = format!("{namespace}/credentials/{}.json", &name[7..]);
    let key = fyrr_core::limits::digest(path.as_bytes());
    let mut requests = std::collections::BTreeMap::<String, usize>::new();
    let mut methods = std::collections::BTreeMap::<String, usize>::new();
    for line in std::fs::read_to_string(&log).unwrap().lines() {
        let record: Value = serde_json::from_str(line).unwrap();
        let method = record["method"].as_str().unwrap().to_owned();
        if record["key_sha256"] == key[7..] {
            *requests.entry(method.clone()).or_default() += 1;
        }
        *methods.entry(method).or_default() += 1;
    }
    eprintln!("repeated credential: {requests:?} of its object; operations {methods:?}");
    assert_eq!(
        requests,
        [("GET".to_owned(), 1)].into(),
        "operations {methods:?}"
    );
}

/// `writer credential --name audit` of `value`.
fn credential(config: &Path, value: &str) -> Command {
    let mut command = host_command(config);
    command
        .args(["writer", "credential", "--name", "audit", "--from-env"])
        .arg("FYRR_TEST_CREDENTIAL")
        .env("FYRR_TEST_CREDENTIAL", value);
    command
}

/// The stored record of the credential `audit`.
async fn stored_credential(config: &Path) -> Vec<u8> {
    let loaded = fyrr_core::config::load(config).unwrap().config;
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded).unwrap();
    let name = fyrr_core::limits::digest(b"audit");
    let path = format!("{namespace}/credentials/{}.json", &name[7..]);
    let object = store.get(&path.as_str().into()).await.unwrap();
    object.bytes().await.unwrap().to_vec()
}

/// `config` with its storage behind `proxy`, written beside it as `name`.
fn behind(config: &Path, proxy: &str, name: &str) -> PathBuf {
    let path = config.parent().unwrap().join(name);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let text = std::fs::read_to_string(config).unwrap();
    std::fs::write(&path, text.replace(&endpoint, proxy)).unwrap();
    path
}

/// A writer that read a credential, then lost its lease before it wrote the
/// new value, writes nothing over the value the next holder stored: its write
/// is refused with `lease_lost`, and the later value stays.
async fn a_stale_credential_write_keeps_the_later_value(backend: Backend) {
    use super::corrections::{RequestGate, proxied, proxy_at_boundary};
    use std::time::Duration;
    let (config, _root) = setup_sized(backend, 0);
    success(&config, &["writer", "namespace", "create"]);
    let first = credential(&config, "first").output().unwrap();
    assert!(first.status.success(), "{}", report(&first));
    // Writer A is held at its write of the credential, after its lease check.
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/credentials/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let stale = credential(&proxied(&config, &proxy), "stale")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    let signal = |name: &str| {
        let pid = stale.id().to_string();
        assert!(
            Command::new("kill")
                .args([name, &pid])
                .status()
                .unwrap()
                .success()
        );
    };
    // No renewal while its lease runs out and writer B stores another value.
    signal("-STOP");
    fyrr_core::clock::advance(fyrr_core::limits::LEASE_TTL + Duration::from_secs(1)).unwrap();
    let later = credential(&config, "later").output().unwrap();
    assert!(later.status.success(), "{}", report(&later));
    let held = stored_credential(&config).await;
    signal("-CONT");
    gate.release();
    let stale = stale.wait_with_output().unwrap();
    assert!(!stale.status.success(), "{}", report(&stale));
    assert!(
        String::from_utf8_lossy(&stale.stderr).contains("lease_lost"),
        "{}",
        report(&stale)
    );
    assert_eq!(
        stored_credential(&config).await,
        held,
        "the stale write replaced the later value"
    );
    drop(gate);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn a_stale_credential_write_keeps_the_later_value_on_local_storage() {
    a_stale_credential_write_keeps_the_later_value(Backend::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn a_stale_credential_write_keeps_the_later_value_on_real_s3() {
    a_stale_credential_write_keeps_the_later_value(Backend::S3).await;
}

/// A credential store whose write landed but whose reply was lost (a 502 the
/// client retries with the same condition, refused then) succeeds: the value
/// it read back is its own. For a new credential and for a changed one. Local
/// storage answers every write itself and retries none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn a_credential_whose_reply_was_lost_is_stored_on_real_s3() {
    use super::corrections::{proxied, proxy_transform};
    let (config, _root) = setup_sized(Backend::S3, 0);
    success(&config, &["writer", "namespace", "create"]);
    let lost = Arc::new(AtomicUsize::new(0));
    let transform = {
        let lost = lost.clone();
        Arc::new(move |request: &str, response: &mut Vec<u8>| {
            if request.starts_with("PUT ")
                && request.contains("/credentials/")
                && lost.fetch_add(1, Ordering::SeqCst) == 0
            {
                *response =
                    b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_vec();
            }
        })
    };
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) =
        proxy_transform(endpoint, Arc::new(AtomicBool::new(false)), transform, None);
    let replying = proxied(&config, &proxy);
    for value in ["first", "second"] {
        lost.store(0, Ordering::SeqCst);
        let stored = credential(&replying, value).output().unwrap();
        assert!(stored.status.success(), "{value}: {}", report(&stored));
        assert!(
            lost.load(Ordering::SeqCst) >= 2,
            "{value}: no reply was lost"
        );
        let stored: Value = serde_json::from_slice(&stored.stdout).unwrap();
        assert_eq!(stored["changed"], true, "{value}");
        let again = credential(&config, value).output().unwrap();
        assert!(again.status.success(), "{}", report(&again));
        let again: Value = serde_json::from_slice(&again.stdout).unwrap();
        assert_eq!(again["changed"], false, "{value} is stored");
    }
}

/// Writer A reads a credential and loses its lease before it writes; writer B
/// takes the lease and reads the same version. A's write lands first, then B's
/// is refused: B, which holds the lease, reads A's value and writes over it.
async fn the_holder_writes_over_a_stale_write_that_landed_first(backend: Backend) {
    use super::corrections::{RequestGate, proxy_at_boundary};
    use std::time::Duration;
    let (config, _root) = setup_sized(backend, 0);
    success(&config, &["writer", "namespace", "create"]);
    let first = credential(&config, "first").output().unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let held = |name: &str| {
        let (gate, hook) = RequestGate::new(|request, _, after| {
            !after && request.starts_with("PUT ") && request.contains("/credentials/")
        });
        let (proxy, guard) =
            proxy_at_boundary(endpoint.clone(), Arc::new(AtomicBool::new(false)), hook);
        (gate, behind(&config, &proxy, name), guard)
    };
    let (stale_gate, stale_config, _stale_guard) = held("stale.toml");
    let (later_gate, later_config, _later_guard) = held("later.toml");
    let spawn = |config: &Path, value: &str| {
        credential(config, value)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    };
    let before = stored_credential(&config).await;
    let stale = spawn(&stale_config, "stale");
    stale_gate.entered();
    let signal = |name: &str| {
        let pid = stale.id().to_string();
        assert!(
            Command::new("kill")
                .args([name, &pid])
                .status()
                .unwrap()
                .success()
        );
    };
    signal("-STOP");
    fyrr_core::clock::advance(fyrr_core::limits::LEASE_TTL + Duration::from_secs(1)).unwrap();
    let later = spawn(&later_config, "later");
    later_gate.entered();
    signal("-CONT");
    stale_gate.release();
    let _ = stale.wait_with_output().unwrap();
    assert_ne!(
        stored_credential(&config).await,
        before,
        "the stale write did not land"
    );
    later_gate.release();
    let later = later.wait_with_output().unwrap();
    assert!(later.status.success(), "{}", report(&later));
    let again = credential(&config, "later").output().unwrap();
    assert!(again.status.success(), "{}", report(&again));
    let again: Value = serde_json::from_slice(&again.stdout).unwrap();
    assert_eq!(again["changed"], false, "the stale value stayed");
    drop((stale_gate, later_gate));
}

/// Writer A holds the lease by its own clock, but writer B's clock is ahead:
/// B takes the lease and stores another value while A waits at its write. A's
/// write is refused, and although its lease looks live to A, the stored head
/// names B: A writes nothing more, and B's value stays.
async fn a_writer_whose_clock_lags_writes_nothing_over_the_holder(backend: Backend) {
    use super::corrections::{RequestGate, proxy_at_boundary};
    use std::os::unix::fs::PermissionsExt;
    let (config, root) = setup_sized(backend, 0);
    success(&config, &["writer", "namespace", "create"]);
    let first = credential(&config, "first").output().unwrap();
    assert!(first.status.success(), "{}", report(&first));
    let (gate, hook) = RequestGate::new(|request, _, after| {
        !after && request.starts_with("PUT ") && request.contains("/credentials/")
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let stale = credential(&behind(&config, &proxy, "lagging.toml"), "stale")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    gate.entered();
    // B's clock is past A's lease; A's own clock and its renewals stay where they are.
    let shared = std::env::var_os("FYRR_TEST_CLOCK_FILE").unwrap();
    let offset: i64 = std::fs::read_to_string(shared)
        .unwrap()
        .trim()
        .parse()
        .unwrap();
    let ahead = root.join("clock-ahead");
    let skew = i64::try_from(fyrr_core::limits::LEASE_TTL.as_millis()).unwrap() + 1000;
    std::fs::write(&ahead, (offset + skew).to_string()).unwrap();
    std::fs::set_permissions(&ahead, std::fs::Permissions::from_mode(0o600)).unwrap();
    let later = credential(&config, "later")
        .env("FYRR_TEST_CLOCK_FILE", &ahead)
        .output()
        .unwrap();
    assert!(later.status.success(), "{}", report(&later));
    let held = stored_credential(&config).await;
    gate.release();
    let stale = stale.wait_with_output().unwrap();
    assert!(!stale.status.success(), "{}", report(&stale));
    assert!(
        String::from_utf8_lossy(&stale.stderr).contains("lease_lost"),
        "{}",
        report(&stale)
    );
    assert_eq!(
        stored_credential(&config).await,
        held,
        "the lagging writer replaced the holder's value"
    );
    drop(gate);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn a_writer_whose_clock_lags_writes_nothing_over_the_holder_on_local_storage() {
    a_writer_whose_clock_lags_writes_nothing_over_the_holder(Backend::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn a_writer_whose_clock_lags_writes_nothing_over_the_holder_on_real_s3() {
    a_writer_whose_clock_lags_writes_nothing_over_the_holder(Backend::S3).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on local storage; scripts/ci"]
async fn the_holder_writes_over_a_stale_write_that_landed_first_on_local_storage() {
    the_holder_writes_over_a_stale_write_that_landed_first(Backend::Local).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer executables on the S3 fixture; scripts/ci"]
async fn the_holder_writes_over_a_stale_write_that_landed_first_on_real_s3() {
    the_holder_writes_over_a_stale_write_that_landed_first(Backend::S3).await;
}
