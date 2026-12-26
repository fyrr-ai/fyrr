//! Fixtures of the membership tests, and the tests that cross its modules.

use super::grants::{container_grants, source_grants};
use super::input::{member_input, prior_grants, read_directory};
use super::{build, published_container_grants, published_members_equal};
use crate::WriterError;
use fyrr_core::config::Config;
use fyrr_core::connector::{BatchBody, ConnectorBatch};
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind, Recovery};
use fyrr_core::limits::{Json, digest_json};
use fyrr_core::publication::PolicyArtifact;
use fyrr_storage::{Hasher, hash_principal, namespace_store};
use object_store::path::Path;
use std::collections::{BTreeMap, BTreeSet};

/// The contract fixtures the tests of this module start from.
pub(super) fn policy() -> PolicyArtifact {
    fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/policy-artifact/valid.json"
    ))
    .unwrap()
}

pub(super) fn permissions_envelope() -> PreparedEnvelope {
    fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/prepared-envelope/permissions.json"
    ))
    .unwrap()
}

pub(super) fn members_envelope() -> PreparedEnvelope {
    fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/prepared-envelope/members.json"
    ))
    .unwrap()
}

pub(super) fn principal_batch() -> ConnectorBatch {
    fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/connector-batch/principal-snapshot.json"
    ))
    .unwrap()
}

/// A namespace on local storage whose encryption key is set for this
/// thread only.
pub(super) fn keyed_config(name: &str) -> Config {
    crate::secrets::tests::THREAD_KEYS
        .with_borrow_mut(|keys| keys.insert("FYRR_THREAD_ENCRYPTION_KEY".into(), "ab".repeat(32)));
    let (mut config, _) = crate::lease::tests::local_config(name);
    config.identity.encryption_key = Some(fyrr_core::config::SecretRef {
        env: "FYRR_THREAD_ENCRYPTION_KEY".into(),
    });
    config
}

pub(super) fn newer<T: fyrr_core::Contract>(bytes: &[u8], version: impl Fn(&mut T)) -> T {
    let mut value: T = fyrr_core::parse_contract(bytes).unwrap();
    version(&mut value);
    value
}

/// Publishes `identity` as the namespace's: the head names it.
pub(super) async fn published(
    config: &Config,
    mut identity: IdentityArtifact,
) -> fyrr_core::publication::ServingHead {
    let (store, root) = namespace_store(config).unwrap();
    identity.namespace = config.namespace.name.clone();
    let pointer = crate::prepare::put_generation(store.as_ref(), &root, "identity", 1, &identity)
        .await
        .unwrap();
    let mut head = crate::lease::tests::put_head(config).await;
    head.identity = pointer;
    crate::lease::cas_put(
        store.as_ref(),
        &root.clone().join("head.json"),
        &head,
        object_store::PutMode::Overwrite,
    )
    .await
    .unwrap();
    head
}

pub(super) fn fixture_identity() -> IdentityArtifact {
    fyrr_core::parse_contract(include_bytes!(
        "../../../../fixtures/contracts/identity-artifact/artifact.json"
    ))
    .unwrap()
}

/// A namespace `name` on local storage whose hashing key is the variable
/// `key`, with one `permissions = "sync"` source `chat`, and a root
/// directory to remove.
pub(super) fn hashed_config(name: &str, key: &str) -> (Config, std::path::PathBuf) {
    let keyed = keyed_config(name);
    let (_, directory) = crate::lease::tests::local_config(name);
    let mut config = fyrr_core::config::parse(&format!(
        "[namespace]\nname='{name}'\n[storage]\nuri='file://{}'\n\
         [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
         [identity]\nhashing_key={{env='{key}'}}\n\
         [[sources]]\nid='chat'\ntype='test'\npermissions='sync'\n\
         [sources.intervals]\npermissions='5m'\nmembers='5m'\n",
        directory.display()
    ))
    .unwrap()
    .config;
    config.identity.encryption_key = keyed.identity.encryption_key;
    (config, directory)
}

/// Stores a principal snapshot of `chat` with `users` active users, each
/// a member of every one of `groups` groups, and returns it as an input.
pub(super) async fn stored_members(config: &Config, users: usize, groups: usize) -> IdentityInput {
    let (store, root) = namespace_store(config).unwrap();
    let mut batch: ConnectorBatch = principal_batch();
    batch.source_id = "chat".into();
    let BatchBody::PrincipalSnapshot(snapshot) = &mut batch.body else {
        unreachable!()
    };
    let ids: Vec<String> = (0..users).map(|n| format!("u{n:05}")).collect();
    snapshot.users = ids
        .iter()
        .map(|id| fyrr_core::connector::SourceUser {
            id: id.clone(),
            email: Some(format!("{id}@example.test")),
            email_verification: fyrr_core::connector::EmailVerification::VerifiedCorporate,
            active: true,
        })
        .collect();
    snapshot.groups = (0..groups)
        .map(|n| fyrr_core::connector::SourceGroup {
            id: format!("g{n:02}"),
            members: ids.iter().map(|id| format!("usr:{id}")).collect(),
        })
        .collect();
    crate::secrets::put(
        config,
        store.as_ref(),
        &Path::from(format!("{root}/members/stored.json")),
        &batch,
        crate::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    IdentityInput {
        kind: IdentityInputKind::Source,
        id: "chat".into(),
        object: "members/stored.json".into(),
        digest: digest_json(&batch, Json::Contract),
        read_at: chrono::DateTime::UNIX_EPOCH,
    }
}

/// [`build`] of the identity of `input` alone.
pub(super) async fn built(config: &Config, input: &IdentityInput) -> IdentityArtifact {
    let policy: PolicyArtifact = policy();
    let mut configured = fixture_identity();
    configured.inputs = None;
    build(
        config,
        std::slice::from_ref(input),
        None,
        &policy,
        &[],
        configured,
        1,
        None,
    )
    .await
    .unwrap()
}

/// Each stored identity input that a writer of a newer minor wrote, at each
/// of the five places that read one, answers `newer_release_required`: the
/// digest is not compared first, as it covers fields this build may not know.
#[tokio::test]
async fn an_input_a_writer_of_a_newer_minor_wrote_is_refused_where_any_is_read() {
    let config = keyed_config("newer-inputs");
    let config = &config;
    let (store, root) = namespace_store(config).unwrap();
    let (store, root) = (store.as_ref(), &root);
    let refused = Some(WriterError::NewerReleaseRequired);

    let mut directory: fyrr_core::directory::DirectorySnapshot = newer(
        include_bytes!("../../../../fixtures/contracts/directory-snapshot/snapshot.json"),
        |d: &mut fyrr_core::directory::DirectorySnapshot| d.schema_version.minor += 1,
    );
    directory.namespace = config.namespace.name.clone();
    let envelope: PreparedEnvelope = newer(
        include_bytes!("../../../../fixtures/contracts/prepared-envelope/permissions.json"),
        |e: &mut PreparedEnvelope| e.schema_version.minor += 1,
    );
    let path = |object: &str| Path::from(format!("{root}/{object}"));
    let max = crate::secrets::SEAL_MAX;
    crate::secrets::put(
        config,
        store,
        &path("directory/newer.json"),
        &directory,
        max,
    )
    .await
    .unwrap();
    let grants = crate::prepare::put_generation(store, root, "grants", 1, &envelope)
        .await
        .unwrap();
    let input = |kind, id: &str, object: &str, digest: String| IdentityInput {
        kind,
        id: id.into(),
        object: object.into(),
        digest,
        read_at: envelope.created_at,
    };
    let directory_input = input(
        IdentityInputKind::Directory,
        "scim",
        "directory/newer.json",
        digest_json(&directory, Json::Contract),
    );
    let permissions = input(
        IdentityInputKind::Source,
        &format!("permissions:{}", envelope.source_id),
        &grants.object,
        grants.digest.clone(),
    );

    // The container grants a new grant read merges with.
    assert_eq!(
        prior_grants(
            store,
            root,
            &permissions.id,
            std::slice::from_ref(&permissions)
        )
        .await
        .err(),
        refused
    );
    // The directory snapshot.
    let mut identity = fixture_identity();
    let hashing = identity.hashing.clone();
    assert_eq!(
        read_directory(
            config,
            store,
            root,
            std::slice::from_ref(&directory_input),
            &hashing,
            None,
        )
        .await
        .err(),
        refused
    );
    // Also when the caller has just written it.
    assert_eq!(
        read_directory(
            config,
            store,
            root,
            std::slice::from_ref(&directory_input),
            &hashing,
            Some((&directory, &directory_input.digest)),
        )
        .await
        .err(),
        refused
    );
    let mut grants_of = BTreeMap::new();
    // Container grants.
    assert_eq!(
        container_grants(
            config,
            store,
            root,
            std::slice::from_ref(&permissions),
            &mut grants_of
        )
        .await
        .err(),
        refused
    );
    // The published container grants and directory snapshot.
    identity.inputs = Some(vec![directory_input, permissions]);
    let head = published(config, identity).await;
    assert_eq!(
        published_container_grants(config, &envelope.source_id)
            .await
            .err(),
        refused
    );
    assert_eq!(
        crate::directory_pull::current(config, &head).await.err(),
        refused
    );
}

/// A members part that a connector of a newer minor wrote is stored as it
/// came, as earlier releases stored it, and read at each of the three places
/// that read one: the connector SDK chose its version, not a writer.
#[tokio::test]
async fn a_members_part_of_a_newer_minor_connector_is_read_where_any_is_read() {
    let config = keyed_config("newer-connector");
    let config = &config;
    let (store, root) = namespace_store(config).unwrap();
    let (store, root) = (store.as_ref(), &root);
    let batch: ConnectorBatch = newer(
        include_bytes!("../../../../fixtures/contracts/connector-batch/principal-snapshot.json"),
        |b: &mut ConnectorBatch| {
            b.schema_version.minor += 1;
            // Without an e-mail, no user needs a hashing key.
            let BatchBody::PrincipalSnapshot(part) = &mut b.body else {
                unreachable!()
            };
            for user in &mut part.users {
                user.email = None;
            }
        },
    );
    let object = "members/newer.json";
    crate::secrets::put(
        config,
        store,
        &Path::from(format!("{root}/{object}")),
        &batch,
        crate::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    let members = IdentityInput {
        kind: IdentityInputKind::Source,
        id: batch.source_id.clone(),
        object: object.into(),
        digest: digest_json(&batch, Json::Contract),
        read_at: chrono::DateTime::UNIX_EPOCH,
    };
    // A part of a principal snapshot in several parts.
    let mut first_batch = batch.clone();
    let snap_id = match &mut first_batch.body {
        BatchBody::PrincipalSnapshot(part) => {
            part.last = false;
            part.snapshot_id.clone()
        }
        _ => unreachable!(),
    };
    let first_object = "members/newer-part0.json";
    crate::secrets::put(
        config,
        store,
        &Path::from(format!("{root}/{first_object}")),
        &first_batch,
        crate::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    let mut first: PreparedEnvelope = members_envelope();
    first.source_id.clone_from(&batch.source_id);
    let EnvelopePayload::Members(part) = &mut first.payload else {
        unreachable!()
    };
    part.snapshot_id = snap_id;
    part.snapshot_object = first_object.into();
    part.snapshot_digest = digest_json(&first_batch, Json::Contract);
    part.last = false;
    let mut second = batch.clone();
    if let BatchBody::PrincipalSnapshot(part) = &mut second.body {
        part.part = 1;
        part.users.clear();
        part.groups.clear();
    }
    let second_object = "members/newer-part1.json";
    crate::secrets::put(
        config,
        store,
        &Path::from(format!("{root}/{second_object}")),
        &second,
        crate::secrets::SEAL_MAX,
    )
    .await
    .unwrap();
    let mut last = first.clone();
    last.envelope_id = format!("{}-last", first.envelope_id);
    last.previous = Some(first.envelope_id.clone());
    let EnvelopePayload::Members(payload) = &mut last.payload else {
        unreachable!()
    };
    payload.part = 1;
    payload.last = true;
    payload.snapshot_object = second_object.into();
    payload.snapshot_digest = digest_json(&second, Json::Contract);
    let payload = payload.clone();
    let group = [first, last.clone()];
    member_input(config, store, root, &group, &last, &payload, &[], 1, false)
        .await
        .unwrap();
    // A source's principal snapshot.
    let (mut grants, mut memberships) = (BTreeMap::new(), BTreeMap::new());
    source_grants(
        config,
        &Hasher::new(config),
        store,
        root,
        &members,
        None,
        None,
        &mut grants,
        &mut memberships,
        &mut BTreeMap::new(),
    )
    .await
    .unwrap();
    // The published principal snapshot.
    let mut identity = fixture_identity();
    identity.inputs = Some(vec![members]);
    published(config, identity).await;
    published_members_equal(config, &batch.source_id, &[])
        .await
        .unwrap();
}

/// `identity.stdio_user` is trimmed and lowercased before hashing so it
/// matches case-normalized directory user keys in both open and closed builds.
#[tokio::test]
async fn stdio_user_is_normalized_to_match_directory_keys() {
    let (mut config, directory) = hashed_config("stdio-norm", "PATH");
    config.identity.stdio_user = Some("  Alice@Example.TEST ".into());
    config.identity.stdio_readers = vec!["grp:staff".into()];
    let policy: PolicyArtifact = policy();
    let mut snapshot = crate::directory_pull::base(&config, "snapshot");
    let alice_key = hash_principal(&config, "key", "alice@example.test").unwrap();
    snapshot.users.push(fyrr_core::directory::DirectoryUser {
        key: alice_key.clone(),
        token: hash_principal(&config, "tok", "usr:alice@example.test").unwrap(),
        active: true,
        aliases: Vec::new(),
        subjects: Vec::new(),
    });
    let snap_digest = digest_json(&snapshot, Json::Contract);
    let dir_input = IdentityInput {
        kind: IdentityInputKind::Directory,
        id: "snapshot".into(),
        object: "directory/in-memory.json".into(),
        digest: snap_digest.clone(),
        read_at: snapshot.built_at,
    };
    let configured = crate::commit::configured_identity(&config, 2).unwrap();
    assert_eq!(configured.principals.len(), 1);
    assert_eq!(configured.principals[0].key, alice_key);
    assert_eq!(
        fyrr_storage::stdio_principal(&config).unwrap(),
        Some(alice_key.clone())
    );
    let open = build(
        &config,
        std::slice::from_ref(&dir_input),
        None,
        &policy,
        &[],
        configured,
        1,
        Some((&snapshot, &snap_digest, false)),
    )
    .await
    .unwrap();
    let staff = hash_principal(&config, "tok", "grp:staff").unwrap();
    let principal = open
        .principals
        .iter()
        .find(|p| p.key == alice_key)
        .expect("alice principal");
    let held: BTreeSet<&str> = principal
        .tokens
        .iter()
        .map(|&i| open.tokens[i as usize].as_str())
        .collect();
    assert!(held.contains(staff.as_str()), "{held:?}");

    let recovery = Recovery {
        rights_as_of: chrono::DateTime::UNIX_EPOCH,
        copied_at: chrono::DateTime::UNIX_EPOCH,
        carried: Some(Vec::new()),
        required: BTreeSet::from(["directory".to_owned()]),
        cleared: BTreeSet::new(),
        drop: BTreeSet::new(),
        accepted_at: None,
    };
    let configured = crate::commit::configured_identity(&config, 3).unwrap();
    let closed_id = build(
        &config,
        &[],
        Some(&recovery),
        &policy,
        &[],
        configured,
        1,
        None,
    )
    .await
    .unwrap();
    assert_eq!(closed_id.principals.len(), 1);
    assert_eq!(closed_id.principals[0].key, alice_key);
    std::fs::remove_dir_all(&directory).ok();
}

/// The stored members and container grants of `chat` give rights only while
/// the configuration holds `chat` with `permissions = "sync"`. Made `fixed`,
/// or removed without a retire, `chat` keeps its stored inputs, and they give
/// no token: neither the unscoped `usr:`/`grp:` tokens of fixed sources, API
/// keys and the stdio subject, nor a container of `chat`.
#[tokio::test]
async fn the_inputs_of_a_source_that_no_longer_syncs_give_no_rights() {
    let (config, directory) = hashed_config("unsynced-inputs", "PATH");
    let (store, root) = namespace_store(&config).unwrap();
    let members = stored_members(&config, 1, 1).await;
    let hasher = Hasher::new(&config);
    let scoped = crate::apply::SourceTokens::new(&config, &hasher, "chat");
    let tok = |token: &str| hash_principal(&config, "tok", token).unwrap();
    let container = scoped.container("f1").unwrap();
    let mut envelope = permissions_envelope();
    envelope.source_id = "chat".into();
    envelope.previous = None;
    envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
        &envelope.namespace,
        "chat",
        envelope.kind,
        envelope.sequence,
        envelope.rejection_generation,
        envelope.cursor.start.as_deref(),
        envelope.lease_generation,
    );
    let EnvelopePayload::Permissions(payload) = &mut envelope.payload else {
        unreachable!()
    };
    payload.documents.clear();
    payload.container_grants = vec![fyrr_core::connector::ContainerGrant {
        container_id: "f1".into(),
        container_kind: "folder".into(),
        permission_revision: "1".into(),
        readers: vec![scoped.token("grp:g00").unwrap(), tok("grp:g00")],
    }];
    let pointer = crate::prepare::put_generation(store.as_ref(), &root, "grants", 1, &envelope)
        .await
        .unwrap();
    let permissions = IdentityInput {
        kind: IdentityInputKind::Source,
        id: "permissions:chat".into(),
        object: pointer.object,
        digest: pointer.digest,
        read_at: envelope.created_at,
    };
    let inputs = [members, permissions];
    let identity = async |config: &Config| {
        let mut configured = fixture_identity();
        configured.inputs = None;
        build(config, &inputs, None, &policy(), &[], configured, 1, None)
            .await
            .unwrap()
    };
    let synced = identity(&config).await;
    let tokens = |identity: &IdentityArtifact| -> BTreeSet<String> {
        identity.tokens.iter().cloned().collect()
    };
    assert_eq!(
        tokens(&synced),
        BTreeSet::from([
            scoped.token("usr:u00000").unwrap(),
            scoped.token("grp:g00").unwrap(),
            container.clone(),
        ])
    );
    let mut fixed = config.clone();
    fixed.sources[0].permissions = fyrr_core::config::PermissionsMode::Fixed;
    fixed.sources[0].readers = vec!["grp:g00".into()];
    let mut removed = config.clone();
    removed.sources.clear();
    for config in [fixed, removed] {
        let built = identity(&config).await;
        let held = tokens(&built);
        for token in [tok("usr:u00000"), tok("grp:g00"), container.clone()] {
            assert!(!held.contains(&token), "{token} is granted: {held:?}");
        }
        assert!(built.principals.is_empty(), "{:?}", built.principals);
        // The stored inputs stay: a switch back to `sync` uses them again.
        assert_eq!(built.inputs.as_deref(), Some(inputs.as_slice()));
    }
    std::fs::remove_dir_all(&directory).ok();
}
