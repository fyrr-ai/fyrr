//! The identity inputs: which objects they name, and how a build reads and
//! stores them.

use crate::lease::rewritten;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{BatchBody, ConnectorBatch, PrincipalSnapshotPart};
use fyrr_core::directory::DirectorySnapshot;
use fyrr_core::envelope::{EnvelopePayload, MembersPayload, PermissionsPayload, PreparedEnvelope};
use fyrr_core::identity::{IdentityArtifact, IdentityInput, IdentityInputKind};
use fyrr_core::limits::{Json, digest_json};
use fyrr_core::publication::PolicyArtifact;
use object_store::{ObjectStore, path::Path};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};

/// The inputs of an identity that the next one is built from: without all of them
/// it would lose grants, and maintenance would delete what they name.
pub(crate) fn inputs(identity: &IdentityArtifact) -> Result<&[IdentityInput]> {
    rewritten::<IdentityArtifact>(identity.schema_version)?;
    let inputs = identity.inputs.as_deref();
    inputs.ok_or(WriterError::NewerReleaseRequired)
}

/// The read of a recovery gate an identity input comes from.
pub(crate) fn entry(input: &IdentityInput) -> String {
    match input.kind {
        IdentityInputKind::Directory => fyrr_core::identity::RECOVERY_DIRECTORY.to_owned(),
        IdentityInputKind::Source => match input.id.strip_prefix("permissions:") {
            Some(source) => format!("{source}:permissions"),
            None => format!("{}:members", input.id),
        },
    }
}

/// The inputs of an identity and those its recovery carried: maintenance keeps
/// every object they name.
pub(crate) fn referenced(identity: &IdentityArtifact) -> Result<Vec<&IdentityInput>> {
    // An accepted gate holds nothing carried: its inputs took what it kept.
    let carried = match identity.closed() {
        Some(recovery) => recovery
            .carried
            .as_deref()
            .ok_or(WriterError::NewerReleaseRequired)?,
        None => &[],
    };
    Ok(inputs(identity)?.iter().chain(carried).collect())
}

/// Whether `input` is a principal or permission snapshot of a retired source,
/// which is no identity input.
pub(super) fn retired(input: &IdentityInput, policy: &PolicyArtifact) -> bool {
    source_of(input).is_some_and(|source| policy.retired_sources.contains_key(source))
}

/// Whether `input` is a principal or permission snapshot of a source that the
/// configuration does not hold with `permissions = "sync"`: one made `fixed`,
/// or removed without a retire. Its rights were scoped by the source's ID,
/// which its tokens no longer are, so it gives none; it stays stored, and a
/// source made `sync` again takes it until its next read.
pub(crate) fn unsynced(input: &IdentityInput, config: &Config) -> bool {
    source_of(input).is_some_and(|source| {
        !config
            .sources
            .iter()
            .any(|s| s.id == source && s.permissions == fyrr_core::config::PermissionsMode::Sync)
    })
}

/// The source of a principal or permission snapshot input.
fn source_of(input: &IdentityInput) -> Option<&str> {
    (input.kind == IdentityInputKind::Source)
        .then(|| input.id.strip_prefix("permissions:").unwrap_or(&input.id))
}

/// Member snapshots read and verified in a build, by the ID, object and digest
/// of the input each became.
pub(super) type Verified = BTreeMap<(String, String, String), PrincipalSnapshotPart>;

/// Applies the snapshots of `envelopes` to `inputs`, storing the objects they
/// make. `clearing` is [`super::gate::clearing`] of a closed gate, and `gated`
/// says that there is one. Returns the gate entries these snapshots clear and
/// the member snapshots read.
#[allow(clippy::too_many_arguments)]
pub(super) async fn apply(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    envelopes: &[PreparedEnvelope],
    clearing: &BTreeMap<usize, String>,
    inputs: &mut Vec<IdentityInput>,
    epoch: u64,
    gated: bool,
) -> Result<(BTreeSet<String>, Verified)> {
    // The newest complete snapshot of each source, in the order they apply: it
    // replaces the older ones, which are not read.
    let newest: BTreeMap<_, _> = envelopes
        .iter()
        .filter(|e| matches!(&e.payload, EnvelopePayload::Members(p) if p.last))
        .map(|e| (&e.source_id, &e.envelope_id))
        .collect();
    let mut cleared = BTreeSet::new();
    // The container grants of each source that has permission envelopes here, by the
    // ID of its input: the set stored before, read once, each envelope's grants over
    // it in order, and the newest of those envelopes. Each set is put once, below.
    let mut held: BTreeMap<String, (Grants, &PreparedEnvelope)> = BTreeMap::new();
    // Member snapshots already read and verified in this build, reused by
    // `source_grants` without a second object-store GET.
    let mut verified = Verified::new();
    for (at, envelope) in envelopes.iter().enumerate() {
        if let Some(entry) = clearing.get(&at) {
            // The read that clears starts from no grant: one it does not
            // name is not held, nor one an earlier read of this commit named.
            let id = format!("permissions:{}", envelope.source_id);
            held.remove(&id);
            inputs.retain(|i| i.id != id);
            cleared.insert(entry.clone());
        }
        match &envelope.payload {
            EnvelopePayload::Members(payload) if payload.last => {
                if newest.get(&envelope.source_id) != Some(&&envelope.envelope_id) {
                    continue;
                }
                let (input, snapshot) = member_input(
                    config, store, root, envelopes, envelope, payload, inputs, epoch, gated,
                )
                .await?;
                // The snapshot is whole and valid: its read followed the copy,
                // whatever it repeats.
                cleared.insert(format!("{}:members", envelope.source_id));
                verified.insert(
                    (input.id.clone(), input.object.clone(), input.digest.clone()),
                    snapshot,
                );
                inputs
                    .retain(|i| i.kind != IdentityInputKind::Source || i.id != envelope.source_id);
                inputs.push(input);
            }
            EnvelopePayload::Permissions(payload) if !payload.container_grants.is_empty() => {
                let id = format!("permissions:{}", envelope.source_id);
                let (grants, newest) = match held.entry(id.clone()) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                    std::collections::btree_map::Entry::Vacant(entry) => {
                        let prior = prior_grants(store, root, &id, inputs).await?;
                        entry.insert((prior, envelope))
                    }
                };
                // An envelope of a newer minor is refused, as storing it would be.
                rewritten::<PreparedEnvelope>(envelope.schema_version)?;
                merge(grants, payload);
                *newest = envelope;
                // The input takes the place of the newest envelope among the others;
                // its object is put after the last one.
                inputs.retain(|i| i.id != id);
                inputs.push(IdentityInput {
                    kind: IdentityInputKind::Source,
                    id,
                    object: String::new(),
                    digest: String::new(),
                    read_at: envelope.created_at,
                });
            }
            _ => {}
        }
    }
    for (id, (grants, newest)) in held {
        let input = grant_input(store, root, newest, grants, epoch).await?;
        let held = inputs.iter_mut().find(|i| i.id == id);
        *held.ok_or(WriterError::PermissionSnapshotInvalid)? = input;
    }
    Ok((cleared, verified))
}

pub(super) fn check_unique_principals(snapshot: &PrincipalSnapshotPart) -> Result<()> {
    let mut user_ids = BTreeSet::new();
    let mut group_ids = BTreeSet::new();
    if snapshot.users.iter().any(|u| !user_ids.insert(&u.id))
        || snapshot.groups.iter().any(|g| !group_ids.insert(&g.id))
    {
        return Err(WriterError::MembershipSnapshotInvalid);
    }
    Ok(())
}

/// Verifies that a stored `Members` part batch matches the envelope that
/// references it (`source_id`, `snapshot_id`, `part`, and `last`).
fn check_member_part(
    batch: ConnectorBatch,
    envelope: &PreparedEnvelope,
    payload: &MembersPayload,
    expect_last: bool,
) -> Result<PrincipalSnapshotPart> {
    if batch.source_id != envelope.source_id {
        return Err(WriterError::MembershipSnapshotInvalid);
    }
    let BatchBody::PrincipalSnapshot(part) = batch.body else {
        return Err(WriterError::MembershipSnapshotInvalid);
    };
    if part.snapshot_id != payload.snapshot_id
        || part.part != payload.part
        || part.last != expect_last
    {
        return Err(WriterError::MembershipSnapshotInvalid);
    }
    Ok(part)
}

/// Verifies that the snapshot's group graph expands within
/// [`crate::directory::EXPANSION_LIMIT`] without allocating user memberships.
fn check_group_expansion(snapshot: &PrincipalSnapshotPart) -> Result<()> {
    let groups: BTreeMap<String, &[String]> = snapshot
        .groups
        .iter()
        .map(|g| (format!("grp:{}", g.id), g.members.as_slice()))
        .collect();
    let groups = groups
        .iter()
        .map(|(id, members)| (id.as_str(), *members))
        .collect();
    crate::directory::expand(&groups, &BTreeSet::new())?;
    Ok(())
}

/// A snapshot that `inputs` hold keeps its object, so one that waits for the
/// first content changes no identity at each commit.
#[allow(clippy::too_many_arguments)]
pub(super) async fn member_input(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    group: &[PreparedEnvelope],
    envelope: &PreparedEnvelope,
    payload: &MembersPayload,
    inputs: &[IdentityInput],
    epoch: u64,
    validate_expansion: bool,
) -> Result<(IdentityInput, PrincipalSnapshotPart)> {
    let input = |object, digest| IdentityInput {
        kind: IdentityInputKind::Source,
        id: envelope.source_id.clone(),
        object,
        digest,
        read_at: envelope.created_at,
    };
    // A snapshot of one part is stored whole: verify object existence, digest,
    // contract validity, envelope binding, unique IDs (and group expansion when
    // behind a closed gate; open builds expand once in `source_grants`) before
    // clearing a recovery gate or writing any objects, and reuse the parsed
    // snapshot in `source_grants`.
    if payload.part == 0 {
        let batch = crate::io::member_batch(
            config,
            store,
            root,
            &payload.snapshot_object,
            &payload.snapshot_digest,
        )
        .await?;
        let snapshot = check_member_part(batch, envelope, payload, true)?;
        check_unique_principals(&snapshot)?;
        if validate_expansion {
            check_group_expansion(&snapshot)?;
        }
        return Ok((
            input(
                payload.snapshot_object.clone(),
                payload.snapshot_digest.clone(),
            ),
            snapshot,
        ));
    }
    // The parts of a snapshot are the links before its last one on the chain its
    // cursor confirmed: one a worker left unconfirmed is never a part.
    let mut parts = vec![payload.clone()];
    let mut previous = envelope.previous.clone();
    for part in (0..payload.part).rev() {
        let id = previous.ok_or(WriterError::MembershipSnapshotIncomplete)?;
        let link = match group.iter().find(|item| item.envelope_id == id) {
            Some(link) => link.clone(),
            None => crate::io::stored_link(store, root, &id)
                .await?
                .ok_or(WriterError::MembershipSnapshotIncomplete)?,
        };
        match link.payload {
            EnvelopePayload::Members(p)
                if link.source_id == envelope.source_id
                    && link.rejection_generation == envelope.rejection_generation
                    && p.snapshot_id == payload.snapshot_id
                    && p.part == part
                    && !p.last =>
            {
                parts.push(p);
                previous = link.previous;
            }
            _ => return Err(WriterError::MembershipSnapshotIncomplete),
        }
    }
    let mut snapshot = PrincipalSnapshotPart {
        snapshot_id: payload.snapshot_id.clone(),
        part: 0,
        last: true,
        users: Vec::new(),
        groups: Vec::new(),
    };
    for p in parts.into_iter().rev() {
        let batch =
            crate::io::member_batch(config, store, root, &p.snapshot_object, &p.snapshot_digest)
                .await?;
        let part = check_member_part(batch, envelope, &p, p.part == payload.part)?;
        snapshot.users.extend(part.users);
        snapshot.groups.extend(part.groups);
    }
    check_unique_principals(&snapshot)?;
    if validate_expansion {
        check_group_expansion(&snapshot)?;
    }
    let batch = ConnectorBatch {
        schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
        source_id: envelope.source_id.clone(),
        kind: envelope.kind,
        cursor: envelope.cursor.clone(),
        body: BatchBody::PrincipalSnapshot(snapshot),
    };
    fyrr_core::Contract::validate(&batch).map_err(|_| WriterError::MembershipSnapshotInvalid)?;
    let hash = digest_json(&batch, Json::Contract);
    let object = if let Some(held) = inputs.iter().find(|i| {
        i.kind == IdentityInputKind::Source && i.id == envelope.source_id && i.digest == hash
    }) {
        // Verify the reused combined object is still present and matches its
        // digest before referencing it in the new identity artifact.
        crate::io::member_batch(config, store, root, &held.object, &held.digest).await?;
        held.object.clone()
    } else {
        let object = format!("members/{epoch}-{}.json", &hash[7..]);
        crate::secrets::put(
            config,
            store,
            &fyrr_storage::object_path(root, &object),
            &batch,
            crate::secrets::SEAL_MAX,
        )
        .await?;
        object
    };
    let BatchBody::PrincipalSnapshot(snapshot) = batch.body else {
        unreachable!()
    };
    Ok((input(object, hash), snapshot))
}

/// Container grants by container ID.
pub(super) type Grants = BTreeMap<String, fyrr_core::connector::ContainerGrant>;

/// The container grants that the input `id` of `inputs` holds.
pub(super) async fn prior_grants(
    store: &dyn ObjectStore,
    root: &Path,
    id: &str,
    inputs: &[IdentityInput],
) -> Result<Grants> {
    let mut grants = Grants::new();
    if let Some(old) = inputs.iter().find(|i| i.id == id) {
        let prior = crate::io::permission_input(store, root, old).await?;
        if let EnvelopePayload::Permissions(p) = prior.payload {
            let held = p.container_grants.into_iter();
            grants.extend(held.map(|g| (g.container_id.clone(), g)));
        }
    }
    Ok(grants)
}

/// The grants of `payload` over `grants`, a container's newest in place of the one
/// before it.
pub(super) fn merge(grants: &mut Grants, payload: &PermissionsPayload) {
    for grant in &payload.container_grants {
        grants.insert(grant.container_id.clone(), grant.clone());
    }
}

/// The input of `grants`, stored as `envelope` without its documents.
async fn grant_input(
    store: &dyn ObjectStore,
    root: &Path,
    envelope: &PreparedEnvelope,
    grants: Grants,
    epoch: u64,
) -> Result<IdentityInput> {
    let mut snapshot = envelope.clone();
    snapshot.schema_version = rewritten::<PreparedEnvelope>(snapshot.schema_version)?;
    let EnvelopePayload::Permissions(p) = &mut snapshot.payload else {
        unreachable!()
    };
    p.documents.clear();
    p.container_grants = grants.into_values().collect();
    let pointer = crate::prepare::put_generation(store, root, "grants", epoch, &snapshot).await?;
    Ok(IdentityInput {
        kind: IdentityInputKind::Source,
        id: format!("permissions:{}", envelope.source_id),
        object: pointer.object,
        digest: pointer.digest,
        read_at: envelope.created_at,
    })
}

pub(super) async fn read_directory<'a>(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    inputs: &[IdentityInput],
    hashing: &fyrr_core::identity::HashingScheme,
    written: Option<(&'a DirectorySnapshot, &str)>,
) -> Result<Option<Cow<'a, DirectorySnapshot>>> {
    let mut directories = inputs
        .iter()
        .filter(|i| i.kind == IdentityInputKind::Directory);
    let Some(input) = directories.next() else {
        return Ok(None);
    };
    if directories.next().is_some() {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    let snapshot = match written {
        Some((snapshot, digest)) if digest == input.digest => {
            rewritten::<DirectorySnapshot>(snapshot.schema_version)?;
            Cow::Borrowed(snapshot)
        }
        _ => Cow::Owned(crate::io::directory_snapshot(config, store, root, input).await?),
    };
    if snapshot.namespace != config.namespace.name || snapshot.hashing != *hashing {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    Ok(Some(snapshot))
}

#[cfg(test)]
mod tests {
    use super::{grant_input, member_input, merge, prior_grants, read_directory};
    use crate::WriterError;
    use crate::membership::build;
    use crate::membership::grants::source_grants;
    use crate::membership::tests::{
        fixture_identity, hashed_config, keyed_config, members_envelope, permissions_envelope,
        policy, principal_batch, stored_members,
    };
    use fyrr_core::connector::{BatchBody, ConnectorBatch, PrincipalSnapshotPart};
    use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope};
    use fyrr_core::identity::{IdentityInput, IdentityInputKind, Recovery};
    use fyrr_core::limits::{Json, digest_json};
    use fyrr_core::publication::PolicyArtifact;
    use fyrr_storage::{Hasher, namespace_store};
    use object_store::path::Path;
    use std::collections::{BTreeMap, BTreeSet};

    /// Container grants are stored as an envelope that replaces the one before it:
    /// neither of a newer minor loses the fields this build does not know.
    #[tokio::test]
    async fn grants_of_a_newer_minor_are_not_written_again() {
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespace");
        let envelope: PreparedEnvelope = permissions_envelope();
        let EnvelopePayload::Permissions(payload) = &envelope.payload else {
            unreachable!()
        };
        let mut newer = envelope.clone();
        newer.schema_version.minor += 1;
        let (store, root) = (&store, &root);
        let build = async |envelope: &PreparedEnvelope, inputs: &[IdentityInput], epoch| {
            let id = format!("permissions:{}", envelope.source_id);
            let mut grants = prior_grants(store, root, &id, inputs).await?;
            merge(&mut grants, payload);
            grant_input(store, root, envelope, grants, epoch).await
        };
        let error = Some(WriterError::NewerReleaseRequired);
        assert_eq!(build(&newer, &[], 1).await.err(), error);
        let mut held = build(&envelope, &[], 1).await.unwrap();
        build(&envelope, &[held.clone()], 2).await.unwrap();
        let pointer = crate::prepare::put_generation(store, root, "grants", 3, &newer)
            .await
            .unwrap();
        held.object = pointer.object;
        assert_eq!(build(&envelope, &[held], 4).await.err(), error);
    }

    /// The container grants of a source's permission envelopes in one build go
    /// over the set stored before, a container's newest grant in place of the
    /// one before it, and are put once: the set the newest envelope ends with,
    /// where each envelope used to put the whole set it had so far.
    #[tokio::test]
    async fn a_source_s_grants_of_one_build_are_put_once() {
        use futures::TryStreamExt;
        let (config, directory) = hashed_config("grants-once", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let policy: PolicyArtifact = policy();
        let fixture: PreparedEnvelope = permissions_envelope();
        let grants = |second: i64, grants: &[(&str, &str)]| {
            let mut envelope = fixture.clone();
            envelope.created_at += chrono::Duration::seconds(second);
            let EnvelopePayload::Permissions(payload) = &mut envelope.payload else {
                unreachable!()
            };
            let template = payload.container_grants[0].clone();
            payload.container_grants = grants
                .iter()
                .map(
                    |(container, revision)| fyrr_core::connector::ContainerGrant {
                        container_id: (*container).into(),
                        permission_revision: (*revision).into(),
                        ..template.clone()
                    },
                )
                .collect();
            envelope
        };
        let build = async |inputs: &[IdentityInput], envelopes: &[PreparedEnvelope], epoch| {
            let mut configured = fixture_identity();
            configured.inputs = None;
            let identity = build(
                &config, inputs, None, &policy, envelopes, configured, epoch, None,
            )
            .await
            .unwrap();
            identity.inputs.unwrap()
        };
        let stored = build(&[], &[grants(1, &[("a", "1"), ("b", "1")])], 1).await;
        let envelopes = [
            grants(2, &[("c", "1")]),
            grants(3, &[("a", "2")]),
            grants(4, &[("d", "1"), ("c", "2")]),
        ];
        let inputs = build(&stored, &envelopes, 2).await;
        let put = store
            .list(Some(&Path::from(format!("{root}/grants"))))
            .map_ok(|meta| meta.location.filename().unwrap_or_default().to_owned())
            .try_filter(|name| std::future::ready(name.starts_with("2-")))
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        assert_eq!(put.len(), 1, "{put:?}");
        let [input] = &inputs[..] else {
            panic!("{inputs:?}")
        };
        assert_eq!(input.object, format!("grants/{}", put[0]));
        assert_eq!(input.read_at, envelopes[2].created_at);
        let held = crate::io::permission_input(store.as_ref(), &root, input)
            .await
            .unwrap();
        assert_eq!(held.created_at, envelopes[2].created_at);
        let EnvelopePayload::Permissions(payload) = held.payload else {
            unreachable!()
        };
        assert!(payload.documents.is_empty());
        let held: Vec<_> = payload
            .container_grants
            .iter()
            .map(|g| (g.container_id.as_str(), g.permission_revision.as_str()))
            .collect();
        assert_eq!(held, [("a", "2"), ("b", "1"), ("c", "2"), ("d", "1")]);
        std::fs::remove_dir_all(directory).ok();
    }

    /// A directory snapshot the caller has just written is taken as written when
    /// the input names its digest, and read from storage when it names another.
    #[tokio::test]
    async fn a_directory_snapshot_just_written_is_not_read_back() {
        let config = keyed_config("written-directory");
        let config = &config;
        let (store, root) = namespace_store(config).unwrap();
        let mut snapshot: fyrr_core::directory::DirectorySnapshot = fyrr_core::parse_contract(
            include_bytes!("../../../../fixtures/contracts/directory-snapshot/snapshot.json"),
        )
        .unwrap();
        snapshot.namespace = config.namespace.name.clone();
        let digest = digest_json(&snapshot, Json::Contract);
        let input = IdentityInput {
            kind: IdentityInputKind::Directory,
            id: "scim".into(),
            object: "directory/absent.json".into(),
            digest: digest.clone(),
            read_at: snapshot.built_at,
        };
        let inputs = std::slice::from_ref(&input);
        let (store, hashing) = (store.as_ref(), &snapshot.hashing);
        // Nothing is stored under the input's object: only a read fails.
        let written = Some((&snapshot, digest.as_str()));
        let taken = read_directory(config, store, &root, inputs, hashing, written).await;
        assert!(matches!(
            taken.unwrap(),
            Some(std::borrow::Cow::Borrowed(value)) if std::ptr::eq(value, &snapshot)
        ));
        let other = format!("sha256:{}", "0".repeat(64));
        let written = Some((&snapshot, other.as_str()));
        let read = read_directory(config, store, &root, inputs, hashing, written).await;
        assert!(read.is_err());
        let read = read_directory(config, store, &root, inputs, hashing, None).await;
        assert!(read.is_err());
    }

    /// An input whose object is not the one its digest names is refused where
    /// a grant read merges with earlier grants.
    #[tokio::test]
    async fn a_permission_input_that_does_not_match_its_digest_is_refused() {
        let config = keyed_config("mismatched-inputs");
        let config = &config;
        let (store, root) = namespace_store(config).unwrap();
        let (store, root) = (store.as_ref(), &root);
        let envelope: PreparedEnvelope = permissions_envelope();
        let grants = crate::prepare::put_generation(store, root, "grants", 1, &envelope)
            .await
            .unwrap();
        let wrong = format!("sha256:{}", "0".repeat(64));
        let prior = IdentityInput {
            kind: IdentityInputKind::Source,
            id: format!("permissions:{}", envelope.source_id),
            object: grants.object,
            digest: wrong.clone(),
            read_at: envelope.created_at,
        };
        assert_eq!(
            prior_grants(store, root, &prior.id, std::slice::from_ref(&prior))
                .await
                .err(),
            Some(WriterError::PermissionSnapshotInvalid)
        );
    }

    /// A retired source's `permissions:<source>` input is dropped before any
    /// storage read or container-grant expansion, and `member_input` only
    /// reuses `IdentityInputKind::Source` inputs.
    #[tokio::test]
    async fn retired_source_drops_permissions_input_and_container_tokens() {
        let (config, directory) = hashed_config("retired-perms", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let mut policy: PolicyArtifact = policy();
        policy.retired_sources.insert(
            "old".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: chrono::DateTime::UNIX_EPOCH,
                purged_at: None,
            },
        );
        // The retired source's grants object is absent: if `build` tried to read
        // it, the build would fail with a storage error.
        let retired_perms = IdentityInput {
            kind: IdentityInputKind::Source,
            id: "permissions:old".into(),
            object: "grants/absent-retired.json".into(),
            digest: format!("sha256:{}", "0".repeat(64)),
            read_at: chrono::DateTime::UNIX_EPOCH,
        };
        let member = stored_members(&config, 1, 1).await;
        let configured = crate::commit::configured_identity(&config, 2).unwrap();
        let built = build(
            &config,
            &[retired_perms.clone(), member],
            None,
            &policy,
            &[],
            configured,
            1,
            None,
        )
        .await
        .unwrap();
        let inputs = built.inputs.unwrap();
        assert!(
            !inputs.iter().any(|i| i.id == "permissions:old"),
            "{inputs:?}"
        );
        // A closed recovery gate also drops retired `permissions:<source>` from
        // `recovery.carried` so purged grant objects are not kept pinned.
        let closed_gate = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(vec![retired_perms]),
            required: BTreeSet::from(["directory".to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: None,
        };
        let configured_closed = crate::commit::configured_identity(&config, 3).unwrap();
        let still_closed = build(
            &config,
            &[],
            Some(&closed_gate),
            &policy,
            &[],
            configured_closed,
            1,
            None,
        )
        .await
        .unwrap();
        assert!(
            !still_closed
                .recovery
                .as_ref()
                .unwrap()
                .carried
                .iter()
                .flatten()
                .any(|i| i.id == "permissions:old")
        );
        // Multi-part `member_input` does not mistake a Directory input with the
        // same `id` and `digest` for a prior Source input, and verifies any
        // reused Source object still exists on storage.
        let batch: ConnectorBatch = principal_batch();
        let mut part0 = batch.clone();
        part0.source_id = "scim".into();
        let snap_id = match &mut part0.body {
            BatchBody::PrincipalSnapshot(p) => {
                p.part = 0;
                p.last = false;
                p.snapshot_id.clone()
            }
            _ => unreachable!(),
        };
        let mut part1 = part0.clone();
        if let BatchBody::PrincipalSnapshot(p) = &mut part1.body {
            p.part = 1;
            p.last = true;
            p.users.clear();
            p.groups.clear();
        }
        for (obj, b) in [("members/p0.json", &part0), ("members/p1.json", &part1)] {
            crate::secrets::put(
                &config,
                store.as_ref(),
                &Path::from(format!("{root}/{obj}")),
                b,
                crate::secrets::SEAL_MAX,
            )
            .await
            .unwrap();
        }
        let mut e0: PreparedEnvelope = members_envelope();
        e0.source_id = "scim".into();
        if let EnvelopePayload::Members(p) = &mut e0.payload {
            p.snapshot_id = snap_id.clone();
            p.part = 0;
            p.last = false;
            p.snapshot_object = "members/p0.json".into();
            p.snapshot_digest = digest_json(&part0, Json::Contract);
        }
        let mut e1 = e0.clone();
        e1.envelope_id = format!("{}-1", e0.envelope_id);
        e1.previous = Some(e0.envelope_id.clone());
        let EnvelopePayload::Members(p1) = &mut e1.payload else {
            unreachable!()
        };
        p1.snapshot_id = snap_id;
        p1.part = 1;
        p1.last = true;
        p1.snapshot_object = "members/p1.json".into();
        p1.snapshot_digest = digest_json(&part1, Json::Contract);
        let p1 = p1.clone();
        let mut merged_body = part0.body.clone();
        if let BatchBody::PrincipalSnapshot(p) = &mut merged_body {
            p.last = true;
        }
        let merged_batch = ConnectorBatch {
            schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
            source_id: "scim".into(),
            kind: e1.kind,
            cursor: e1.cursor.clone(),
            body: merged_body,
        };
        let merged_hash = digest_json(&merged_batch, Json::Contract);
        let dir_same_id = IdentityInput {
            kind: IdentityInputKind::Directory,
            id: "scim".into(),
            object: "directory/wrong-kind.json".into(),
            digest: merged_hash.clone(),
            read_at: chrono::DateTime::UNIX_EPOCH,
        };
        let (result, _) = member_input(
            &config,
            store.as_ref(),
            &root,
            &[e0.clone(), e1.clone()],
            &e1,
            &p1,
            &[dir_same_id],
            1,
            false,
        )
        .await
        .unwrap();
        assert_ne!(result.object, "directory/wrong-kind.json");
        assert!(result.object.starts_with("members/1-"));
        // Reusing a matching prior Source input whose stored object is missing
        // or corrupted fails rather than carrying forward a broken reference.
        let missing_held = IdentityInput {
            kind: IdentityInputKind::Source,
            id: "scim".into(),
            object: "members/missing-reused.json".into(),
            digest: merged_hash.clone(),
            read_at: chrono::DateTime::UNIX_EPOCH,
        };
        assert!(
            member_input(
                &config,
                store.as_ref(),
                &root,
                &[e0.clone(), e1.clone()],
                &e1,
                &p1,
                &[missing_held],
                1,
                false,
            )
            .await
            .is_err()
        );
        let corrupt_held = IdentityInput {
            kind: IdentityInputKind::Source,
            id: "scim".into(),
            object: "members/p1.json".into(),
            digest: merged_hash,
            read_at: chrono::DateTime::UNIX_EPOCH,
        };
        assert_eq!(
            member_input(
                &config,
                store.as_ref(),
                &root,
                &[e0, e1.clone()],
                &e1,
                &p1,
                &[corrupt_held],
                1,
                false,
            )
            .await
            .err(),
            Some(WriterError::MembershipSnapshotInvalid)
        );
        std::fs::remove_dir_all(&directory).ok();
    }

    /// Single-part `Members` envelopes are verified (existence, digest,
    /// contract, body kind and unique user/group IDs) before clearing
    /// `{source}:members` or returning closed, and reused in `source_grants`
    /// without a second storage read.
    #[tokio::test]
    async fn closed_gate_verifies_single_part_members_before_clearing_and_reuses_when_open() {
        let (config, directory) = hashed_config("single-part-members", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let mut policy: PolicyArtifact = policy();
        policy.retired_sources.clear();
        let gate = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: ["chat:members", "chat:reconcile"].map(String::from).into(),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: None,
        };
        let make_envelope = |object: &str, digest: &str| {
            let mut env: PreparedEnvelope = members_envelope();
            env.source_id = "chat".into();
            let EnvelopePayload::Members(payload) = &mut env.payload else {
                unreachable!()
            };
            payload.part = 0;
            payload.last = true;
            payload.snapshot_object = object.into();
            payload.snapshot_digest = digest.into();
            env
        };
        let try_closed = async |env: &PreparedEnvelope| {
            let configured = crate::commit::configured_identity(&config, 2).unwrap();
            build(
                &config,
                &[],
                Some(&gate),
                &policy,
                std::slice::from_ref(env),
                configured,
                1,
                None,
            )
            .await
        };

        // 1. Missing object fails before clearing.
        let missing = make_envelope(
            "members/does-not-exist.json",
            &format!("sha256:{}", "0".repeat(64)),
        );
        assert!(try_closed(&missing).await.is_err());

        // 2. Wrong digest fails before clearing.
        let valid = stored_members(&config, 1, 1).await;
        let wrong_digest = make_envelope(&valid.object, &format!("sha256:{}", "1".repeat(64)));
        assert_eq!(
            try_closed(&wrong_digest).await.err(),
            Some(WriterError::MembershipSnapshotInvalid)
        );

        // 3. Wrong BatchBody kind (Listing instead of PrincipalSnapshot) fails before clearing.
        let listing = ConnectorBatch {
            schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
            source_id: "chat".into(),
            kind: fyrr_core::connector::SyncKind::Reconcile,
            cursor: fyrr_core::connector::CursorStep {
                start: None,
                end: "c1".into(),
            },
            body: BatchBody::Listing(fyrr_core::connector::ListingPart {
                listing_id: "l1".into(),
                part: 0,
                last: true,
                complete: true,
                root_ids: Vec::new(),
            }),
        };
        crate::secrets::put(
            &config,
            store.as_ref(),
            &Path::from(format!("{root}/members/wrong-body.json")),
            &listing,
            crate::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let wrong_body = make_envelope(
            "members/wrong-body.json",
            &digest_json(&listing, Json::Contract),
        );
        assert_eq!(
            try_closed(&wrong_body).await.err(),
            Some(WriterError::MembershipSnapshotInvalid)
        );

        // 4. Duplicate user ID and duplicate group ID both fail before clearing.
        for (name, dup_group) in [("dup-user", false), ("dup-group", true)] {
            let mut batch: ConnectorBatch = principal_batch();
            batch.source_id = "chat".into();
            if let BatchBody::PrincipalSnapshot(snap) = &mut batch.body {
                if dup_group {
                    let g = snap.groups[0].clone();
                    snap.groups.push(g);
                } else {
                    let u = snap.users[0].clone();
                    snap.users.push(u);
                }
            }
            let obj = format!("members/{name}.json");
            crate::secrets::put(
                &config,
                store.as_ref(),
                &Path::from(format!("{root}/{obj}")),
                &batch,
                crate::secrets::SEAL_MAX,
            )
            .await
            .unwrap();
            let dup_env = make_envelope(&obj, &digest_json(&batch, Json::Contract));
            assert_eq!(
                try_closed(&dup_env).await.err(),
                Some(WriterError::MembershipSnapshotInvalid),
                "{name}"
            );
        }

        // 4b. Valid digest whose batch metadata mismatches the envelope (`source_id`,
        // `snapshot_id`, `part`, or `last`) fails before clearing.
        let valid_batch: ConnectorBatch = principal_batch();
        for (name, mutate) in [
            (
                "wrong-source",
                Box::new(|b: &mut ConnectorBatch| b.source_id = "other".into())
                    as Box<dyn Fn(&mut ConnectorBatch)>,
            ),
            (
                "wrong-snapshot-id",
                Box::new(|b: &mut ConnectorBatch| {
                    if let BatchBody::PrincipalSnapshot(s) = &mut b.body {
                        s.snapshot_id = "different-snapshot".into();
                    }
                }),
            ),
            (
                "wrong-part",
                Box::new(|b: &mut ConnectorBatch| {
                    if let BatchBody::PrincipalSnapshot(s) = &mut b.body {
                        s.part = 1;
                    }
                }),
            ),
            (
                "wrong-last",
                Box::new(|b: &mut ConnectorBatch| {
                    if let BatchBody::PrincipalSnapshot(s) = &mut b.body {
                        s.last = false;
                    }
                }),
            ),
        ] {
            let mut batch = valid_batch.clone();
            batch.source_id = "chat".into();
            if let BatchBody::PrincipalSnapshot(s) = &mut batch.body {
                s.snapshot_id = "snap-2026-01-01".into();
                s.part = 0;
                s.last = true;
            }
            mutate(&mut batch);
            let obj = format!("members/{name}.json");
            crate::secrets::put(
                &config,
                store.as_ref(),
                &Path::from(format!("{root}/{obj}")),
                &batch,
                crate::secrets::SEAL_MAX,
            )
            .await
            .unwrap();
            let mut bad_env = make_envelope(&obj, &digest_json(&batch, Json::Contract));
            if let EnvelopePayload::Members(p) = &mut bad_env.payload {
                p.snapshot_id = "snap-2026-01-01".into();
            }
            assert_eq!(
                try_closed(&bad_env).await.err(),
                Some(WriterError::MembershipSnapshotInvalid),
                "{name}"
            );
        }

        // 4c. Single-part snapshot whose group graph exceeds `EXPANSION_LIMIT`
        // fails before clearing `{source}:members`.
        let mut huge_batch = valid_batch.clone();
        huge_batch.source_id = "chat".into();
        if let BatchBody::PrincipalSnapshot(s) = &mut huge_batch.body {
            s.snapshot_id = "snap-huge".into();
            s.part = 0;
            s.last = true;
            let all: Vec<String> = (0..260).map(|i| format!("grp:g{i}")).collect();
            s.groups = (0..260)
                .map(|i| fyrr_core::connector::SourceGroup {
                    id: format!("g{i}"),
                    members: all.clone(),
                })
                .collect();
        }
        crate::secrets::put(
            &config,
            store.as_ref(),
            &Path::from(format!("{root}/members/huge-groups.json")),
            &huge_batch,
            crate::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let mut huge_env = make_envelope(
            "members/huge-groups.json",
            &digest_json(&huge_batch, Json::Contract),
        );
        if let EnvelopePayload::Members(p) = &mut huge_env.payload {
            p.snapshot_id = "snap-huge".into();
        }
        assert_eq!(
            try_closed(&huge_env).await.err(),
            Some(WriterError::MembershipExpansionLimit)
        );

        // 5. Valid single-part snapshot clears `chat:members`.
        let mut ok_batch = valid_batch;
        ok_batch.source_id = "chat".into();
        if let BatchBody::PrincipalSnapshot(s) = &mut ok_batch.body {
            s.snapshot_id = "snap-ok".into();
            s.part = 0;
            s.last = true;
        }
        crate::secrets::put(
            &config,
            store.as_ref(),
            &Path::from(format!("{root}/members/ok-single.json")),
            &ok_batch,
            crate::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let mut ok_env = make_envelope(
            "members/ok-single.json",
            &digest_json(&ok_batch, Json::Contract),
        );
        if let EnvelopePayload::Members(p) = &mut ok_env.payload {
            p.snapshot_id = "snap-ok".into();
        }
        let closed_ok = try_closed(&ok_env).await.unwrap();
        assert!(closed_ok.closed().unwrap().cleared.contains("chat:members"));

        // 6. `source_grants` reuses a verified snapshot without touching storage.
        let absent_input = IdentityInput {
            kind: IdentityInputKind::Source,
            id: "chat".into(),
            object: "members/never-read.json".into(),
            digest: valid.digest.clone(),
            read_at: chrono::DateTime::UNIX_EPOCH,
        };
        let pre_verified = PrincipalSnapshotPart {
            snapshot_id: "s1".into(),
            part: 0,
            last: true,
            users: vec![fyrr_core::connector::SourceUser {
                id: "u1".into(),
                email: Some("u1@example.test".into()),
                email_verification: fyrr_core::connector::EmailVerification::VerifiedCorporate,
                active: true,
            }],
            groups: Vec::new(),
        };
        let (mut grants, mut memberships) = (BTreeMap::new(), BTreeMap::new());
        source_grants(
            &config,
            &Hasher::new(&config),
            store.as_ref(),
            &root,
            &absent_input,
            Some(pre_verified),
            None,
            &mut grants,
            &mut memberships,
            &mut BTreeMap::new(),
        )
        .await
        .unwrap();
        assert_eq!(grants.len(), 1);
        std::fs::remove_dir_all(&directory).ok();
    }
}
