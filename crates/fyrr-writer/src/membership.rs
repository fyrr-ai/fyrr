//! Immutable membership/container inputs, referenced by the published identity generation.
use crate::lease::rewritten;
use crate::{Result, WriterError};
use fyrr_core::config::{
    ApiKeyConfig, ApiKeyRole, Config, ProcessEnvironment, is_api_key_secret, prefix_allows,
};
use fyrr_core::connector::{BatchBody, ConnectorBatch, PrincipalSnapshotPart};
use fyrr_core::envelope::{EnvelopePayload, MembersPayload, PermissionsPayload, PreparedEnvelope};
use fyrr_core::identity::{
    IdentityArtifact, IdentityInput, IdentityInputKind, Principal, Recovery, SubjectBinding,
};
use fyrr_core::limits::{Json, digest_json};
use fyrr_core::publication::PolicyArtifact;
use fyrr_reader::storage::{
    Hasher, api_key_deployment_hash, api_key_principal, api_key_subject, hash_principal,
    namespace_store,
};
use object_store::{ObjectStore, path::Path};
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

/// How a stored identity input is kept: sealed with the namespace's
/// encryption key, at most so many bytes, or as a plain contract.
pub(crate) enum Stored {
    Sealed(u64),
    Contract,
}

/// The stored identity input at `object`. One that a writer wrote, of a newer
/// minor, is refused first, as `newer_release_required`: a newer release wrote
/// it, and the digest is of fields this build may not know. `version` gives the
/// version of such an input, and none for a connector's batch: the connector
/// SDK, not a writer, chose its version, and it is read as it parses, with the
/// fields this build does not know dropped. Then its digest must be `digest`,
/// or it is `invalid`.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_stored<T: fyrr_core::Contract>(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    object: &str,
    digest: &str,
    stored: Stored,
    version: impl Fn(&T) -> Option<fyrr_core::SchemaVersion>,
    invalid: WriterError,
) -> Result<T> {
    let path = Path::from(format!("{root}/{object}"));
    let value: T = match stored {
        Stored::Sealed(max) => crate::secrets::read(config, store, &path, max).await?,
        Stored::Contract => fyrr_reader::storage::read_contract(store, &path).await?,
    };
    if let Some(version) = version(&value) {
        rewritten::<T>(version)?;
    }
    if digest_json(&value, Json::Contract) != digest {
        return Err(invalid);
    }
    Ok(value)
}

/// `epoch` is that of the namespace lease the caller holds, which is in the keys
/// of the objects written here: the epoch grows with every holder, so a delete
/// that an older one sent cannot hit them, whenever it lands. The identity's own
/// generation does not: a change of the inputs alone leaves it where it is.
///
/// `written` is a directory snapshot the caller has just stored, with the digest
/// of what it stored: the directory input of that digest is taken from it, not
/// read back. With it, whether it was read where it comes from after what a
/// recovery gate carried ([`clears_directory`]).
///
/// `recovery` is the current identity's. While its gate is closed, the inputs
/// are built as always, and the identity is [`closed`]: no right comes from
/// them until every required read has followed the copy. The reads of
/// `envelopes`, and a directory pulled into `written`, that [`clearing`] names
/// have followed it; a permissions read that clears is a source's container
/// grants alone, over none stored before.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn build(
    config: &Config,
    inputs: &[IdentityInput],
    recovery: Option<&Recovery>,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
    mut configured: IdentityArtifact,
    epoch: u64,
    written: Option<(&fyrr_core::directory::DirectorySnapshot, &str, bool)>,
) -> Result<IdentityArtifact> {
    let (store, root) = namespace_store(config)?;
    let mut inputs = inputs.to_vec();
    let not_retired = |input: &IdentityInput| {
        if input.kind != IdentityInputKind::Source {
            return true;
        }
        let source = input.id.strip_prefix("permissions:").unwrap_or(&input.id);
        !policy.retired_sources.contains_key(source)
    };
    // A retired source's principal and permission snapshots are no identity inputs.
    inputs.retain(not_retired);
    // The newest complete snapshot of each source, in the order they apply: it
    // replaces the older ones, which are not read.
    let newest: BTreeMap<_, _> = envelopes
        .iter()
        .filter(|e| matches!(&e.payload, EnvelopePayload::Members(p) if p.last))
        .map(|e| (&e.source_id, &e.envelope_id))
        .collect();
    let gate = recovery.filter(|r| r.accepted_at.is_none());
    let mut cleared = BTreeSet::new();
    // The permission reads that clear, by the index of their first envelope.
    let clearing_reads = match gate {
        Some(gate) => {
            let running = running(config);
            clearing(envelopes, &|entry| {
                !gate.cleared.contains(entry)
                    && (gate.required.contains(entry) || running.contains(entry))
            })
        }
        None => BTreeMap::new(),
    };
    // The container grants of each source that has permission envelopes here, by the
    // ID of its input: the set stored before, read once, each envelope's grants over
    // it in order, and the newest of those envelopes. Each set is put once, below.
    let mut held: BTreeMap<String, (Grants, &PreparedEnvelope)> = BTreeMap::new();
    // Member snapshots already read and verified in this build, reused by
    // `source_grants` without a second object-store GET.
    let mut verified_members: BTreeMap<(String, String, String), PrincipalSnapshotPart> =
        BTreeMap::new();
    for (at, envelope) in envelopes.iter().enumerate() {
        if let Some(entry) = clearing_reads.get(&at) {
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
                    config,
                    store.as_ref(),
                    &root,
                    envelopes,
                    envelope,
                    payload,
                    &inputs,
                    epoch,
                    gate.is_some(),
                )
                .await?;
                // The snapshot is whole and valid: its read followed the copy,
                // whatever it repeats.
                cleared.insert(format!("{}:members", envelope.source_id));
                verified_members.insert(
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
                        let prior =
                            prior_grants(config, store.as_ref(), &root, &id, &inputs).await?;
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
        let input = grant_input(store.as_ref(), &root, newest, grants, epoch).await?;
        let held = inputs.iter_mut().find(|i| i.id == id);
        *held.ok_or(WriterError::PermissionSnapshotInvalid)? = input;
    }
    if gate.is_some() && written.is_some_and(|(_, _, clears)| clears) {
        cleared.insert(fyrr_core::identity::RECOVERY_DIRECTORY.to_owned());
    }
    if let Some(recovery) = gate {
        let mut recovery = recovery.clone();
        // A source the configuration runs stays required once it was seen.
        recovery.required.extend(running(config));
        if let Some(carried) = &mut recovery.carried {
            carried.retain(not_retired);
        }
        cleared.retain(|entry| recovery.required.contains(entry));
        recovery.cleared.extend(cleared);
        if !pending(&recovery, policy).is_empty() {
            return closed(config, configured, inputs, recovery);
        }
        // Every required read followed the copy: the gate opens, with
        // rights read from the fresh inputs alone.
    } else {
        configured.recovery = recovery.cloned();
    }
    let directory = read_directory(
        config,
        store.as_ref(),
        &root,
        &inputs,
        &configured.hashing,
        written.map(|(snapshot, digest, _)| (snapshot, digest)),
    )
    .await?;
    // The keys of the directory's active users, read by every step below.
    let active: BTreeSet<&str> = directory
        .iter()
        .flat_map(|snapshot| &snapshot.users)
        .filter(|u| u.active)
        .map(|u| u.key.as_str())
        .collect();
    let sourced = inputs.iter().any(|input| {
        input.kind != IdentityInputKind::Directory && !input.id.starts_with("permissions:")
    });
    let resolver = directory
        .as_ref()
        .filter(|_| sourced)
        .map(|snapshot| crate::directory::DirectoryResolver::new(snapshot, &active));
    let mut grants: UserTokens = BTreeMap::new();
    let mut memberships = BTreeMap::new();
    if let Some(snapshot) = &directory {
        let groups = snapshot
            .groups
            .iter()
            .map(|g| (g.token.as_str(), g.members.as_slice()))
            .collect();
        memberships = crate::directory::expand(&groups, &active)?;
        for user in snapshot.users.iter().filter(|u| u.active) {
            let tokens = grants.entry(user.key.clone()).or_default();
            tokens.insert(user.token.clone());
            tokens.extend(memberships.get(&user.key).into_iter().flatten().cloned());
        }
        configured.subjects = crate::directory::bindings(snapshot, &active);
    }
    if let Some(key) = fyrr_reader::storage::stdio_principal(config)? {
        // The stdio subject holds the configured process grants. A configured
        // directory's activity/collision decisions take precedence.
        if directory.is_none() || grants.contains_key(&key) {
            grants
                .entry(key)
                .or_default()
                .extend(operator_grants(config, &config.identity.stdio_readers)?);
        }
    }
    configured.subjects.extend(api_key_bindings(
        config,
        &mut grants,
        &|readers: &[String]| operator_grants(config, readers),
    )?);
    // One key schedule for every user and group of the source snapshots.
    let hasher = Hasher::new(config);
    for input in &inputs {
        if input.kind == IdentityInputKind::Directory || input.id.starts_with("permissions:") {
            continue;
        }
        let verified = verified_members.remove(&(
            input.id.clone(),
            input.object.clone(),
            input.digest.clone(),
        ));
        source_grants(
            config,
            &hasher,
            store.as_ref(),
            &root,
            input,
            verified,
            resolver.as_ref(),
            &mut grants,
            &mut memberships,
        )
        .await?;
    }
    container_grants(config, store.as_ref(), &root, &inputs, &mut grants).await?;
    set_principals(&mut configured, grants, &memberships);
    configured.directory = directory.is_some();
    configured.inputs = Some(inputs);
    Ok(configured)
}

/// The tokens of `grants` and a principal per user of it, with its groups of
/// `memberships`.
fn set_principals(configured: &mut IdentityArtifact, grants: UserTokens, memberships: &UserTokens) {
    let tokens: BTreeSet<&String> = grants.values().flatten().collect();
    configured.tokens = tokens.into_iter().cloned().collect();
    configured.principals =
        grants
            .into_iter()
            .map(|(key, tokens)| Principal {
                key: key.clone(),
                groups: memberships
                    .get(&key)
                    .into_iter()
                    .flatten()
                    .map(|token| {
                        crate::narrow_u32(configured.tokens.binary_search(token).unwrap_or_else(
                            |_| unreachable!("membership tokens are included in the grants"),
                        ) as u64)
                    })
                    .collect(),
                tokens: tokens
                    .into_iter()
                    .map(|token| {
                        crate::narrow_u32(configured.tokens.binary_search(&token).unwrap_or_else(
                            |_| unreachable!("the token union contains every grant"),
                        ) as u64)
                    })
                    .collect(),
            })
            .collect();
}

/// The reads that the configuration runs and a recovery therefore requires:
/// the permissions, the listing and, when it has an interval, the members of
/// each source whose permissions are synchronized.
pub(crate) fn running(config: &Config) -> BTreeSet<String> {
    let mut running = BTreeSet::new();
    for source in config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Sync)
    {
        running.insert(format!("{}:permissions", source.id));
        running.insert(format!("{}:reconcile", source.id));
        if source.intervals.members.is_some() {
            running.insert(format!("{}:members", source.id));
        }
    }
    running
}

/// The required reads that have not followed the copy, a retired source's
/// aside: its rows are gone, and no read of it will come.
pub(crate) fn pending<'a>(recovery: &'a Recovery, policy: &PolicyArtifact) -> BTreeSet<&'a str> {
    recovery
        .required
        .iter()
        .filter(|entry| !recovery.cleared.contains(*entry))
        .filter(|entry| {
            entry
                .split_once(':')
                .is_none_or(|(source, _)| !policy.retired_sources.contains_key(source))
        })
        .map(String::as_str)
        .collect()
}

/// The permission reads of `envelopes` that clear an entry a recovery gate
/// `awaits`, by the index of the read's first envelope, with the entry each
/// clears: of each source, its last read that started at no cursor and ends
/// here whole, its parts linked one to the next up to its end. Such a read
/// names every document and container of the source, as a first read does;
/// the commit takes a read whole, so its parts are here with its end.
pub(crate) fn clearing(
    envelopes: &[PreparedEnvelope],
    awaits: &dyn Fn(&str) -> bool,
) -> BTreeMap<usize, String> {
    let mut reads = BTreeMap::new();
    // The envelopes of each source's read so far, by source.
    let mut open: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (at, envelope) in envelopes.iter().enumerate() {
        let EnvelopePayload::Permissions(payload) = &envelope.payload else {
            continue;
        };
        let read = open.entry(envelope.source_id.as_str()).or_default();
        if envelope.cursor.start.is_none()
            && read.last().is_some_and(|&prev| {
                envelope.previous.is_none()
                    || ((envelopes[prev].cursor.start.is_some()
                        || envelopes[prev].rejection_generation != envelope.rejection_generation)
                        && envelope.previous.as_ref() == Some(&envelopes[prev].envelope_id))
            })
        {
            read.clear();
        }
        read.push(at);
        if !payload.complete_read {
            continue;
        }
        let read = std::mem::take(read);
        let entry = format!("{}:permissions", envelope.source_id);
        let whole = read.iter().all(|&i| {
            let link = &envelopes[i];
            link.cursor.start.is_none()
                && link.rejection_generation == envelope.rejection_generation
        }) && read.windows(2).all(|pair| {
            envelopes[pair[1]].previous.as_ref() == Some(&envelopes[pair[0]].envelope_id)
        });
        if whole && awaits(&entry) {
            reads.retain(|_, cleared: &mut String| *cleared != entry);
            reads.insert(read[0], entry);
        }
    }
    reads
}

/// Whether a reader that an operator names literally would hash to a token of
/// the rows of one of `sources`: a source-scoped reader (`<source>:<token>`)
/// or a container (`container:<source>:<id>`).
pub(crate) fn scoped_to(reader: &str, sources: &BTreeSet<&str>) -> bool {
    let scoped = |rest: &str| {
        rest.split_once(':')
            .is_some_and(|(source, _)| sources.contains(source))
    };
    scoped(reader) || reader.strip_prefix("container:").is_some_and(scoped)
}

/// The identity while a recovery gate is closed: the stdio subject and the API
/// keys with the tokens they name literally, and no principal of a source or a
/// directory. A reader that is scoped to a source whose rows the copy carried,
/// or that the gate waits for, is left out: its token could be one of those
/// rows' readers. The fresh `inputs` are kept for the build that opens the gate.
fn closed(
    config: &Config,
    mut configured: IdentityArtifact,
    inputs: Vec<IdentityInput>,
    recovery: Recovery,
) -> Result<IdentityArtifact> {
    let scoped: BTreeSet<&str> = recovery
        .drop
        .iter()
        .map(String::as_str)
        .chain(
            recovery
                .required
                .iter()
                .filter_map(|entry| entry.split_once(':').map(|(source, _)| source)),
        )
        .collect();
    let literal = |readers: &[String]| -> Result<BTreeSet<String>> {
        readers
            .iter()
            .filter(|reader| !scoped_to(reader, &scoped))
            .map(|reader| hash_principal(config, "tok", reader).map_err(WriterError::from))
            .collect()
    };
    let mut grants: UserTokens = BTreeMap::new();
    // A subject is a principal only with readers of its own: one left with no
    // token then had every reader withheld, and reads nothing until the gate
    // opens, while one that names none is refused as an open identity
    // refuses it. A read key always names readers.
    if !config.identity.stdio_readers.is_empty()
        && let Some(key) = fyrr_reader::storage::stdio_principal(config)?
    {
        grants
            .entry(key)
            .or_default()
            .extend(literal(&config.identity.stdio_readers)?);
    }
    configured.subjects = api_key_bindings(config, &mut grants, &literal)?;
    set_principals(&mut configured, grants, &BTreeMap::new());
    // A reader configured with a directory serves only an identity that says
    // it has one; this one binds no directory user.
    configured.directory =
        config.identity.directory.provider != fyrr_core::config::DirectoryProvider::None;
    configured.inputs = Some(inputs);
    configured.recovery = Some(recovery);
    Ok(configured)
}

fn check_unique_principals(snapshot: &PrincipalSnapshotPart) -> Result<()> {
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
    let group_refs: BTreeMap<&str, &[String]> = groups
        .iter()
        .map(|(id, members)| (id.as_str(), *members))
        .collect();
    let empty = BTreeSet::new();
    crate::directory::expand(&group_refs, &empty)?;
    Ok(())
}

/// A snapshot that `inputs` hold keeps its object, so one that waits for the
/// first content changes no identity at each commit.
#[allow(clippy::too_many_arguments)]
async fn member_input(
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
        let batch: ConnectorBatch = read_stored(
            config,
            store,
            root,
            &payload.snapshot_object,
            &payload.snapshot_digest,
            Stored::Sealed(crate::secrets::SEAL_MAX),
            |_: &ConnectorBatch| None,
            WriterError::MembershipSnapshotInvalid,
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
            None => crate::commit::stored_link(store, root, &id)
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
        let batch: ConnectorBatch = read_stored(
            config,
            store,
            root,
            &p.snapshot_object,
            &p.snapshot_digest,
            Stored::Sealed(crate::secrets::SEAL_MAX),
            |_: &ConnectorBatch| None,
            WriterError::MembershipSnapshotInvalid,
        )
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
        let _: ConnectorBatch = read_stored(
            config,
            store,
            root,
            &held.object,
            &held.digest,
            Stored::Sealed(crate::secrets::SEAL_MAX),
            |_: &ConnectorBatch| None,
            WriterError::MembershipSnapshotInvalid,
        )
        .await?;
        held.object.clone()
    } else {
        let object = format!("members/{epoch}-{}.json", &hash[7..]);
        crate::secrets::put(
            config,
            store,
            &object_store::path::Path::from(format!("{root}/{object}")),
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
type Grants = BTreeMap<String, fyrr_core::connector::ContainerGrant>;

/// The container grants that the input `id` of `inputs` holds.
async fn prior_grants(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    id: &str,
    inputs: &[IdentityInput],
) -> Result<Grants> {
    let mut grants = Grants::new();
    if let Some(old) = inputs.iter().find(|i| i.id == id) {
        let prior: PreparedEnvelope = read_stored(
            config,
            store,
            root,
            &old.object,
            &old.digest,
            Stored::Contract,
            |envelope: &PreparedEnvelope| Some(envelope.schema_version),
            WriterError::PermissionSnapshotInvalid,
        )
        .await?;
        if let EnvelopePayload::Permissions(p) = prior.payload {
            for g in p.container_grants {
                grants.insert(g.container_id.clone(), g);
            }
        }
    }
    Ok(grants)
}

/// The grants of `payload` over `grants`, a container's newest in place of the one
/// before it.
fn merge(grants: &mut Grants, payload: &PermissionsPayload) {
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

async fn read_directory(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    inputs: &[IdentityInput],
    hashing: &fyrr_core::identity::HashingScheme,
    written: Option<(&fyrr_core::directory::DirectorySnapshot, &str)>,
) -> Result<Option<fyrr_core::directory::DirectorySnapshot>> {
    let directory_inputs: Vec<_> = inputs
        .iter()
        .filter(|i| i.kind == IdentityInputKind::Directory)
        .collect();
    if directory_inputs.len() > 1 {
        return Err(WriterError::DirectorySnapshotInvalid);
    }
    let directory = if let Some(input) = directory_inputs.first() {
        let snapshot: fyrr_core::directory::DirectorySnapshot = match written {
            Some((snapshot, digest)) if digest == input.digest => {
                rewritten::<fyrr_core::directory::DirectorySnapshot>(snapshot.schema_version)?;
                snapshot.clone()
            }
            _ => {
                read_stored(
                    config,
                    store,
                    root,
                    &input.object,
                    &input.digest,
                    Stored::Sealed(crate::secrets::DIRECTORY_READ_MAX),
                    |snapshot: &fyrr_core::directory::DirectorySnapshot| {
                        Some(snapshot.schema_version)
                    },
                    WriterError::DirectorySnapshotInvalid,
                )
                .await?
            }
        };
        if snapshot.namespace != config.namespace.name || snapshot.hashing != *hashing {
            return Err(WriterError::DirectorySnapshotInvalid);
        }
        Some(snapshot)
    } else {
        None
    };
    Ok(directory)
}

type UserTokens = BTreeMap<String, BTreeSet<String>>;

/// The reader tokens an operator-declared subject holds for `readers`: the
/// stdio subject's `identity.stdio_readers` and an API key's `readers`. Each
/// token counts as written, and again under every `permissions = "sync"`
/// source, whose rows carry source-scoped tokens.
fn operator_grants(config: &Config, readers: &[String]) -> Result<BTreeSet<String>> {
    let hasher = Hasher::new(config);
    let mut tokens = readers
        .iter()
        .map(|token| hasher.principal("tok", token).map_err(WriterError::from))
        .collect::<Result<BTreeSet<_>>>()?;
    for source in config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Sync)
    {
        let source = crate::apply::SourceTokens::new(config, &hasher, &source.id);
        for token in readers {
            tokens.insert(source.token(token)?);
        }
    }
    Ok(tokens)
}

/// Each API key whose secret is set and well formed, with its subject hash in
/// this namespace and its deployment-wide hash. A key without a usable secret
/// is left out, so the reader refuses it and one bad variable does not stop the
/// others. Two keys with one secret fail: either could act as the other.
pub(crate) fn usable_api_keys(config: &Config) -> Result<Vec<(&ApiKeyConfig, String, String)>> {
    let mut usable: Vec<(&ApiKeyConfig, String, String)> = Vec::new();
    for key in &config.identity.api_keys {
        let Ok(secret) = key.key.resolve(&ProcessEnvironment) else {
            continue;
        };
        if !is_api_key_secret(secret.expose()) {
            continue;
        }
        let subject = api_key_subject(config, secret.expose())?;
        if usable.iter().any(|(_, other, _)| *other == subject) {
            return Err(WriterError::ConfigurationInvalid);
        }
        let deployment = api_key_deployment_hash(config, secret.expose())?;
        usable.push((key, subject, deployment));
    }
    Ok(usable)
}

/// A subject binding per API key that reads in this namespace, and the key's
/// own principal with its grants. Only keyed hashes are published: the subject
/// is the HMAC of the secret, the principal the HMAC of the name, each in a
/// MAC domain of its own. A key without the `read` role, or limited to other
/// namespaces, has no grants here.
fn api_key_bindings(
    config: &Config,
    grants: &mut UserTokens,
    tokens: &dyn Fn(&[String]) -> Result<BTreeSet<String>>,
) -> Result<Vec<SubjectBinding>> {
    let mut bound: Vec<SubjectBinding> = Vec::new();
    for (key, subject, _) in usable_api_keys(config)? {
        if !key.roles.contains(&ApiKeyRole::Read)
            || !prefix_allows(key.namespace_prefix.as_deref(), &config.namespace.name)
        {
            continue;
        }
        let principal = api_key_principal(config, &key.name)?;
        grants
            .entry(principal.clone())
            .or_default()
            .extend(tokens(&key.readers)?);
        bound.push(SubjectBinding { subject, principal });
    }
    Ok(bound)
}

#[allow(clippy::too_many_arguments)]
async fn source_grants(
    config: &Config,
    hasher: &Hasher<'_>,
    store: &dyn ObjectStore,
    root: &Path,
    input: &IdentityInput,
    verified: Option<PrincipalSnapshotPart>,
    resolver: Option<&crate::directory::DirectoryResolver<'_>>,
    grants: &mut UserTokens,
    memberships: &mut UserTokens,
) -> Result<()> {
    let snapshot = match verified {
        Some(snapshot) => snapshot,
        None => {
            let batch: ConnectorBatch = read_stored(
                config,
                store,
                root,
                &input.object,
                &input.digest,
                Stored::Sealed(crate::secrets::SEAL_MAX),
                |_: &ConnectorBatch| None,
                WriterError::MembershipSnapshotInvalid,
            )
            .await?;
            let BatchBody::PrincipalSnapshot(snapshot) = batch.body else {
                return Err(WriterError::MembershipSnapshotInvalid);
            };
            check_unique_principals(&snapshot)?;
            snapshot
        }
    };
    let mut users = BTreeMap::new();
    let mut emails: BTreeMap<String, usize> = BTreeMap::new();
    for user in &snapshot.users {
        if let Some(email) = &user.email {
            *emails.entry(email.trim().to_lowercase()).or_default() += 1;
        }
    }
    for user in snapshot.users {
        if !user.active {
            continue;
        }
        let key = if let Some(resolver) = resolver {
            resolver.account(
                hasher,
                &input.id,
                &user.id,
                user.email
                    .as_deref()
                    .filter(|email| emails.get(&email.trim().to_lowercase()) == Some(&1)),
                user.email_verification,
            )?
        } else {
            // Without a directory, the same corporate verification evidence is required.
            user.email
                .filter(|_| {
                    user.email_verification
                        == fyrr_core::connector::EmailVerification::VerifiedCorporate
                })
                .filter(|email| emails.get(&email.trim().to_lowercase()) == Some(&1))
                .map(|email| hasher.principal("key", &email.trim().to_lowercase()))
                .transpose()?
        };
        if let Some(key) = key {
            users.insert(user.id, key);
        }
    }
    let groups: BTreeMap<_, _> = snapshot
        .groups
        .into_iter()
        .map(|g| (g.id, g.members))
        .collect();
    let tokens = crate::apply::SourceTokens::new(config, hasher, &input.id);
    for (id, key) in &users {
        grants
            .entry(key.clone())
            .or_default()
            .insert(tokens.token(&format!("usr:{id}"))?);
    }
    let groups: BTreeMap<String, Vec<String>> = groups
        .into_iter()
        .map(|(id, members)| (format!("grp:{id}"), members))
        .collect();
    let groups = groups
        .iter()
        .map(|(id, members)| (id.as_str(), members.as_slice()))
        .collect();
    let user_ids: BTreeSet<String> = users.keys().map(|id| format!("usr:{id}")).collect();
    let user_ids = user_ids.iter().map(String::as_str).collect();
    // Each group's token, hashed when a member first needs it.
    let mut group_tokens: BTreeMap<String, String> = BTreeMap::new();
    for (member, groups) in crate::directory::expand(&groups, &user_ids)? {
        let key = &users[member
            .strip_prefix("usr:")
            .ok_or(WriterError::MembershipSnapshotInvalid)?];
        for group in groups {
            let token = match group_tokens.get(&group) {
                Some(token) => token.clone(),
                None => {
                    let token = tokens.token(&group)?;
                    group_tokens.insert(group, token.clone());
                    token
                }
            };
            grants.entry(key.clone()).or_default().insert(token.clone());
            memberships.entry(key.clone()).or_default().insert(token);
        }
    }
    Ok(())
}

async fn container_grants(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    inputs: &[IdentityInput],
    grants: &mut UserTokens,
) -> Result<()> {
    let mut rules: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let hasher = Hasher::new(config);
    for input in inputs {
        if input.kind != IdentityInputKind::Source || !input.id.starts_with("permissions:") {
            continue;
        }
        let snapshot: PreparedEnvelope = read_stored(
            config,
            store,
            root,
            &input.object,
            &input.digest,
            Stored::Contract,
            |envelope: &PreparedEnvelope| Some(envelope.schema_version),
            WriterError::PermissionSnapshotInvalid,
        )
        .await?;
        let EnvelopePayload::Permissions(payload) = snapshot.payload else {
            return Err(WriterError::PermissionSnapshotInvalid);
        };
        let tokens = crate::apply::SourceTokens::new(config, &hasher, &snapshot.source_id);
        for grant in payload.container_grants {
            rules
                .entry(tokens.container(&grant.container_id)?)
                .or_default()
                .extend(grant.readers);
        }
    }
    if rules.is_empty() {
        return Ok(());
    }
    apply_container_grants(&rules, grants)
}

/// Propagates container grants linearly across principals and resolves any
/// container-to-container edges in `rules` to a fixpoint regardless of
/// container order. Cycles terminate because each principal gains a token at
/// most once; container-edge steps are bounded by [`crate::directory::EXPANSION_LIMIT`]
/// while flat `usr:`/`grp:` grants carry no artificial limit.
fn apply_container_grants(
    rules: &BTreeMap<String, Vec<String>>,
    grants: &mut UserTokens,
) -> Result<()> {
    apply_container_grants_with_limit(rules, grants, crate::directory::EXPANSION_LIMIT)
}

fn apply_container_grants_with_limit(
    rules: &BTreeMap<String, Vec<String>>,
    grants: &mut UserTokens,
    limit: usize,
) -> Result<()> {
    let mut principals: Vec<_> = grants.values_mut().collect();
    let mut by_token: std::collections::HashMap<String, Vec<usize>> =
        std::collections::HashMap::new();
    for (n, tokens) in principals.iter().enumerate() {
        for token in tokens.iter() {
            match by_token.get_mut(token.as_str()) {
                Some(holders) => holders.push(n),
                None => {
                    by_token.insert(token.clone(), vec![n]);
                }
            }
        }
    }
    // Index container-to-container edges up front; connector contracts admit
    // only `usr:`/`grp:` readers, so `dependents` stays empty on flat grants
    // and avoids pushing anything onto `pending` or `queued`.
    let mut dependents: std::collections::HashMap<&str, Vec<&str>> =
        std::collections::HashMap::new();
    for (container, readers) in rules {
        for reader in readers {
            if reader != container && rules.contains_key(reader.as_str()) {
                dependents
                    .entry(reader.as_str())
                    .or_default()
                    .push(container.as_str());
            }
        }
    }
    let mut pending: Vec<&str> = Vec::new();
    let mut queued: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for (container, readers) in rules {
        let mut added = false;
        for reader in readers {
            if reader == container {
                continue;
            }
            if let Some(holders) = by_token.get(reader.as_str()).cloned() {
                for n in holders {
                    if principals[n].insert(container.clone()) {
                        by_token.entry(container.clone()).or_default().push(n);
                        added = true;
                    }
                }
            }
        }
        if added && dependents.contains_key(container.as_str()) && queued.insert(container.as_str())
        {
            pending.push(container.as_str());
        }
    }
    let mut work = 0usize;
    while let Some(source_container) = pending.pop() {
        queued.remove(source_container);
        let Some(targets) = dependents.get(source_container) else {
            continue;
        };
        let Some(holders) = by_token.get(source_container).cloned() else {
            continue;
        };
        for &target in targets {
            work += 1;
            if work > limit {
                return Err(WriterError::MembershipExpansionLimit);
            }
            let mut added = false;
            for &n in &holders {
                if principals[n].insert(target.to_owned()) {
                    by_token.entry(target.to_owned()).or_default().push(n);
                    added = true;
                }
            }
            if added && queued.insert(target) {
                pending.push(target);
            }
        }
    }
    Ok(())
}

/// Whether the snapshot held in `parts` equals, as a set, the principal snapshot
/// that the published identity holds for `source`. Snapshot IDs, cursors and
/// read times do not count.
pub(crate) async fn published_members_equal(
    config: &Config,
    source: &str,
    parts: &[ConnectorBatch],
) -> Result<bool> {
    let Some(head) = fyrr_reader::storage::optional_head(config).await? else {
        return Ok(false);
    };
    let (store, root) = namespace_store(config)?;
    let identity: std::sync::Arc<IdentityArtifact> = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.identity,
    )
    .await?;
    // A read the recovery gate waits for is written, whatever it repeats: its
    // envelope clears the entry.
    if awaited(&identity, &format!("{source}:members")) {
        return Ok(false);
    }
    let Some(input) = inputs(&identity)?
        .iter()
        .find(|i| i.kind == IdentityInputKind::Source && i.id == source)
    else {
        return Ok(false);
    };
    let published: ConnectorBatch = read_stored(
        config,
        store.as_ref(),
        &root,
        &input.object,
        &input.digest,
        Stored::Sealed(crate::secrets::SEAL_MAX),
        |_: &ConnectorBatch| None,
        WriterError::MembershipSnapshotInvalid,
    )
    .await?;
    let BatchBody::PrincipalSnapshot(published) = published.body else {
        return Ok(false);
    };
    // Order within and between users, groups and group members is not content.
    let normalized = |users: Vec<&fyrr_core::connector::SourceUser>,
                      groups: Vec<&fyrr_core::connector::SourceGroup>| {
        let mut users: Vec<String> = users
            .into_iter()
            .filter_map(|u| serde_json::to_string(u).ok())
            .collect();
        users.sort();
        let mut groups: Vec<String> = groups
            .into_iter()
            .filter_map(|g| {
                let mut g = g.clone();
                g.members.sort();
                g.members.dedup();
                serde_json::to_string(&g).ok()
            })
            .collect();
        groups.sort();
        (users, groups)
    };
    let mut users = Vec::new();
    let mut groups = Vec::new();
    for part in parts {
        let BatchBody::PrincipalSnapshot(part) = &part.body else {
            return Ok(false);
        };
        users.extend(part.users.iter());
        groups.extend(part.groups.iter());
    }
    Ok(normalized(users, groups)
        == normalized(
            published.users.iter().collect(),
            published.groups.iter().collect(),
        ))
}

/// Whether the closed recovery gate of `identity` waits for `entry`: one the
/// worker reads whole and writes, whatever it repeats.
pub(crate) fn awaited(identity: &IdentityArtifact, entry: &str) -> bool {
    identity
        .closed()
        .is_some_and(|gate| gate.required.contains(entry) && !gate.cleared.contains(entry))
}

/// The instant after which a pull's directory must have been read, where it
/// comes from, to clear the gate's `directory` entry: the copy, the copy's
/// rights and the directory it carried. A Keycloak read is made by a writer,
/// now. A snapshot file was built when its `built_at` says, by another
/// machine's clock, so it must be later by more than
/// `identity.directory.max_clock_skew`: a file built before the backup, which
/// a restore may bring back, states memberships older than the copy's. A SCIM
/// directory is never whole in one change: none.
pub(crate) fn directory_bound(
    config: &Config,
    recovery: &Recovery,
) -> Option<chrono::DateTime<chrono::Utc>> {
    use fyrr_core::config::DirectoryProvider;
    let skew = match config.identity.directory.provider {
        DirectoryProvider::Keycloak => std::time::Duration::ZERO,
        DirectoryProvider::Snapshot => config.identity.directory.max_clock_skew.as_duration(),
        DirectoryProvider::Scim | DirectoryProvider::None => return None,
    };
    recovery
        .carried
        .iter()
        .flatten()
        .filter(|input| input.kind == IdentityInputKind::Directory)
        .map(|input| input.read_at)
        .chain([recovery.rights_as_of, recovery.copied_at])
        .max()
        .map(|latest| crate::directory::add_skew(latest, skew))
}

/// Whether a pull whose directory was read at `made_at` clears the gate's
/// `directory` entry: read after its [`directory_bound`].
pub(crate) fn clears_directory(
    config: &Config,
    recovery: &Recovery,
    made_at: chrono::DateTime<chrono::Utc>,
) -> bool {
    directory_bound(config, recovery).is_some_and(|bound| made_at > bound)
}

/// The container grants of `source` that the published identity holds, by
/// container ID, their readers as tokens.
pub(crate) async fn published_container_grants(
    config: &Config,
    source: &str,
) -> Result<BTreeMap<String, fyrr_core::connector::ContainerGrant>> {
    let Some(head) = fyrr_reader::storage::optional_head(config).await? else {
        return Ok(BTreeMap::new());
    };
    let (store, root) = namespace_store(config)?;
    let identity: std::sync::Arc<IdentityArtifact> = fyrr_reader::storage::artifact(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.identity,
    )
    .await?;
    container_grants_of(config, store.as_ref(), &root, &identity, source).await
}

/// The container grants of `source` that `identity` holds, by container ID,
/// their readers as tokens.
pub(crate) async fn container_grants_of(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    identity: &IdentityArtifact,
    source: &str,
) -> Result<BTreeMap<String, fyrr_core::connector::ContainerGrant>> {
    let id = format!("permissions:{source}");
    let Some(input) = inputs(identity)?.iter().find(|i| i.id == id) else {
        return Ok(BTreeMap::new());
    };
    let snapshot: PreparedEnvelope = read_stored(
        config,
        store,
        root,
        &input.object,
        &input.digest,
        Stored::Contract,
        |envelope: &PreparedEnvelope| Some(envelope.schema_version),
        WriterError::PermissionSnapshotInvalid,
    )
    .await?;
    let EnvelopePayload::Permissions(payload) = snapshot.payload else {
        return Err(WriterError::PermissionSnapshotInvalid);
    };
    Ok(payload
        .container_grants
        .into_iter()
        .map(|mut grant| {
            grant.readers.sort();
            grant.readers.dedup();
            (grant.container_id.clone(), grant)
        })
        .collect())
}

#[cfg(test)]
#[path = "membership_sim_tests.rs"]
mod sim_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// The fixpoint set comparison with every principal: the reference for
    /// [`apply_container_grants`].
    fn compared(grants: &mut UserTokens, containers: &[(Vec<String>, String)]) {
        loop {
            let mut grew = false;
            for (readers, token) in containers {
                let allowed = readers.iter().cloned().collect::<BTreeSet<_>>();
                for user in grants.values_mut() {
                    if !user.is_disjoint(&allowed) {
                        grew |= user.insert(token.clone());
                    }
                }
            }
            if !grew {
                break;
            }
        }
    }

    /// Random principals and container grants, with cycles, repeated containers
    /// and container tokens among the readers of earlier or later grants: the
    /// fixpoint expansion equals the set comparison regardless of rule order.
    #[test]
    fn container_grants_through_the_index_equal_a_comparison_with_every_principal() {
        let mut state = 0x2545_f491_4f6c_dd1du64;
        let mut next = |n: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % n.max(1) as u64) as usize
        };
        let token = |n: usize| format!("tok:{n:064x}");
        for _ in 0..500 {
            let pool = 1 + next(30);
            let mut grants: UserTokens = (0..next(20))
                .map(|p| {
                    (
                        format!("key:{p}"),
                        // Some hold a container token before any grant.
                        (0..next(6)).map(|_| token(next(pool + 8))).collect(),
                    )
                })
                .collect();
            let containers: Vec<_> = (0..next(15))
                .map(|_| {
                    // A container token may be one a principal already holds,
                    // or the reader of an earlier or later grant.
                    let container = token(pool + next(8));
                    let readers = (0..next(5)).map(|_| token(next(pool + 8))).collect();
                    (readers, container)
                })
                .collect();
            let mut expected = grants.clone();
            compared(&mut expected, &containers);
            let mut rules: BTreeMap<String, Vec<String>> = BTreeMap::new();
            for (readers, container) in &containers {
                rules
                    .entry(container.clone())
                    .or_default()
                    .extend(readers.iter().cloned());
            }
            apply_container_grants(&rules, &mut grants).unwrap();
            assert_eq!(grants, expected);
        }
    }

    /// Container grants are stored as an envelope that replaces the one before it:
    /// neither of a newer minor loses the fields this build does not know.
    #[tokio::test]
    async fn grants_of_a_newer_minor_are_not_written_again() {
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespace");
        let envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        let EnvelopePayload::Permissions(payload) = &envelope.payload else {
            unreachable!()
        };
        let mut newer = envelope.clone();
        newer.schema_version.minor += 1;
        let (store, root) = (&store, &root);
        let (config, _) = crate::lease::tests::local_config("newer-grants");
        let config = &config;
        let build = async |envelope: &PreparedEnvelope, inputs: &[IdentityInput], epoch| {
            let id = format!("permissions:{}", envelope.source_id);
            let mut grants = prior_grants(config, store, root, &id, inputs).await?;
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
        let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        let fixture: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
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
        let held: PreparedEnvelope = read_stored(
            &config,
            store.as_ref(),
            &root,
            &input.object,
            &input.digest,
            Stored::Contract,
            |envelope: &PreparedEnvelope| Some(envelope.schema_version),
            WriterError::PermissionSnapshotInvalid,
        )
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

    /// A namespace on local storage whose encryption key is set for this
    /// thread only.
    fn keyed_config(name: &str) -> Config {
        crate::secrets::tests::THREAD_KEYS.with_borrow_mut(|keys| {
            keys.insert("FYRR_THREAD_ENCRYPTION_KEY".into(), "ab".repeat(32))
        });
        let (mut config, _) = crate::lease::tests::local_config(name);
        config.identity.encryption_key = Some(fyrr_core::config::SecretRef {
            env: "FYRR_THREAD_ENCRYPTION_KEY".into(),
        });
        config
    }

    fn newer<T: fyrr_core::Contract>(bytes: &[u8], version: impl Fn(&mut T)) -> T {
        let mut value: T = fyrr_core::parse_contract(bytes).unwrap();
        version(&mut value);
        value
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
            include_bytes!("../../../fixtures/contracts/directory-snapshot/snapshot.json"),
            |d: &mut fyrr_core::directory::DirectorySnapshot| d.schema_version.minor += 1,
        );
        directory.namespace = config.namespace.name.clone();
        let envelope: PreparedEnvelope = newer(
            include_bytes!("../../../fixtures/contracts/prepared-envelope/permissions.json"),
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
                config,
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

    /// Publishes `identity` as the namespace's: the head names it.
    async fn published(
        config: &Config,
        mut identity: IdentityArtifact,
    ) -> fyrr_core::publication::ServingHead {
        let (store, root) = namespace_store(config).unwrap();
        identity.namespace = config.namespace.name.clone();
        let pointer =
            crate::prepare::put_generation(store.as_ref(), &root, "identity", 1, &identity)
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

    fn fixture_identity() -> IdentityArtifact {
        fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/identity-artifact/artifact.json"
        ))
        .unwrap()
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
            include_bytes!("../../../fixtures/contracts/connector-batch/principal-snapshot.json"),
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
        let mut first: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/members.json"
        ))
        .unwrap();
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

    /// An input whose object is not the one its digest names is refused where
    /// a grant read merges with earlier grants.
    /// A directory snapshot the caller has just written is taken as written when
    /// the input names its digest, and read from storage when it names another.
    #[tokio::test]
    async fn a_directory_snapshot_just_written_is_not_read_back() {
        let config = keyed_config("written-directory");
        let config = &config;
        let (store, root) = namespace_store(config).unwrap();
        let mut snapshot: fyrr_core::directory::DirectorySnapshot = fyrr_core::parse_contract(
            include_bytes!("../../../fixtures/contracts/directory-snapshot/snapshot.json"),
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
        assert_eq!(taken.unwrap(), Some(snapshot.clone()));
        let other = format!("sha256:{}", "0".repeat(64));
        let written = Some((&snapshot, other.as_str()));
        let read = read_directory(config, store, &root, inputs, hashing, written).await;
        assert!(read.is_err());
        let read = read_directory(config, store, &root, inputs, hashing, None).await;
        assert!(read.is_err());
    }

    #[tokio::test]
    async fn a_permission_input_that_does_not_match_its_digest_is_refused() {
        let config = keyed_config("mismatched-inputs");
        let config = &config;
        let (store, root) = namespace_store(config).unwrap();
        let (store, root) = (store.as_ref(), &root);
        let envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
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
            prior_grants(config, store, root, &prior.id, std::slice::from_ref(&prior))
                .await
                .err(),
            Some(WriterError::PermissionSnapshotInvalid)
        );
    }

    /// An input whose object is not the one its digest names is refused where
    /// a members read is compared with the published snapshot.
    #[tokio::test]
    async fn a_published_members_input_that_does_not_match_its_digest_is_refused() {
        let config = keyed_config("mismatched-members");
        let config = &config;
        let (store, root) = namespace_store(config).unwrap();
        let (store, root) = (store.as_ref(), &root);
        let wrong = format!("sha256:{}", "0".repeat(64));
        let batch: ConnectorBatch = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/connector-batch/principal-snapshot.json"
        ))
        .unwrap();
        crate::secrets::put(
            config,
            store,
            &Path::from(format!("{root}/members/stored.json")),
            &batch,
            crate::secrets::SEAL_MAX,
        )
        .await
        .unwrap();
        let mut identity = fixture_identity();
        identity.inputs = Some(vec![IdentityInput {
            kind: IdentityInputKind::Source,
            id: batch.source_id.clone(),
            object: "members/stored.json".into(),
            digest: wrong,
            read_at: chrono::DateTime::UNIX_EPOCH,
        }]);
        published(config, identity).await;
        assert_eq!(
            published_members_equal(config, &batch.source_id, &[])
                .await
                .err(),
            Some(WriterError::MembershipSnapshotInvalid)
        );
    }

    /// A namespace `name` on local storage whose hashing key is the variable
    /// `key`, with one `permissions = "sync"` source `chat`, and a root
    /// directory to remove.
    fn hashed_config(name: &str, key: &str) -> (Config, std::path::PathBuf) {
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
    async fn stored_members(config: &Config, users: usize, groups: usize) -> IdentityInput {
        let (store, root) = namespace_store(config).unwrap();
        let mut batch: ConnectorBatch = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/connector-batch/principal-snapshot.json"
        ))
        .unwrap();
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
    async fn built(config: &Config, input: &IdentityInput) -> IdentityArtifact {
        let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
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

    /// `<prefix>:<hex>` of `value` under `key` in `namespace`, framed as
    /// `fyrr-hmac-2` frames it and computed apart from the writer's hasher.
    fn expected_hash(key: &str, namespace: &str, prefix: &str, value: &str) -> String {
        let key = ring::hmac::Key::new(ring::hmac::HMAC_SHA256, key.as_bytes());
        let mut context = ring::hmac::Context::with_key(&key);
        for part in ["fyrr-hmac-2", namespace, prefix, value] {
            context.update(&(part.len() as u64).to_be_bytes());
            context.update(part.as_bytes());
        }
        format!("{prefix}:{}", hex::encode(context.sign().as_ref()))
    }

    /// Checks every principal key, token and group of `identity`, built from
    /// [`stored_members`] of `users` users in `groups` groups, against hashes
    /// under `key` in `namespace` that this test computes itself.
    fn assert_hashed_under(
        identity: &IdentityArtifact,
        key: &str,
        namespace: &str,
        users: usize,
        groups: usize,
    ) {
        let hash = |prefix: &str, value: String| expected_hash(key, namespace, prefix, &value);
        let principals: BTreeSet<String> = (0..users)
            .map(|n| hash("key", format!("u{n:05}@example.test")))
            .collect();
        let group_tokens: BTreeSet<String> = (0..groups)
            .map(|n| hash("tok", format!("chat:grp:g{n:02}")))
            .collect();
        let tokens: BTreeSet<String> = (0..users)
            .map(|n| hash("tok", format!("chat:usr:u{n:05}")))
            .chain(group_tokens.iter().cloned())
            .collect();
        assert_eq!(
            identity
                .principals
                .iter()
                .map(|p| p.key.clone())
                .collect::<BTreeSet<_>>(),
            principals
        );
        assert_eq!(
            identity.tokens.iter().cloned().collect::<BTreeSet<_>>(),
            tokens
        );
        for principal in &identity.principals {
            let held: BTreeSet<String> = principal
                .groups
                .iter()
                .map(|&g| identity.tokens[g as usize].clone())
                .collect();
            assert_eq!(held, group_tokens);
        }
    }

    /// Two variables of this process with different, non-empty values: two
    /// hashing keys, without changing the environment.
    fn two_keys() -> [(String, String); 2] {
        let mut vars: Vec<(String, String)> = std::env::vars()
            .filter(|(name, value)| !value.is_empty() && name.is_ascii())
            .collect();
        vars.sort();
        let first = vars.first().cloned().unwrap();
        let second = vars
            .into_iter()
            .find(|(_, value)| *value != first.1)
            .unwrap();
        [first, second]
    }

    /// A hashing key changed between two builds of one process reaches the
    /// second: every key and token of it is hashed under the new key, none is
    /// kept from the first build. One `Hasher` lives for one loop only.
    #[tokio::test]
    async fn a_hashing_key_changed_between_builds_reaches_the_next_build() {
        let [first, second] = two_keys();
        let (mut config, directory) = hashed_config("rotated-hashing-key", &first.0);
        let input = stored_members(&config, 3, 2).await;
        let before = built(&config, &input).await;
        assert_hashed_under(&before, &first.1, "rotated-hashing-key", 3, 2);
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef {
            env: second.0.clone(),
        });
        let after = built(&config, &input).await;
        assert_hashed_under(&after, &second.1, "rotated-hashing-key", 3, 2);
        std::fs::remove_dir_all(directory).ok();
    }

    /// Two namespaces built by one process, with the same key, source and
    /// group names: each hashes in its own scope, none takes a token the
    /// other built.
    #[tokio::test]
    async fn two_namespaces_in_one_process_hash_in_their_own_scope() {
        let [(key, value), _] = two_keys();
        for namespace in ["scope-one", "scope-two"] {
            let (config, directory) = hashed_config(namespace, &key);
            let input = stored_members(&config, 3, 2).await;
            assert_hashed_under(&built(&config, &input).await, &value, namespace, 3, 2);
            std::fs::remove_dir_all(directory).ok();
        }
    }

    /// The wall time of [`build`] on a source snapshot of 10,000 active users,
    /// each in all of 20 groups, and the digest of what it builds: the
    /// measurement of #738, run by hand with `source scripts/lib.sh && cargo
    /// test --locked -p fyrr-writer --features fyrr-reader/test-store --lib --
    /// --ignored --nocapture membership_build_timing`.
    #[tokio::test]
    #[ignore = "a timing run, not a check"]
    #[allow(clippy::print_stdout)]
    async fn membership_build_timing() {
        let (config, directory) = hashed_config("membership-timing", "PATH");
        let input = stored_members(&config, 10_000, 20).await;
        for run in 0..5 {
            let started = std::time::Instant::now();
            let built = built(&config, &input).await;
            println!(
                "run {run}: {:?}, {} principals, {} tokens, {}",
                started.elapsed(),
                built.principals.len(),
                built.tokens.len(),
                digest_json(&built, Json::Contract)
            );
        }
        std::fs::remove_dir_all(&directory).ok();
    }

    /// While a recovery gate is closed, a build keeps its fresh inputs and
    /// publishes the stdio subject with the readers it names literally, less
    /// those scoped to a carried or required source, and no principal of a
    /// source. It requires each read the configuration runs, and it opens only
    /// when every required read cleared or its source retired.
    #[tokio::test]
    async fn a_closed_gate_publishes_only_literal_readers_until_every_read_cleared() {
        let (mut config, directory) = hashed_config("closed-gate", "PATH");
        config.identity.stdio_user = Some("op@example.test".into());
        config.identity.stdio_readers = [
            "staff",
            "usr:carol",
            "chat:usr:alice",
            "container:chat:f1",
            "old:usr:bob",
            "container:old:f2",
            "chatter:usr:dan",
            // Scoped to a source named `usr`, which the copy carried: the row
            // token of its `usr:alice`.
            "usr:usr:alice",
        ]
        .map(String::from)
        .to_vec();
        let input = stored_members(&config, 2, 1).await;
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        policy.retired_sources.clear();
        let recovery = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: BTreeSet::from(["directory".to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["old".to_owned(), "usr".to_owned()]),
            accepted_at: None,
        };
        let built = async |recovery: Option<&Recovery>, policy: &PolicyArtifact| {
            let configured = crate::commit::configured_identity(&config, 2).unwrap();
            build(
                &config,
                std::slice::from_ref(&input),
                recovery,
                policy,
                &[],
                configured,
                1,
                None,
            )
            .await
            .unwrap()
        };
        let hash = |text: &str| hash_principal(&config, "tok", text).unwrap();

        let closed = built(Some(&recovery), &policy).await;
        let gate = closed.closed().expect("the gate stays closed");
        assert_eq!(
            gate.required,
            BTreeSet::from(
                [
                    "chat:members",
                    "chat:permissions",
                    "chat:reconcile",
                    "directory"
                ]
                .map(String::from)
            ),
            "the running source is required"
        );
        assert_eq!(gate.drop, recovery.drop);
        assert_eq!(closed.inputs.as_deref(), Some(std::slice::from_ref(&input)));
        assert_eq!(closed.principals.len(), 1, "the stdio subject alone");
        assert_eq!(
            closed.principals[0].key,
            hash_principal(&config, "key", "op@example.test").unwrap()
        );
        // `usr:carol` is left out too: it could be a row token of the
        // carried source `usr`.
        let literal: BTreeSet<String> = ["staff", "chatter:usr:dan"].map(&hash).into();
        assert_eq!(
            closed.tokens.iter().cloned().collect::<BTreeSet<_>>(),
            literal
        );
        assert!(closed.subjects.is_empty() && !closed.directory);
        let open = built(None, &policy).await;
        assert!(open.principals.len() > 1, "the source's users, open");
        assert!(open.tokens.contains(&hash("chat:usr:alice")));

        // The same closed identity again: nothing changes, so a commit
        // publishes no generation for it.
        let again = built(Some(gate), &policy).await;
        assert_eq!(again.recovery, closed.recovery);
        assert_eq!(again.tokens, closed.tokens);

        // One read pending keeps it closed.
        let mut most = gate.clone();
        most.cleared = most.required.clone();
        most.cleared.remove("chat:reconcile");
        assert!(built(Some(&most), &policy).await.closed().is_some());
        // Every read cleared: open, with the fresh inputs' rights alone.
        most.cleared.insert("chat:reconcile".into());
        let opened = built(Some(&most), &policy).await;
        assert!(opened.recovery.is_none());
        assert_eq!(opened.principals, open.principals);
        assert_eq!(opened.tokens, open.tokens);
        // A required source that retired waits for nothing.
        let mut retired = gate.clone();
        retired.required.insert("old:permissions".into());
        retired.cleared = gate.required.clone();
        assert!(built(Some(&retired), &policy).await.closed().is_some());
        let mut retiring = policy.clone();
        retiring.retired_sources.insert(
            "old".into(),
            fyrr_core::publication::RetiredSource {
                retired_at: chrono::DateTime::UNIX_EPOCH,
                purged_at: None,
            },
        );
        assert!(built(Some(&retired), &retiring).await.recovery.is_none());
        // An accepted gate builds as an open one and keeps what it says.
        let accepted = Recovery {
            accepted_at: Some(chrono::DateTime::UNIX_EPOCH),
            ..recovery.clone()
        };
        let kept = built(Some(&accepted), &policy).await;
        assert_eq!(kept.recovery, Some(accepted));
        assert_eq!(kept.principals, open.principals);
        std::fs::remove_dir_all(&directory).ok();
    }

    /// A reader is scoped to a source by `<source>:` or `container:<source>:`,
    /// and only to a whole source ID.
    #[test]
    fn a_reader_is_scoped_by_a_whole_source_id() {
        let sources = BTreeSet::from(["usr", "chat"]);
        for (reader, scoped) in [
            ("usr:usr:alice", true),
            ("usr:alice", true),
            ("chat:grp:eng", true),
            ("container:chat:f1", true),
            ("container:usr:x", true),
            ("chatter:usr:dan", false),
            ("container:chatter:f", false),
            ("grp:eng", false),
            ("staff", false),
            ("container:", false),
            ("chat", false),
        ] {
            assert_eq!(scoped_to(reader, &sources), scoped, "{reader}");
        }
    }

    /// A permissions read clears the gate's entry of its source when it
    /// started at no cursor and ends here, its parts linked one to the next; a
    /// read from a cursor, a broken chain, a read without its end, or an entry
    /// cleared before, does not.
    #[test]
    fn only_a_whole_read_from_the_start_clears_permissions() {
        let reads = |reads: &[Vec<PreparedEnvelope>]| reads.concat();
        let awaits = |entry: &str| entry == "chat:permissions";
        let whole = permission_read("chat", None, &[&[("f", "1")], &[]], 0);
        assert_eq!(
            clearing(&whole, &awaits),
            BTreeMap::from([(0, "chat:permissions".to_owned())])
        );
        // Of two reads from the start, the last clears.
        let two = reads(&[whole.clone(), permission_read("chat", None, &[&[]], 10)]);
        assert_eq!(
            clearing(&two, &awaits),
            BTreeMap::from([(3, "chat:permissions".to_owned())])
        );
        let from_cursor = permission_read("chat", Some("c"), &[&[("f", "1")]], 0);
        assert!(clearing(&from_cursor, &awaits).is_empty());
        let mut broken = whole.clone();
        broken[1].previous = Some("elsewhere".into());
        assert!(clearing(&broken, &awaits).is_empty());
        assert!(clearing(&whole[..2], &awaits).is_empty(), "no end");
        assert!(clearing(&whole, &|_: &str| false).is_empty(), "not awaited");

        // An earlier incomplete cursor-based envelope followed by a complete
        // from-start read clears cleanly at the start of the from-start read,
        // both when chained via `previous` and when unchained.
        let incomplete_cursor =
            permission_read("chat", Some("c"), &[&[("old", "1")]], 0)[0].clone();
        let unchained = reads(&[vec![incomplete_cursor.clone()], whole.clone()]);
        assert_eq!(
            clearing(&unchained, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );
        let mut chained = unchained;
        chained[1].previous = Some(chained[0].envelope_id.clone());
        assert_eq!(
            clearing(&chained, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );
        // Missing part 0 of the from-start read after an incomplete cursor
        // envelope still fails: `previous` points elsewhere.
        let mut truncated = vec![incomplete_cursor, whole[1].clone(), whole[2].clone()];
        truncated[1].previous = Some("missing-part-0".into());
        assert!(clearing(&truncated, &awaits).is_empty());

        // An incomplete from-start envelope from an older rejection generation
        // followed by a complete from-start read from a newer generation clears.
        let mut older_gen = whole[0].clone();
        older_gen.rejection_generation = 0;
        let mut newer_gen = permission_read("chat", None, &[&[("f", "2")]], 20);
        for env in &mut newer_gen {
            env.rejection_generation = 1;
        }
        newer_gen[0].previous = Some(older_gen.envelope_id.clone());
        let crossed = reads(&[vec![older_gen], newer_gen]);
        assert_eq!(
            clearing(&crossed, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );

        // An unfinished from-start read followed by a new from-start read
        // (`previous = None`) in the same `rejection_generation` resets the
        // open chain and clears the gate.
        let unfinished = permission_read("chat", None, &[&[("f", "1")]], 30);
        let restarted = permission_read("chat", None, &[&[("f", "2")]], 40);
        let restarted_group = reads(&[vec![unfinished[0].clone()], restarted]);
        assert_eq!(
            clearing(&restarted_group, &awaits),
            BTreeMap::from([(1, "chat:permissions".to_owned())])
        );
    }

    /// The parts of a permissions read of `source` from `start`, one per item
    /// of `parts` with its container grants, then the envelope that ends it,
    /// each linked to the one before, created `second` seconds and on after
    /// the fixture's.
    fn permission_read(
        source: &str,
        start: Option<&str>,
        parts: &[&[(&str, &str)]],
        second: i64,
    ) -> Vec<PreparedEnvelope> {
        let fixture: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/permissions.json"
        ))
        .unwrap();
        let EnvelopePayload::Permissions(template) = &fixture.payload else {
            unreachable!()
        };
        let grant = template.container_grants[0].clone();
        let mut read: Vec<PreparedEnvelope> = Vec::new();
        for (at, grants) in parts.iter().map(|g| Some(*g)).chain([None]).enumerate() {
            let mut envelope = fixture.clone();
            envelope.source_id = source.into();
            envelope.sequence = (second + at as i64) as u64;
            envelope.created_at += chrono::Duration::seconds(second + at as i64);
            envelope.cursor.start = start.map(str::to_owned);
            envelope.envelope_id = fyrr_core::envelope::leased_envelope_id(
                &envelope.namespace,
                source,
                envelope.kind,
                envelope.sequence,
                envelope.rejection_generation,
                start,
                envelope.lease_generation,
            );
            envelope.previous = read.last().map(|e| e.envelope_id.clone());
            envelope.payload = EnvelopePayload::Permissions(PermissionsPayload {
                complete_read: grants.is_none(),
                documents: Vec::new(),
                container_grants: grants
                    .unwrap_or_default()
                    .iter()
                    .map(
                        |(container, revision)| fyrr_core::connector::ContainerGrant {
                            container_id: (*container).into(),
                            permission_revision: (*revision).into(),
                            ..grant.clone()
                        },
                    )
                    .collect(),
            });
            read.push(envelope);
        }
        read
    }

    /// While the gate is closed, a read that clears replaces the source's
    /// container grants with its own, and one that names none removes them; a
    /// read from a cursor, or one after the entry cleared, merges over them as
    /// always. A whole members snapshot clears its entry too, and when every
    /// required read cleared the gate opens.
    #[tokio::test]
    async fn a_read_that_follows_the_copy_clears_its_entry_and_its_grants_are_its_own() {
        let (config, directory) = hashed_config("clearing", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        policy.retired_sources.clear();
        let gate = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: ["chat:permissions", "chat:members", "chat:reconcile"]
                .map(String::from)
                .into(),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["chat".to_owned()]),
            accepted_at: None,
        };
        let build = async |inputs: &[IdentityInput],
                           recovery: Option<&Recovery>,
                           envelopes: &[PreparedEnvelope]| {
            let configured = crate::commit::configured_identity(&config, 2).unwrap();
            build(
                &config, inputs, recovery, &policy, envelopes, configured, 1, None,
            )
            .await
            .unwrap()
        };
        let held = async |identity: &IdentityArtifact| -> Vec<String> {
            container_grants_of(&config, store.as_ref(), &root, identity, "chat")
                .await
                .unwrap()
                .into_keys()
                .collect()
        };
        // Grants read before, as a copy's first reads would have published them.
        let before = build(
            &[],
            None,
            &permission_read("chat", Some("c"), &[&[("old", "1")]], 0),
        )
        .await;
        let stored = before.inputs.clone().unwrap();
        assert_eq!(held(&before).await, ["old"]);

        // A read from a cursor merges and clears nothing.
        let merged = build(
            &stored,
            Some(&gate),
            &permission_read("chat", Some("c"), &[&[("new", "1")]], 10),
        )
        .await;
        assert_eq!(held(&merged).await, ["new", "old"]);
        assert!(merged.closed().unwrap().cleared.is_empty());

        // The read from the start: its grants alone.
        let replaced = build(
            &stored,
            Some(&gate),
            &permission_read("chat", None, &[&[("new", "1")]], 10),
        )
        .await;
        assert_eq!(held(&replaced).await, ["new"]);
        let cleared = replaced.closed().unwrap().clone();
        assert_eq!(
            cleared.cleared,
            BTreeSet::from(["chat:permissions".to_owned()])
        );
        // One that names no container leaves none.
        let emptied = build(
            &stored,
            Some(&gate),
            &permission_read("chat", None, &[&[]], 10),
        )
        .await;
        assert!(held(&emptied).await.is_empty());
        assert!(
            !emptied
                .inputs
                .unwrap()
                .iter()
                .any(|i| i.id == "permissions:chat")
        );
        // Once cleared, a read from the start merges as always.
        let after = build(
            replaced.inputs.as_deref().unwrap(),
            Some(&cleared),
            &permission_read("chat", None, &[&[("more", "1")]], 20),
        )
        .await;
        assert_eq!(held(&after).await, ["more", "new"]);

        // A whole members snapshot clears its entry; with every entry cleared
        // the gate opens.
        let members: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/members.json"
        ))
        .unwrap();
        let mut members = members;
        members.source_id = "chat".into();
        let input = stored_members(&config, 1, 1).await;
        let EnvelopePayload::Members(payload) = &mut members.payload else {
            unreachable!()
        };
        payload.part = 0;
        payload.last = true;
        payload.snapshot_object = input.object.clone();
        payload.snapshot_digest = input.digest.clone();
        let mut most = cleared.clone();
        most.cleared.insert("chat:reconcile".into());
        let opened = build(
            replaced.inputs.as_deref().unwrap(),
            Some(&most),
            std::slice::from_ref(&members),
        )
        .await;
        assert!(opened.recovery.is_none(), "{:?}", opened.recovery);
        assert!(!opened.principals.is_empty());
        // Without the listing it stays closed, the members entry cleared.
        let closed = build(
            replaced.inputs.as_deref().unwrap(),
            Some(&cleared),
            std::slice::from_ref(&members),
        )
        .await;
        assert!(closed.closed().unwrap().cleared.contains("chat:members"));
        std::fs::remove_dir_all(&directory).ok();
    }

    /// The bound a directory read must pass is the latest of the copy, its
    /// rights and the directory it carried, later by the clock skew a
    /// snapshot file's builder may have. The pull itself is in
    /// `namespace_copy::a_snapshot_file_built_before_the_copy_clears_no_directory_on_local_storage`.
    #[test]
    fn a_directory_is_bound_by_the_copy_and_what_it_carried() {
        use fyrr_core::config::DirectoryProvider::{Keycloak, Scim, Snapshot};
        let at = |seconds| chrono::DateTime::from_timestamp(seconds, 0).unwrap();
        let (mut config, _) = crate::lease::tests::local_config("directory-bound");
        let carried = |read_at| IdentityInput {
            kind: IdentityInputKind::Directory,
            id: "snapshot".into(),
            object: "directory/state-3-00.json".into(),
            digest: "00".into(),
            read_at,
        };
        let mut gate = Recovery {
            rights_as_of: at(100),
            copied_at: at(300),
            carried: Some(vec![carried(at(200))]),
            required: BTreeSet::from([fyrr_core::identity::RECOVERY_DIRECTORY.to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::new(),
            accepted_at: None,
        };
        config.identity.directory.provider = Snapshot;
        assert_eq!(
            directory_bound(&config, &gate),
            Some(at(900)),
            "10 minutes after the copy"
        );
        assert!(!clears_directory(&config, &gate, at(900)));
        assert!(clears_directory(&config, &gate, at(901)));
        // A directory carried from a clock ahead of the copy's bounds it.
        gate.carried = Some(vec![carried(at(400))]);
        assert_eq!(directory_bound(&config, &gate), Some(at(1_000)));
        config.identity.directory.max_clock_skew = fyrr_core::units::ConfigDuration::from_secs(0);
        assert_eq!(directory_bound(&config, &gate), Some(at(400)));
        // A skew past the end of time leaves every file stale.
        config.identity.directory.max_clock_skew =
            fyrr_core::units::ConfigDuration::from_millis(u64::MAX);
        assert_eq!(
            directory_bound(&config, &gate),
            Some(chrono::DateTime::<chrono::Utc>::MAX_UTC)
        );
        assert!(!clears_directory(&config, &gate, at(10_000)));
        config.identity.directory.provider = Keycloak;
        config.identity.directory.max_clock_skew = fyrr_core::units::ConfigDuration::from_secs(600);
        assert_eq!(
            directory_bound(&config, &gate),
            Some(at(400)),
            "a writer's own read"
        );
        config.identity.directory.provider = Scim;
        assert_eq!(directory_bound(&config, &gate), None);
        assert!(!clears_directory(&config, &gate, at(10_000)));
    }

    /// While a gate is closed, a subject is a principal only with readers of
    /// its own: one whose every reader the gate withholds holds no token, and
    /// one that names none is no principal, as an open identity refuses it.
    #[tokio::test]
    async fn a_closed_gate_keeps_a_subject_only_with_readers_of_its_own() {
        let (mut config, directory) = hashed_config("withheld-subject", "PATH");
        config.identity.stdio_user = Some("op@example.test".into());
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        policy.retired_sources.clear();
        let recovery = Recovery {
            rights_as_of: chrono::DateTime::UNIX_EPOCH,
            copied_at: chrono::DateTime::UNIX_EPOCH,
            carried: Some(Vec::new()),
            required: BTreeSet::from(["directory".to_owned()]),
            cleared: BTreeSet::new(),
            drop: BTreeSet::from(["usr".to_owned()]),
            accepted_at: None,
        };
        let built = async |config: &Config| {
            let configured = crate::commit::configured_identity(config, 2).unwrap();
            build(
                config,
                &[],
                Some(&recovery),
                &policy,
                &[],
                configured,
                1,
                None,
            )
            .await
            .unwrap()
        };
        let key = hash_principal(&config, "key", "op@example.test").unwrap();
        config.identity.stdio_readers = vec!["usr:usr:alice".into()];
        let withheld = built(&config).await;
        assert!(withheld.closed().is_some());
        assert_eq!(withheld.principals.len(), 1);
        assert_eq!(withheld.principals[0].key, key);
        assert!(withheld.principals[0].tokens.is_empty());
        config.identity.stdio_readers.clear();
        let none = built(&config).await;
        assert!(none.closed().is_some());
        assert!(none.principals.is_empty(), "{:?}", none.principals);
        std::fs::remove_dir_all(&directory).ok();
    }

    /// A retired source's `permissions:<source>` input is dropped before any
    /// storage read or container-grant expansion, and `member_input` only
    /// reuses `IdentityInputKind::Source` inputs.
    #[tokio::test]
    async fn retired_source_drops_permissions_input_and_container_tokens() {
        let (config, directory) = hashed_config("retired-perms", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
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
        let batch: ConnectorBatch = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/connector-batch/principal-snapshot.json"
        ))
        .unwrap();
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
        let mut e0: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/members.json"
        ))
        .unwrap();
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

    /// `identity.stdio_user` is trimmed and lowercased before hashing so it
    /// matches case-normalized directory user keys in both open and closed builds.
    #[tokio::test]
    async fn stdio_user_is_normalized_to_match_directory_keys() {
        let (mut config, directory) = hashed_config("stdio-norm", "PATH");
        config.identity.stdio_user = Some("  Alice@Example.TEST ".into());
        config.identity.stdio_readers = vec!["staff".into()];
        let policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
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
            fyrr_reader::storage::stdio_principal(&config).unwrap(),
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
        let staff = hash_principal(&config, "tok", "staff").unwrap();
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

    /// Single-part `Members` envelopes are verified (existence, digest,
    /// contract, body kind and unique user/group IDs) before clearing
    /// `{source}:members` or returning closed, and reused in `source_grants`
    /// without a second storage read.
    #[tokio::test]
    async fn closed_gate_verifies_single_part_members_before_clearing_and_reuses_when_open() {
        let (config, directory) = hashed_config("single-part-members", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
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
            let mut env: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
                "../../../fixtures/contracts/prepared-envelope/members.json"
            ))
            .unwrap();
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
            let mut batch: ConnectorBatch = fyrr_core::parse_contract(include_bytes!(
                "../../../fixtures/contracts/connector-batch/principal-snapshot.json"
            ))
            .unwrap();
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
        let valid_batch: ConnectorBatch = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/connector-batch/principal-snapshot.json"
        ))
        .unwrap();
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
        )
        .await
        .unwrap();
        assert_eq!(grants.len(), 1);
        std::fs::remove_dir_all(&directory).ok();
    }

    /// Nested container grants propagate to a fixpoint regardless of container
    /// ID alphabetical order, handle cycles cleanly, and enforce the expansion bound.
    #[tokio::test]
    async fn nested_container_grants_propagate_to_fixpoint_regardless_of_order() {
        let (config, directory) = hashed_config("nested-containers", "PATH");
        let (store, root) = namespace_store(&config).unwrap();
        let hasher = Hasher::new(&config);
        let tokens = crate::apply::SourceTokens::new(&config, &hasher, "gdrive-main");
        let user_tok = tokens.token("usr:u1").unwrap();

        let eval = async |pairs: &[(&str, Vec<String>)]| -> BTreeSet<String> {
            let mut env: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
                "../../../fixtures/contracts/prepared-envelope/permissions.json"
            ))
            .unwrap();
            let EnvelopePayload::Permissions(payload) = &mut env.payload else {
                unreachable!()
            };
            payload.documents.clear();
            payload.container_grants = pairs
                .iter()
                .map(|(id, readers)| fyrr_core::connector::ContainerGrant {
                    container_id: (*id).into(),
                    container_kind: "folder".into(),
                    permission_revision: "1".into(),
                    readers: readers.clone(),
                })
                .collect();
            let ptr = crate::prepare::put_generation(store.as_ref(), &root, "grants", 1, &env)
                .await
                .unwrap();
            let input = IdentityInput {
                kind: IdentityInputKind::Source,
                id: format!("permissions:{}", env.source_id),
                object: ptr.object,
                digest: ptr.digest,
                read_at: env.created_at,
            };
            let mut grants: UserTokens =
                BTreeMap::from([("key:u1".into(), BTreeSet::from([user_tok.clone()]))]);
            container_grants(&config, store.as_ref(), &root, &[input], &mut grants)
                .await
                .unwrap();
            grants.remove("key:u1").unwrap()
        };

        // Reverse alphabetical order (`a` depends on `b`, `b` granted to `u1`)
        // must propagate identically to forward order (`z` depends on `b`).
        let tok_a = tokens.container("a").unwrap();
        let tok_b = tokens.container("b").unwrap();
        let tok_z = tokens.container("z").unwrap();
        let reverse = eval(&[("a", vec![tok_b.clone()]), ("b", vec![user_tok.clone()])]).await;
        assert!(
            reverse.contains(&tok_a) && reverse.contains(&tok_b),
            "{reverse:?}"
        );
        let forward = eval(&[("b", vec![user_tok.clone()]), ("z", vec![tok_b.clone()])]).await;
        assert!(
            forward.contains(&tok_z) && forward.contains(&tok_b),
            "{forward:?}"
        );

        // Cycle `a <-> b` terminates and grants both containers.
        let cyclic = eval(&[
            ("a", vec![tok_b.clone()]),
            ("b", vec![tok_a.clone(), user_tok.clone()]),
        ])
        .await;
        assert!(
            cyclic.contains(&tok_a) && cyclic.contains(&tok_b),
            "{cyclic:?}"
        );

        // A 260-container clique converges cleanly without blowing up, while
        // exceeding the container-edge limit returns `MembershipExpansionLimit`.
        let names: Vec<String> = (0..260).map(|n| format!("tok:c{n}")).collect();
        let clique: BTreeMap<String, Vec<String>> = names
            .iter()
            .map(|name| (name.clone(), names.clone()))
            .collect();
        let mut grants: UserTokens =
            BTreeMap::from([("key:u1".into(), BTreeSet::from(["tok:c0".into()]))]);
        apply_container_grants(&clique, &mut grants).unwrap();
        assert_eq!(grants["key:u1"].len(), 260);
        let mut limited_grants: UserTokens =
            BTreeMap::from([("key:u1".into(), BTreeSet::from(["tok:c0".into()]))]);
        assert_eq!(
            apply_container_grants_with_limit(&clique, &mut limited_grants, 10),
            Err(WriterError::MembershipExpansionLimit)
        );
        std::fs::remove_dir_all(&directory).ok();
    }
}
