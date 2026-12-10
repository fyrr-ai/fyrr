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
use fyrr_core::limits::{Json, digest_json_len};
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
/// encryption key, at most so many bytes; a directory snapshot, sealed, read
/// up to the largest bound it may be set to; or as a plain contract.
#[derive(Clone, Copy)]
pub(crate) enum Stored {
    Sealed(u64),
    Directory,
    Contract,
}

impl Stored {
    fn sealed(self) -> bool {
        !matches!(self, Self::Contract)
    }

    /// The most bytes of one that is held, counted in its contract form: a
    /// sealed input within its bound, which seals a more compact form, and a
    /// directory snapshot within `identity.max_snapshot_bytes`. One read over
    /// it is read again.
    fn held_max(self, config: &Config) -> u64 {
        match self {
            Self::Sealed(max) => max,
            Self::Directory => config.identity.max_snapshot_bytes.as_u64(),
            Self::Contract => u64::MAX,
        }
    }
}

/// Which identity inputs a read takes from those this process holds.
#[derive(Clone, Copy)]
pub(crate) enum Holding<'a> {
    /// Under the namespace lease, with the head of this incarnation: what is
    /// read or written is held in its scope, and served again without a request.
    Leased(&'a str),
    /// Every input read from storage, and none held.
    Fresh,
}

impl Holding<'_> {
    /// The scope that a held input is kept in: the incarnation, and for a
    /// sealed one the ID of the key that opened it. None when none is held.
    pub(crate) fn scope(self, config: &Config, sealed: bool) -> Result<Option<String>> {
        let Self::Leased(incarnation) = self else {
            return Ok(None);
        };
        Ok(Some(if sealed {
            format!("{incarnation}/{}", crate::secrets::key_id(config)?)
        } else {
            incarnation.to_owned()
        }))
    }
}

/// The scope an identity that the holder of `incarnation`'s lease wrote is
/// held in. Only a leased read takes it; any other read takes the identity
/// from storage first, as every read takes one this process did not write.
fn written(incarnation: &str) -> String {
    format!("{incarnation}/written")
}

/// The identity `head` names: under `holding`'s lease, one its holder wrote
/// and holds; otherwise, or when none is held, as it is read.
pub(crate) async fn identity(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    holding: Holding<'_>,
    head: &fyrr_core::publication::ServingHead,
) -> Result<std::sync::Arc<IdentityArtifact>> {
    if let Holding::Leased(incarnation) = holding
        && let Some(held) =
            fyrr_reader::storage::held(config, root, &written(incarnation), &head.identity)?
    {
        return Ok(held);
    }
    Ok(
        fyrr_reader::storage::artifact(config, store, root, &head.incarnation, &head.identity)
            .await?,
    )
}

/// Holds `identity`, which the holder of `head`'s lease has just stored at
/// `head.identity` as `size` bytes, for its next leased read ([`identity`]).
pub(crate) fn hold_written(
    config: &Config,
    root: &Path,
    head: &fyrr_core::publication::ServingHead,
    size: u64,
    identity: &std::sync::Arc<IdentityArtifact>,
) -> Result<()> {
    Ok(fyrr_reader::storage::hold(
        config,
        root,
        &written(&head.incarnation),
        &head.identity,
        size,
        || identity.clone(),
    )?)
}

/// The stored identity input at `object`. One that a writer wrote, of a newer
/// minor, is refused first, as `newer_release_required`: a newer release wrote
/// it, and the digest is of fields this build may not know. `version` gives the
/// version of such an input, and none for a connector's batch: the connector
/// SDK, not a writer, chose its version, and it is read as it parses, with the
/// fields this build does not know dropped. Then its digest must be `digest`,
/// or it is `invalid`.
///
/// An input is immutable under its name, and its digest is checked: under
/// the lease, this process holds the ones it read or wrote ([`hold_stored`])
/// as it holds artifacts, and reads a held one again without a request.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn read_stored<T: fyrr_core::Contract + Clone + Send + Sync + 'static>(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    holding: Holding<'_>,
    object: &str,
    digest: &str,
    stored: Stored,
    version: impl Fn(&T) -> Option<fyrr_core::SchemaVersion>,
    invalid: WriterError,
) -> Result<T> {
    let scope = holding.scope(config, stored.sealed())?;
    let pointer = stored_pointer(object, digest);
    if let Some(scope) = &scope
        && let Some(held) = fyrr_reader::storage::held::<T>(config, root, scope, &pointer)?
    {
        return Ok((*held).clone());
    }
    let path = Path::from(format!("{root}/{object}"));
    let value: T = match stored {
        Stored::Sealed(max) => crate::secrets::read(config, store, &path, max).await?,
        Stored::Directory => {
            crate::secrets::read(config, store, &path, crate::secrets::DIRECTORY_READ_MAX).await?
        }
        Stored::Contract => fyrr_reader::storage::read_contract(store, &path).await?,
    };
    if let Some(version) = version(&value) {
        rewritten::<T>(version)?;
    }
    let (read, size) = digest_json_len(&value, Json::Contract);
    if read != digest {
        return Err(invalid);
    }
    hold_stored(
        config,
        root,
        holding,
        stored,
        object,
        digest,
        size as u64,
        || value.clone(),
    )?;
    Ok(value)
}

/// Holds the value that `value` makes, the identity input stored at `object`
/// with `digest` over `size` bytes of its contract form, for [`read_stored`]
/// under `holding`. One over the bound of its kind is not made.
#[allow(clippy::too_many_arguments)]
pub(crate) fn hold_stored<T: Send + Sync + 'static>(
    config: &Config,
    root: &Path,
    holding: Holding<'_>,
    stored: Stored,
    object: &str,
    digest: &str,
    size: u64,
    value: impl FnOnce() -> T,
) -> Result<()> {
    let Some(scope) = holding.scope(config, stored.sealed())? else {
        return Ok(());
    };
    if size > stored.held_max(config) {
        return Ok(());
    }
    Ok(fyrr_reader::storage::hold(
        config,
        root,
        &scope,
        &stored_pointer(object, digest),
        size,
        || std::sync::Arc::new(value()),
    )?)
}

/// The key of an identity input in the artifacts this process holds: its
/// name and digest, which an input never shares with another.
fn stored_pointer(object: &str, digest: &str) -> fyrr_core::publication::GenerationPointer {
    fyrr_core::publication::GenerationPointer {
        generation: 0,
        object: object.to_owned(),
        digest: digest.to_owned(),
    }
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
    holding: Holding<'_>,
    written: Option<(&fyrr_core::directory::DirectorySnapshot, &str, bool)>,
) -> Result<IdentityArtifact> {
    let (store, root) = namespace_store(config)?;
    let mut inputs = inputs.to_vec();
    // A retired source's principal snapshot is no identity input.
    inputs.retain(|input| {
        input.kind != IdentityInputKind::Source || !policy.retired_sources.contains_key(&input.id)
    });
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
                // The snapshot is whole, or the build fails: its read followed
                // the copy, whatever it repeats.
                cleared.insert(format!("{}:members", envelope.source_id));
                let input = member_input(
                    config,
                    store.as_ref(),
                    &root,
                    holding,
                    envelopes,
                    envelope,
                    payload,
                    &inputs,
                    epoch,
                )
                .await?;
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
                            prior_grants(config, store.as_ref(), &root, holding, &id, &inputs)
                                .await?;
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
        let input = grant_input(
            config,
            store.as_ref(),
            &root,
            holding,
            newest,
            grants,
            epoch,
        )
        .await?;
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
        holding,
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
    if let Some(subject) = config.identity.stdio_user.as_deref() {
        let key = hash_principal(config, "key", subject)?;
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
        source_grants(
            config,
            &hasher,
            store.as_ref(),
            &root,
            holding,
            input,
            resolver.as_ref(),
            &mut grants,
            &mut memberships,
        )
        .await?;
    }
    container_grants(config, store.as_ref(), &root, holding, &inputs, &mut grants).await?;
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
    if let Some(subject) = config.identity.stdio_user.as_deref()
        && !config.identity.stdio_readers.is_empty()
    {
        grants
            .entry(hash_principal(config, "key", subject)?)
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

/// A snapshot that `inputs` hold keeps its object, so one that waits for the
/// first content changes no identity at each commit.
#[allow(clippy::too_many_arguments)]
async fn member_input(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    holding: Holding<'_>,
    group: &[PreparedEnvelope],
    envelope: &PreparedEnvelope,
    payload: &MembersPayload,
    inputs: &[IdentityInput],
    epoch: u64,
) -> Result<IdentityInput> {
    let input = |object, digest| IdentityInput {
        kind: IdentityInputKind::Source,
        id: envelope.source_id.clone(),
        object,
        digest,
        read_at: envelope.created_at,
    };
    // A snapshot of one part is stored whole, and checked as every input is read.
    if payload.part == 0 {
        return Ok(input(
            payload.snapshot_object.clone(),
            payload.snapshot_digest.clone(),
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
                    && p.part == part =>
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
            holding,
            &p.snapshot_object,
            &p.snapshot_digest,
            Stored::Sealed(crate::secrets::SEAL_MAX),
            |_: &ConnectorBatch| None,
            WriterError::MembershipSnapshotInvalid,
        )
        .await?;
        let BatchBody::PrincipalSnapshot(part) = batch.body else {
            return Err(WriterError::MembershipSnapshotInvalid);
        };
        snapshot.users.extend(part.users);
        snapshot.groups.extend(part.groups);
    }
    let batch = ConnectorBatch {
        schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
        source_id: envelope.source_id.clone(),
        kind: envelope.kind,
        cursor: envelope.cursor.clone(),
        body: BatchBody::PrincipalSnapshot(snapshot),
    };
    let (hash, size) = digest_json_len(&batch, Json::Contract);
    if let Some(held) = inputs
        .iter()
        .find(|i| i.id == envelope.source_id && i.digest == hash)
    {
        return Ok(input(held.object.clone(), hash));
    }
    let object = format!("members/{epoch}-{}.json", &hash[7..]);
    crate::secrets::put(
        config,
        store,
        &object_store::path::Path::from(format!("{root}/{object}")),
        &batch,
        crate::secrets::SEAL_MAX,
    )
    .await?;
    hold_stored(
        config,
        root,
        holding,
        Stored::Sealed(crate::secrets::SEAL_MAX),
        &object,
        &hash,
        size as u64,
        || batch,
    )?;
    Ok(input(object, hash))
}

/// Container grants by container ID.
type Grants = BTreeMap<String, fyrr_core::connector::ContainerGrant>;

/// The container grants that the input `id` of `inputs` holds.
async fn prior_grants(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    holding: Holding<'_>,
    id: &str,
    inputs: &[IdentityInput],
) -> Result<Grants> {
    let mut grants = Grants::new();
    if let Some(old) = inputs.iter().find(|i| i.id == id) {
        let prior: PreparedEnvelope = read_stored(
            config,
            store,
            root,
            holding,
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
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    holding: Holding<'_>,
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
    let (pointer, size) =
        crate::prepare::put_generation_sized(store, root, "grants", epoch, &snapshot).await?;
    hold_stored(
        config,
        root,
        holding,
        Stored::Contract,
        &pointer.object,
        &pointer.digest,
        size,
        || snapshot,
    )?;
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
    holding: Holding<'_>,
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
                    holding,
                    &input.object,
                    &input.digest,
                    Stored::Directory,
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
    let mut tokens = readers
        .iter()
        .map(|token| hash_principal(config, "tok", token).map_err(WriterError::from))
        .collect::<Result<BTreeSet<_>>>()?;
    for source in config
        .sources
        .iter()
        .filter(|s| s.permissions == fyrr_core::config::PermissionsMode::Sync)
    {
        for token in readers {
            tokens.insert(crate::apply::reader_token(config, &source.id, token)?);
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
    holding: Holding<'_>,
    input: &IdentityInput,
    resolver: Option<&crate::directory::DirectoryResolver<'_>>,
    grants: &mut UserTokens,
    memberships: &mut UserTokens,
) -> Result<()> {
    let batch: ConnectorBatch = read_stored(
        config,
        store,
        root,
        holding,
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
    let mut users = BTreeMap::new();
    let mut user_ids = BTreeSet::new();
    let mut group_ids = BTreeSet::new();
    if snapshot.users.iter().any(|u| !user_ids.insert(&u.id))
        || snapshot.groups.iter().any(|g| !group_ids.insert(&g.id))
    {
        return Err(WriterError::MembershipSnapshotInvalid);
    }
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
    holding: Holding<'_>,
    inputs: &[IdentityInput],
    grants: &mut UserTokens,
) -> Result<()> {
    // The principals that hold each token, kept current as grants add
    // container tokens: a principal gets a container's token when it holds one
    // of its readers, as a set comparison with every principal found.
    let mut holders = inputs
        .iter()
        .any(|input| input.id.starts_with("permissions:"))
        .then(|| Holders::new(grants));
    for input in inputs {
        let Some(holders) = holders
            .as_mut()
            .filter(|_| input.id.starts_with("permissions:"))
        else {
            continue;
        };
        let snapshot: PreparedEnvelope = read_stored(
            config,
            store,
            root,
            holding,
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
        for grant in payload.container_grants {
            let token =
                crate::apply::container_token(config, &snapshot.source_id, &grant.container_id)?;
            holders.grant(&grant.readers, token);
        }
    }
    Ok(())
}

/// The principals of a build and, for each token, those that hold it.
struct Holders<'a> {
    principals: Vec<&'a mut BTreeSet<String>>,
    by_token: std::collections::HashMap<String, Vec<usize>>,
}

impl<'a> Holders<'a> {
    fn new(grants: &'a mut UserTokens) -> Self {
        let principals: Vec<_> = grants.values_mut().collect();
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
        Self {
            principals,
            by_token,
        }
    }

    /// `token` to every principal that holds one of `readers`.
    fn grant(&mut self, readers: &[String], token: String) {
        let holders: BTreeSet<usize> = readers
            .iter()
            .filter_map(|reader| self.by_token.get(reader))
            .flatten()
            .copied()
            .collect();
        // A principal that held the token already is in the index under it.
        let added: Vec<usize> = holders
            .into_iter()
            .filter(|&n| self.principals[n].insert(token.clone()))
            .collect();
        // A later grant naming this container token finds its new holders.
        self.by_token.entry(token).or_default().extend(added);
    }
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
        Holding::Fresh,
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
        .map(|latest| {
            // Past the end of time, no file is later: it stays stale.
            chrono::TimeDelta::from_std(skew)
                .ok()
                .and_then(|skew| latest.checked_add_signed(skew))
                .unwrap_or(chrono::DateTime::<chrono::Utc>::MAX_UTC)
        })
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
    container_grants_of(
        config,
        store.as_ref(),
        &root,
        Holding::Fresh,
        &identity,
        source,
    )
    .await
}

/// The container grants of `source` that `identity` holds, by container ID,
/// their readers as tokens.
pub(crate) async fn container_grants_of(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    holding: Holding<'_>,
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
        holding,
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
mod tests {
    use super::*;
    use fyrr_core::limits::digest_json;

    /// The set comparison with every principal that container grants made
    /// before the index: the reference for `Holders`.
    fn compared(grants: &mut UserTokens, containers: &[(Vec<String>, String)]) {
        for (readers, token) in containers {
            let allowed = readers.iter().cloned().collect::<BTreeSet<_>>();
            for user in grants.values_mut() {
                if !user.is_disjoint(&allowed) {
                    user.insert(token.clone());
                }
            }
        }
    }

    /// Random principals and container grants, with repeated containers and
    /// container tokens among the readers of later grants: the index grants
    /// what comparing every principal granted.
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
                    // or the reader of a later grant.
                    let container = token(pool + next(8));
                    let readers = (0..next(5)).map(|_| token(next(pool + 8))).collect();
                    (readers, container)
                })
                .collect();
            let mut expected = grants.clone();
            compared(&mut expected, &containers);
            let mut holders = Holders::new(&mut grants);
            for (readers, container) in &containers {
                holders.grant(readers, container.clone());
            }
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
            let mut grants = prior_grants(config, store, root, Holding::Fresh, &id, inputs).await?;
            merge(&mut grants, payload);
            grant_input(config, store, root, Holding::Fresh, envelope, grants, epoch).await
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
                &config,
                inputs,
                None,
                &policy,
                envelopes,
                configured,
                epoch,
                Holding::Fresh,
                None,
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
            Holding::Fresh,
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
                Holding::Fresh,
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
                Holding::Fresh,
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
                Holding::Fresh,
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
                Holding::Fresh,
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
        let mut first: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/members.json"
        ))
        .unwrap();
        first.source_id.clone_from(&batch.source_id);
        let EnvelopePayload::Members(part) = &mut first.payload else {
            unreachable!()
        };
        part.snapshot_object = members.object.clone();
        part.snapshot_digest = members.digest.clone();
        part.last = false;
        let mut last = first.clone();
        last.envelope_id = format!("{}-last", first.envelope_id);
        last.previous = Some(first.envelope_id.clone());
        let EnvelopePayload::Members(payload) = &mut last.payload else {
            unreachable!()
        };
        payload.part = 1;
        payload.last = true;
        let payload = payload.clone();
        let group = [first, last.clone()];
        member_input(
            config,
            store,
            root,
            Holding::Fresh,
            &group,
            &last,
            &payload,
            &[],
            1,
        )
        .await
        .unwrap();
        // A source's principal snapshot.
        let (mut grants, mut memberships) = (BTreeMap::new(), BTreeMap::new());
        source_grants(
            config,
            &Hasher::new(config),
            store,
            root,
            Holding::Fresh,
            &members,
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
        let taken = read_directory(
            config,
            store,
            &root,
            Holding::Fresh,
            inputs,
            hashing,
            written,
        )
        .await;
        assert_eq!(taken.unwrap(), Some(snapshot.clone()));
        let other = format!("sha256:{}", "0".repeat(64));
        let written = Some((&snapshot, other.as_str()));
        let read = read_directory(
            config,
            store,
            &root,
            Holding::Fresh,
            inputs,
            hashing,
            written,
        )
        .await;
        assert!(read.is_err());
        let read =
            read_directory(config, store, &root, Holding::Fresh, inputs, hashing, None).await;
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
            prior_grants(
                config,
                store,
                root,
                Holding::Fresh,
                &prior.id,
                std::slice::from_ref(&prior)
            )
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

    /// A sealed input is held within its bound, counted in its contract form,
    /// which may be larger than the form its bound sealed: one over it is
    /// not held, and is read again.
    #[test]
    fn a_sealed_input_over_its_bound_in_contract_form_is_not_held() {
        let config = keyed_config("held-bound");
        let (_, root) = namespace_store(&config).unwrap();
        let holding = Holding::Leased("bound");
        let scope = holding.scope(&config, true).unwrap().unwrap();
        let held = |size: u64| {
            let object = format!("members/bound-{size}.json");
            hold_stored(
                &config,
                &root,
                holding,
                Stored::Sealed(16),
                &object,
                "sha256:bound",
                size,
                || size,
            )
            .unwrap();
            fyrr_reader::storage::held::<u64>(
                &config,
                &root,
                &scope,
                &stored_pointer(&object, "sha256:bound"),
            )
            .unwrap()
            .is_some()
        };
        assert!(held(16));
        assert!(!held(17));
    }

    /// A held input is scoped to the head's incarnation and to the key that
    /// opened it. A process with another key reads it from storage, and so
    /// does a read under a namespace restored under its name, its objects
    /// sealed again with another key: each is refused as rotated, as a process
    /// that never held it refuses it. An unleased read holds nothing.
    #[tokio::test]
    async fn a_held_input_is_read_again_under_another_key_or_incarnation() {
        use object_store::ObjectStoreExt as _;
        let config = keyed_config("held-scope");
        let config = &config;
        crate::secrets::tests::THREAD_KEYS
            .with_borrow_mut(|keys| keys.insert("FYRR_THREAD_OTHER_KEY".into(), "cd".repeat(32)));
        let mut other = config.clone();
        other.identity.encryption_key = Some(fyrr_core::config::SecretRef {
            env: "FYRR_THREAD_OTHER_KEY".into(),
        });
        let (store, root) = namespace_store(config).unwrap();
        let (store, root) = (store.as_ref(), &root);
        let batch: ConnectorBatch = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/connector-batch/principal-snapshot.json"
        ))
        .unwrap();
        let object = "members/held.json";
        let path = Path::from(format!("{root}/{object}"));
        let digest = digest_json(&batch, Json::Contract);
        let sealed = Stored::Sealed(crate::secrets::SEAL_MAX);
        let read = async |config: &Config, holding: Holding<'_>| {
            read_stored::<ConnectorBatch>(
                config,
                store,
                root,
                holding,
                object,
                &digest,
                sealed,
                |_| None,
                WriterError::MembershipSnapshotInvalid,
            )
            .await
        };
        let rotated = Some(WriterError::EncryptionKeyRotated);
        crate::secrets::put(config, store, &path, &batch, crate::secrets::SEAL_MAX)
            .await
            .unwrap();
        assert_eq!(read(config, Holding::Leased("first")).await.unwrap(), batch);
        assert_eq!(read(&other, Holding::Leased("first")).await.err(), rotated);
        // Restored under its name, sealed with the other key.
        store.delete(&path).await.unwrap();
        crate::secrets::put(&other, store, &path, &batch, crate::secrets::SEAL_MAX)
            .await
            .unwrap();
        assert_eq!(read(config, Holding::Leased("second")).await.err(), rotated);
        assert_eq!(read(config, Holding::Fresh).await.err(), rotated);
        // Gone from storage: only the leased read of its incarnation and key
        // still holds it.
        store.delete(&path).await.unwrap();
        assert!(read(&other, Holding::Fresh).await.is_err());
        assert_eq!(read(config, Holding::Leased("first")).await.unwrap(), batch);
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
            Holding::Fresh,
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
                Holding::Fresh,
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
                &config,
                inputs,
                recovery,
                &policy,
                envelopes,
                configured,
                1,
                Holding::Fresh,
                None,
            )
            .await
            .unwrap()
        };
        let held = async |identity: &IdentityArtifact| -> Vec<String> {
            container_grants_of(
                &config,
                store.as_ref(),
                &root,
                Holding::Fresh,
                identity,
                "chat",
            )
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
                Holding::Fresh,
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
}
