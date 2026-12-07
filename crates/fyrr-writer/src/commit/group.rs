use super::publication::rewritable_manifest;
use super::*;
use fyrr_core::attributes::{AttributeIndexes, AttributeType, stale_analyzers};
use fyrr_core::identity::{IdentityInput, IdentityInputKind};
use lance::dataset::NewColumnTransform;
use lance_index::scalar::inverted::DocumentGranularity;

mod native;
mod schema;

pub(crate) use schema::{change_schema, check_schema_change, drop_attribute_indexes};

/// What a publication did with its envelopes.
#[derive(Debug, Default)]
pub(crate) struct Outcome {
    /// The IDs of those it refuses.
    pub(crate) rejected: Vec<String>,
    /// The IDs of the API's writes that end unpublished, as their rows were not read.
    pub(crate) unread: Vec<String>,
    pub(crate) applied: BTreeMap<String, crate::apply::Applied>,
}

/// Publishes `envelopes` in one publication. Returns the Lance version it serves.
/// `outcome` is also told when it fails to publish it.
#[allow(clippy::print_stderr)]
pub(crate) async fn commit_one(
    config: &Config,
    stage_timings: bool,
    lease: &LeaseGuard,
    envelopes: Vec<PreparedEnvelope>,
    outcome: &mut Outcome,
) -> Result<u64> {
    commit_as(config, true, stage_timings, lease, envelopes, outcome).await
}

/// [`commit_one`]; unless it `configures`, the identity and the policy stay as they are
/// published, whatever the configuration of this process is.
pub(crate) async fn commit_as(
    config: &Config,
    configures: bool,
    stage_timings: bool,
    lease: &LeaseGuard,
    envelopes: Vec<PreparedEnvelope>,
    outcome: &mut Outcome,
) -> Result<u64> {
    let preparation_start = std::time::Instant::now();
    let (store, root) = namespace_store(config)?;
    let mut head = lease.head().await?;
    if head.namespace != config.namespace.name {
        return Err(WriterError::PublicationNamespaceInvalid);
    }
    let previous_manifest = rewritable_manifest(store.as_ref(), &root, &head).await?;
    let read_by = head.content.clone();
    let taken = taken(config, &head).await?;
    let markers = RejectionFences::new(&taken.open_rejections);
    let current_policy = rewritable_policy(config, store.as_ref(), &root, &head).await?;
    // The namespace's settings change only by a schema request: a configuration
    // that does not carry the ones the policy holds now judges no batch, rather
    // than rejecting it for good.
    if current_policy.settings != namespace_settings(config) {
        return Err(WriterError::NamespaceSettingsFixed);
    }
    let (authorization, mut others): (Vec<_>, Vec<_>) = envelopes
        .into_iter()
        .partition(|e| e.kind.is_authorization());
    let mut envelopes = Vec::new();
    outcome.rejected.clone_from(&head.rejected_envelope_ids);
    let rewinding = accept_envelopes(
        config,
        &head,
        &current_policy,
        &markers,
        authorization,
        &mut envelopes,
        outcome,
    )
    .await?;
    let rejected = &mut outcome.rejected;
    reject_rewound(config, &head, &rewinding, &mut envelopes, rejected).await?;
    let accepted: Vec<_> = envelopes.iter().collect();
    let known = taken.open_rejections.iter().chain(&*rejected);
    let blocked = blocked_sources(&open_rejections(known, &accepted), &current_policy);
    // Content that is held back is not judged: none of it is refused past one
    // that waits.
    others.retain(|e| e.kind != SyncKind::Content || !blocked.contains(&e.source_id));
    let judged: Vec<_> = others
        .iter()
        .map(|e| {
            let key = (e.source_id.clone(), e.kind);
            (key, e.sequence, e.envelope_id.clone())
        })
        .collect();
    accept_envelopes(
        config,
        &head,
        &current_policy,
        &markers,
        others,
        &mut envelopes,
        outcome,
    )
    .await?;
    let rejected = &mut outcome.rejected;
    // Before the first content a permissions envelope has no rows to be checked
    // against: it waits, and none of its grants is prepared, while the rest of
    // the commit (its rejections, identity and policy) is published.
    if head.content.is_none() && !envelopes.iter().any(crate::commit::publishes) {
        envelopes.retain(|e| e.kind != SyncKind::Permissions);
    }
    stage(stage_timings, "envelopes", preparation_start);
    // What the head was, before the grants of these envelopes were prepared.
    let unchanged = head.clone();
    let identity_changed = configures
        && refresh_identity(
            config,
            lease,
            store.as_ref(),
            &root,
            &mut head,
            &current_policy,
            &envelopes,
        )
        .await?;
    let (policy_changed, acl_changed) = match configures {
        true => {
            refresh_policy(
                config,
                store.as_ref(),
                &root,
                &mut head,
                &current_policy,
                &envelopes,
            )
            .await?
        }
        false => (false, false),
    };
    let data_start = std::time::Instant::now();
    let mut work = native::ContentWork::open(config, lease, &head, acl_changed).await?;
    if envelopes.is_empty()
        && work.lineage.transactions.is_empty()
        && on_chains(rejected) == head.rejected_envelope_ids
        && (!policy_changed || head.content.is_none())
    {
        // An idle namespace publishes nothing.
        if identity_changed || policy_changed {
            head.updated_at = fyrr_core::clock::now();
            lease.publish(head.clone()).await?;
        }
        return Ok(head.content.map_or(0, |p| p.lance_version));
    }
    let sequence = head.content.as_ref().map_or(Ok(1), |p| {
        p.sequence
            .checked_add(1)
            .ok_or(WriterError::PublicationSequenceOverflow)
    })?;
    let groups = content_groups(&envelopes);
    let non_content: Vec<_> = envelopes
        .iter()
        .filter(|e| !matches!(e.payload, EnvelopePayload::Content(_)))
        .collect();
    work.apply_groups(&non_content, groups, sequence, rejected)
        .await?;
    // An envelope refused while it was applied is rejected, never applied.
    let mut applied = envelopes
        .iter()
        .filter(|e| !rejected.contains(&e.envelope_id))
        .collect();
    work.apply_non_content(
        &mut head,
        &current_policy,
        &markers,
        non_content,
        &mut applied,
        rejected,
        sequence,
    )
    .await?;
    stage(stage_timings, "data_commit", data_start);
    let native::ContentWork {
        dataset,
        mut lineage,
        acl_changed,
        written,
        ..
    } = work;
    let verified = match &dataset {
        Some(dataset) => {
            verify_content(
                config, dataset, &head, &envelopes, rejected, sequence, &written,
            )
            .await?
        }
        None => None,
    };
    let (Some(mut dataset), Some(counted)) = (dataset, verified) else {
        // What is accepted waits, but never behind a rejected one of its chain:
        // it is rejected with it, and read again.
        let mut newest = BTreeMap::new();
        for (key, sequence, _) in judged.iter().filter(|(.., id)| rejected.contains(id)) {
            let newest = newest.entry(key).or_insert(*sequence);
            *newest = (*newest).max(*sequence);
        }
        for envelope in &envelopes {
            let key = (envelope.source_id.clone(), envelope.kind);
            if newest.get(&key).is_some_and(|n| *n > envelope.sequence) {
                let reason = "chain_rewind_required";
                crate::apply::reject(config, envelope, reason, rejected).await?;
            }
        }
        // No content publishes, only the rejections. A permissions envelope
        // has no rows to be checked against before the first content: it
        // waits, and its container grants are not published without them.
        let mut head = if envelopes.iter().any(|e| e.kind == SyncKind::Permissions) {
            unchanged
        } else {
            head
        };
        head.rejected_envelope_ids = open_rejections(&*rejected, &[]);
        head.updated_at = fyrr_core::clock::now();
        lease.publish(head).await?;
        return Ok(0);
    };
    outcome.applied = counted;
    rejected.sort();
    build_indexes(
        config,
        lease,
        &mut dataset,
        &mut lineage,
        head.content.is_none(),
        previous_manifest.as_ref(),
        stage_timings,
    )
    .await?;
    head.rejected_envelope_ids = on_chains(rejected);
    let publication_start = std::time::Instant::now();
    let version = publish(
        config,
        lease,
        &dataset,
        head,
        lineage,
        &applied,
        acl_changed,
        false,
        None,
        read_by.as_ref().zip(previous_manifest.as_ref()),
    )
    .await?
    .1
    .lance_version;
    stage(stage_timings, "publication", publication_start);
    Ok(version)
}

/// Those of `ids` that a publication records: a write of the API is on no chain.
fn on_chains(ids: &[String]) -> Vec<String> {
    let recorded = ids.iter().filter(|id| chain_position(id).is_some());
    recorded.cloned().collect()
}

/// When an authorization envelope (permissions or members) of a source is
/// rejected, every envelope of that source and kind and of no newer rejection
/// generation that no publication resolved is rejected in the same one: those outside the group and those accepted in it,
/// held back with the content or not. A replacement then starts where the oldest
/// of them did, never after one that is lost, and a read is never applied
/// without one of its parts. `envelopes` are those of this pass, which lose what
/// is rejected.
async fn reject_rewound(
    config: &Config,
    head: &ServingHead,
    rewinding: &BTreeMap<(String, SyncKind), u32>,
    envelopes: &mut Vec<PreparedEnvelope>,
    rejected: &mut Vec<String>,
) -> Result<()> {
    if rewinding.is_empty() {
        return Ok(());
    }
    for waiting in pending(config, head).await? {
        if rewound(rewinding, &waiting) {
            crate::apply::reject(config, &waiting, "authorization_rewind_required", rejected)
                .await?;
        }
    }
    envelopes.retain(|e| !rejected.contains(&e.envelope_id));
    Ok(())
}

/// Whether `envelope` belongs to a read that a rejection of its source and kind
/// rewinds: a replacement, of a newer rejection generation, is spared.
fn rewound(rewinding: &BTreeMap<(String, SyncKind), u32>, envelope: &PreparedEnvelope) -> bool {
    rewinding
        .get(&(envelope.source_id.clone(), envelope.kind))
        .is_some_and(|generation| envelope.rejection_generation <= *generation)
}

/// The newest rejection generation of each source and kind with an open
/// rejection: an authorization envelope of no newer generation was prepared on a
/// rewound cursor.
#[derive(Debug)]
pub(super) struct RejectionFences {
    by_kind: BTreeMap<(String, SyncKind), u32>,
}
impl RejectionFences {
    pub(super) fn new(open: &[String]) -> Self {
        let mut by_kind = BTreeMap::<_, u32>::new();
        for at in open.iter().filter_map(|id| chain_position(id)) {
            let fence = by_kind.entry((at.source_id.to_owned(), at.kind));
            let fence = fence.or_default();
            *fence = (*fence).max(at.rejection_generation);
        }
        Self { by_kind }
    }
    pub(super) fn refusal(&self, envelope: &PreparedEnvelope) -> Option<&'static str> {
        let fence = self
            .by_kind
            .get(&(envelope.source_id.clone(), envelope.kind))?;
        (envelope.kind.is_authorization() && envelope.rejection_generation <= *fence)
            .then_some("authorization_rewind_required")
    }
}

fn content_groups(envelopes: &[PreparedEnvelope]) -> Vec<Vec<&PreparedEnvelope>> {
    // Batch disjoint keys, but flush before any key repeats. Revisions may cycle
    // A->B->A; only envelope order determines which physical rows survive.
    let mut groups: Vec<Vec<&PreparedEnvelope>> = Vec::with_capacity(1);
    let mut group = Vec::new();
    let mut keys = BTreeSet::new();
    for envelope in envelopes {
        let EnvelopePayload::Content(payload) = &envelope.payload else {
            continue;
        };
        if payload
            .documents
            .iter()
            .any(|d| keys.contains(&(envelope.source_id.clone(), d.root_id.clone())))
        {
            groups.push(std::mem::take(&mut group));
            keys.clear();
        }
        keys.extend(
            payload
                .documents
                .iter()
                .map(|d| (envelope.source_id.clone(), d.root_id.clone())),
        );
        group.push(envelope);
    }
    groups.push(group);
    groups
}

async fn verify_content(
    config: &Config,
    dataset: &Dataset,
    head: &ServingHead,
    envelopes: &[PreparedEnvelope],
    rejected: &mut Vec<String>,
    sequence: u64,
    written: &crate::apply::Written,
) -> Result<Option<BTreeMap<String, crate::apply::Applied>>> {
    let mut verification = Ok(BTreeMap::new());
    // A first publication of the API is applied like a later one.
    let bulk = head.content.is_none() && config.namespace.settings.write_api.is_none();
    if bulk {
        for envelope in envelopes {
            if matches!(envelope.payload, EnvelopePayload::Content(_)) {
                verification = crate::apply::verified_staged(config, dataset, envelope, true)
                    .await
                    .map(|_| BTreeMap::new());
                if verification.is_err() {
                    break;
                }
            }
        }
    }
    if verification.is_ok() {
        verification = crate::apply::verify_publication(
            config, dataset, envelopes, sequence, rejected, written,
        )
        .await;
    }
    if let Err(reason) = verification {
        // Storage that failed a read judges no envelope: the commit is tried again.
        if !bulk || reason == WriterError::StorageUnavailable {
            return Err(reason);
        }
        // A failed genesis bulk is still invisible. Reject and rewind its source
        // inputs under the head CAS; the next first bulk overwrites the orphan.
        for envelope in envelopes {
            if matches!(envelope.payload, EnvelopePayload::Content(_)) {
                crate::apply::reject(config, envelope, reason.as_str(), rejected).await?;
            }
        }
        return Ok(None);
    }
    verification.map(Some)
}

/// Why the commit refuses `envelope`, judged on its own: none when it is
/// accepted. Writes nothing.
async fn refusal(
    config: &Config,
    head: &ServingHead,
    current_policy: &PolicyArtifact,
    markers: &RejectionFences,
    envelope: &PreparedEnvelope,
) -> Result<Option<&'static str>> {
    // A retired source's commits are fenced.
    Ok(
        if current_policy
            .retired_sources
            .contains_key(&envelope.source_id)
        {
            Some(WriterError::SourceRetired.as_str())
        } else if current_policy.settings.namespace.write_api.is_some()
            != (envelope.source_id == fyrr_core::connector::API_SOURCE_ID)
        {
            // A namespace takes documents from its connectors or from the API,
            // as it was created; the policy under the lease decides.
            Some(if current_policy.settings.namespace.write_api.is_some() {
                "namespace_takes_api"
            } else {
                "namespace_takes_connectors"
            })
        } else if let Some(reason) = markers.refusal(envelope) {
            Some(reason)
        } else if (fyrr_core::clock::now() - envelope.created_at)
            .to_std()
            .is_ok_and(|age| age > MAX_ENVELOPE_AGE)
        {
            Some("envelope_expired")
        } else {
            // A permission envelope is weighed by its own roots and bytes, which
            // its worker bounded, from the first publication on.
            let (work, bytes) = envelope_work(config, envelope)?;
            let over = (head.content.is_some() || envelope.kind == SyncKind::Permissions)
                && (work > fyrr_reader::storage::group_max_rows()
                    || bytes > config.writer.commit.group_max_bytes.as_u64());
            if over {
                Some("envelope_bounds_exceeded")
            } else if let EnvelopePayload::Content(p) = &envelope.payload {
                if p.embedding != identity(&config.embedding) || p.chunk_profile != chunk_identity()
                {
                    Some("envelope_profile_mismatch")
                } else {
                    crate::apply::verify_files(config, envelope, p, false)
                        .await
                        .err()
                        .map(WriterError::as_str)
                }
            } else {
                None
            }
        },
    )
}

/// The part before `envelope` of its listing or members snapshot, the link
/// before it of its chain: none for a first part and for every other kind.
pub(crate) fn part_before(envelope: &PreparedEnvelope) -> Option<&String> {
    match &envelope.payload {
        EnvelopePayload::Reconcile(p) if p.part > 0 => envelope.previous.as_ref(),
        EnvelopePayload::Members(p) if p.part > 0 => envelope.previous.as_ref(),
        _ => None,
    }
}

/// Whether a listing of `waiting`, newer than the listing `envelope` of its
/// source, replaces it: one that is complete, whole and not refused. The listings
/// of a source are taken in sequence order, so every part of a newer one waits.
async fn superseded(
    config: &Config,
    head: &ServingHead,
    current_policy: &PolicyArtifact,
    markers: &RejectionFences,
    envelope: &PreparedEnvelope,
    waiting: &[PreparedEnvelope],
) -> Result<bool> {
    for last in waiting
        .iter()
        .filter(|e| e.source_id == envelope.source_id && e.sequence > envelope.sequence)
    {
        let EnvelopePayload::Reconcile(listing) = &last.payload else {
            continue;
        };
        if !listing.complete {
            continue;
        }
        // Every part, back to the first, is there and not refused.
        let (mut at, mut part) = (listing.part, Some(last));
        while let Some(e) = part
            && refusal(config, head, current_policy, markers, e)
                .await?
                .is_none()
        {
            if at == 0 {
                return Ok(true);
            }
            at -= 1;
            part = waiting.iter().find(|before| {
                e.previous.as_ref() == Some(&before.envelope_id)
                    && crate::apply::part_of(before, at, last).is_some()
            });
        }
    }
    Ok(false)
}

/// Judges `envelopes`: each goes into `accepted`, or is rejected or unread in
/// `outcome`. Returns the sources and authorization kinds with an envelope
/// rejected in this pass, with the newest rejection generation rejected.
async fn accept_envelopes(
    config: &Config,
    head: &ServingHead,
    current_policy: &PolicyArtifact,
    markers: &RejectionFences,
    envelopes: Vec<PreparedEnvelope>,
    accepted: &mut Vec<PreparedEnvelope>,
    outcome: &mut Outcome,
) -> Result<BTreeMap<(String, SyncKind), u32>> {
    let Outcome {
        rejected, unread, ..
    } = outcome;
    let mut rewinding = BTreeMap::new();
    // The listing parts after one that a publication applied.
    let mut begun = BTreeSet::new();
    let taken = taken(config, head).await?;
    for envelope in envelopes {
        let before = part_before(&envelope).filter(|_| !envelope.kind.is_authorization());
        // Before one that is not taken is the watermark: refused, it is open.
        let refused = |id: &String| taken.open_rejections.contains(id) || rejected.contains(id);
        if before.is_some_and(|id| taken.contains(id) || begun.contains(id)) {
            begun.insert(envelope.envelope_id.clone());
        }
        // An authorization envelope that follows a rejected one of its source
        // and kind was prepared on the cursor the rejected one moved, or is a
        // later part of its read: it is rejected and read again. So is a listing
        // part that follows a rejected one, also one that lands later.
        let reason = if rewound(&rewinding, &envelope) {
            Some("authorization_rewind_required")
        } else if before.is_some_and(refused) {
            Some("listing_rewind_required")
        } else {
            // The age and the bounds of a listing are judged until a publication
            // applied a part of it: a begun one is finished.
            refusal(config, head, current_policy, markers, &envelope)
                .await?
                .filter(|reason| {
                    !matches!(*reason, "envelope_expired" | "envelope_bounds_exceeded")
                        || !begun.contains(&envelope.envelope_id)
                })
        };
        if reason == Some(WriterError::StorageUnavailable.as_str())
            && envelope.source_id == fyrr_core::connector::API_SOURCE_ID
        {
            unread.push(envelope.envelope_id);
            continue;
        }
        if let Some(reason) = reason {
            crate::apply::reject(config, &envelope, reason, rejected).await?;
            // A listing is rejected whole: so are its parts before this one.
            let mut before = before.cloned();
            while let Some(at) = accepted
                .iter()
                .position(|e: &PreparedEnvelope| Some(&e.envelope_id) == before.as_ref())
            {
                let part = accepted.remove(at);
                crate::apply::reject(config, &part, "listing_rewind_required", rejected).await?;
                before = part_before(&part).cloned();
            }
            if envelope.kind.is_authorization() {
                let generation = rewinding
                    .entry((envelope.source_id.clone(), envelope.kind))
                    .or_insert(envelope.rejection_generation);
                *generation = (*generation).max(envelope.rejection_generation);
            }
        } else {
            accepted.push(envelope);
        }
    }
    Ok(rewinding)
}

/// The identity and policy, by namespace incarnation, from which this process
/// last built an identity that changed nothing. With no envelope that adds an
/// input, a build from the same pointers gives the same identity again.
/// The namespace incarnation, the identity and policy pointers, and the digest of
/// the configuration an identity build reads.
type Unchanged = (
    (String, String),
    GenerationPointer,
    GenerationPointer,
    String,
);
static UNCHANGED: std::sync::Mutex<Vec<Unchanged>> = std::sync::Mutex::new(Vec::new());
const UNCHANGED_MAX: usize = 16;

/// What an identity build of `head` under `config` is remembered by: the
/// pointers, and the configuration it reads with a digest of each secret that
/// shapes what it writes (the hashing and encryption keys and the API keys'
/// secrets), never the secret itself: a changed reader grant, source or key
/// builds again.
fn unchanged_key(
    config: &Config,
    head: &ServingHead,
    env: &dyn fyrr_core::config::Environment,
) -> Result<Unchanged> {
    let secret = |reference: Option<&fyrr_core::config::SecretRef>| {
        reference
            .and_then(|reference| reference.resolve(env).ok())
            .map(|secret| digest(secret.expose().as_bytes()))
            .unwrap_or_default()
    };
    let identity = &config.identity;
    let secrets = [
        secret(identity.hashing_key.as_ref()),
        secret(identity.encryption_key.as_ref()),
    ]
    .into_iter()
    .chain(identity.api_keys.iter().map(|key| secret(Some(&key.key))))
    .collect::<Vec<_>>();
    let read = serde_json::to_vec(&(identity, &config.sources, secrets))
        .map_err(|_| WriterError::ConfigurationInvalid)?;
    Ok((
        (namespace_location(config)?, head.incarnation.clone()),
        head.identity.clone(),
        head.policy.clone(),
        digest(&read),
    ))
}

/// Whether `envelopes` leave the inputs of the identity as they are: no members
/// snapshot and no container grants.
fn keeps_inputs(envelopes: &[PreparedEnvelope]) -> bool {
    envelopes.iter().all(|envelope| match &envelope.payload {
        EnvelopePayload::Members(_) => false,
        EnvelopePayload::Permissions(p) => p.container_grants.is_empty(),
        _ => true,
    })
}

/// The identity the configuration and the inputs give, and whether the head
/// must point at a new generation of it. `epoch` is that of the lease under which
/// the objects of `envelopes` are written.
async fn next_identity(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &ServingHead,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
    epoch: u64,
) -> Result<(std::sync::Arc<IdentityArtifact>, bool)> {
    let current_identity: std::sync::Arc<IdentityArtifact> =
        fyrr_reader::storage::artifact(config, store, root, &head.incarnation, &head.identity)
            .await?;
    let built = unchanged_key(config, head, &fyrr_core::config::ProcessEnvironment)?;
    let unchanged = || {
        UNCHANGED
            .lock()
            .map_err(|_| WriterError::RuntimeUnavailable)
    };
    if keeps_inputs(envelopes) && unchanged()?.contains(&built) {
        return Ok((current_identity, false));
    }
    let identity_generation = head
        .identity
        .generation
        .checked_add(1)
        .ok_or(WriterError::IdentityGenerationOverflow)?;
    let configured = configured_identity(config, identity_generation)?;
    let mut next_identity = crate::membership::build(
        config,
        crate::membership::inputs(&current_identity)?,
        policy,
        envelopes,
        configured,
        epoch,
        None,
    )
    .await?;
    let identity_changed = next_identity.principals != current_identity.principals
        || next_identity.tokens != current_identity.tokens
        || next_identity.subjects != current_identity.subjects;
    if !identity_changed {
        next_identity.generation = head.identity.generation;
    }
    let pointer_changed = identity_changed || next_identity.inputs != current_identity.inputs;
    if !pointer_changed && keeps_inputs(envelopes) {
        let mut unchanged = unchanged()?;
        unchanged.retain(|held| held.0 != built.0);
        if unchanged.len() >= UNCHANGED_MAX {
            unchanged.remove(0);
        }
        unchanged.push(built);
    }
    Ok((std::sync::Arc::new(next_identity), pointer_changed))
}

async fn refresh_identity(
    config: &Config,
    lease: &LeaseGuard,
    store: &dyn ObjectStore,
    root: &Path,
    head: &mut ServingHead,
    policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
) -> Result<bool> {
    let (next_identity, pointer_changed) = next_identity(
        config,
        store,
        root,
        head,
        policy,
        envelopes,
        lease.holder().epoch,
    )
    .await?;
    if pointer_changed {
        head.identity = crate::prepare::put_generation(
            store,
            root,
            "identity",
            next_identity.generation,
            next_identity.as_ref(),
        )
        .await?;
    }
    Ok(pointer_changed)
}

/// The configured policy, when it differs from the one published.
fn configured_policy(
    config: &Config,
    current_policy: &PolicyArtifact,
) -> Result<Option<PolicyArtifact>> {
    let source_grants = fixed_grants(config)?;
    if current_policy.fixed_grants == source_grants {
        return Ok(None);
    }
    let mut policy = current_policy.clone();
    policy.fixed_grants = source_grants;
    Ok(Some(policy))
}

async fn refresh_policy(
    config: &Config,
    store: &dyn ObjectStore,
    root: &Path,
    head: &mut ServingHead,
    current_policy: &PolicyArtifact,
    envelopes: &[PreparedEnvelope],
) -> Result<(bool, bool)> {
    let acl_changed = envelopes
        .iter()
        .any(|e| matches!(&e.payload,EnvelopePayload::Permissions(p) if !p.documents.is_empty()));
    let policy_changed = if let Some(mut policy) = configured_policy(config, current_policy)? {
        policy.generation = head
            .policy
            .generation
            .checked_add(1)
            .ok_or(WriterError::PolicyGenerationOverflow)?;
        head.policy =
            crate::prepare::put_generation(store, root, "policy", policy.generation, &policy)
                .await?;
        true
    } else {
        false
    };
    Ok((policy_changed, acl_changed))
}

/// Whether a tick has nothing to commit, found by reads alone: no envelope
/// waits, no source was purged, and the policy, the identity, the dataset
/// and its indexes need nothing from the writer. `commit_one` takes these
/// decisions again under the lease, so a stale answer costs a lease, not
/// correctness.
pub(crate) async fn idle(
    config: &Config,
    head: &ServingHead,
    policy: &PolicyArtifact,
    read: &mut crate::commit::Read,
    pins: Option<&crate::commit::Pins>,
) -> Result<bool> {
    let (store, root) = namespace_store(config)?;
    // No lease, and no envelope to write an object of.
    let (identity, identity_changed) =
        next_identity(config, store.as_ref(), &root, head, policy, &[], 0).await?;
    if identity_changed
        || !crate::envelopes::purged_envelopes(config, policy)
            .await?
            .is_empty()
        || !waits(
            config,
            head,
            policy,
            crate::membership::inputs(&identity)?,
            &pending_of(config, head, Some(policy), read, false).await?,
        )
        .await?
        || configured_policy(config, policy)?.is_some()
    {
        return Ok(false);
    }
    Ok(!native::interrupted_after(config, head, pins)
        .await?
        .unwrap_or(false))
}

/// Whether `pending` changes nothing a commit would publish: it is only content
/// that a commit holds back and does not judge, of sources with a rejected
/// authorization read that no published one replaced; or, before the first
/// content, also permissions, members and listing envelopes and content that
/// publishes nothing, none of them to be rejected. Permissions and listings wait
/// for rows to be checked against; a members snapshot and content that publishes
/// nothing have no manifest to be recorded as applied in, so they stay pending,
/// the snapshot once its identity `inputs` are published.
async fn waits(
    config: &Config,
    head: &ServingHead,
    policy: &PolicyArtifact,
    inputs: &[IdentityInput],
    pending: &[PreparedEnvelope],
) -> Result<bool> {
    if pending.is_empty() {
        return Ok(true);
    }
    let published = head.content.is_some();
    if published && pending.iter().any(|e| e.kind != SyncKind::Content) {
        return Ok(false);
    }
    let taken = taken(config, head).await?;
    let reads: Vec<_> = pending.iter().collect();
    let blocked = blocked_sources(&open_rejections(&taken.open_rejections, &reads), policy);
    if published {
        return Ok(pending.iter().all(|e| blocked.contains(&e.source_id)));
    }
    if pending
        .iter()
        .any(|e| crate::commit::publishes(e) && !blocked.contains(&e.source_id))
    {
        return Ok(false);
    }
    // The newest complete snapshot of each source is the one its input holds.
    let mut snapshots = BTreeMap::new();
    for e in pending {
        if matches!(&e.payload, EnvelopePayload::Members(p) if p.last)
            && snapshots
                .get(&e.source_id)
                .is_none_or(|n: &&PreparedEnvelope| n.sequence < e.sequence)
        {
            snapshots.insert(&e.source_id, e);
        }
    }
    if snapshots.values().any(|e| {
        !inputs.iter().any(|i| {
            i.kind == IdentityInputKind::Source && i.id == e.source_id && i.read_at == e.created_at
        })
    }) {
        return Ok(false);
    }
    let fences = RejectionFences::new(&taken.open_rejections);
    // Content that is blocked here is none of the judgments below: a commit
    // leaves it as it is.
    for envelope in pending
        .iter()
        .filter(|e| e.kind != SyncKind::Content || !blocked.contains(&e.source_id))
    {
        if refusal(config, head, policy, &fences, envelope)
            .await?
            .is_some()
        {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Vectors per partition that k-means trains on, in the first build and in the maintenance step
/// that trains a larger model (`vector_index_params`). At 4,096 partitions, Lance's 256 trained
/// for 229-277 s and 128 for 132-287 s of a 300 s step on a loaded host (#319); 64 trains on
/// 262,144 vectors.
pub(crate) const VECTOR_SAMPLE_RATE: usize = 64;

pub(crate) fn vector_index_params(
    rows: usize,
    rq_bits: u8,
    partition_rows: u32,
    metric: fyrr_core::config::DenseMetric,
) -> VectorIndexParams {
    VectorIndexParams::with_ivf_rq_params(
        fyrr_reader::embedding::distance_type(metric),
        IvfBuildParams {
            // At most Lance's ceiling of 4,096, the most a maintenance step trains: a first
            // build of more rows than that many partitions hold has larger partitions.
            num_partitions: Some(rows.div_ceil(partition_rows as usize).clamp(
                1,
                lance_index::vector::ivf::builder::recommended_num_partitions(usize::MAX, 1),
            )),
            target_partition_size: Some(partition_rows as usize),
            sample_rate: VECTOR_SAMPLE_RATE,
            ..Default::default()
        },
        RQBuildParams::new(rq_bits),
    )
}

#[allow(clippy::print_stderr)]
async fn build_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
    first: bool,
    previous_manifest: Option<&ContentManifest>,
    stage_timings: bool,
) -> Result<()> {
    if !first {
        crate::maintenance::encode_uncovered(config, lease, dataset, lineage).await?;
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.optimize_indices(&OptimizeOptions::append()),
            WriterError::IndexBuildFailed,
        )
        .await?;
        record_transaction(dataset, lineage, before).await?;
    }
    let fts_changed = previous_manifest.is_none_or(|m| {
        let (built, wanted) = (&m.settings.namespace, &config.namespace.settings);
        built.analyzer != wanted.analyzer || built.fts_positions != wanted.fts_positions
    });
    let count = if first {
        dataset.count_rows(None).await?
    } else {
        0
    };
    if first {
        // Boxed: the build's future is already at the compiler's depth limit.
        Box::pin(add_attribute_columns(config, lease, dataset, lineage)).await?;
    }
    let vector = vector_index_params(
        count,
        config.namespace.settings.dense_rq_bits,
        config.namespace.settings.dense_partition_rows,
        config.namespace.settings.dense_metric,
    );
    let scalar = ScalarIndexParams::default();
    let fts = fts_params(config)?;
    for &(column, name, kind) in INDEXES {
        if (name == "fts_idx" && !fts_changed) || (name != "fts_idx" && !first) {
            continue;
        }
        let params: &dyn lance_index::IndexParams = match name {
            "vector_idx" => &vector,
            "fts_idx" => &fts,
            _ => &scalar,
        };
        let start = std::time::Instant::now();
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.create_index(&[column], kind, Some(name.into()), params, true),
            WriterError::IndexBuildFailed,
        )
        .await
        .inspect_err(|_error| {
            if stage_timings {
                eprintln!("writer_stage stage={name} status=failed");
            }
        })?;
        record_transaction(dataset, lineage, before).await?;
        stage(stage_timings, name, start);
    }
    // Boxed for the same reason.
    Box::pin(build_vector_indexes(config, lease, dataset, lineage)).await?;
    if first {
        // Boxed for the same reason.
        Box::pin(build_attribute_indexes(
            config,
            lease,
            dataset,
            lineage,
            &AttributeIndexes::new(),
        ))
        .await?;
    }
    Ok(())
}

/// Builds the vector index of each named vector attribute that has none and
/// whose column holds a vector. An attribute that no row has a vector for yet
/// has no index, and a search of it scans: the next commit that brings one
/// builds it, and `optimize_indices` indexes every later row.
async fn build_vector_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
) -> Result<()> {
    if config.namespace.settings.vectors.is_empty() {
        return Ok(());
    }
    let present: BTreeSet<_> = dataset
        .load_indices()
        .await?
        .iter()
        .map(|index| index.name.clone())
        .collect();
    for name in config.namespace.settings.vectors.keys() {
        let index = fyrr_core::attributes::vector_index_name(name);
        if present.contains(&index) {
            continue;
        }
        let rows = dataset
            // Backticks make the name a column whatever it spells (`null`, `order`).
            .count_rows(Some(format!("`{name}` IS NOT NULL")))
            .await?;
        if rows == 0 {
            continue;
        }
        // shortcut: a multi-vector attribute sizes its partitions by the rows
        // that hold vectors, not by the vectors, so it has fewer partitions than
        // its vectors would fill (Lance caps them by the vectors it counts);
        // size them by the vectors if a search of such a column proves slow.
        let params = vector_index_params(
            rows,
            config.namespace.settings.dense_rq_bits,
            config.namespace.settings.dense_partition_rows,
            config.namespace.settings.dense_metric,
        );
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.create_index(
                &[name.as_str()],
                IndexType::Vector,
                Some(index),
                &params,
                true,
            ),
            WriterError::IndexBuildFailed,
        )
        .await?;
        record_transaction(dataset, lineage, before).await?;
    }
    Ok(())
}

/// Builds the indexes the attributes are to have that the table does not have
/// yet: all of them in a first publication, the ones switched on since in
/// maintenance. A full-text index that `built` (the options its manifest
/// records) shows built with another analyzer is built again: the table keeps
/// the old index until this work is published, and a reader serves that
/// publication's version, so the old one serves meanwhile. Until an index is
/// built, a filter on its attribute is a scan. Returns the attributes whose
/// full-text index is built again.
pub(crate) async fn build_attribute_indexes(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
    built: &AttributeIndexes,
) -> Result<Vec<String>> {
    let present: BTreeSet<_> = dataset
        .load_indices()
        .await?
        .iter()
        .map(|index| index.name.clone())
        .collect();
    let stale: BTreeSet<_> =
        stale_analyzers(&config.namespace.settings.attribute_indexes, built).collect();
    let scalar = ScalarIndexParams::default();
    let mut rebuilt = Vec::new();
    for (column, name, kind) in fyrr_reader::search::attribute_indexes(
        &config.namespace.settings.attributes,
        &config.namespace.settings.attribute_indexes,
    ) {
        let again = kind == IndexType::Inverted && stale.contains(column.as_str());
        if present.contains(&name) && !again {
            continue;
        }
        let mut fts;
        let params: &dyn lance_index::IndexParams = if kind == IndexType::Inverted {
            // Without an analyzer of its own the index takes the namespace's
            // settings, but not its positions: a phrase reads `searchable_text` only.
            fts = match config
                .namespace
                .settings
                .attribute_indexes
                .get(&column)
                .and_then(|options| options.analyzer.as_ref())
            {
                Some(analyzer) => with_workers(config, fyrr_reader::analyzer_params(analyzer)?),
                None => fts_params(config)?.with_position(false),
            };
            // A string array has one document per element: a match never spans two.
            if matches!(
                config.namespace.settings.attributes.get(&column),
                Some(AttributeType::Array(_))
            ) {
                fts = fts.document_granularity(DocumentGranularity::ListElement);
            }
            &fts
        } else {
            &scalar
        };
        let before = dataset.version().version;
        native_step(
            lease,
            dataset.create_index(&[column.as_str()], kind, Some(name), params, true),
            WriterError::IndexBuildFailed,
        )
        .await?;
        record_transaction(dataset, lineage, before).await?;
        if again {
            rebuilt.push(column);
        }
    }
    Ok(rebuilt)
}

/// Adds a nullable column for each declared attribute. Lance records it in the
/// table's metadata: no data file is written, and rows read as null until a
/// value is written.
pub(crate) async fn add_attribute_columns(
    config: &Config,
    lease: &LeaseGuard,
    dataset: &mut Dataset,
    lineage: &mut CommitLineage,
) -> Result<()> {
    // A namespace written through the API created them with its table.
    let fields: Vec<_> = config
        .namespace
        .settings
        .attributes
        .iter()
        .filter(|(name, _)| dataset.schema().field(name).is_none())
        .map(|(name, kind)| arrow_schema::Field::new(name, kind.arrow_type(), true))
        .collect();
    if fields.is_empty() {
        return Ok(());
    }
    let before = dataset.version().version;
    native_step(
        lease,
        dataset.add_columns(
            NewColumnTransform::AllNulls(Arc::new(arrow_schema::Schema::new(fields))),
            None,
            None,
        ),
        WriterError::IndexBuildFailed,
    )
    .await?;
    record_transaction(dataset, lineage, before).await
}

/// Parameters of the full-text index. They leave the partition size to Lance,
/// which uses one size for builds and index merges.
fn fts_params(config: &Config) -> Result<lance_index::scalar::InvertedIndexParams> {
    Ok(with_workers(
        config,
        fyrr_reader::fts_params(&config.namespace)?,
    ))
}

fn with_workers(
    config: &Config,
    fts: lance_index::scalar::InvertedIndexParams,
) -> lance_index::scalar::InvertedIndexParams {
    match config.writer.threads {
        Some(threads) => fts.num_workers(crate::threads::pools(threads).fts_workers),
        None => fts,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::Array;
    use arrow_array::types::{Float16Type, Float32Type};
    use arrow_array::{ArrayRef, FixedSizeListArray, RecordBatch, RecordBatchIterator};
    use arrow_schema::{Field, Schema};
    use fyrr_core::config::{DenseElement, DenseMetric};

    const DIM: i32 = 32;
    const ROWS: usize = 600;

    async fn index_stats(tag: &str, rq_bits: u8, partition_rows: u32) -> serde_json::Value {
        index_stats_of(
            tag,
            rq_bits,
            partition_rows,
            DenseMetric::Cosine,
            DenseElement::F16,
        )
        .await
    }

    async fn index_stats_of(
        tag: &str,
        rq_bits: u8,
        partition_rows: u32,
        metric: DenseMetric,
        element: DenseElement,
    ) -> serde_json::Value {
        let number = |row: usize, d: usize| ((row * 7 + d * 3) % 17) as f32 - 8.0;
        let vectors: ArrayRef = match element {
            DenseElement::F16 => Arc::new(FixedSizeListArray::from_iter_primitive::<
                Float16Type,
                _,
                _,
            >(
                (0..ROWS).map(|row| {
                    Some((0..DIM as usize).map(move |d| Some(half::f16::from_f32(number(row, d)))))
                }),
                DIM,
            )),
            DenseElement::F32 => Arc::new(FixedSizeListArray::from_iter_primitive::<
                Float32Type,
                _,
                _,
            >(
                (0..ROWS).map(|row| Some((0..DIM as usize).map(move |d| Some(number(row, d))))),
                DIM,
            )),
        };
        let schema = Arc::new(Schema::new(vec![Field::new(
            "vector",
            vectors.data_type().clone(),
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![vectors]).unwrap();
        let root = crate::repo()
            .join("target/lance-pin")
            .join(format!("{tag}-{}", std::process::id()));
        let mut dataset = Dataset::write(
            RecordBatchIterator::new(vec![Ok(batch)], schema),
            root.to_str().unwrap(),
            None,
        )
        .await
        .unwrap();
        dataset
            .create_index(
                &["vector"],
                IndexType::Vector,
                Some("vector_idx".into()),
                &vector_index_params(ROWS, rq_bits, partition_rows, metric),
                true,
            )
            .await
            .unwrap();
        let stats =
            serde_json::from_str(&dataset.index_statistics("vector_idx").await.unwrap()).unwrap();
        std::fs::remove_dir_all(root).unwrap();
        stats
    }

    #[tokio::test]
    async fn vector_index_uses_the_configured_rabitq_bits() {
        for bits in [1u8, 3] {
            let stats = index_stats(&format!("rq-bits-{bits}"), bits, 550).await;
            assert_eq!(
                stats["indices"][0]["sub_index"]["num_bits"], bits,
                "{stats}"
            );
        }
    }

    /// Every metric builds an IVF_RQ index over both element types in the
    /// pinned Lance, and the index records the metric it was built with.
    #[tokio::test]
    async fn vector_index_uses_the_configured_metric_on_both_element_types() {
        for (metric, name) in [
            (DenseMetric::Cosine, "cosine"),
            (DenseMetric::SquaredL2, "l2"),
            (DenseMetric::Dot, "dot"),
        ] {
            for element in [DenseElement::F16, DenseElement::F32] {
                let stats = index_stats_of(
                    &format!("metric-{name}-{element:?}"),
                    1,
                    550,
                    metric,
                    element,
                )
                .await;
                assert_eq!(stats["indices"][0]["metric_type"], name, "{stats}");
            }
        }
    }

    #[tokio::test]
    async fn vector_index_uses_the_configured_partition_rows() {
        for (partition_rows, partitions) in [(550u32, 2), (100, 6), (64, 10)] {
            let stats = index_stats(
                &format!("partition-rows-{partition_rows}"),
                1,
                partition_rows,
            )
            .await;
            assert_eq!(stats["indices"][0]["num_partitions"], partitions, "{stats}");
        }
    }

    /// A first publication of connectors whose check cannot read the table rejects
    /// none of its envelopes: the commit fails, and the next one passes.
    #[tokio::test]
    async fn a_read_that_fails_in_the_check_of_a_first_publication_rejects_nothing() {
        let (config, root) = crate::lease::tests::local_config("verify-read");
        let head = crate::lease::tests::put_head(&config).await;
        assert!(head.content.is_none() && config.namespace.settings.write_api.is_none());
        // The table holds a row of another document than the one deleted.
        let row = crate::apply::marker_row(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
            "docs",
            "other",
            &crate::apply::DocumentState::default(),
        )
        .unwrap();
        let table = root.join("verify-read.lance");
        let schema = row.schema();
        let rows = RecordBatchIterator::new([Ok(row)], schema);
        let dataset = Dataset::write(rows, table.to_str().unwrap(), None)
            .await
            .unwrap();
        let mut envelope = crate::commit::direct::tests::envelope(&config);
        envelope.source_id = "docs".into();
        let envelopes = [envelope];
        let written = crate::apply::Written::default();
        let verify = async |rejected: &mut Vec<String>| {
            let verified =
                verify_content(&config, &dataset, &head, &envelopes, rejected, 1, &written).await;
            verified.map(|verified| verified.is_some())
        };
        let data = std::fs::read_dir(table.join("data"))
            .unwrap()
            .map(|file| file.unwrap().path())
            .collect::<Vec<_>>();
        // Storage refuses their reads for now; a file that is gone is another thing.
        use std::os::unix::fs::PermissionsExt;
        let mode = |mode| {
            for file in &data {
                std::fs::set_permissions(file, std::fs::Permissions::from_mode(mode)).unwrap();
            }
        };
        mode(0o000);
        if std::fs::File::open(&data[0]).is_ok() {
            // Root reads them anyway: nothing to refuse.
            mode(0o644);
            return;
        }
        let mut rejected = Vec::new();
        let refused = verify(&mut rejected).await;
        mode(0o644);
        assert_eq!(refused, Err(WriterError::StorageUnavailable));
        assert!(rejected.is_empty(), "{rejected:?}");
        assert_eq!(verify(&mut rejected).await, Ok(true));
        assert!(rejected.is_empty() && !root.join("namespaces/verify-read/rejections").exists());
        std::fs::remove_dir_all(root).unwrap();
    }

    /// A first publication of connectors whose staged rows storage fails to give
    /// rejects none of its envelopes: the commit fails, and is tried again.
    #[tokio::test]
    async fn a_staged_read_that_fails_in_a_first_publication_rejects_nothing() {
        let (config, root) = crate::lease::tests::local_config("staged-read");
        let head = crate::lease::tests::put_head(&config).await;
        assert!(head.content.is_none() && config.namespace.settings.write_api.is_none());
        let (dimensions, element) = (
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
        );
        // A row of `root` as staged by its source `docs`, of revision `rev-0`.
        let row = |root: &str| {
            let state = crate::apply::DocumentState {
                revision: Some("rev-0".into()),
                ..Default::default()
            };
            let row = crate::apply::marker_row(dimensions, element, "docs", root, &state).unwrap();
            let mut columns = row.columns().to_vec();
            for (name, value) in [("source_id", "docs"), ("searchable_text", "text")] {
                let at = row.schema().index_of(name).unwrap();
                columns[at] = Arc::new(arrow_array::StringArray::from(vec![value]));
            }
            let at = row.schema().index_of("vector").unwrap();
            let ones = vec![1.0f32; dimensions as usize];
            columns[at] =
                crate::prepare::vector_column(element, dimensions, [&ones[..]].into_iter());
            RecordBatch::try_new(row.schema(), columns).unwrap()
        };
        let uri = fyrr_reader::storage::dataset_uri(&config);
        let params = lance::dataset::WriteParams {
            store_params: Some(store_params(&config).unwrap()),
            ..Default::default()
        };
        let table = row("other");
        let schema = table.schema();
        Dataset::write(
            RecordBatchIterator::new([Ok(table)], schema.clone()),
            &uri,
            Some(params.clone()),
        )
        .await
        .unwrap();
        let fragment = lance::dataset::fragment::write::FragmentCreateBuilder::new(&uri)
            .write_params(&params)
            .write(RecordBatchIterator::new([Ok(row("d"))], schema), None)
            .await
            .unwrap();
        let paths: Vec<_> = (fragment.files.iter())
            .map(|file| format!("data/{}", file.path))
            .collect();
        let (store, ns) = namespace_store(&config).unwrap();
        let (files, digest) = crate::prepare::bind_files(store.as_ref(), &ns, &paths)
            .await
            .unwrap();
        let mut envelope = crate::commit::direct::tests::envelope(&config);
        envelope.source_id = "docs".into();
        if let EnvelopePayload::Content(payload) = &mut envelope.payload {
            payload.documents[0].intent = DocumentIntent::Replace;
            payload.documents[0].records = 1;
            payload.fragments = vec![PreparedFragment {
                rows: 1,
                files,
                lance_fragment: serde_json::to_value(&fragment).unwrap(),
                digest,
            }];
        }
        let dataset = Dataset::open(&uri).await.unwrap();
        // Storage refuses the staged file's read for now.
        use std::os::unix::fs::PermissionsExt;
        let file = root
            .join("namespaces/staged-read/dataset.lance")
            .join(&paths[0]);
        let mode = |mode| std::fs::set_permissions(&file, std::fs::Permissions::from_mode(mode));
        mode(0o000).unwrap();
        if std::fs::File::open(&file).is_ok() {
            // Root reads it anyway: nothing to refuse.
            mode(0o644).unwrap();
            return;
        }
        let envelopes = [envelope];
        let mut rejected = Vec::new();
        let written = crate::apply::Written::default();
        let verified = verify_content(
            &config,
            &dataset,
            &head,
            &envelopes,
            &mut rejected,
            1,
            &written,
        )
        .await;
        mode(0o644).unwrap();
        assert_eq!(verified.err(), Some(WriterError::StorageUnavailable));
        assert!(rejected.is_empty(), "{rejected:?}");
        assert!(!root.join("namespaces/staged-read/rejections").exists());
        // Read again, the rows are those staged.
        let staged = crate::apply::verified_staged(&config, &dataset, &envelopes[0], true);
        assert_eq!(staged.await.map(|rows| rows.num_rows()).ok(), Some(1));
        std::fs::remove_dir_all(root).unwrap();
    }

    /// An identity is not built past its last generation.
    #[tokio::test]
    async fn an_identity_at_its_last_generation_is_not_built_again() {
        let (config, root) = crate::lease::tests::created("identity-limit").await;
        let (store, namespace) = namespace_store(&config).unwrap();
        let mut head = fyrr_reader::storage::optional_head(&config)
            .await
            .unwrap()
            .unwrap();
        let policy = rewritable_policy(&config, store.as_ref(), &namespace, &head)
            .await
            .unwrap();
        // A members read changes the inputs: the identity is built again.
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/members.json");
        let members: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        head.identity.generation = u64::MAX;
        let next = next_identity(
            &config,
            store.as_ref(),
            &namespace,
            &head,
            &policy,
            std::slice::from_ref(&members),
            1,
        )
        .await;
        assert_eq!(next.err(), Some(WriterError::IdentityGenerationOverflow));
        std::fs::remove_dir_all(root).unwrap();
    }
}

#[cfg(test)]
mod fences_tests {
    use super::*;

    /// An identity build is remembered with the configuration it read and
    /// the secrets that shape it: a reader grant taken from the configuration,
    /// a changed source or a changed key builds again.
    #[test]
    fn an_unchanged_identity_is_remembered_with_its_configuration() {
        use fyrr_core::config::SecretRef;
        let (config, _) = crate::lease::tests::local_config("unchanged-key");
        let path = crate::repo().join("fixtures/contracts/serving-head/head.json");
        let head: ServingHead = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        let env = |name: &str| Some(format!("value-of-{name}"));
        let mut granted = config.clone();
        granted.identity.stdio_user = Some("me".into());
        granted.identity.stdio_readers = vec!["usr:me".into()];
        granted.identity.hashing_key = Some(SecretRef {
            env: "HASHING".into(),
        });
        granted.identity.encryption_key = Some(SecretRef {
            env: "ENCRYPTION".into(),
        });
        let key = unchanged_key(&granted, &head, &env).unwrap();
        assert_eq!(key, unchanged_key(&granted, &head, &env).unwrap());
        let mut revoked = granted.clone();
        revoked.identity.stdio_readers.clear();
        assert_ne!(key, unchanged_key(&revoked, &head, &env).unwrap());
        // Only the sources differ.
        let mut sourced = granted.clone();
        sourced.sources = fyrr_core::config::parse(
            "[namespace]\nname='unchanged-key'\n[storage]\nuri='s3://bucket/unchanged'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             [[sources]]\nid='docs'\ntype='test'\npermissions='sync'\nreaders=['grp:eng']\n",
        )
        .unwrap()
        .config
        .sources;
        assert!(!sourced.sources.is_empty());
        assert_ne!(key, unchanged_key(&sourced, &head, &env).unwrap());
        // The same variables, other values.
        for rotated in ["HASHING", "ENCRYPTION"] {
            let other = |name: &str| {
                Some(if name == rotated {
                    "rotated".to_owned()
                } else {
                    format!("value-of-{name}")
                })
            };
            assert_ne!(
                key,
                unchanged_key(&granted, &head, &other).unwrap(),
                "{rotated}"
            );
        }
        // The values are digested, never kept.
        assert!(!format!("{key:?}").contains("value-of-"));
    }

    /// Only a members snapshot or container grants change the inputs of the
    /// identity; a build is skipped for any other envelope.
    #[test]
    fn only_members_and_container_grants_change_the_identity_inputs() {
        let mut grants = envelope("permissions");
        let EnvelopePayload::Permissions(payload) = &mut grants.payload else {
            panic!("a permissions envelope");
        };
        let granted = !payload.container_grants.is_empty();
        let mut bare = grants.clone();
        if let EnvelopePayload::Permissions(payload) = &mut bare.payload {
            payload.container_grants.clear();
        }
        assert!(keeps_inputs(&[]));
        assert!(keeps_inputs(&[
            envelope("content"),
            envelope("reconcile"),
            bare.clone()
        ]));
        assert!(!keeps_inputs(&[envelope("content"), envelope("members")]));
        assert!(granted, "the fixture has container grants");
        assert!(!keeps_inputs(&[bare, grants]));
    }

    fn envelope(kind: &str) -> PreparedEnvelope {
        let path = crate::repo().join(format!("fixtures/contracts/prepared-envelope/{kind}.json"));
        let mut envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        envelope.source_id = "source".into();
        envelope
    }

    #[test]
    fn acceptance_fences_preserve_kind_and_generation_boundaries() {
        for (kind, generation, expected) in [
            ("content", 0, None),
            ("permissions", 3, Some("authorization_rewind_required")),
            ("permissions", 4, None),
            ("members", 3, Some("authorization_rewind_required")),
            ("reconcile", 0, None),
        ] {
            let mut envelope = envelope(kind);
            envelope.rejection_generation = generation;
            let rejected = |source| {
                let id = fyrr_core::envelope::envelope_id;
                [id("acme", source, envelope.kind, 1, 3, None)]
            };
            let fences = RejectionFences::new(&rejected("source"));
            assert_eq!(fences.refusal(&envelope), expected, "{kind}/{generation}");
            let unrelated = RejectionFences::new(&rejected("other"));
            assert_eq!(unrelated.refusal(&envelope), None);
        }
    }
}
