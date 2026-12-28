//! What a commit accepts of the envelopes it reads, and whether a tick has
//! nothing to commit.

use super::{Outcome, native};
use crate::commit::namespace::{configured_policy, next_identity};
use crate::commit::{
    Link, Waiting, blocked_sources, envelope_work, open_rejections, pending, pending_of, taken,
};
use crate::envelopes::StatusLink;
use crate::prepare::chunk_identity;
use crate::{Result, WriterError};
use chrono::{DateTime, Utc};
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::{EnvelopePayload, PreparedEnvelope, chain_position};
use fyrr_core::identity::{IdentityInput, IdentityInputKind};
use fyrr_core::limits::MAX_ENVELOPE_AGE;
use fyrr_core::publication::{PolicyArtifact, ServingHead};
use fyrr_storage::namespace_store;
use lance::Dataset;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// The source and kind, the sequence and the ID of an envelope judged after the
/// authorization envelopes.
pub(super) type Judged = ((String, SyncKind), u64, String);

/// Judges `envelopes`, the authorization envelopes first, against the rejections
/// that are `open`: returns those it accepts, and the envelopes judged after the
/// authorization ones. The rest are rejected or unread in `outcome`.
pub(super) async fn judge(
    config: &Config,
    head: &ServingHead,
    current_policy: &PolicyArtifact,
    markers: &RejectionFences,
    open: &[String],
    envelopes: Vec<PreparedEnvelope>,
    outcome: &mut Outcome,
) -> Result<(Vec<PreparedEnvelope>, Vec<Judged>)> {
    let (authorization, mut others): (Vec<_>, Vec<_>) = envelopes
        .into_iter()
        .partition(|e| e.kind.is_authorization());
    let mut envelopes = Vec::new();
    outcome.rejected.clone_from(&head.rejected_envelope_ids);
    let rewinding = accept_envelopes(
        config,
        head,
        current_policy,
        markers,
        authorization,
        &mut envelopes,
        outcome,
    )
    .await?;
    let rejected = &mut outcome.rejected;
    reject_rewound(config, head, &rewinding, &mut envelopes, rejected).await?;
    let accepted: Vec<_> = envelopes.iter().collect();
    let known = open.iter().chain(&*rejected);
    let blocked = blocked_sources(&open_rejections(known, &accepted), current_policy);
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
        head,
        current_policy,
        markers,
        others,
        &mut envelopes,
        outcome,
    )
    .await?;
    // Before the first content a permissions envelope has no rows to be checked
    // against: it waits, and none of its grants is prepared, while the rest of
    // the commit (its rejections, identity and policy) is published.
    if head.content.is_none() && !envelopes.iter().any(crate::commit::publishes) {
        envelopes.retain(|e| e.kind != SyncKind::Permissions);
    }
    Ok((envelopes, judged))
}

/// Those of `ids` that a publication records: a write of the API is on no chain.
pub(super) fn on_chains(ids: &[String]) -> Vec<String> {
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
    pub(super) fn refusal(&self, envelope: &impl Waiting) -> Option<&'static str> {
        let fence = self
            .by_kind
            .get(&(envelope.source_id().to_owned(), envelope.kind()))?;
        (envelope.kind().is_authorization() && envelope.rejection_generation() <= *fence)
            .then_some("authorization_rewind_required")
    }
}

pub(super) fn content_groups<'a>(
    envelopes: &[&'a PreparedEnvelope],
) -> Vec<Vec<&'a PreparedEnvelope>> {
    // Batch disjoint keys, but flush before any key repeats. Revisions may cycle
    // A->B->A; only envelope order determines which physical rows survive.
    let mut groups: Vec<Vec<&PreparedEnvelope>> = Vec::with_capacity(1);
    let mut group = Vec::new();
    let mut keys = BTreeSet::new();
    for &envelope in envelopes {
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

pub(super) async fn verify_content(
    config: &Config,
    dataset: &Dataset,
    head: &ServingHead,
    envelopes: &[PreparedEnvelope],
    rejected: &mut Vec<String>,
    sequence: u64,
    written: &crate::apply::Written,
) -> Result<Option<crate::apply::Verified>> {
    let mut verification = Ok(crate::apply::Verified::default());
    // A first publication of the API is applied like a later one.
    let bulk = head.content.is_none() && !envelopes.iter().any(crate::apply::api_content);
    if bulk {
        for envelope in envelopes {
            if matches!(envelope.payload, EnvelopePayload::Content(_)) {
                verification = crate::apply::verified_staged(config, dataset, envelope, true)
                    .await
                    .map(|_| crate::apply::Verified::default());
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
        if !bulk || reason.is_storage_unavailable() {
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
pub(super) async fn refusal(
    config: &Config,
    head: &ServingHead,
    current_policy: &PolicyArtifact,
    markers: &RejectionFences,
    envelope: &PreparedEnvelope,
) -> Result<Option<&'static str>> {
    if let Some(reason) = header_refusal(config, current_policy, markers, envelope) {
        return Ok(Some(reason));
    }
    if let Some(reason) = body_refusal(config, head.content.is_some(), envelope)? {
        return Ok(Some(reason));
    }
    let EnvelopePayload::Content(p) = &envelope.payload else {
        return Ok(None);
    };
    Ok(if head.content.is_some() {
        // Once content is published, `apply::verify_deferred` binds the
        // staged files by digest right before scanning them; here
        // only fragment metadata is judged so each file is fetched
        // and hashed once per commit.
        crate::apply::check_fragments(p)
            .err()
            .map(WriterError::as_str)
    } else {
        crate::apply::verify_files(config, envelope, p, false)
            .await
            .err()
            .map(WriterError::as_str)
    })
}

/// What [`refusal`] judges first, without the body.
fn header_refusal(
    config: &Config,
    current_policy: &PolicyArtifact,
    markers: &RejectionFences,
    envelope: &impl Waiting,
) -> Option<&'static str> {
    let namespace = &current_policy.settings.namespace;
    let api = envelope.source_id() == fyrr_core::connector::API_SOURCE_ID;
    // A retired source's commits are fenced.
    if current_policy
        .retired_sources
        .contains_key(envelope.source_id())
    {
        Some(WriterError::SourceRetired.as_str())
    } else if api && namespace.write_api.is_none() {
        Some("namespace_takes_connectors")
    } else if !api && !namespace.has_connector_columns() {
        Some("namespace_takes_api")
    } else if !api
        && namespace.write_api.is_some()
        && !config
            .sources
            .iter()
            .any(|source| source.id == envelope.source_id())
    {
        Some(WriterError::SourceInvalid.as_str())
    } else if let Some(reason) = markers.refusal(envelope) {
        Some(reason)
    } else {
        (fyrr_core::clock::now() - envelope.created_at())
            .to_std()
            .is_ok_and(|age| age > MAX_ENVELOPE_AGE)
            .then_some("envelope_expired")
    }
}

/// What [`refusal`] judges of the body, before any staged file of content.
fn body_refusal(
    config: &Config,
    published: bool,
    envelope: &PreparedEnvelope,
) -> Result<Option<&'static str>> {
    // A permission envelope is weighed by its own roots and bytes, which
    // its worker bounded, from the first publication on.
    let (work, bytes) = envelope_work(config, envelope)?;
    let over = (published || envelope.kind == SyncKind::Permissions)
        && (work > fyrr_storage::group_max_rows()
            || bytes > config.writer.commit.group_max_bytes.as_u64());
    Ok(if over {
        Some("envelope_bounds_exceeded")
    } else {
        match &envelope.payload {
            EnvelopePayload::Content(p) => (p.embedding != config.embedding.identity()
                || p.chunk_profile != chunk_identity())
            .then_some("envelope_profile_mismatch"),
            EnvelopePayload::Permissions(p) => {
                let mut seen = BTreeSet::new();
                p.documents
                    .iter()
                    .any(|d| !seen.insert(d.root_id.as_str()))
                    .then_some(WriterError::EnvelopeInvalid.as_str())
            }
            _ => None,
        }
    })
}

/// What [`idle`] keeps of a waiting envelope: what [`waits`] reads, and no body.
struct IdleLink<const FIRST: bool> {
    link: StatusLink,
    sequence: u64,
    rejection_generation: u32,
    created_at: DateTime<Utc>,
    complete_read: bool,
    publishes: bool,
    /// The last part of a members snapshot.
    snapshot: bool,
    /// [`body_refusal`] before the first content. Content that publishes nothing has
    /// no staged file to judge beyond it.
    body: Result<Option<&'static str>>,
}

impl<const FIRST: bool> Link for IdleLink<FIRST> {
    fn read(config: &Config, envelope: Arc<PreparedEnvelope>) -> Self {
        let publishes = crate::commit::publishes(&envelope);
        Self {
            link: StatusLink::from(envelope.as_ref()),
            sequence: envelope.sequence,
            rejection_generation: envelope.rejection_generation,
            created_at: envelope.created_at,
            complete_read: crate::apply::complete_read(&envelope),
            publishes,
            snapshot: matches!(&envelope.payload, EnvelopePayload::Members(p) if p.last),
            // One that publishes is never judged by `waits`.
            body: if !FIRST || publishes {
                Ok(None)
            } else {
                body_refusal(config, false, &envelope)
            },
        }
    }
    fn id(&self) -> &str {
        self.link.id()
    }
    fn source_id(&self) -> &str {
        self.link.source_id()
    }
    fn kind(&self) -> SyncKind {
        self.link.kind()
    }
    fn previous(&self) -> Option<&String> {
        self.link.previous()
    }
    fn lease_generation(&self) -> u64 {
        self.link.lease_generation()
    }
}

impl<const FIRST: bool> Waiting for IdleLink<FIRST> {
    fn sequence(&self) -> u64 {
        self.sequence
    }
    fn rejection_generation(&self) -> u32 {
        self.rejection_generation
    }
    fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }
    fn complete_read(&self) -> bool {
        self.complete_read
    }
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
pub(super) async fn superseded(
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
    {
        return Ok(false);
    }
    let inputs = crate::membership::inputs(&identity)?;
    let waiting = if head.content.is_none() {
        waits::<true>(config, head, policy, inputs, read).await?
    } else {
        waits::<false>(config, head, policy, inputs, read).await?
    };
    if !waiting || configured_policy(config, policy, &BTreeMap::new())?.is_some() {
        return Ok(false);
    }
    Ok(!native::interrupted_after(config, head, pins)
        .await?
        .unwrap_or(false))
}

/// Whether the pending log changes nothing a commit would publish: it is only content
/// that a commit holds back and does not judge, of sources with a rejected
/// authorization read that no published one replaced; or, before the first
/// content, also permissions, members and listing envelopes and content that
/// publishes nothing, none of them to be rejected. Permissions and listings wait
/// for rows to be checked against; a members snapshot and content that publishes
/// nothing have no manifest to be recorded as applied in, so they stay pending,
/// the snapshot once its identity `inputs` are published.
async fn waits<const FIRST: bool>(
    config: &Config,
    head: &ServingHead,
    policy: &PolicyArtifact,
    inputs: &[IdentityInput],
    read: &mut crate::commit::Read,
) -> Result<bool> {
    let pending = &pending_of::<IdleLink<FIRST>>(config, head, Some(policy), read, false).await?;
    if pending.is_empty() {
        return Ok(true);
    }
    if !FIRST && pending.iter().any(|e| e.kind() != SyncKind::Content) {
        return Ok(false);
    }
    let taken = taken(config, head).await?;
    let reads: Vec<_> = pending.iter().collect();
    let blocked = blocked_sources(&open_rejections(&taken.open_rejections, &reads), policy);
    if !FIRST {
        return Ok(pending.iter().all(|e| blocked.contains(e.source_id())));
    }
    if pending
        .iter()
        .any(|e| e.publishes && !blocked.contains(e.source_id()))
    {
        return Ok(false);
    }
    // The newest complete snapshot of each source is the one its input holds.
    let mut snapshots = BTreeMap::new();
    for e in pending {
        if e.snapshot
            && snapshots
                .get(e.source_id())
                .is_none_or(|n: &&IdleLink<FIRST>| n.sequence < e.sequence)
        {
            snapshots.insert(e.source_id(), e);
        }
    }
    if snapshots.values().any(|e| {
        !inputs.iter().any(|i| {
            i.kind == IdentityInputKind::Source
                && i.id == e.source_id()
                && i.read_at == e.created_at
        })
    }) {
        return Ok(false);
    }
    let fences = RejectionFences::new(&taken.open_rejections);
    // Content that is blocked here is none of the judgments below: a commit
    // leaves it as it is.
    for envelope in pending
        .iter()
        .filter(|e| e.kind() != SyncKind::Content || !blocked.contains(e.source_id()))
    {
        if header_refusal(config, policy, &fences, envelope).is_some() || envelope.body?.is_some() {
            return Ok(false);
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::prepare::put_immutable;
    use fyrr_core::connector::LastEnvelope;
    use fyrr_core::envelope::leased_envelope_id;
    use fyrr_core::write_contract;
    use object_store::ObjectStoreExt;

    #[test]
    fn the_published_columns_decide_which_sources_can_commit() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='acme'\n[storage]\nuri='file:///unused'\n[namespace.write_api]\n\
             [[sources]]\nid='docs'\ntype='test'\npermissions='sync'",
        )
        .unwrap()
        .config;
        let mut policy: PolicyArtifact = fyrr_core::parse_contract(include_bytes!(
            "../../../../../fixtures/contracts/policy-artifact/valid.json"
        ))
        .unwrap();
        let mut envelope = crate::commit::direct::tests::envelope(&config);
        let fences = RejectionFences::new(&[]);
        let check = |policy: &PolicyArtifact, envelope: &PreparedEnvelope| {
            header_refusal(&config, policy, &fences, envelope)
        };
        policy.settings.namespace.write_api = None;
        assert_eq!(
            check(&policy, &envelope),
            Some("namespace_takes_connectors")
        );
        policy.settings = config.namespace_settings();
        assert_eq!(check(&policy, &envelope), None);
        envelope.source_id = "docs".into();
        assert_eq!(check(&policy, &envelope), None);
        envelope.source_id = "other".into();
        assert_eq!(check(&policy, &envelope), Some("source_invalid"));
        policy.settings.namespace.attributes.clear();
        assert_eq!(check(&policy, &envelope), Some("namespace_takes_api"));
    }

    /// A stored `PermissionsPayload` with duplicate `root_id` entries is
    /// rejected with `envelope_invalid` during `commit_until_stopped` (writing
    /// a rejection marker and rewinding the authorization chain) instead of
    /// stalling every subsequent commit, and a later valid group publishes.
    #[tokio::test]
    async fn duplicate_root_id_permissions_envelope_is_rejected_without_stalling_commit() {
        let (config, root) = crate::lease::tests::created("accept-dup-perms").await;
        let (store, ns) = namespace_store(&config).unwrap();

        let mut initial = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        // Seed a real first publication via `commit_until_stopped` so later
        // permissions envelopes run against a live table (without
        // `accept::refusal`, `apply::permissions` aborts the commit with
        // `EnvelopeInvalid` and stalls all subsequent commits).
        let mut seed = crate::commit::direct::tests::envelope(&config);
        seed.source_id = "docs".into();
        seed.sequence = 1;
        seed.lease_generation = 1;
        seed.envelope_id = leased_envelope_id(
            &seed.namespace,
            &seed.source_id,
            seed.kind,
            seed.sequence,
            seed.rejection_generation,
            None,
            seed.lease_generation,
        );
        put_immutable(
            store.as_ref(),
            &ns.clone()
                .join("envelopes")
                .join(format!("{}.json", seed.envelope_id)),
            &seed,
        )
        .await
        .unwrap();
        let mut content_cursor = crate::prepare::initial_cursor(&config, "docs", SyncKind::Content);
        content_cursor.sequence = 1;
        content_cursor.last = Some(LastEnvelope {
            sequence: 1,
            id: seed.envelope_id.clone(),
        });
        store
            .put(
                &crate::sync_lease::cursor_path(&ns, "docs", SyncKind::Content),
                write_contract(&content_cursor).into(),
            )
            .await
            .unwrap();
        let (seeded, _) = crate::commit::commit_until_stopped(&config, false, None, None)
            .await
            .unwrap();
        assert!(seeded.envelope_ids.contains(&seed.envelope_id));

        let make_perms = |sequence: u64,
                          rejection_generation: u32,
                          previous: Option<String>,
                          dup: bool|
         -> PreparedEnvelope {
            let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
            let mut env: PreparedEnvelope =
                fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
            env.namespace.clone_from(&config.namespace.name);
            env.source_id = "docs".into();
            env.sequence = sequence;
            env.rejection_generation = rejection_generation;
            env.lease_generation = 1;
            env.previous = previous;
            env.cursor.start = None;
            env.created_at = fyrr_core::clock::now();
            if let EnvelopePayload::Permissions(payload) = &mut env.payload {
                let doc = payload.documents[0].clone();
                if dup {
                    payload.documents = vec![doc.clone(), doc];
                } else {
                    payload.documents = vec![doc];
                }
            }
            env.envelope_id = leased_envelope_id(
                &env.namespace,
                &env.source_id,
                env.kind,
                env.sequence,
                env.rejection_generation,
                env.cursor.start.as_deref(),
                env.lease_generation,
            );
            env
        };

        let bad = make_perms(1, 0, None, true);
        put_immutable(
            store.as_ref(),
            &ns.clone()
                .join("envelopes")
                .join(format!("{}.json", bad.envelope_id)),
            &bad,
        )
        .await
        .unwrap();
        let mut cursor = crate::prepare::initial_cursor(&config, "docs", SyncKind::Permissions);
        cursor.sequence = 1;
        cursor.last = Some(LastEnvelope {
            sequence: 1,
            id: bad.envelope_id.clone(),
        });
        store
            .put(
                &crate::sync_lease::cursor_path(&ns, "docs", SyncKind::Permissions),
                write_contract(&cursor).into(),
            )
            .await
            .unwrap();

        // Before the first publication, permissions normally wait. A duplicate
        // root must still wake the committer after the idle check drops the body.
        initial.rejected_envelope_ids.push(seed.envelope_id.clone());
        let policy = crate::io::policy(&config, &initial).await.unwrap();
        assert!(
            !waits::<true>(&config, &initial, &policy, &[], &mut Default::default())
                .await
                .unwrap()
        );

        let (receipt, _) = crate::commit::commit_until_stopped(&config, false, None, None)
            .await
            .expect("duplicate root_id permissions envelope must be rejected, not stall commit");
        assert!(
            !receipt.envelope_ids.contains(&bad.envelope_id),
            "bad envelope must not be applied: {receipt:?}"
        );
        let after_bad = fyrr_storage::optional_head(&config).await.unwrap().unwrap();
        let after_bad_taken = taken(&config, &after_bad).await.unwrap();
        assert!(
            after_bad_taken.open_rejections.contains(&bad.envelope_id),
            "expected bad envelope recorded in open_rejections: {after_bad_taken:?}"
        );
        let marker: fyrr_core::envelope::RejectionMarker = fyrr_storage::read_contract(
            store.as_ref(),
            &ns.clone()
                .join("rejections")
                .join(format!("{}.json", bad.envelope_id)),
        )
        .await
        .unwrap();
        assert_eq!(marker.reason, WriterError::EnvelopeInvalid.as_str());

        // A valid replacement envelope at the next rejection generation now commits cleanly.
        let good = make_perms(2, 1, Some(bad.envelope_id.clone()), false);
        put_immutable(
            store.as_ref(),
            &ns.clone()
                .join("envelopes")
                .join(format!("{}.json", good.envelope_id)),
            &good,
        )
        .await
        .unwrap();
        cursor.sequence = 2;
        cursor.rejection_generation = 1;
        cursor.last = Some(LastEnvelope {
            sequence: 2,
            id: good.envelope_id.clone(),
        });
        store
            .put(
                &crate::sync_lease::cursor_path(&ns, "docs", SyncKind::Permissions),
                write_contract(&cursor).into(),
            )
            .await
            .unwrap();
        let (receipt2, _) = crate::commit::commit_until_stopped(&config, false, None, None)
            .await
            .expect("valid permissions envelope after rejection must commit");
        assert!(
            receipt2.envelope_ids.contains(&good.envelope_id),
            "expected valid replacement envelope applied: {receipt2:?}"
        );
        std::fs::remove_dir_all(root).ok();
    }
}
