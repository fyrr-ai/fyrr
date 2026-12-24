//! Which envelopes one commit takes, and the group that publishes them.

use super::{Link, Taken, Waiting, blocked_sources, group, open_rejections, publishes, taken};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::{DocumentIntent, EnvelopePayload, PreparedEnvelope, chain_position};
use fyrr_core::limits::{Json, MAX_ENVELOPE_AGE, MAX_PENDING_CONTENT_ENVELOPES, json_len};
use fyrr_core::publication::{PolicyArtifact, ServingHead};
use std::cmp::Reverse;
use std::collections::{BTreeSet, BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

#[cfg_attr(test, derive(Clone))]
enum Body {
    Ready(Arc<PreparedEnvelope>),
    Packed(Box<[u8]>),
}

impl Body {
    fn unpack(bytes: &[u8]) -> Result<PreparedEnvelope> {
        let raw = lz4_flex::decompress_size_prepended(bytes)
            .map_err(|_| WriterError::PublicationInvalid)?;
        fyrr_core::parse_contract(&raw).map_err(|_| WriterError::PublicationInvalid)
    }

    // Only units reached by the original selection loop need weighing.
    // Keep the decoded body for commit if this unit fits.
    fn for_weighing(&mut self) -> Result<&PreparedEnvelope> {
        if let Self::Packed(bytes) = self {
            *self = Self::Ready(Arc::new(Self::unpack(bytes)?));
        }
        let Self::Ready(e) = self else { unreachable!() };
        Ok(e)
    }

    fn into_owned(self) -> Result<PreparedEnvelope> {
        match self {
            Self::Ready(e) => Ok(Arc::unwrap_or_clone(e)),
            // Initial training and some authorization reads bypass weighing.
            Self::Packed(bytes) => Self::unpack(&bytes),
        }
    }
}

/// Fields needed before selection reaches this envelope's unit.
#[cfg_attr(test, derive(Clone))]
pub(crate) struct Candidate {
    envelope_id: String,
    source_id: String,
    kind: SyncKind,
    previous: Option<String>,
    lease_generation: u64,
    sequence: u64,
    rejection_generation: u32,
    /// The publication it was prepared against, 0 before the first.
    base: u64,
    created_at: chrono::DateTime<chrono::Utc>,
    complete: bool,
    part: bool,
    trains: bool,
    publishes: bool,
    body: Body,
}

impl Candidate {
    fn new(e: Arc<PreparedEnvelope>, raw: Option<&[u8]>) -> Self {
        Self {
            envelope_id: e.envelope_id.clone(),
            source_id: e.source_id.clone(),
            kind: e.kind,
            previous: e.previous.clone(),
            lease_generation: e.lease_generation,
            sequence: e.sequence,
            rejection_generation: e.rejection_generation,
            base: e.base_head.as_ref().map_or(0, |base| base.content_sequence),
            created_at: e.created_at,
            complete: crate::apply::complete_read(&e),
            part: group::part_before(&e).is_some(),
            trains: matches!(&e.payload, EnvelopePayload::Content(p) if !p.fragments.is_empty()),
            publishes: publishes(&e),
            // Pack the GET itself. Re-encoding rounds created_at to microseconds.
            body: if let Some(raw) = raw
                && raw.len() as u64 <= fyrr_core::limits::MAX_ENVELOPE_BYTES
                && let packed = lz4_flex::compress_prepend_size(raw)
                && packed.len() < raw.len()
            {
                Body::Packed(packed.into_boxed_slice())
            } else {
                Body::Ready(e)
            },
        }
    }

    fn part_before(&self) -> Option<&String> {
        self.previous.as_ref().filter(|_| self.part)
    }
}

impl Link for Candidate {
    fn read(_: &Config, e: Arc<PreparedEnvelope>) -> Self {
        Self::new(e, None)
    }
    fn uncached(_: &Config, e: Arc<PreparedEnvelope>, raw: &[u8]) -> Self {
        Self::new(e, Some(raw))
    }
    fn id(&self) -> &str {
        &self.envelope_id
    }
    fn source_id(&self) -> &str {
        &self.source_id
    }
    fn kind(&self) -> SyncKind {
        self.kind
    }
    fn previous(&self) -> Option<&String> {
        self.previous.as_ref()
    }
    fn lease_generation(&self) -> u64 {
        self.lease_generation
    }
}

impl Waiting for Candidate {
    fn sequence(&self) -> u64 {
        self.sequence
    }
    fn rejection_generation(&self) -> u32 {
        self.rejection_generation
    }
    fn created_at(&self) -> chrono::DateTime<chrono::Utc> {
        self.created_at
    }
    fn complete_read(&self) -> bool {
        self.complete
    }
}

pub(crate) async fn commit_group(
    config: &Config,
    pending: Vec<Candidate>,
    head: &ServingHead,
    policy: &PolicyArtifact,
) -> Result<Vec<PreparedEnvelope>> {
    let taken = taken(config, head).await?;
    select_group(config, pending, head, policy, &taken)
}

pub(crate) fn select_group(
    config: &Config,
    mut pending: Vec<Candidate>,
    head: &ServingHead,
    policy: &PolicyArtifact,
    taken: &Taken,
) -> Result<Vec<PreparedEnvelope>> {
    let published = &taken.open_rejections;
    // A replacement that is pending replaces a rejection for the order of its key.
    let reads: Vec<_> = pending.iter().collect();
    let unresolved = open_rejections(published, &reads);
    // Content waits for a publication that applies the replacement of a rejected
    // authorization read, as `commit_one` holds it back. A group holds one kind,
    // except before the first content, when the authorization waits in every group:
    // the replacement is committed with the content, or rejected and it waits again.
    let held_by = if head.content.is_none() {
        &unresolved
    } else {
        published
    };
    let blocked = blocked_sources(held_by, policy);
    pending.retain(|e| e.kind != SyncKind::Content || !blocked.contains(&e.source_id));
    // Rotate source order using the published sequence; no separate fairness state.
    let rotation = head.content.as_ref().map_or(0, |p| p.sequence);
    sort_for_selection(&mut pending, &unresolved, rotation);
    if head.content.is_some() {
        hold_ending_reads(config, policy, &mut pending);
        return select_from_sorted(config, pending, head);
    }
    // The empty namespace's first IVF training takes everything.
    // Without content to publish no manifest records an envelope as applied, so
    // all stay pending. They are judged at once, so that the newest members
    // snapshot is served, every rejection is recorded and a commit with nothing
    // else to do writes nothing.
    let trains = pending.iter().any(|e| e.trains);
    if trains || !pending.iter().any(|e| e.publishes) {
        return owned(pending);
    }
    // Content that only deletes is bounded: the authorization that waits and
    // content that publishes nothing never fill its group and are committed with
    // it, so that the group always takes an envelope that publishes. A listing
    // finds no rows to delete yet: it waits for the content.
    pending.retain(|e| e.kind != SyncKind::Reconcile);
    let (waiting, content): (Vec<_>, Vec<_>) =
        pending.into_iter().partition(|e| e.kind.is_authorization());
    let mut group = select_from_sorted(config, content, head)?;
    group.extend(owned(waiting)?);
    Ok(group)
}

/// Holds back the permissions reads of a source whose published reader list they end
/// ([`listed`](super::listed)) while content of it waits that was prepared no later: its
/// rows may state the readers of the time when the source was `fixed`, and the read that
/// ends the list replaces those only in what is committed before it.
fn hold_ending_reads(config: &Config, policy: &PolicyArtifact, pending: &mut Vec<Candidate>) {
    let mut oldest: HashMap<String, u64> = HashMap::new();
    for e in pending.iter() {
        if e.kind == SyncKind::Content && super::listed(config, policy, &e.source_id) {
            let base = oldest.entry(e.source_id.clone()).or_insert(e.base);
            *base = e.base.min(*base);
        }
    }
    pending.retain(|e| {
        e.kind != SyncKind::Permissions
            || oldest
                .get(&e.source_id)
                .is_none_or(|content| *content > e.base)
    });
}

fn owned(group: Vec<Candidate>) -> Result<Vec<PreparedEnvelope>> {
    group.into_iter().map(|e| e.body.into_owned()).collect()
}

/// Orders `pending` by priority, then by source, rotated by `rotation`, then by
/// sequence.
fn sort_for_selection(pending: &mut [Candidate], unresolved: &[String], rotation: u64) {
    let order: HashMap<String, usize> = pending
        .iter()
        .map(|e| e.source_id.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .enumerate()
        .map(|(i, s)| (s, i))
        .collect();
    let count = order.len().max(1);
    // Reject over-age authorization inputs first so their rejections become visible
    // before later reads of either kind. Valid authorization reads still precede content.
    // Source fairness applies after priority; valid sequences stay ordered within a kind.
    // Keep age priorities fixed while the sorter compares envelopes. Each source
    // and kind takes the priority of its oldest envelope, so sequence orders it,
    // and an older envelope keeps its place among the other keys.
    // `unresolved` holds one rejection generation of each source and kind.
    let rejected: HashMap<(&str, SyncKind), u32> = unresolved
        .iter()
        .filter_map(|id| chain_position(id))
        .map(|at| ((at.source_id, at.kind), at.rejection_generation))
        .collect();
    let now = fyrr_core::clock::now();
    let mut oldest: HashMap<(usize, SyncKind), (u64, u8)> = HashMap::new();
    for e in pending.iter() {
        let priority = if e.kind.is_authorization()
            && (now - e.created_at)
                .to_std()
                .is_ok_and(|age| age > MAX_ENVELOPE_AGE)
        {
            0
        } else if rejected
            .get(&(e.source_id.as_str(), e.kind))
            .is_some_and(|&generation| e.rejection_generation > generation)
        {
            1
        } else {
            match e.kind {
                SyncKind::Permissions => 2,
                SyncKind::Members => 3,
                SyncKind::Reconcile => 4,
                SyncKind::Content => 5,
            }
        };
        let first = oldest
            .entry((order[&e.source_id], e.kind))
            .or_insert((e.sequence, priority));
        if e.sequence < first.0 {
            *first = (e.sequence, priority);
        }
    }
    let shift = crate::narrow_usize(rotation) % count;
    pending.sort_by_cached_key(|e| {
        let src = order[&e.source_id];
        (
            oldest[&(src, e.kind)].1,
            (src + count - shift) % count,
            e.sequence,
        )
    });
}

enum SlotIndex {
    One(usize),
    Many(Vec<usize>),
}

impl SlotIndex {
    fn as_slice(&self) -> &[usize] {
        match self {
            Self::One(index) => std::slice::from_ref(index),
            Self::Many(indices) => indices,
        }
    }
}

fn take_slots(slots: &mut [Option<Candidate>], indices: &[usize], out: &mut Vec<Candidate>) {
    let start = out.len();
    out.extend(indices.iter().filter_map(|&idx| slots[idx].take()));
    out[start..].sort_by_key(|e| e.sequence);
}

/// The envelope of a slot that no group has taken yet.
fn untaken(slots: &[Option<Candidate>], idx: usize) -> &Candidate {
    slots[idx]
        .as_ref()
        .unwrap_or_else(|| unreachable!("slot {idx} is taken"))
}

/// Drops the taken slots at the front of `queue` and returns the first left.
fn first_untaken(queue: &mut VecDeque<usize>, slots: &[Option<Candidate>]) -> Option<usize> {
    while queue.front().is_some_and(|&i| slots[i].is_none()) {
        queue.pop_front();
    }
    queue.front().copied()
}

/// Selects one bounded commit group from `pending` (already sorted by priority,
/// rotated source order, and sequence) in O(N) amortized time without
/// re-partitioning `pending`.
fn select_from_sorted(
    config: &Config,
    pending: Vec<Candidate>,
    head: &ServingHead,
) -> Result<Vec<PreparedEnvelope>> {
    let n = pending.len();
    if n == 0 {
        return Ok(Vec::new());
    }
    let mut by_id: HashMap<String, SlotIndex> = HashMap::with_capacity(n);
    let mut by_part_before: HashMap<String, Vec<usize>> = HashMap::new();
    let mut perm_by_source: HashMap<String, VecDeque<usize>> = HashMap::new();
    for (idx, envelope) in pending.iter().enumerate() {
        match by_id.get_mut(&envelope.envelope_id) {
            None => {
                by_id.insert(envelope.envelope_id.clone(), SlotIndex::One(idx));
            }
            Some(SlotIndex::One(first)) => {
                let first = *first;
                by_id.insert(
                    envelope.envelope_id.clone(),
                    SlotIndex::Many(vec![first, idx]),
                );
            }
            Some(SlotIndex::Many(list)) => list.push(idx),
        }
        if let Some(before) = envelope.part_before() {
            by_part_before.entry(before.clone()).or_default().push(idx);
        }
        if envelope.kind == SyncKind::Permissions {
            perm_by_source
                .entry(envelope.source_id.clone())
                .or_default()
                .push_back(idx);
        }
    }
    let mut slots: Vec<Option<Candidate>> = pending.into_iter().map(Some).collect();
    let weighs = |e: &Candidate| head.content.is_some() || e.publishes;
    let mut group: Vec<Candidate> = Vec::new();
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut envelopes = 0u64;
    let mut head_idx = 0usize;
    let mut run_end = 0usize;
    let mut run_kind: Option<SyncKind> = None;
    let mut source_queues: HashMap<String, VecDeque<usize>> = HashMap::new();
    let mut queued: HashSet<String> = HashSet::new();
    let mut taken_in_round: HashSet<String> = HashSet::new();
    let mut round: BinaryHeap<Reverse<(usize, String)>> = BinaryHeap::new();
    let mut next_round: BinaryHeap<Reverse<(usize, String)>> = BinaryHeap::new();
    let mut unit_slots: Vec<usize> = Vec::new();

    // Select at most one envelope per source per round. A document stays whole.
    // A round takes only from the leading run of one kind: never an envelope
    // past one of another kind that goes before it.
    loop {
        while head_idx < n && slots[head_idx].is_none() {
            head_idx += 1;
        }
        if head_idx >= n {
            break;
        }
        let kind = untaken(&slots, head_idx).kind;
        if !group.is_empty() && kind != group[0].kind {
            break;
        }
        if run_kind != Some(kind) {
            source_queues.clear();
            queued.clear();
            taken_in_round.clear();
            round.clear();
            next_round.clear();
            run_kind = Some(kind);
            run_end = head_idx;
        }
        if run_end < head_idx {
            run_end = head_idx;
        }
        while run_end < n {
            let Some(envelope) = slots[run_end].as_ref() else {
                run_end += 1;
                continue;
            };
            if envelope.kind != kind {
                break;
            }
            let src = envelope.source_id.clone();
            source_queues
                .entry(src.clone())
                .or_default()
                .push_back(run_end);
            if queued.insert(src.clone()) {
                if taken_in_round.contains(&src) {
                    next_round.push(Reverse((run_end, src)));
                } else {
                    round.push(Reverse((run_end, src)));
                }
            }
            run_end += 1;
        }
        let picked = loop {
            if let Some(Reverse((idx, src))) = round.pop() {
                if slots[idx].is_some() {
                    break Some((idx, src));
                }
                let q = source_queues.entry(src.clone()).or_default();
                if let Some(next_idx) = first_untaken(q, &slots) {
                    round.push(Reverse((next_idx, src)));
                } else {
                    queued.remove(&src);
                }
            } else if !next_round.is_empty() {
                std::mem::swap(&mut round, &mut next_round);
                taken_in_round.clear();
            } else {
                break None;
            }
        };
        let Some((position, picked_src)) = picked else {
            continue;
        };
        // A permission read is published whole: its oldest unpublished read,
        // the parts and the envelope that ends it, is one unit of the group. The
        // parts of a listing or of a members snapshot that wait are judged
        // together the same way.
        unit_slots.clear();
        {
            let mut unit_ids: Vec<&str> = if kind == SyncKind::Permissions {
                let source = untaken(&slots, position).source_id.as_str();
                let mut ids = Vec::new();
                if let Some(perm_q) = perm_by_source.get_mut(source) {
                    first_untaken(perm_q, &slots);
                    for &idx in perm_q.iter() {
                        let Some(envelope) = slots[idx].as_ref() else {
                            continue;
                        };
                        ids.push(envelope.envelope_id.as_str());
                        if envelope.complete {
                            break;
                        }
                    }
                }
                ids
            } else {
                vec![untaken(&slots, position).envelope_id.as_str()]
            };
            if !by_part_before.is_empty() {
                let mut min_idx = 0usize;
                while let Some(&last_id) = unit_ids.last() {
                    let Some(candidates) = by_part_before.get(last_id) else {
                        break;
                    };
                    let start = candidates.partition_point(|&i| i < min_idx);
                    let Some(&next_idx) = candidates[start..].iter().find(|&&i| slots[i].is_some())
                    else {
                        break;
                    };
                    unit_ids.push(untaken(&slots, next_idx).envelope_id.as_str());
                    min_idx = next_idx + 1;
                }
            }
            unit_slots.extend(
                unit_ids
                    .iter()
                    .filter_map(|id| by_id.get(*id))
                    .flat_map(SlotIndex::as_slice)
                    .copied()
                    .filter(|&idx| slots[idx].is_some()),
            );
            unit_slots.sort_unstable();
            unit_slots.dedup();
        }
        let (mut next_rows, mut next_bytes, mut next_envelopes, mut over) =
            (0u64, 0u64, 0u64, false);
        for &idx in &unit_slots {
            let envelope = slots[idx]
                .as_mut()
                .unwrap_or_else(|| unreachable!("slot {idx} is taken"));
            if !weighs(envelope) {
                continue;
            }
            let (work, size) = envelope_work(config, envelope.body.for_weighing()?)?;
            over |= work > fyrr_storage::group_max_rows()
                || size > config.writer.commit.group_max_bytes.as_u64();
            next_rows = next_rows.saturating_add(work);
            next_bytes = next_bytes.saturating_add(size);
            next_envelopes += 1;
        }
        if over {
            // An envelope prepared under larger configured bounds is committed alone and
            // rejected (envelope_bounds_exceeded), with the rest of its read; its source
            // re-fetches it through the current bounded preparer. The group applies no
            // content; CAS publishes the rejection.
            if envelopes == 0 {
                take_slots(&mut slots, &unit_slots, &mut group);
            }
            break;
        }
        let fits = rows
            .checked_add(next_rows)
            .is_some_and(|n| n <= fyrr_storage::group_max_rows())
            && bytes
                .checked_add(next_bytes)
                .is_some_and(|n| n <= config.writer.commit.group_max_bytes.as_u64())
            && envelopes + next_envelopes <= MAX_PENDING_CONTENT_ENVELOPES;
        // A read over the bounds of a group, each of its envelopes within them,
        // is the group alone: each envelope is applied as its own step.
        if !fits && envelopes > 0 {
            break;
        }
        rows = rows.saturating_add(next_rows);
        bytes = bytes.saturating_add(next_bytes);
        envelopes += next_envelopes;
        take_slots(&mut slots, &unit_slots, &mut group);
        taken_in_round.insert(picked_src.clone());
        match source_queues
            .get_mut(&picked_src)
            .and_then(|q| first_untaken(q, &slots))
        {
            Some(next_idx) => next_round.push(Reverse((next_idx, picked_src))),
            None => {
                queued.remove(&picked_src);
            }
        }
        // A final listing can derive a full bounded group of deletes.
        if !fits || kind == SyncKind::Reconcile {
            break;
        }
    }
    drop(slots);
    owned(group)
}

pub(super) fn envelope_work(config: &Config, envelope: &PreparedEnvelope) -> Result<(u64, u64)> {
    Ok(match &envelope.payload {
        EnvelopePayload::Content(p) => {
            let rows = p.fragments.iter().try_fold(0u64, |sum, f| {
                sum.checked_add(f.rows)
                    .ok_or(WriterError::EnvelopeBoundsInvalid)
            })?;
            let bytes = p.fragments.iter().flat_map(|f| &f.files).try_fold(
                json_len(envelope, Json::Contract) as u64,
                |sum, f| {
                    sum.checked_add(f.size_bytes)
                        .ok_or(WriterError::EnvelopeBoundsInvalid)
                },
            )?;
            // A delete and a patch each touch a record that is not in a fragment,
            // and a patch is written as a whole record.
            let deletes = p
                .documents
                .iter()
                .filter(|d| d.intent != DocumentIntent::Replace)
                .count() as u64;
            let patches = p
                .documents
                .iter()
                .filter(|d| d.intent == DocumentIntent::Patch)
                .count() as u64;
            (
                rows.checked_add(deletes)
                    .ok_or(WriterError::EnvelopeBoundsInvalid)?,
                bytes.saturating_add(crate::prepare::within(
                    patches.saturating_mul(crate::prepare::patch_bound(config)),
                    config.writer.commit.group_max_bytes.as_u64(),
                    bytes,
                )),
            )
        }
        // A permission envelope is weighed by its roots: the committer rewrites
        // their rows in bounded steps, whatever they hold.
        EnvelopePayload::Permissions(p) => (
            (p.documents.len() + p.container_grants.len()) as u64,
            json_len(envelope, Json::Contract) as u64,
        ),
        EnvelopePayload::Members(p) => (p.principals, json_len(envelope, Json::Contract) as u64),
        // A listing part is weighed by its root IDs as compact JSON: never more
        // than the header its worker's batch checker bounded, whatever the
        // envelope's own encoding adds.
        EnvelopePayload::Reconcile(p) => (
            p.root_ids.len() as u64,
            json_len(&p.root_ids, Json::Compact) as u64,
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::envelope::leased_envelope_id;
    use fyrr_core::publication::ContentPointer;

    /// Exact reference implementation of the pre-optimization selection loop
    /// to prove bit-for-bit identical selection order, unit grouping, and
    /// budget behavior across all edge cases.
    fn reference_select(
        config: &Config,
        mut pending: Vec<PreparedEnvelope>,
        head: &ServingHead,
    ) -> Result<Vec<PreparedEnvelope>> {
        let weighs = |e: &PreparedEnvelope| head.content.is_some() || publishes(e);
        let mut group: Vec<PreparedEnvelope> = Vec::new();
        let mut rows = 0u64;
        let mut bytes = 0u64;
        let mut envelopes = 0u64;
        let mut sources = BTreeSet::new();
        while !pending.is_empty() {
            let kind = pending[0].kind;
            let position = pending
                .iter()
                .take_while(|e| e.kind == kind)
                .position(|e| !sources.contains(&e.source_id));
            let Some(position) = position else {
                sources.clear();
                continue;
            };
            if !group.is_empty() && kind != group[0].kind {
                break;
            }
            let mut unit = if kind == SyncKind::Permissions {
                let mut links: Vec<_> = pending
                    .iter()
                    .filter(|e| {
                        e.kind == SyncKind::Permissions
                            && e.source_id == pending[position].source_id
                    })
                    .collect();
                links.sort_by_key(|e| e.sequence);
                let end = links
                    .iter()
                    .position(|e| crate::apply::complete_read(e))
                    .map_or(links.len(), |i| i + 1);
                links[..end].iter().map(|e| e.envelope_id.clone()).collect()
            } else {
                vec![pending[position].envelope_id.clone()]
            };
            for envelope in &pending {
                if group::part_before(envelope) == unit.last() {
                    unit.push(envelope.envelope_id.clone());
                }
            }
            let (mut next_rows, mut next_bytes, mut next_envelopes, mut over) =
                (0u64, 0u64, 0u64, false);
            for envelope in pending
                .iter()
                .filter(|e| unit.contains(&e.envelope_id) && weighs(e))
            {
                let (work, size) = envelope_work(config, envelope)?;
                over |= work > fyrr_storage::group_max_rows()
                    || size > config.writer.commit.group_max_bytes.as_u64();
                next_rows = next_rows.saturating_add(work);
                next_bytes = next_bytes.saturating_add(size);
                next_envelopes += 1;
            }
            let take = |pending: &mut Vec<PreparedEnvelope>, ids: &[String]| {
                let (mut taken, rest): (Vec<_>, Vec<_>) = std::mem::take(pending)
                    .into_iter()
                    .partition(|e| ids.contains(&e.envelope_id));
                *pending = rest;
                taken.sort_by_key(|e| e.sequence);
                taken
            };
            if over {
                if !group.iter().any(weighs) {
                    group.extend(take(&mut pending, &unit));
                }
                break;
            }
            let fits = rows
                .checked_add(next_rows)
                .is_some_and(|n| n <= fyrr_storage::group_max_rows())
                && bytes
                    .checked_add(next_bytes)
                    .is_some_and(|n| n <= config.writer.commit.group_max_bytes.as_u64())
                && envelopes + next_envelopes <= MAX_PENDING_CONTENT_ENVELOPES;
            if !fits && group.iter().any(weighs) {
                break;
            }
            rows = rows.saturating_add(next_rows);
            bytes = bytes.saturating_add(next_bytes);
            envelopes += next_envelopes;
            sources.insert(pending[position].source_id.clone());
            group.extend(take(&mut pending, &unit));
            if !fits || kind == SyncKind::Reconcile {
                break;
            }
        }
        Ok(group)
    }

    fn base_envelope(kind: SyncKind, source: &str, seq: u64) -> PreparedEnvelope {
        let json = match kind {
            SyncKind::Content => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/content.json")
            }
            SyncKind::Permissions => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/permissions.json")
            }
            SyncKind::Members => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/members.json")
            }
            SyncKind::Reconcile => {
                include_str!("../../../../fixtures/contracts/prepared-envelope/reconcile.json")
            }
        };
        let mut env: PreparedEnvelope = serde_json::from_str(json).unwrap();
        env.source_id = source.into();
        env.sequence = seq;
        env.created_at = fyrr_core::clock::now();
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
    }

    #[test]
    fn select_from_sorted_matches_reference_across_units_budgets_and_large_pending() {
        let (mut config, _root) = crate::lease::tests::local_config("select-equiv");
        let head: ServingHead = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/serving-head/head.json"
        ))
        .unwrap();
        let mut published_head = head.clone();
        published_head.content = Some(ContentPointer {
            publication_id: "pub-1".into(),
            sequence: 3,
            lance_version: 1,
            manifest: "publications/pub-1.json".into(),
            committed_at: fyrr_core::clock::now(),
        });

        let select_from_sorted =
            |config: &Config, pending: Vec<PreparedEnvelope>, head: &ServingHead| {
                super::select_from_sorted(
                    config,
                    pending
                        .into_iter()
                        .map(|e| Candidate::read(config, Arc::new(e)))
                        .collect(),
                    head,
                )
            };
        // A cache miss keeps the exact input, including sub-microsecond timestamps.
        let raw = include_str!("../../../../fixtures/contracts/prepared-envelope/content.json")
            .replace(".000000Z", ".123456789Z");
        let raw = raw.as_bytes();
        let original: PreparedEnvelope = fyrr_core::parse_contract(raw).unwrap();
        let packed = Candidate::uncached(&config, Arc::new(original.clone()), raw);
        assert!(matches!(packed.body, Body::Packed(_)));
        assert_eq!(owned(vec![packed.clone()]).unwrap(), vec![original.clone()]);
        let cached = Candidate::read(&config, Arc::new(base_envelope(SyncKind::Content, "b", 1)));
        let group =
            super::select_from_sorted(&config, vec![packed, cached], &published_head).unwrap();
        assert_eq!(group[0], original);
        assert_eq!(group.len(), 2);

        let ids_of = |envelopes: Vec<PreparedEnvelope>| -> Vec<String> {
            envelopes.into_iter().map(|e| e.envelope_id).collect()
        };

        // 1. Large multi-source round-robin content pending list (hits MAX_PENDING_CONTENT_ENVELOPES).
        let mut large_pending = Vec::new();
        for src_idx in 0..8 {
            let src = format!("src-{src_idx}");
            for seq in 1..=250u64 {
                large_pending.push(base_envelope(SyncKind::Content, &src, seq));
            }
        }
        let got = select_from_sorted(&config, large_pending.clone(), &published_head).unwrap();
        let want = reference_select(&config, large_pending, &published_head).unwrap();
        assert_eq!(got.len(), MAX_PENDING_CONTENT_ENVELOPES as usize);
        assert_eq!(ids_of(got), ids_of(want));

        // 2. Multi-part permission reads interleaved with Members at the same priority.
        let set_complete = |env: &mut PreparedEnvelope, complete: bool| {
            if let EnvelopePayload::Permissions(ref mut p) = env.payload {
                p.complete_read = complete;
            }
        };
        let mut p1 = base_envelope(SyncKind::Permissions, "alpha", 1);
        set_complete(&mut p1, false);
        let mut p2 = base_envelope(SyncKind::Permissions, "alpha", 3);
        set_complete(&mut p2, true);
        let mut p3 = base_envelope(SyncKind::Permissions, "alpha", 4);
        set_complete(&mut p3, true);
        let m1 = base_envelope(SyncKind::Members, "alpha", 2);
        let mut pb = base_envelope(SyncKind::Permissions, "beta", 1);
        set_complete(&mut pb, true);
        let interleaved = vec![p1, m1, p2, p3, pb];
        assert_eq!(
            ids_of(select_from_sorted(&config, interleaved.clone(), &published_head).unwrap()),
            ids_of(reference_select(&config, interleaved, &published_head).unwrap())
        );

        // 3. Multi-part Members and Reconcile `part_before` chains.
        let mut r0 = base_envelope(SyncKind::Reconcile, "alpha", 1);
        let mut r1 = base_envelope(SyncKind::Reconcile, "alpha", 2);
        let mut r2 = base_envelope(SyncKind::Reconcile, "alpha", 3);
        if let EnvelopePayload::Reconcile(ref mut p) = r0.payload {
            p.part = 0;
            p.last = false;
        }
        if let EnvelopePayload::Reconcile(ref mut p) = r1.payload {
            p.part = 1;
            p.last = false;
        }
        r1.previous = Some(r0.envelope_id.clone());
        if let EnvelopePayload::Reconcile(ref mut p) = r2.payload {
            p.part = 2;
            p.last = true;
        }
        r2.previous = Some(r1.envelope_id.clone());
        let r_other = base_envelope(SyncKind::Reconcile, "beta", 1);
        let reconcile = vec![r0, r1, r2, r_other];
        let got_rec = select_from_sorted(&config, reconcile.clone(), &published_head).unwrap();
        assert_eq!(got_rec.len(), 3);
        assert_eq!(
            ids_of(got_rec),
            ids_of(reference_select(&config, reconcile, &published_head).unwrap())
        );

        // 4. Byte budget & over-sized single envelope (empty group vs non-empty group).
        let small = base_envelope(SyncKind::Content, "a", 1);
        let big = base_envelope(SyncKind::Content, "b", 1);
        let (_, small_bytes) = envelope_work(&config, &small).unwrap();
        let default_max_bytes = config.writer.commit.group_max_bytes;
        config.writer.commit.group_max_bytes =
            fyrr_core::units::ByteSize::bytes(small_bytes.saturating_sub(1).max(1));
        let over_first = vec![small.clone(), big.clone()];
        assert_eq!(
            ids_of(select_from_sorted(&config, over_first.clone(), &published_head).unwrap()),
            ids_of(reference_select(&config, over_first, &published_head).unwrap())
        );

        // 5. Before first content (`head.content.is_none()`): non-publishing content
        //    has zero weight (`envelopes == 0`) and does not stop a following publishing
        //    or oversized envelope from being taken.
        let mut empty_content = base_envelope(SyncKind::Content, "a", 1);
        if let EnvelopePayload::Content(ref mut p) = empty_content.payload {
            p.documents.clear();
            p.fragments.clear();
            p.filter_writes = None;
        }
        let pre_first = vec![empty_content, big];
        let mut no_content_head = head;
        no_content_head.content = None;
        assert_eq!(
            ids_of(select_from_sorted(&config, pre_first.clone(), &no_content_head).unwrap()),
            ids_of(reference_select(&config, pre_first, &no_content_head).unwrap())
        );

        // 6. Cross-kind `part_before` removing the boundary between two runs of the
        //    same kind still remembers that the first source already took its turn
        //    in the current round (picks B1 before A3).
        config.writer.commit.group_max_bytes = default_max_bytes;
        let mut a1 = base_envelope(SyncKind::Permissions, "alpha", 1);
        set_complete(&mut a1, true);
        let mut a2 = base_envelope(SyncKind::Members, "alpha", 2);
        if let EnvelopePayload::Members(ref mut p) = a2.payload {
            p.part = 1;
            p.last = true;
        }
        a2.previous = Some(a1.envelope_id.clone());
        let mut a3 = base_envelope(SyncKind::Permissions, "alpha", 3);
        set_complete(&mut a3, true);
        let mut b1 = base_envelope(SyncKind::Permissions, "beta", 1);
        set_complete(&mut b1, true);
        let cross_kind_order = vec![a1.clone(), a2.clone(), a3.clone(), b1.clone()];
        let got_cross =
            select_from_sorted(&config, cross_kind_order.clone(), &published_head).unwrap();
        let want_cross = reference_select(&config, cross_kind_order, &published_head).unwrap();
        assert_eq!(ids_of(got_cross.clone()), ids_of(want_cross));
        assert_eq!(
            ids_of(got_cross),
            vec![
                a1.envelope_id,
                a2.envelope_id,
                b1.envelope_id,
                a3.envelope_id
            ]
        );
    }
}

#[cfg(test)]
#[path = "select_sim_tests.rs"]
mod sim_tests;
