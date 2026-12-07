//! Which envelopes one commit takes, and the group that publishes them.

use super::{blocked_sources, group, open_rejections, publishes, taken};
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::SyncKind;
use fyrr_core::envelope::*;
use fyrr_core::limits::{Json, MAX_ENVELOPE_AGE, MAX_PENDING_CONTENT_ENVELOPES, json_len};
use fyrr_core::publication::*;
use std::collections::BTreeSet;

pub(crate) async fn commit_group(
    config: &Config,
    mut pending: Vec<PreparedEnvelope>,
    head: &ServingHead,
    policy: &PolicyArtifact,
) -> Result<Vec<PreparedEnvelope>> {
    let taken = taken(config, head).await?;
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
    pending.retain(|e| {
        e.kind != fyrr_core::connector::SyncKind::Content || !blocked.contains(&e.source_id)
    });
    let first = head.content.is_none()
        && pending
            .iter()
            .any(|e| matches!(&e.payload, EnvelopePayload::Content(p) if !p.fragments.is_empty()));
    let rotation = head.content.as_ref().map_or(0, |p| p.sequence);
    // Rotate source order using the published sequence; no separate fairness state.
    let order: std::collections::BTreeMap<_, _> = pending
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
    let now = fyrr_core::clock::now();
    let mut oldest = std::collections::BTreeMap::new();
    for e in &pending {
        let priority = if e.kind.is_authorization()
            && (now - e.created_at)
                .to_std()
                .is_ok_and(|age| age > MAX_ENVELOPE_AGE)
        {
            0
        } else if unresolved
            .iter()
            .filter_map(|id| chain_position(id))
            .any(|at| {
                (at.source_id, at.kind) == (e.source_id.as_str(), e.kind)
                    && e.rejection_generation > at.rejection_generation
            })
        {
            1
        } else {
            match e.kind {
                fyrr_core::connector::SyncKind::Permissions => 2,
                fyrr_core::connector::SyncKind::Members => 3,
                fyrr_core::connector::SyncKind::Reconcile => 4,
                fyrr_core::connector::SyncKind::Content => 5,
            }
        };
        let first = oldest
            .entry((e.source_id.clone(), e.kind))
            .or_insert((e.sequence, priority));
        if e.sequence < first.0 {
            *first = (e.sequence, priority);
        }
    }
    pending.sort_by_key(|e| {
        (
            oldest[&(e.source_id.clone(), e.kind)].1,
            (order[&e.source_id] + count - (crate::narrow_usize(rotation) % count)) % count,
            e.sequence,
        )
    });
    if first {
        return Ok(pending);
    } // Only the empty namespace's first IVF training.
    // Without content to publish no manifest records an envelope as applied, so
    // all stay pending. They are judged at once, so that the newest members
    // snapshot is served, every rejection is recorded and a commit with nothing
    // else to do writes nothing.
    if head.content.is_none() && !pending.iter().any(publishes) {
        return Ok(pending);
    }
    // Content that only deletes is bounded: the authorization that waits and
    // content that publishes nothing never fill its group and are committed with
    // it, so that the group always takes an envelope that publishes. A listing
    // finds no rows to delete yet: it waits for the content.
    let waiting: Vec<_> = if head.content.is_none() {
        let (waiting, rest) = std::mem::take(&mut pending)
            .into_iter()
            .filter(|e| e.kind != SyncKind::Reconcile)
            .partition(|e| e.kind.is_authorization());
        pending = rest;
        waiting
    } else {
        Vec::new()
    };
    let weighs = |e: &PreparedEnvelope| head.content.is_some() || publishes(e);
    let mut group: Vec<PreparedEnvelope> = Vec::new();
    let mut rows = 0u64;
    let mut bytes = 0u64;
    let mut envelopes = 0;
    let mut sources = BTreeSet::new();
    // Select at most one envelope per source per round. A document stays whole.
    // A round takes only from the leading run of one kind: never an envelope
    // past one of another kind that goes before it.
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
        // A permission read is published whole: its oldest unpublished read,
        // the parts and the envelope that ends it, is one unit of the group. The
        // parts of a listing or of a members snapshot that wait are judged
        // together the same way.
        let mut unit = if kind == SyncKind::Permissions {
            read_of(&pending, &pending[position].source_id)
        } else {
            vec![pending[position].envelope_id.clone()]
        };
        for envelope in &pending {
            if group::part_before(envelope) == unit.last() {
                unit.push(envelope.envelope_id.clone());
            }
        }
        let (mut next_rows, mut next_bytes, mut next_envelopes, mut over) = (0u64, 0u64, 0, false);
        for envelope in pending
            .iter()
            .filter(|e| unit.contains(&e.envelope_id) && weighs(e))
        {
            let (work, size) = envelope_work(config, envelope)?;
            over |= work > fyrr_reader::storage::group_max_rows()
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
            if !group.iter().any(weighs) {
                group.extend(take(&mut pending, &unit));
            }
            break;
        }
        let fits = rows
            .checked_add(next_rows)
            .is_some_and(|n| n <= fyrr_reader::storage::group_max_rows())
            && bytes
                .checked_add(next_bytes)
                .is_some_and(|n| n <= config.writer.commit.group_max_bytes.as_u64())
            && envelopes + next_envelopes <= MAX_PENDING_CONTENT_ENVELOPES;
        // A read over the bounds of a group, each of its envelopes within them,
        // is the group alone: each envelope is applied as its own step.
        if !fits && group.iter().any(weighs) {
            break;
        }
        rows = rows.saturating_add(next_rows);
        bytes = bytes.saturating_add(next_bytes);
        envelopes += next_envelopes;
        sources.insert(pending[position].source_id.clone());
        group.extend(take(&mut pending, &unit));
        // A final listing can derive a full bounded group of deletes.
        if !fits || kind == SyncKind::Reconcile {
            break;
        }
    }
    group.extend(waiting);
    Ok(group)
}

/// The IDs of the oldest permission read of `source` in `pending`: its links
/// up to the first that ends a read.
pub(super) fn read_of(pending: &[PreparedEnvelope], source: &str) -> Vec<String> {
    let mut links: Vec<_> = pending
        .iter()
        .filter(|e| e.kind == SyncKind::Permissions && e.source_id == source)
        .collect();
    links.sort_by_key(|e| e.sequence);
    let end = links
        .iter()
        .position(|e| crate::apply::complete_read(e))
        .map_or(links.len(), |i| i + 1);
    links[..end].iter().map(|e| e.envelope_id.clone()).collect()
}

/// Takes the envelopes of `ids` out of `pending`, in sequence order.
pub(super) fn take(pending: &mut Vec<PreparedEnvelope>, ids: &[String]) -> Vec<PreparedEnvelope> {
    let (mut taken, rest): (Vec<_>, Vec<_>) = std::mem::take(pending)
        .into_iter()
        .partition(|e| ids.contains(&e.envelope_id));
    *pending = rest;
    taken.sort_by_key(|e| e.sequence);
    taken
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
