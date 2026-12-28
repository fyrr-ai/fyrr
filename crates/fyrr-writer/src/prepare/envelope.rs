//! Envelopes: their IDs, links and durable writes.

use super::put_immutable;
use crate::{Result, WriterError};
use fyrr_core::config::Config;
use fyrr_core::connector::{ConnectorBatch, CursorState, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::limits::{Json, digest_json};
use fyrr_storage::namespace_store;

/// A members part or a listing part, as one envelope that moves the cursor,
/// unless it ends a read. The cursor write after a listing part confirms it;
/// no part of a members read is confirmed before the write that completes it.
pub(crate) async fn non_content(
    config: &Config,
    source: &str,
    batch: &ConnectorBatch,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base: Option<BaseHead>,
    complete_read: bool,
) -> Result<()> {
    use fyrr_core::connector::BatchBody;
    let payload = match &batch.body {
        BatchBody::PrincipalSnapshot(part) => {
            let (store, root) = namespace_store(config)?;
            let hash = digest_json(batch, Json::Contract);
            // The lease generation is the cursor's own, so the source is in the key.
            let object = format!("members/{source}-{}-{}.json", link(state).0, &hash[7..]);
            crate::secrets::put(
                config,
                store.as_ref(),
                &fyrr_storage::object_path(&root, &object),
                batch,
                crate::secrets::SEAL_MAX,
            )
            .await?;
            EnvelopePayload::Members(MembersPayload {
                complete_read,
                snapshot_id: part.snapshot_id.clone(),
                snapshot_object: object,
                snapshot_digest: hash,
                part: part.part,
                last: part.last,
                principals: (part.users.len() + part.groups.len()) as u64,
            })
        }
        BatchBody::Listing(part) => EnvelopePayload::Reconcile(ReconcilePayload {
            listing_id: part.listing_id.clone(),
            part: part.part,
            last: part.last,
            complete: part.complete,
            watermark: base.as_ref().map_or(0, |b| b.content_sequence),
            root_ids: part.root_ids.clone(),
        }),
        _ => return Err(WriterError::EnvelopeInvalid),
    };
    let envelope = build_envelope(
        config,
        source,
        batch.kind,
        batch.cursor.clone(),
        payload,
        !complete_read,
        state,
        base,
    )?;
    let confirmed = envelope.kind == SyncKind::Reconcile;
    put_envelope(config, envelope, confirmed, state, lease).await
}

/// The envelope that `state` puts next: it follows the one before it in the
/// chain, and carries the generation of the lease it is written under.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_envelope(
    config: &Config,
    source: &str,
    kind: SyncKind,
    cursor: fyrr_core::connector::CursorStep,
    payload: EnvelopePayload,
    advances_cursor: bool,
    state: &CursorState,
    base: Option<BaseHead>,
) -> Result<PreparedEnvelope> {
    let sequence = state
        .sequence
        .checked_add(1)
        .ok_or(WriterError::CursorSequenceOverflow)?;
    let (lease_generation, previous) = link(state);
    Ok(PreparedEnvelope {
        schema_version: if matches!(&payload, EnvelopePayload::Content(p) if p.documents.iter().any(|d| d.pre_index.is_some()))
        {
            ENVELOPE_CONTRACT_VERSION
        } else {
            fyrr_core::SchemaVersion::new(6, 0)
        },
        envelope_id: next_id(config, state, kind, source)?,
        namespace: config.namespace.name.clone(),
        source_id: source.into(),
        kind,
        sequence,
        rejection_generation: state.rejection_generation,
        cursor,
        advances_cursor,
        base_head: base,
        created_at: fyrr_core::clock::now(),
        lease_generation,
        previous,
        payload,
    })
}

/// The lease generation and the predecessor of the envelope that `state` puts
/// next.
fn link(state: &CursorState) -> (u64, Option<String>) {
    (
        state.lease.as_ref().map_or(0, |lease| lease.epoch),
        state.last.as_ref().map(|last| last.id.clone()),
    )
}

/// The ID of the envelope of `kind` that `state` puts next.
pub(super) fn next_id(
    config: &Config,
    state: &CursorState,
    kind: SyncKind,
    source: &str,
) -> Result<String> {
    let sequence = state
        .sequence
        .checked_add(1)
        .ok_or(WriterError::CursorSequenceOverflow)?;
    Ok(fyrr_core::envelope::leased_envelope_id(
        &config.namespace.name,
        source,
        kind,
        sequence,
        state.rejection_generation,
        state.cursor.as_deref(),
        link(state).0,
    ))
}

/// Records in `state` that `envelope` is put: it is the newest link that the
/// cursor write confirms.
pub(super) fn record(state: &mut CursorState, envelope: &PreparedEnvelope) {
    state.sequence = envelope.sequence;
    if envelope.advances_cursor {
        state.cursor = Some(envelope.cursor.end.clone());
    }
    state.last = Some(fyrr_core::connector::LastEnvelope {
        sequence: envelope.sequence,
        id: envelope.envelope_id.clone(),
    });
}

/// Puts `envelope` and records it in `state`. `confirmed` writes the cursor
/// after it; a part of a permission or members read is put without, and the
/// write that ends the read confirms it.
pub(super) async fn put_envelope(
    config: &Config,
    envelope: PreparedEnvelope,
    confirmed: bool,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    put_envelope_in(
        config,
        store.as_ref(),
        root,
        envelope,
        confirmed,
        state,
        lease,
    )
    .await
}

/// Puts `envelope` into an already opened namespace store and records it in `state`.
pub(super) async fn put_envelope_in(
    config: &Config,
    store: &dyn object_store::ObjectStore,
    root: object_store::path::Path,
    envelope: PreparedEnvelope,
    confirmed: bool,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
) -> Result<()> {
    lease.state().await?;
    lease.persist_observed().await?;
    crate::commit::ensure_writable(config, envelope.kind).await?;
    put_immutable(
        store,
        &root
            .join("envelopes")
            .join(format!("{}.json", envelope.envelope_id)),
        &envelope,
    )
    .await?;
    record(state, &envelope);
    if envelope.kind.is_authorization() && crate::apply::complete_read(&envelope) {
        state.completed_generation = state.completed_generation.max(state.rejection_generation);
    }
    if !confirmed {
        return Ok(());
    }
    lease.write(state.clone()).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn principal_snapshot_digest_matches_write_contract() {
        let batch = ConnectorBatch {
            schema_version: fyrr_core::connector::CONNECTOR_CONTRACT_VERSION,
            source_id: "dir".into(),
            kind: SyncKind::Members,
            cursor: fyrr_core::connector::CursorStep {
                start: None,
                end: "c1".into(),
            },
            body: fyrr_core::connector::BatchBody::PrincipalSnapshot(
                fyrr_core::connector::PrincipalSnapshotPart {
                    snapshot_id: "snap-1".into(),
                    part: 1,
                    last: true,
                    users: vec![fyrr_core::connector::SourceUser {
                        id: "usr:ž".into(),
                        email: Some("ž@example.test".into()),
                        email_verification:
                            fyrr_core::connector::EmailVerification::VerifiedCorporate,
                        active: true,
                    }],
                    groups: vec![fyrr_core::connector::SourceGroup {
                        id: "grp:č".into(),
                        members: vec!["usr:ž".into()],
                    }],
                },
            ),
        };
        assert_eq!(
            digest_json(&batch, Json::Contract),
            fyrr_reader::embedding::digest(&fyrr_core::write_contract(&batch))
        );
    }
}
