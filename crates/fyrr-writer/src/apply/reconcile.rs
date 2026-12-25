//! The deletes of a complete listing.
#[cfg(doc)]
use super::steps::in_steps;
use super::steps::{STEP_BYTES, write_rows};
use super::{deleted, marker_row, state, strings};
use crate::{Result, WriterError};
use arrow_array::{Array, RecordBatch, TimestampMicrosecondArray};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::envelope::{DocumentIntent, EnvelopePayload, PreparedEnvelope, ReconcilePayload};
use fyrr_reader::embedding::digest;
use fyrr_storage::namespace_store;
use lance::Dataset;
use std::collections::{BTreeMap, BTreeSet};

/// A complete listing stages at most one bounded delete group per publication.
/// Receipting the final listing waits until every eligible root has been removed.
/// The documents of the content in `waiting`, and of the content taken since the
/// read of the listing, are kept: a delivery in the served revision is taken
/// without a new publication sequence, and so is one that is quarantined. None when a
/// part of it is not there: it deletes nothing, and the commit refuses it.
pub(crate) async fn reconcile(
    config: &Config,
    head: &fyrr_core::publication::ServingHead,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    sequence: u64,
    waiting: Vec<PreparedEnvelope>,
) -> Result<Option<(Vec<String>, Vec<lance::table::format::Fragment>, bool)>> {
    let EnvelopePayload::Reconcile(listing) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    // The parts of a listing are the links before its last one on the chain its
    // cursor confirmed: one a worker left unconfirmed is never a part. A part
    // that is not there, or is of another read, leaves the listing incomplete.
    // A part still pending is the one read with `waiting`, as `superseded` takes
    // it; only one that an earlier publication took is read again.
    let (store, root) = namespace_store(config)?;
    let mut present: BTreeSet<_> = listing.root_ids.iter().cloned().collect();
    let mut previous = envelope.previous.clone();
    for part in (0..listing.part).rev() {
        let Some(id) = previous.take() else {
            return Ok(None);
        };
        let stored;
        let before = match waiting
            .iter()
            .find(|before| before.envelope_id == id && part_of(before, part, envelope).is_some())
        {
            Some(before) => before,
            None => match crate::io::stored_link(store.as_ref(), &root, &id).await? {
                Some(before) => {
                    stored = before;
                    &stored
                }
                None => return Ok(None),
            },
        };
        let Some(p) = part_of(before, part, envelope) else {
            return Ok(None);
        };
        present.extend(p.root_ids.iter().cloned());
        previous.clone_from(&before.previous);
    }
    // The documents delivered since the read, by the digest of their ID, as
    // a quarantined one is: a root named like another's digest spares only itself.
    let mut delivered = BTreeSet::new();
    // The waiting deletes with an order, which spare only a document stored with one.
    let mut ordered = BTreeSet::new();
    for item in waiting {
        if item.source_id == envelope.source_id
            && let EnvelopePayload::Content(p) = item.payload
        {
            // An ordered delete of a document stored with an order is no delivery:
            // apply skips a stale one without a word. Any other delete states the
            // revision it deletes, so the listing must leave the document to it,
            // or it is refused.
            for document in &p.documents {
                let root = digest(document.root_id.as_bytes());
                if document.intent == DocumentIntent::Delete && document.revision_order.is_some() {
                    ordered.insert(root);
                } else {
                    delivered.insert(root);
                }
            }
            delivered.extend(p.quarantined.into_iter().map(|q| q.root_digest));
        }
    }
    // Listing necessarily visits all IDs, but projects no text/vector and bounds the delete output.
    // Of the markers only a purged document's holds rights that a delete ends: a permissions
    // read may name a document before its first content.
    let cutoff = config
        .sources
        .iter()
        .find(|s| s.id == envelope.source_id)
        .and_then(|s| s.retention_days)
        .and_then(|days| fyrr_core::clock::now().checked_sub_days(chrono::Days::new(days.into())))
        .map(|t| t.timestamp_micros());
    let mut stream = listing_scan(dataset, &envelope.source_id, cutoff.is_some())?
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let mut selected = BTreeMap::new();
    let mut expired = BTreeMap::new();
    let max_rows = fyrr_storage::group_max_rows();
    let max_bytes = config.writer.commit.group_max_bytes.as_u64();
    let estimate = |marker: &RecordBatch| marker.get_array_memory_size() as u64 + 4096;
    let mut bytes = 16384u64;
    let mut expiry_full = false;
    let mut taken_read = false;
    'batches: while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        let roots = strings(&batch, "root_id")?;
        let retention = if let Some(cutoff) = cutoff {
            let updated = batch
                .column_by_name("updated_at")
                .and_then(|a| a.as_any().downcast_ref::<TimestampMicrosecondArray>())
                .ok_or(WriterError::ChangedRowsInvalid)?;
            Some((updated, cutoff))
        } else {
            None
        };
        for row in 0..batch.num_rows() {
            let root = roots.value(row);
            let listed = present.contains(root);
            if listed
                && retention.is_none_or(|(updated, cutoff)| {
                    expiry_full
                        || updated.is_null(row)
                        || updated.value(row) >= cutoff
                        || (selected.len() + expired.len()) as u64 >= max_rows
                })
            {
                continue;
            }
            let spared =
                |delivered: &BTreeSet<String>| delivered.contains(&digest(root.as_bytes()));
            if spared(&delivered) || selected.contains_key(root) || expired.contains_key(root) {
                continue;
            }
            let mut current = state(&batch, row)?;
            // Apply compares orders only when the stored document has one; without it
            // the delete states its revision, like an unordered one.
            if current.revision_order.is_none() && ordered.contains(&digest(root.as_bytes())) {
                continue;
            }
            if !current.deleted
                && (current.content_purged
                    || strings(&batch, "source_id")?.value(row) == envelope.source_id)
                && current.publication_sequence <= listing.watermark
            {
                // Read only once there is a document to delete.
                if !std::mem::replace(&mut taken_read, true) {
                    let taken = crate::commit::delivered_since_read(config, head, envelope).await?;
                    delivered.extend(taken);
                    if spared(&delivered) {
                        continue;
                    }
                }
                // Without the rights it ends, whatever the document held.
                current.delete(None, sequence);
                let marker = marker_row(
                    config.embedding.vector_dimensions(),
                    config.namespace.settings.dense_element,
                    &envelope.source_id,
                    root,
                    &current,
                )?;
                // Expiry fills spare capacity only. A missing root must still
                // be removed in the same publication as without retention.
                let size = estimate(&marker);
                if !listed {
                    while ((selected.len() + expired.len()) as u64 >= max_rows
                        || bytes.saturating_add(size) > max_bytes)
                        && let Some((_, deferred)) = expired.pop_last()
                    {
                        bytes -= estimate(&deferred);
                        expiry_full = true;
                    }
                }
                if bytes.saturating_add(size) > max_bytes {
                    if selected.is_empty() && expired.is_empty() {
                        return Err(WriterError::EnvelopeBoundsInvalid);
                    }
                    if listed {
                        expiry_full = true;
                        continue;
                    }
                    break 'batches;
                }
                bytes += size;
                if listed {
                    expired.insert(root.to_owned(), marker);
                    continue;
                }
                selected.insert(root.to_owned(), marker);
                if selected.len() as u64 >= max_rows {
                    break 'batches;
                }
            }
        }
    }
    selected.append(&mut expired);
    if selected.is_empty() {
        return Ok(Some((Vec::new(), Vec::new(), true)));
    }
    let (roots, rows): (Vec<String>, Vec<_>) = selected.into_iter().unzip();
    Ok(Some((
        deleted(&envelope.source_id, &roots),
        write_rows(config, rows, None).await?,
        false,
    )))
}

/// The rows of a source that a listing is held against: all of them, so the scan keeps
/// Lance's rows of a batch and its read-ahead. With the bound on bytes, as in
/// [`in_steps`], Lance joins no two fragments that an index found; read early, rows that
/// no index finds are not fetched apart, as one batch whatever their bytes.
pub(super) fn listing_scan(
    dataset: &Dataset,
    source: &str,
    retention: bool,
) -> Result<lance::dataset::scanner::Scanner> {
    let mut scan = dataset.scan();
    let columns: &[&str] = if retention {
        &["source_id", "root_id", "metadata_json", "updated_at"]
    } else {
        &["source_id", "root_id", "metadata_json"]
    };
    scan.project(columns)
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .filter(&crate::source::rows_filter(source))
        .map_err(|_| WriterError::ChangedRowsInvalid)?
        .materialization_style(lance::dataset::scanner::MaterializationStyle::AllEarly)
        .batch_size_bytes(STEP_BYTES);
    Ok(scan)
}

/// What `envelope` lists as part `at` of the listing that `last` ends: none when
/// it is not that part.
pub(crate) fn part_of<'a>(
    envelope: &'a PreparedEnvelope,
    at: u32,
    last: &PreparedEnvelope,
) -> Option<&'a ReconcilePayload> {
    match (&envelope.payload, &last.payload) {
        (EnvelopePayload::Reconcile(p), EnvelopePayload::Reconcile(listing))
            if envelope.source_id == last.source_id
                && envelope.rejection_generation == last.rejection_generation
                && p.listing_id == listing.listing_id
                && p.watermark == listing.watermark
                && p.part == at =>
        {
            Some(p)
        }
        _ => None,
    }
}
