//! The check of a publication's rows before it is visible.
use super::staged::valid_vector;
use super::steps::in_steps;
use super::{
    Applied, DocumentState, Written, has_readers, keys_filter, state, state_source, strings,
};
use crate::{Result, WriterError};
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::envelope::{DocumentIntent, EnvelopeDocument, EnvelopePayload, PreparedEnvelope};
use fyrr_reader::embedding::digest;
use lance::Dataset;
use std::collections::{BTreeMap, BTreeSet};

/// The most roots that one scan of [`verify_publication`] or of the stored state of
/// a content change reads. Each scan reads every fragment that no index covers yet,
/// which a publication of many documents has just written: 50,000 documents in
/// pages of 1,000 read those fragments 50 times.
pub(super) const PAGE_ROOTS: usize = 10_000;
/// The roots a page takes whatever their rows: a page of [`verify_publication`]
/// holds what it found of each, the IDs of its rows too.
const PAGE_MIN_ROOTS: usize = 1_000;
/// The rows past which a page of more than [`PAGE_MIN_ROOTS`] roots ends: those of
/// 1,000 documents of 50 rows each.
const PAGE_ROWS: u64 = 50_000;
/// The columns [`verify_publication`] reads of a row: none of the attributes.
const VERIFIED_COLUMNS: [&str; 8] = [
    "root_id",
    "record_id",
    "source_id",
    "metadata_json",
    "vector",
    "readers",
    "searchable_text",
    "source_revision",
];

/// `roots` in the pages that one scan each reads: at most [`PAGE_ROOTS`] roots,
/// and past [`PAGE_MIN_ROOTS`] no more than [`PAGE_ROWS`] by the `rows` of each.
/// No page holds fewer roots than one of 1,000 did.
pub(crate) fn pages(roots: &[String], rows: impl Fn(&str) -> u64) -> Vec<&[String]> {
    let mut pages = Vec::new();
    let (mut start, mut held) = (0, 0);
    for (at, root) in roots.iter().enumerate() {
        let taken = at - start;
        let more = rows(root);
        if taken == PAGE_ROOTS || (taken >= PAGE_MIN_ROOTS && held + more > PAGE_ROWS) {
            pages.push(&roots[start..at]);
            (start, held) = (at, 0);
        }
        held += more;
    }
    if start < roots.len() {
        pages.push(&roots[start..]);
    }
    pages
}

/// The pages of `roots`, of one source, that [`verify_publication`] reads, by what
/// the publication `named` of each. A root that a replacement names holds the rows
/// the largest of them wrote, and its state row. One that only a patch, a delete or
/// permissions name holds every row it has stored, which the publication does not
/// say: it counts as many as fill a page of [`PAGE_MIN_ROOTS`] roots.
pub(super) fn verified_pages<'a>(
    roots: &'a [String],
    named: &BTreeMap<&str, Vec<(&PreparedEnvelope, &EnvelopeDocument)>>,
) -> Vec<&'a [String]> {
    pages(roots, |root| {
        let replaced = named[root]
            .iter()
            .filter(|(_, document)| document.intent == DocumentIntent::Replace)
            .map(|(_, document)| document.records)
            .max();
        replaced.map_or(PAGE_ROWS / PAGE_MIN_ROOTS as u64, |records| {
            1 + u64::from(records)
        })
    })
}

/// What a scan of [`verify_publication`] found of a root.
#[derive(Default)]
struct Found {
    /// Without the permission, which the digest holds: its readers may be many.
    state: DocumentState,
    digest: String,
    /// The IDs of its content rows, and of its state rows.
    records: BTreeSet<String>,
    markers: BTreeSet<String>,
}

/// Before visibility, independently reread declared changed roots and check logical keys/state.
/// Returns what it applied of each envelope that has patches or conditions: one that
/// a later envelope of this publication replaced or deleted is not counted.
pub(crate) async fn verify_publication(
    config: &Config,
    dataset: &Dataset,
    envelopes: &[PreparedEnvelope],
    sequence: u64,
    rejected: &[String],
    written: &Written,
) -> Result<BTreeMap<String, Applied>> {
    let mut applied = BTreeMap::<String, Applied>::new();
    // What the envelopes say of each root, by source: its rows are read once, however
    // many of them name it, and in one scan with those of a document of every other
    // envelope of a group.
    let mut named = BTreeMap::<&str, BTreeMap<&str, Vec<_>>>::new();
    for envelope in envelopes {
        match &envelope.payload {
            EnvelopePayload::Content(p) => {
                let roots = named.entry(&envelope.source_id).or_default();
                for document in &p.documents {
                    let said = roots.entry(&document.root_id).or_default();
                    said.push((envelope, document));
                }
            }
            EnvelopePayload::Permissions(p) => {
                let roots = named.entry(&envelope.source_id).or_default();
                for document in &p.documents {
                    roots.entry(&document.root_id).or_default();
                }
            }
            _ => {}
        }
    }
    for (source_id, named) in named {
        let marker_source = state_source(source_id);
        let roots: Vec<_> = named.keys().map(|root| (*root).to_owned()).collect();
        for page in verified_pages(&roots, &named) {
            // The rows of a page are read in batches: a root of many rows is
            // never held whole.
            let mut scan = dataset.scan();
            scan.project(&VERIFIED_COLUMNS)
                .map_err(|_| WriterError::ChangedRowsInvalid)?
                .filter(&keys_filter(source_id, page))
                .map_err(|_| WriterError::ChangedRowsInvalid)?;
            // A read that fails says nothing of the rows: storage did not give them.
            // A file of the table that is gone is.
            let unread = |error: lance::Error| match error {
                lance::Error::NotFound { .. } => WriterError::ChangedRowsInvalid,
                _ => WriterError::StorageUnavailable,
            };
            let mut stream = in_steps(&mut scan)
                .try_into_stream()
                .await
                .map_err(unread)?;
            let mut found = BTreeMap::<String, Found>::new();
            while let Some(batch) = stream.try_next().await.map_err(unread)? {
                for row in 0..batch.num_rows() {
                    let root = strings(&batch, "root_id")?.value(row);
                    let record = strings(&batch, "record_id")?.value(row);
                    let source = strings(&batch, "source_id")?.value(row);
                    let mut current = state(&batch, row)?;
                    let digest = digest(
                        &serde_json::to_vec(&current)
                            .map_err(|_| WriterError::DocumentStateInvalid)?,
                    );
                    current.permission = None;
                    let seen = found.entry(root.to_owned()).or_insert_with(|| Found {
                        state: current.clone(),
                        digest: digest.clone(),
                        ..Default::default()
                    });
                    let records = if source == marker_source {
                        &mut seen.markers
                    } else {
                        &mut seen.records
                    };
                    if !records.insert(record.to_owned()) {
                        return Err(WriterError::DuplicateChangedRows);
                    }
                    if !valid_vector(&batch, row, config.embedding.dimensions)? {
                        return Err(WriterError::ChangedRowsInvalid);
                    }
                    if seen.digest != digest {
                        return Err(WriterError::DocumentStateInvalid);
                    }
                    if source == marker_source {
                        if has_readers(&batch, row)?
                            || !strings(&batch, "searchable_text")?.value(row).is_empty()
                        {
                            return Err(WriterError::TombstoneInvalid);
                        }
                        continue;
                    }
                    if current.deleted
                        || strings(&batch, "searchable_text")?.value(row).is_empty()
                        || current.revision.as_deref()
                            != Some(strings(&batch, "source_revision")?.value(row))
                    {
                        return Err(WriterError::ChangedRowsInvalid);
                    }
                }
            }
            for (envelope, document) in page.iter().flat_map(|root| &named[root.as_str()]) {
                let found = found.get(&document.root_id);
                if document.intent == DocumentIntent::Replace {
                    match found {
                        Some(Found { state, records, .. })
                            if state.publication_sequence == sequence
                                && !state.deleted
                                // A purged document stays its marker, whatever
                                // the stale content says: it has no rows to count.
                                && !state.content_purged =>
                        {
                            // The rows are of the last change that wrote any,
                            // whatever the others of this publication said.
                            let key = (source_id.to_owned(), document.root_id.clone());
                            if written
                                .rows
                                .get(&key)
                                .is_some_and(|rows| *rows as usize != records.len())
                            {
                                return Err(WriterError::ChangedRowsInvalid);
                            }
                        }
                        None if !rejected.contains(&envelope.envelope_id) => {
                            return Err(WriterError::ChangedRowsInvalid);
                        }
                        _ => {}
                    }
                }
                // The revision is of the request: no other wrote the document since.
                if (document.patch.is_some() || document.condition.is_some())
                    && !written
                        .skipped
                        .contains(&(envelope.envelope_id.clone(), document.root_id.clone()))
                    && found.is_some_and(|Found { state, .. }| {
                        state.revision == document.source_revision
                            && !state.content_purged
                            && state.deleted == (document.intent == DocumentIntent::Delete)
                    })
                {
                    let applied = applied.entry(envelope.envelope_id.clone()).or_default();
                    *match document.intent {
                        DocumentIntent::Patch => &mut applied.patched,
                        DocumentIntent::Delete => &mut applied.deleted,
                        _ => &mut applied.upserted,
                    } += 1;
                }
            }
        }
    }
    Ok(applied)
}
