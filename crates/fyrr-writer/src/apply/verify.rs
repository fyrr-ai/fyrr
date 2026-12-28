//! The check of a publication's rows before it is visible.
use super::staged::valid_vector;
use super::steps::in_steps;
use super::{
    Applied, DocumentState, Written, has_readers, keys_filter, state, state_source, strings,
};
use crate::{Result, WriterError};
use arrow_array::Array;
use futures::TryStreamExt;
use fyrr_core::config::Config;
use fyrr_core::envelope::{DocumentIntent, EnvelopeDocument, EnvelopePayload, PreparedEnvelope};
use fyrr_core::publication::{ContentManifest, DocumentLayout, EmptyMetadata};
use fyrr_reader::embedding::digest;
use lance::Dataset;
use std::collections::{BTreeMap, BTreeSet};

/// The most roots that one scan of [`verify_publication`] or of the stored state of
/// a content change reads. Each scan reads every fragment that no index covers yet,
/// which a publication of many documents has just written: 50,000 documents in
/// pages of 1,000 read those fragments 50 times.
pub(crate) const PAGE_ROOTS: usize = 10_000;
/// The roots a page takes whatever their rows: a page of [`verify_publication`]
/// holds what it found of each, the IDs of its rows too.
pub(super) const PAGE_MIN_ROOTS: usize = 1_000;
/// The rows past which a page of more than [`PAGE_MIN_ROOTS`] roots ends: those of
/// 1,000 documents of 50 rows each.
pub(super) const PAGE_ROWS: u64 = 50_000;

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

/// A large IN list is compiled once per B-tree segment. Probe disjoint
/// segments with Lance's batched lookup, leaving data pages to the scan.
/// Verify the publication's unindexed rows independently as before.
///
/// An overlay can change a key after indexing. Leave its replay to the scanner.
pub(super) async fn root_fragments(
    dataset: &Dataset,
    roots: &[String],
) -> lance::Result<Option<Vec<lance::table::format::Fragment>>> {
    use lance::index::scalar::{load_named_scalar_segments, open_scalar_index};
    use lance_index::metrics::NoOpMetricsCollector;

    let fragments = &dataset.manifest().fragments;
    if roots.len() < PAGE_MIN_ROOTS || fragments.iter().any(|f| !f.overlays.is_empty()) {
        return Ok(None);
    }
    let segments = load_named_scalar_segments(dataset, "root_id", "root_id_idx").await?;
    let Some(field) = dataset.schema().field("root_id") else {
        return Ok(None);
    };
    if segments.len() < 2 || segments.iter().any(|segment| segment.fields != [field.id]) {
        return Ok(None);
    }
    let keys = std::sync::Arc::new(arrow_array::StringArray::from_iter_values(roots));
    let mut probes = segments.iter().map(|segment| async {
        let index = open_scalar_index(dataset, "root_id", segment, &NoOpMetricsCollector).await?;
        if index.index_type() != lance_index::IndexType::BTree {
            return Ok::<_, lance::Error>(false);
        }
        // Statistics are a hint only. Leave overlapping pages to the scan
        // instead of reading them twice when they exceed the index cache.
        let stats = index.statistics()?;
        let (Some(min), Some(max)) = (stats["min"].as_str(), stats["max"].as_str()) else {
            return Ok(false);
        };
        if roots.iter().any(|key| (min..=max).contains(&key.as_str())) {
            return Ok(false);
        }
        let mut matches = index.lookup(keys.clone(), &NoOpMetricsCollector)?;
        Ok(matches.try_next().await?.is_none())
    });
    // If even the first segment overlaps, leave the rest in the scanner's
    // hands. Opening every directory twice can evict other indexes.
    let Some(first) = probes.next() else {
        return Ok(None);
    };
    if !first.await? {
        return Ok(None);
    }
    let rest = futures::future::try_join_all(probes).await?;
    let misses = 1 + rest.into_iter().take_while(|absent| *absent).count();
    // Keep any fragment shared with the matching or an unchecked segment.
    let (absent, possible) = segments.split_at(misses);
    let mut covered = fyrr_storage::coverage(absent, "root_id_idx");
    for id in fyrr_storage::coverage(possible, "root_id_idx") {
        covered.remove(&id);
    }
    let remaining = fragments
        .iter()
        .filter(|f| !covered.contains(&crate::narrow_u32(f.id)))
        .cloned()
        .collect();
    Ok(Some(remaining))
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

#[derive(Default)]
pub(crate) struct Verified {
    pub applied: BTreeMap<String, Applied>,
    /// None when no live record was seen, including a delete-only change.
    pub documents: Option<DocumentLayout>,
    pub empty_metadata: Option<EmptyMetadata>,
}

impl Verified {
    /// Combine changed live rows with the guarantees for unchanged rows before
    /// deciding which indexes to build and publishing the same guarantees.
    pub(crate) fn include_previous(&mut self, previous: Option<&ContentManifest>) {
        let Some(previous) = previous else { return };
        let mut layout = previous.document_layout().into_owned();
        if let Some(changed) = &self.documents {
            layout.one_record_per_document &= changed.one_record_per_document;
            layout.uri_is_root &= changed.uri_is_root;
            if layout.single_source != changed.single_source {
                layout.single_source = None;
            }
            self.empty_metadata = self
                .empty_metadata
                .take()
                .zip(previous.stats.empty_metadata.as_ref())
                .map(|(mut proof, prior)| {
                    proof.author &= prior.author;
                    proof.project &= prior.project;
                    proof.updated_at &= prior.updated_at;
                    proof.attributes &= prior.attributes;
                    proof
                });
        } else {
            // A deletion or policy update introduces no live values.
            self.empty_metadata
                .clone_from(&previous.stats.empty_metadata);
        }
        self.documents = Some(layout);
    }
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
) -> Result<Verified> {
    let mut verified = Verified::default();
    // An omission proof must cover all live rows in this publication.
    let check_metadata = envelopes.iter().any(super::api_content);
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
    for (source_id, root_id) in &written.deleted {
        named
            .entry(source_id.as_str())
            .or_default()
            .entry(root_id.as_str())
            .or_default();
    }
    for (source_id, named) in named {
        let marker_source = state_source(source_id);
        let roots: Vec<_> = named.keys().map(|root| (*root).to_owned()).collect();
        for page in verified_pages(&roots, &named) {
            // The rows of a page are read in batches: a root of many rows is
            // never held whole.
            let mut scan = dataset.scan();
            scan.filter(&keys_filter(source_id, page))
                .map_err(|_| WriterError::ChangedRowsInvalid)?;
            // A read that fails says nothing of the rows: storage did not give them.
            // A file of the table that is gone is.
            let unread = |error: lance::Error| match error {
                lance::Error::NotFound { .. } => WriterError::ChangedRowsInvalid,
                _ => WriterError::StorageUnavailable,
            };
            if let Some(fragments) = root_fragments(dataset, page).await.map_err(unread)? {
                scan.with_fragments(fragments);
            }
            let mut stream = in_steps(&mut scan)
                .try_into_stream()
                .await
                .map_err(unread)?;
            let mut found = BTreeMap::<String, Found>::new();
            while let Some(batch) = stream.try_next().await.map_err(unread)? {
                let roots = strings(&batch, "root_id")?;
                let record_ids = strings(&batch, "record_id")?;
                let uris = strings(&batch, "source_uri")?;
                let sources = strings(&batch, "source_id")?;
                let texts = strings(&batch, "searchable_text")?;
                let revisions = strings(&batch, "source_revision")?;
                let metadata = if check_metadata {
                    let column = |name| {
                        batch
                            .column_by_name(name)
                            .ok_or(WriterError::ChangedRowsInvalid)
                    };
                    let author = column("author")?;
                    let project = column("project")?;
                    let updated_at = column("updated_at")?;
                    let attributes = column("attributes")?
                        .as_any()
                        .downcast_ref::<arrow_array::ListArray>()
                        .ok_or(WriterError::ChangedRowsInvalid)?;
                    Some((author, project, updated_at, attributes))
                } else {
                    None
                };
                for row in 0..batch.num_rows() {
                    let root = roots.value(row);
                    let record = record_ids.value(row);
                    let source = sources.value(row);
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
                    if !valid_vector(&batch, row, config.embedding.vector_dimensions())? {
                        return Err(WriterError::ChangedRowsInvalid);
                    }
                    if seen.digest != digest {
                        return Err(WriterError::DocumentStateInvalid);
                    }
                    if source == marker_source {
                        if has_readers(&batch, row)? || !texts.value(row).is_empty() {
                            return Err(WriterError::TombstoneInvalid);
                        }
                        continue;
                    }
                    // The same scan already sees every changed document in
                    // full. Writer state rows never participate in a query.
                    if let Some((author, project, updated_at, attributes)) = metadata {
                        let empty = verified.empty_metadata.get_or_insert(EmptyMetadata {
                            author: true,
                            project: true,
                            updated_at: true,
                            attributes: true,
                        });
                        empty.author &= author.is_null(row);
                        empty.project &= project.is_null(row);
                        empty.updated_at &= updated_at.is_null(row);
                        empty.attributes &=
                            attributes.is_valid(row) && attributes.value_length(row) == 0;
                    }
                    let layout = verified.documents.get_or_insert_with(|| DocumentLayout {
                        one_record_per_document: true,
                        uri_is_root: true,
                        single_source: Some(source.to_owned()),
                    });
                    layout.one_record_per_document &= seen.records.len() == 1;
                    layout.uri_is_root &= uris.is_valid(row) && uris.value(row) == root;
                    if layout.single_source.as_deref() != Some(source) {
                        layout.single_source = None;
                    }
                    if current.deleted
                        || current.content_purged
                        || texts.value(row).is_empty()
                        || current.revision.as_deref() != Some(revisions.value(row))
                    {
                        return Err(WriterError::ChangedRowsInvalid);
                    }
                }
            }
            for seen in found.values() {
                if !seen.markers.is_empty() && !seen.records.is_empty() {
                    return Err(WriterError::TombstoneInvalid);
                }
                if seen.markers.len() > 1 {
                    return Err(WriterError::DuplicateChangedRows);
                }
            }
            for root in page {
                let docs = &named[root.as_str()];
                let found = found.get(root.as_str());
                let key = (source_id.to_owned(), root.clone());
                if written.deleted.contains(&key) {
                    match found {
                        Some(Found {
                            state,
                            markers,
                            records,
                            ..
                        }) if state.deleted
                            && state.publication_sequence == sequence
                            && markers.len() == 1
                            && records.is_empty() => {}
                        _ => return Err(WriterError::TombstoneInvalid),
                    }
                }
                for (envelope, document) in docs {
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
                        let applied = verified
                            .applied
                            .entry(envelope.envelope_id.clone())
                            .or_default();
                        *match document.intent {
                            DocumentIntent::Patch => &mut applied.patched,
                            DocumentIntent::Delete => &mut applied.deleted,
                            _ => &mut applied.upserted,
                        } += 1;
                    }
                }
            }
        }
    }
    Ok(verified)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::apply::marker_row;
    use arrow_array::{RecordBatch, RecordBatchIterator, StringArray};
    use fyrr_core::config::DenseElement;
    use std::sync::Arc;

    /// `verify_publication` refuses coexisting marker and content rows for the
    /// same root, as well as missing or unapplied unconditional `Delete` tombstones.
    #[tokio::test]
    async fn verify_publication_checks_markers_and_delete_tombstones() {
        let directory = std::env::temp_dir().join(format!(
            "fyrr-verify-markers-deletes-{}",
            std::process::id()
        ));
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='verify-md'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            directory.display()
        ))
        .unwrap()
        .config;
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/content.json");
        let base: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let make_envelope = |id: &str, root: &str, intent: DocumentIntent, conditional: bool| {
            let mut envelope = base.clone();
            envelope.source_id = "one".into();
            envelope.envelope_id = id.into();
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                payload.documents.truncate(1);
                payload.documents[0].root_id = root.into();
                payload.documents[0].intent = intent;
                payload.documents[0].revision_order = None;
                payload.documents[0].records = u32::from(intent == DocumentIntent::Replace);
                payload.documents[0].condition = conditional.then(|| {
                    serde_json::from_value(serde_json::json!({
                        "field": "status",
                        "op": "eq",
                        "value": "archived"
                    }))
                    .unwrap()
                });
            }
            envelope
        };
        let row = |source: &str, root: &str, state: &DocumentState, set: &[(&str, &str)]| {
            let row = marker_row(8, DenseElement::F32, source, root, state).unwrap();
            let mut columns = row.columns().to_vec();
            for (name, value) in [("source_id", source), ("searchable_text", "text")]
                .iter()
                .chain(set)
            {
                let at = row.schema().index_of(name).unwrap();
                columns[at] = Arc::new(StringArray::from(vec![*value]));
            }
            RecordBatch::try_new(row.schema(), columns).unwrap()
        };
        let verify =
            async |rows: &[RecordBatch], changes: &[PreparedEnvelope], written: &Written| {
                std::fs::remove_dir_all(&directory).ok();
                let schema = rows[0].schema();
                let batch = arrow_select::concat::concat_batches(&schema, rows).unwrap();
                let dataset = Dataset::write(
                    RecordBatchIterator::new([Ok(batch)], schema),
                    directory.to_str().unwrap(),
                    None,
                )
                .await
                .unwrap();
                verify_publication(&config, &dataset, changes, 7, &[], written)
                    .await
                    .err()
            };
        let marker = state_source("one");
        let live = DocumentState {
            revision: Some("r1".into()),
            publication_sequence: 7,
            ..Default::default()
        };
        let deleted = DocumentState {
            deleted: true,
            ..live.clone()
        };
        let replace = make_envelope("e-rep", "doc-1", DocumentIntent::Replace, false);
        let delete = make_envelope("e-del", "doc-1", DocumentIntent::Delete, false);
        let cond_delete = make_envelope("e-cdel", "doc-1", DocumentIntent::Delete, true);
        let mut written_replaced = Written::default();
        written_replaced
            .rows
            .insert(("one".into(), "doc-1".into()), 1);
        let mut written_deleted = Written::default();
        written_deleted
            .deleted
            .insert(("one".into(), "doc-1".into()));

        // Coexisting marker + content rows for the same root must fail.
        let coexisting = [
            row("one", "doc-1", &live, &[]),
            row(&marker, "doc-1", &live, &[("searchable_text", "")]),
        ];
        assert_eq!(
            verify(
                &coexisting,
                std::slice::from_ref(&replace),
                &written_replaced
            )
            .await,
            Some(WriterError::TombstoneInvalid)
        );

        // Multiple marker rows with distinct `record_id`s for one root must fail.
        let two_markers = [
            row(
                &marker,
                "doc-1",
                &deleted,
                &[("searchable_text", ""), ("record_id", "m1")],
            ),
            row(
                &marker,
                "doc-1",
                &deleted,
                &[("searchable_text", ""), ("record_id", "m2")],
            ),
        ];
        assert_eq!(
            verify(
                &two_markers,
                std::slice::from_ref(&delete),
                &written_deleted
            )
            .await,
            Some(WriterError::DuplicateChangedRows)
        );

        // Live content row carrying `content_purged = true` must fail.
        let purged_live_state = DocumentState {
            content_purged: true,
            ..live.clone()
        };
        let purged_content = [row("one", "doc-1", &purged_live_state, &[])];
        assert_eq!(
            verify(
                &purged_content,
                std::slice::from_ref(&replace),
                &written_replaced
            )
            .await,
            Some(WriterError::ChangedRowsInvalid)
        );

        // Applied delete with no tombstone row (`found == None`) must fail.
        let other_root = [row("one", "doc-other", &live, &[])];
        assert_eq!(
            verify(&other_root, std::slice::from_ref(&delete), &written_deleted).await,
            Some(WriterError::TombstoneInvalid)
        );

        // Applied delete that left a live content row behind must fail.
        let still_live = [row("one", "doc-1", &live, &[])];
        assert_eq!(
            verify(&still_live, std::slice::from_ref(&delete), &written_deleted).await,
            Some(WriterError::TombstoneInvalid)
        );

        // Applied delete followed by a rejected or skipped Replace whose live row
        // wrongly survived must still fail (`written.deleted` still holds the root).
        assert_eq!(
            verify(
                &still_live,
                &[delete.clone(), replace.clone()],
                &written_deleted
            )
            .await,
            Some(WriterError::TombstoneInvalid)
        );

        // Applied conditional delete (whose condition was met, so recorded in
        // `written.deleted`) must fail if its tombstone is missing or live.
        assert_eq!(
            verify(
                &still_live,
                std::slice::from_ref(&cond_delete),
                &written_deleted
            )
            .await,
            Some(WriterError::TombstoneInvalid)
        );

        // Valid delete tombstone passes for both unconditional and met conditional delete.
        let tombstone = [row(&marker, "doc-1", &deleted, &[("searchable_text", "")])];
        assert_eq!(
            verify(&tombstone, std::slice::from_ref(&delete), &written_deleted).await,
            None
        );
        assert_eq!(
            verify(
                &tombstone,
                std::slice::from_ref(&cond_delete),
                &written_deleted
            )
            .await,
            None
        );

        // Skipped conditional delete (condition not met -> absent from `written.deleted`) passes.
        assert_eq!(
            verify(
                &other_root,
                std::slice::from_ref(&cond_delete),
                &Written::default()
            )
            .await,
            None
        );

        // Filter-only delete (in `written.deleted` without a named envelope document,
        // e.g. `delete_where`) is still scanned and fails when its tombstone is missing.
        assert_eq!(
            verify(&still_live, &[], &written_deleted).await,
            Some(WriterError::TombstoneInvalid)
        );
        assert_eq!(verify(&tombstone, &[], &written_deleted).await, None);

        // Delete superseded by an actually applied later Replace (`written.rows` set,
        // `written.deleted` cleared) passes.
        assert_eq!(
            verify(&still_live, &[delete, replace], &written_replaced).await,
            None
        );

        std::fs::remove_dir_all(&directory).ok();
    }
}
