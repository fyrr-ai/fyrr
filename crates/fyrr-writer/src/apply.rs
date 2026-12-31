//! Logical-key apply. State is carried by the published Lance rows, never an S3 mutable map.
use crate::{Result, WriterError};
use futures::TryStreamExt;
mod content_apply;
mod permissions;
mod reconcile;
mod row_state;
mod staged;
mod steps;
mod verify;

/// The first record of a published document, including old rows without an order.
pub(crate) const FIRST_RECORD: &str =
    "(record_order = 0 OR (record_order IS NULL AND record_id = concat(root_id, ':0')))";

/// Content with this permission revision requires a grant for the same source revision.
pub(crate) const REQUIRE_PROOF: &str = "fyrr:require-proof:v1";

/// A first publication with API writes uses the same apply and verification
/// paths as a later one, even when its first group contains only connectors.
pub(crate) fn api_content(envelope: &PreparedEnvelope) -> bool {
    envelope.source_id == fyrr_core::connector::API_SOURCE_ID
        && matches!(envelope.payload, EnvelopePayload::Content(_))
}

/// What the content of a publication wrote.
#[derive(Debug, Default)]
pub(crate) struct Written {
    /// Publication at key issuance, by large API request.
    pub issued: BTreeMap<String, u64>,
    /// Requests that touched a document changed since key issuance.
    pub stale: BTreeSet<String>,
    /// The rows that each document, by source and root, was last replaced with.
    pub rows: BTreeMap<(String, String), u32>,
    /// The documents, by source and root, whose last applied content change in
    /// this publication was a delete (writing a deleted tombstone).
    pub deleted: BTreeSet<(String, String)>,
    /// The changes, by envelope and root, whose condition was not met in an
    /// envelope with filters, which may write the document on their own.
    pub skipped: BTreeSet<(String, String)>,
    /// Matches before explicit changes, by envelope ID.
    pub matches: BTreeMap<String, FilterMatches>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FilterMatches {
    pub delete: u64,
    pub patch: u64,
}

/// Filter matches and the patches and conditional changes a publication serves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Applied {
    pub matches: FilterMatches,
    pub patched: u64,
    pub upserted: u64,
    pub deleted: u64,
}

pub(crate) use content_apply::{
    DeferredFiles, PreparedRows, StepState, content, content_state, records_delete, verify_deferred,
};
pub(crate) use permissions::{permissions, unnamed, write_permissions};
#[cfg(test)]
use reconcile::listing_scan;
pub(crate) use reconcile::{part_of, reconcile};
pub(crate) use row_state::{
    DeleteVersion, DocumentState, PermissionState, keys_filter, rows_filter,
};
pub(crate) use row_state::{
    OWN_READERS, effective_readers, has_readers, marker_row, own_readers, with_patch, with_state,
};
pub use row_state::{SourceTokens, state, state_source, strings, tokens};
pub(crate) use staged::{
    StagedScratch, VerifiedFragments, check_fragments, check_table, staged_name, valid_vector,
    verified_staged, verify_files, verify_files_in,
};
#[cfg(test)]
pub(crate) use steps::STEP_ROWS;
pub(crate) use steps::{
    COLUMN_BYTES, ROW_OVERHEAD_BYTES, Steps, hold_rows, in_steps, row_column_size, row_size,
    write_rows,
};
#[cfg(test)]
use verify::verified_pages;
pub(crate) use verify::{PAGE_ROOTS, Verified, pages, verify_publication};

#[cfg(test)]
use arrow_array::RecordBatchIterator;
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StringArray};
use fyrr_core::config::{Config, DenseElement};
use fyrr_core::envelope::*;
use fyrr_reader::embedding::digest;
use fyrr_storage::{namespace_store, sql};
use lance::Dataset;
#[cfg(test)]
use lance::dataset::WriteParams;
use lance::table::format::Fragment;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Rejects `envelope` for `reason`: writes its marker and adds its ID to
/// `rejected`, what the commit in progress refuses. An envelope already in
/// `rejected` is left as it is. A write of the API leaves no marker: its request is
/// answered by the process that refuses it.
pub(crate) async fn reject(
    config: &Config,
    envelope: &PreparedEnvelope,
    reason: &str,
    rejected: &mut Vec<String>,
) -> Result<()> {
    if rejected.contains(&envelope.envelope_id) {
        return Ok(());
    }
    if envelope.source_id == fyrr_core::connector::API_SOURCE_ID {
        fyrr_reader::metrics::add(&crate::telemetry::REJECTED_ENVELOPES, &[], 1);
        rejected.push(envelope.envelope_id.clone());
        return Ok(());
    }
    let (store, root) = namespace_store(config)?;
    let marker = RejectionMarker {
        schema_version: envelope.schema_version,
        envelope_id: envelope.envelope_id.clone(),
        source_id: envelope.source_id.clone(),
        kind: envelope.kind,
        sequence: envelope.sequence,
        rejection_generation: envelope.rejection_generation,
        start_cursor: envelope.cursor.start.clone(),
        reason: reason.into(),
    };
    // The marker outlives the envelope it rejects only if the envelope's
    // name was never flushed: its worker may still be flushing, or be dead.
    // A re-prepared envelope has the same ID and would then count as
    // rejected. Flush what was observed before the marker exists.
    fyrr_storage::observed_durability(config)?.persist().await?;
    let path = root
        .join("rejections")
        .join(format!("{}.json", envelope.envelope_id));
    match crate::prepare::put_immutable(store.as_ref(), &path, &marker).await {
        Ok(()) => fyrr_reader::metrics::add(&crate::telemetry::REJECTED_ENVELOPES, &[], 1),
        // A marker written before, by a commit that did not live to publish it,
        // stands with its own reason: this one is a retry, not a second rejection.
        Err(WriterError::ImmutableObjectConflict) => {
            let written: RejectionMarker =
                fyrr_storage::read_contract(store.as_ref(), &path).await?;
            if written.envelope_id != marker.envelope_id {
                return Err(WriterError::ImmutableObjectConflict);
            }
        }
        Err(error) => return Err(error),
    }
    rejected.push(envelope.envelope_id.clone());
    Ok(())
}
/// Genesis deletes need the same published tombstone authority as later Updates.
pub(crate) async fn initial_deletes(
    config: &Config,
    envelope: &PreparedEnvelope,
    sequence: u64,
) -> Result<Vec<Fragment>> {
    let EnvelopePayload::Content(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    let rows = payload
        .documents
        .iter()
        .filter(|d| d.intent == DocumentIntent::Delete)
        .map(|d| {
            let mut state = DocumentState {
                revision: d.source_revision.clone(),
                revision_order: d.revision_order,
                ..DocumentState::default()
            };
            state.delete(Some(envelope.sequence), sequence);
            state.pre_index.clone_from(&d.pre_index);
            marker_row(
                config.embedding.vector_dimensions(),
                config.namespace.settings.dense_element,
                &envelope.source_id,
                &d.root_id,
                &state,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    write_rows(config, rows, None).await
}

pub fn complete_read(envelope: &PreparedEnvelope) -> bool {
    match &envelope.payload {
        EnvelopePayload::Permissions(p) => p.complete_read,
        EnvelopePayload::Members(p) => p.complete_read,
        _ => envelope.advances_cursor,
    }
}

/// The delete filter of the rows of `roots` in `source`: one for all of them, none
/// without a root.
fn deleted(source: &str, roots: &[String]) -> Vec<String> {
    if roots.is_empty() {
        Vec::new()
    } else {
        vec![keys_filter(source, roots)]
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{FixedSizeListBuilder, Float32Builder, ListBuilder};

    #[test]
    fn stored_rows_are_held_against_the_bounds_of_an_envelope_with_their_multi_vector_lists() {
        let mut config = fyrr_core::config::parse(
            "[namespace]\nname='held'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
        )
        .unwrap()
        .config;
        // One row holds a list of 64 vectors of 128 numbers: 32 KiB of numbers.
        let mut lists = ListBuilder::new(FixedSizeListBuilder::new(Float32Builder::new(), 128));
        for _ in 0..64 {
            lists.values().values().append_slice(&[0.5; 128]);
            lists.values().append(true);
        }
        lists.append(true);
        let batch =
            RecordBatch::try_from_iter([("tokens", Arc::new(lists.finish()) as ArrayRef)]).unwrap();
        let (_, bytes) = row_size(std::slice::from_ref(&batch)).unwrap();
        let row = bytes - ROW_OVERHEAD_BYTES;
        assert!(row >= 64 * 128 * 4, "the list is counted: {row}");
        // The bound admits three such rows and not a fourth, though the rows
        // are few and the table's other columns are small.
        config.writer.commit.group_max_bytes =
            fyrr_core::units::ByteSize::bytes(ROW_OVERHEAD_BYTES + 3 * row + 1);
        let mut held = (0, 0);
        for _ in 0..3 {
            hold_rows(&config, &mut held, &batch).unwrap();
        }
        assert!(matches!(
            hold_rows(&config, &mut held, &batch),
            Err(WriterError::EnvelopeBoundsInvalid)
        ));
    }

    /// A publication's own fragments, which no index covers yet, are read once a
    /// page: 50,000 roots of a row or a few are 5 pages, not 50. Roots of
    /// many rows take 1,000 a page, as before, and past those a page ends at the
    /// rows of 1,000 roots of 50 rows.
    #[test]
    fn a_page_reads_up_to_ten_thousand_roots_and_fifty_thousand_rows() {
        let roots: Vec<_> = (0..50_000).map(|n| format!("r{n}")).collect();
        let sizes = |rows: u64| -> Vec<usize> {
            pages(&roots, |_| rows)
                .iter()
                .map(|page| page.len())
                .collect()
        };
        assert_eq!(sizes(1), [10_000; 5]);
        assert_eq!(sizes(5), [10_000; 5]);
        assert_eq!(sizes(25), [2_000; 25]);
        assert_eq!(sizes(50), [1_000; 50]);
        assert_eq!(sizes(500), [1_000; 50]);
        assert!(pages(&[], |_| 1).is_empty());
        assert_eq!(pages(&roots[..3], |_| 1), [&roots[..3]]);
    }

    /// A page of [`verify_publication`] takes 10,000 roots that a replacement of a
    /// row names, but 1,000 that only permissions, a patch or a delete name: those
    /// hold every row they have stored. A replacement of many rows takes 1,000 too.
    #[test]
    fn a_verified_page_counts_the_stored_rows_of_a_root_no_replacement_names() {
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/content.json");
        let envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let EnvelopePayload::Content(payload) = &envelope.payload else {
            panic!("a content envelope");
        };
        let document = |intent, records| EnvelopeDocument {
            pre_index: None,
            intent,
            records,
            ..payload.documents[0].clone()
        };
        let roots: Vec<_> = (0..20_000).map(|n| format!("r{n}")).collect();
        let sizes = |said: &[EnvelopeDocument]| -> Vec<usize> {
            let named = (roots.iter())
                .map(|root| (root.as_str(), said.iter().map(|d| (&envelope, d)).collect()))
                .collect();
            verified_pages(&roots, &named)
                .iter()
                .map(|page| page.len())
                .collect()
        };
        assert_eq!(sizes(&[document(DocumentIntent::Replace, 1)]), [10_000; 2]);
        assert_eq!(sizes(&[]), [1_000; 20], "permissions alone");
        assert_eq!(sizes(&[document(DocumentIntent::Patch, 0)]), [1_000; 20]);
        assert_eq!(sizes(&[document(DocumentIntent::Delete, 0)]), [1_000; 20]);
        assert_eq!(
            sizes(&[document(DocumentIntent::Replace, 100)]),
            [1_000; 20]
        );
        let replaced_and_patched = [
            document(DocumentIntent::Patch, 0),
            document(DocumentIntent::Replace, 1),
        ];
        assert_eq!(sizes(&replaced_and_patched), [10_000; 2]);
    }

    /// What a publication of envelopes of one document each, one more than a page of
    /// roots, is refused for, at its first and at its last root, and at a root that
    /// another envelope of the publication names too.
    #[tokio::test]
    async fn a_publication_of_many_envelopes_is_verified_at_every_root() {
        let directory = crate::repo()
            .join("target")
            .canonicalize()
            .unwrap()
            .join(format!("apply-verify-{}", std::process::id()));
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='verify'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
            directory.display()
        ))
        .unwrap()
        .config;
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/content.json");
        let base: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        let envelope = |source: &str, root: &str, n: usize| {
            let mut envelope = base.clone();
            envelope.source_id = source.into();
            envelope.envelope_id = format!("{source}-{n}");
            if let EnvelopePayload::Content(payload) = &mut envelope.payload {
                payload.documents.truncate(1);
                payload.documents[0].root_id = root.into();
                payload.documents[0].intent = DocumentIntent::Replace;
            }
            envelope
        };
        let roots: Vec<_> = (0..=PAGE_ROOTS)
            .map(|n| format!("r\u{fd}-{n:04}"))
            .collect();
        let mut envelopes: Vec<_> = (roots.iter().enumerate())
            .map(|(n, root)| envelope("one", root, n))
            .collect();
        envelopes.push(envelope("one", &roots[PAGE_ROOTS], PAGE_ROOTS + 1));
        envelopes.push(envelope("two", &roots[0], PAGE_ROOTS + 2));
        let applied = DocumentState {
            revision: Some("r1".into()),
            publication_sequence: 7,
            ..Default::default()
        };
        // A row as the documents above have it, with the columns of `set` replaced.
        let row = |source: &str, root: &str, state: &DocumentState, set: &[(&str, &str)]| {
            let row = marker_row(8, DenseElement::F32, source, root, state).unwrap();
            let mut columns = row.columns().to_vec();
            let text = [("source_id", source), ("searchable_text", "text")];
            for (name, value) in text.iter().chain(set) {
                let at = row.schema().index_of(name).unwrap();
                columns[at] = if *name == "vector" {
                    let zero = [0.0f32; 8];
                    crate::prepare::vector_column(DenseElement::F32, 8, [&zero[..]].into_iter())
                } else {
                    Arc::new(StringArray::from(vec![*value]))
                };
            }
            RecordBatch::try_new(row.schema(), columns).unwrap()
        };
        let mut served: Vec<_> = (roots.iter())
            .map(|root| row("one", root, &applied, &[]))
            .collect();
        served.push(row("two", &roots[0], &applied, &[]));
        let verify = async |rows: &[RecordBatch], changes: &[PreparedEnvelope], counted| {
            std::fs::remove_dir_all(&directory).ok();
            let schema = rows[0].schema();
            let rows = arrow_select::concat::concat_batches(&schema, rows).unwrap();
            let batches = RecordBatchIterator::new([Ok(rows)], schema);
            let dataset = Dataset::write(batches, directory.to_str().unwrap(), None)
                .await
                .unwrap();
            let mut written = Written::default();
            for root in &roots {
                written.rows.insert(("one".into(), root.clone()), counted);
            }
            verify_publication(&config, &dataset, changes, 7, &[], &written)
                .await
                .err()
        };
        assert_eq!(verify(&served, &envelopes, 1).await, None);
        assert_eq!(
            verify(&served, &envelopes, 2).await,
            Some(WriterError::ChangedRowsInvalid),
            "the rows a document was replaced with"
        );
        let deleted = DocumentState {
            deleted: true,
            ..applied.clone()
        };
        let older = DocumentState {
            publication_sequence: 6,
            ..applied.clone()
        };
        let marker = state_source("one");
        for (at, root) in [(0, &roots[0]), (PAGE_ROOTS, &roots[PAGE_ROOTS])] {
            use WriterError::*;
            let good = || row("one", root, &applied, &[]);
            for (rows, error) in [
                (vec![], Some(ChangedRowsInvalid)),
                (vec![good(), good()], Some(DuplicateChangedRows)),
                (
                    vec![good(), row("one", root, &older, &[("record_id", "b")])],
                    Some(DocumentStateInvalid),
                ),
                (
                    vec![row("one", root, &deleted, &[])],
                    Some(ChangedRowsInvalid),
                ),
                (
                    vec![row("one", root, &applied, &[("source_revision", "r0")])],
                    Some(ChangedRowsInvalid),
                ),
                (
                    vec![row("one", root, &applied, &[("searchable_text", "")])],
                    Some(ChangedRowsInvalid),
                ),
                (
                    vec![row("one", root, &applied, &[("vector", "")])],
                    Some(ChangedRowsInvalid),
                ),
                (
                    vec![row(&marker, root, &deleted, &[])],
                    Some(TombstoneInvalid),
                ),
                (
                    vec![row(&marker, root, &deleted, &[("searchable_text", "")])],
                    None,
                ),
                // A document that a later publication sequence does not claim.
                (vec![row("one", root, &older, &[])], None),
            ] {
                let mut all = served.clone();
                all.splice(at..=at, rows);
                assert_eq!(verify(&all, &envelopes, 1).await, error, "{root}");
            }
        }
        // A root that only permissions name is read too.
        let mut permissions = envelopes[..1].to_vec();
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let mut read: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        read.source_id = "one".into();
        if let EnvelopePayload::Permissions(payload) = &mut read.payload {
            payload.documents.truncate(1);
            payload.documents[0].root_id.clone_from(&roots[PAGE_ROOTS]);
        }
        permissions.push(read);
        served.push(row("one", &roots[PAGE_ROOTS], &applied, &[]));
        assert_eq!(
            verify(&served, &permissions, 1).await,
            Some(WriterError::DuplicateChangedRows)
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// A step of a scan holds at most its rows, and where the indexes of the published
    /// table find them, those of one fragment, however many fragments have few: the rows
    /// of wide documents together are more than one array holds. The scan of a listing
    /// never joins fragments.
    #[tokio::test]
    async fn a_step_is_bounded_with_and_without_an_index() {
        use lance::index::DatasetIndexExt;
        let directory = crate::repo()
            .join("target")
            .canonicalize()
            .unwrap()
            .join(format!("apply-joins-{}", std::process::id()));
        let roots: Vec<_> = (0..32).map(|n| format!("root-{n:02}")).collect();
        // Of the fragments, all, half or none are indexed, as in a later publication and
        // in the first.
        for indexed in [32, 16, 0] {
            std::fs::remove_dir_all(&directory).ok();
            for (n, root) in roots.iter().enumerate() {
                let state = DocumentState::default();
                let row = marker_row(8, DenseElement::F32, "one", root, &state).unwrap();
                let rows =
                    arrow_select::concat::concat_batches(&row.schema(), &vec![row.clone(); 4]);
                let rows = RecordBatchIterator::new([rows], row.schema());
                let params = WriteParams {
                    mode: lance::dataset::WriteMode::Append,
                    ..Default::default()
                };
                let mut written = Dataset::write(rows, directory.to_str().unwrap(), Some(params))
                    .await
                    .unwrap();
                if n + 1 == indexed / 2 {
                    use lance_index::IndexType::{BTree, Bitmap};
                    for (column, index) in [("root_id", BTree), ("source_id", Bitmap)] {
                        let params = lance_index::scalar::ScalarIndexParams::default();
                        written
                            .create_index(&[column], index, None, &params, true)
                            .await
                            .unwrap();
                    }
                } else if n + 1 == indexed {
                    written
                        .optimize_indices(&lance_index::optimize::OptimizeOptions::append())
                        .await
                        .unwrap();
                }
            }
            let dataset = Dataset::open(directory.to_str().unwrap()).await.unwrap();
            // The B-tree can rule out both segments, never the unindexed tail.
            let mut page: Vec<_> = (0..verify::PAGE_MIN_ROOTS)
                .map(|n| format!("příliš '{n}'"))
                .collect();
            let scope = verify::root_fragments(&dataset, &page).await.unwrap();
            if indexed == 0 {
                assert!(scope.is_none());
            } else {
                let ids: Vec<_> = scope.unwrap().into_iter().map(|f| f.id).collect();
                assert_eq!(ids, (indexed as u64..32).collect::<Vec<_>>());
                // A missing key inside the first segment's range would require
                // a data page. Leave that segment to the normal scan.
                page[0] = format!("{}!", roots[0]);
                let scope = verify::root_fragments(&dataset, &page).await.unwrap();
                assert!(scope.is_none());
                // A late match keeps its own segment and the tail. The scan
                // need not repeat the lookup in the first segment.
                page[0].clone_from(&roots[indexed - 1]);
                let scope = verify::root_fragments(&dataset, &page).await.unwrap();
                let ids: Vec<_> = scope.unwrap().into_iter().map(|f| f.id).collect();
                assert_eq!(ids, ((indexed / 2) as u64..32).collect::<Vec<_>>());
            }
            // A marker in either segment or in the tail is still an existing root.
            for at in [0, 15, 31] {
                page[0].clone_from(&roots[at]);
                let (found, _) = content_state(&dataset, "one", &page, &BTreeSet::new())
                    .await
                    .unwrap();
                assert_eq!(found.keys().collect::<Vec<_>>(), [&roots[at]]);
            }
            let mut step = dataset.scan();
            step.filter(&keys_filter("one", &roots)).unwrap();
            let in_step = if indexed > 0 { 4 } else { STEP_ROWS };
            let listing = listing_scan(&dataset, "one", false).unwrap();
            for (scan, most) in [(in_steps(&mut step), in_step), (&listing, 4)] {
                let batches: Vec<_> = scan
                    .try_into_stream()
                    .await
                    .unwrap()
                    .try_collect()
                    .await
                    .unwrap();
                let rows: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
                assert_eq!(rows.iter().sum::<usize>(), 4 * 32, "{indexed}");
                assert!(rows.iter().all(|rows| *rows <= most), "{indexed}: {rows:?}");
            }
        }
        std::fs::remove_dir_all(&directory).unwrap();
    }

    /// The state of a document of more rows than a batch holds is that of all of them.
    #[tokio::test]
    async fn the_state_of_a_document_is_read_from_every_batch_of_its_rows() {
        let directory = crate::repo()
            .join("target")
            .canonicalize()
            .unwrap()
            .join(format!("apply-state-{}", std::process::id()));
        let state = DocumentState::default();
        let rows = |states: &[&DocumentState]| {
            let rows: Vec<_> = (states.iter().enumerate())
                .map(|(n, state)| {
                    let row = marker_row(8, DenseElement::F32, "one", "root", state).unwrap();
                    let mut columns = row.columns().to_vec();
                    let schema = row.schema();
                    let at = |name| schema.index_of(name).unwrap();
                    columns[at("record_id")] = Arc::new(StringArray::from(vec![n.to_string()]));
                    let readers = [vec![format!("tok:{n}")]];
                    let readers = readers.iter().map(Vec::as_slice);
                    columns[at("readers")] = Arc::new(crate::prepare::string_lists(readers));
                    RecordBatch::try_new(schema.clone(), columns).unwrap()
                })
                .collect();
            let schema = rows[0].schema();
            let rows = arrow_select::concat::concat_batches(&schema, &rows).unwrap();
            RecordBatchIterator::new([Ok(rows)], schema)
        };
        let read = async |states: &[&DocumentState]| {
            std::fs::remove_dir_all(&directory).ok();
            let dataset = Dataset::write(rows(states), directory.to_str().unwrap(), None)
                .await
                .unwrap();
            content_apply::content_state(&dataset, "one", &["root".into()], &["root"].into()).await
        };
        let mut states = vec![&state; 2 * STEP_ROWS + 1];
        let (found, readers) = read(&states).await.unwrap();
        assert_eq!(found, BTreeMap::from([("root".to_owned(), state.clone())]));
        assert_eq!(readers.len(), states.len());
        let last = (2 * STEP_ROWS).to_string();
        assert_eq!(
            readers[&("root".to_owned(), last.clone())],
            [format!("tok:{last}")]
        );
        // Within what a run has left: the readers of every row and the bytes
        // of their tokens, or the read fails.
        let dataset = Dataset::open(directory.to_str().unwrap()).await.unwrap();
        let rows = states.len() as u64;
        let bytes: u64 = readers.values().flatten().map(|t| t.len() as u64).sum();
        let within = async |mut left: (u64, u64)| {
            let (roots, of) = (["root".into()], ["root"].into());
            let read = content_apply::state_within(&dataset, "one", &roots, &of, &mut left).await;
            read.map(|(_, readers)| (readers.len(), left))
        };
        assert_eq!(within((rows, bytes)).await, Ok((states.len(), (0, 0))));
        assert_eq!(
            within((rows + 1, bytes + 2)).await,
            Ok((states.len(), (1, 2)))
        );
        for left in [(rows - 1, u64::MAX), (u64::MAX, bytes - 1)] {
            assert_eq!(
                within(left).await,
                Err(WriterError::ChangedRowScanFailed),
                "{left:?}"
            );
        }
        let other = DocumentState {
            publication_sequence: 1,
            ..Default::default()
        };
        *states.last_mut().unwrap() = &other;
        assert_eq!(
            read(&states).await.err(),
            Some(WriterError::DocumentStateInvalid)
        );
        std::fs::remove_dir_all(&directory).unwrap();
    }

    #[tokio::test]
    async fn a_batch_of_many_rows_is_written_in_steps_within_the_bounds_of_a_group() {
        let directory = crate::repo()
            .join("target")
            .canonicalize()
            .unwrap()
            .join(format!("apply-steps-{}", std::process::id()));
        let mut config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='steps'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\n",
            directory.display()
        ))
        .unwrap()
        .config;
        let row = |root: &str| {
            marker_row(
                config.embedding.dimensions,
                config.namespace.settings.dense_element,
                "source",
                root,
                &DocumentState::default(),
            )
            .unwrap()
        };
        let rows: Vec<_> = (0..5).map(|n| row(&format!("root-{n}"))).collect();
        let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
        // Under the default bounds the five are one step, held as one batch:
        // a step of one-row batches costs its write per row.
        let mut steps = Steps::default();
        steps.push(&config, batch.clone()).await.unwrap();
        assert_eq!(steps.rows.len(), 1, "a step holds the batch as one slice");
        let (_, one) = row_size(&rows[..1]).unwrap();
        let one = one - ROW_OVERHEAD_BYTES;
        // Two rows fit a group, three do not; the five come as one batch, as
        // the rows of an API envelope do.
        config.writer.commit.group_max_bytes =
            fyrr_core::units::ByteSize::bytes(ROW_OVERHEAD_BYTES + 2 * one + one / 2);
        // A live store in the supplied session serves every fragment,
        // including the last partial step.
        fyrr_storage::written::enable();
        let uri = fyrr_storage::dataset_uri(&config);
        let session = Arc::new(lance::session::Session::default());
        let registry = session.store_registry();
        let (_store, _) = lance::io::ObjectStore::from_uri_and_params(
            registry.clone(),
            &uri,
            &crate::prepare::store_params(&config).unwrap(),
        )
        .await
        .unwrap();
        let before = registry.stats();
        let fragments = write_rows(&config, vec![batch], Some(session))
            .await
            .unwrap();
        let after = registry.stats();
        assert!(after.hits >= before.hits + 3, "{before:?} -> {after:?}");
        assert_eq!(after.misses, before.misses);
        let sizes: Vec<_> = fragments.iter().map(|f| f.physical_rows.unwrap()).collect();
        assert_eq!(
            sizes,
            [2, 2, 1],
            "each step is within the bounds of a group"
        );
        // Under the default bounds of a group, two of five rows with 100 KiB of
        // metadata fit the bound of a column, three do not.
        let wide = |root: &str| {
            let state = DocumentState {
                revision: Some("r".repeat(100 * 1024)),
                ..Default::default()
            };
            let element = config.namespace.settings.dense_element;
            marker_row(config.embedding.dimensions, element, "source", root, &state).unwrap()
        };
        let rows: Vec<_> = (0..5).map(|n| wide(&format!("root-{n}"))).collect();
        let batch = arrow_select::concat::concat_batches(&rows[0].schema(), &rows).unwrap();
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::gib(4);
        for rows in [vec![batch], rows] {
            let mut steps = Steps {
                column: 250 * 1024,
                ..Default::default()
            };
            for batch in rows {
                steps.push(&config, batch).await.unwrap();
            }
            let fragments = steps.finish(&config).await.unwrap();
            let sizes: Vec<_> = (fragments.iter())
                .map(|f| f.physical_rows.unwrap())
                .collect();
            assert_eq!(sizes, [2, 2, 1], "no column of a step is over its bound");
        }
        std::fs::remove_dir_all(&directory).ok();
    }

    /// An envelope of another kind than the stage that takes it is refused.
    #[tokio::test]
    async fn an_envelope_of_another_kind_is_refused() {
        let (config, _) = crate::lease::tests::local_config("other-kind");
        let path = crate::repo().join("fixtures/contracts/prepared-envelope/permissions.json");
        let envelope: PreparedEnvelope =
            fyrr_core::parse_contract(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(
            initial_deletes(&config, &envelope, 1).await.unwrap_err(),
            WriterError::EnvelopeInvalid
        );
    }
}
