//! Logical-key apply. State is carried by the published Lance rows, never an S3 mutable map.
use crate::{Result, WriterError};
use futures::TryStreamExt;
mod content_apply;
mod row_state;

/// What the content of a publication wrote.
#[derive(Debug, Default)]
pub(crate) struct Written {
    /// The rows that each document, by source and root, was last replaced with.
    pub rows: BTreeMap<(String, String), u32>,
    /// The changes, by envelope and root, whose condition was not met in an
    /// envelope with filters, which may write the document on their own.
    pub skipped: BTreeSet<(String, String)>,
}

/// How many of the patches and the changes with a condition of an envelope a
/// publication applied and serves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Applied {
    pub patched: u64,
    pub upserted: u64,
    pub deleted: u64,
}

pub(crate) use content_apply::content;
pub(crate) use row_state::{
    DocumentState, PermissionState, container_token, keys_filter, rows_filter, states,
};
pub(crate) use row_state::{
    OWN_READERS, SourceTokens, effective_readers, has_readers, marker_row, own_readers, with_patch,
    with_state, with_typed,
};
pub use row_state::{permission_readers, reader_token, state, state_source, strings, tokens};

use arrow_array::{
    Array, ArrayRef, FixedSizeListArray, ListArray, RecordBatch, RecordBatchIterator, StringArray,
};
use fyrr_core::config::{Config, DenseElement};
use fyrr_core::envelope::*;
use fyrr_reader::embedding::digest;
use fyrr_reader::storage::{namespace_store, sql};
use lance::Dataset;
use lance::dataset::WriteParams;
use lance::dataset::fragment::write::FragmentCreateBuilder;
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
        schema_version: ENVELOPE_CONTRACT_VERSION,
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
    fyrr_reader::storage::observed_durability(config)?
        .persist()
        .await?;
    let path = root
        .join("rejections")
        .join(format!("{}.json", envelope.envelope_id));
    match crate::prepare::put_immutable(store.as_ref(), &path, &marker).await {
        Ok(()) => fyrr_reader::metrics::add(&crate::telemetry::REJECTED_ENVELOPES, &[], 1),
        // A marker written before, by a commit that did not live to publish it,
        // stands with its own reason: this one is a retry, not a second rejection.
        Err(WriterError::ImmutableObjectConflict) => {
            let written: RejectionMarker =
                fyrr_reader::storage::read_contract(store.as_ref(), &path).await?;
            if written.envelope_id != marker.envelope_id {
                return Err(WriterError::ImmutableObjectConflict);
            }
        }
        Err(error) => return Err(error),
    }
    rejected.push(envelope.envelope_id.clone());
    Ok(())
}
/// What it means that the rows of `envelope` cannot be read now. That refuses no write
/// of the API. A connector's envelope is refused and prepared again: it waits for days,
/// and would hold the other sources that long. With `retry`, of the first publication
/// of connectors, which a refusal fails whole, the commit is tried again.
fn unread(envelope: &PreparedEnvelope, retry: bool) -> WriterError {
    match retry || envelope.source_id == fyrr_core::connector::API_SOURCE_ID {
        true => WriterError::StorageUnavailable,
        false => WriterError::ChangedRowsInvalid,
    }
}
pub(crate) async fn verify_files(
    config: &Config,
    envelope: &PreparedEnvelope,
    payload: &ContentPayload,
    retry: bool,
) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    for fragment in &payload.fragments {
        if fragment
            .files
            .iter()
            .any(|file| !file.path.starts_with("data/") || file.path.contains(".."))
        {
            return Err(WriterError::ChangedRowsInvalid);
        }
        let paths: Vec<_> = fragment
            .files
            .iter()
            .map(|file| file.path.clone())
            .collect();
        let (files, binding) = crate::prepare::bind_files(store.as_ref(), &root, &paths)
            .await
            .map_err(|error| match error {
                // It was read when it was written, and storage shows a written file
                // from then on: it was deleted.
                object_store::Error::NotFound { .. } => WriterError::ChangedRowsInvalid,
                _ => unread(envelope, retry),
            })?;
        if files != fragment.files || fragment.digest != binding {
            return Err(WriterError::ChangedRowsInvalid);
        }
    }
    Ok(())
}
/// Whether this build commits `payload`: fragments of its table major and,
/// once the table exists, a table that holds connector maps in their rows.
/// Anything else was written before table 2.0, and its namespace is
/// recreated, never upgraded.
pub(crate) fn check_table(payload: &ContentPayload, dataset: Option<&Dataset>) -> Result<()> {
    if payload.table_schema_version.major != TABLE_SCHEMA_VERSION.major
        || dataset.is_some_and(|dataset| dataset.schema().field("connector_map").is_none())
    {
        return Err(WriterError::NamespaceLayoutOld);
    }
    Ok(())
}
async fn fragment_rows(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    payload: &ContentPayload,
    retry: bool,
) -> Result<RecordBatch> {
    verify_files(config, envelope, payload, retry).await?;
    let fragments = payload
        .fragments
        .iter()
        .map(|f| {
            serde_json::from_value(f.lance_fragment.clone())
                .map_err(|_| WriterError::ChangedRowsInvalid)
        })
        .collect::<Result<Vec<_>, _>>()?;
    if fragments.is_empty() {
        return Ok(RecordBatch::new_empty(crate::prepare::schema(
            config.embedding.dimensions,
            config.namespace.settings.dense_element,
        )));
    }
    dataset
        .scan()
        .with_fragments(fragments)
        .try_into_batch()
        .await
        .map_err(|error| match error {
            // Bound just now and gone: deleted, as `verify_files` judges it.
            lance::Error::NotFound { .. } if retry => WriterError::ChangedRowsInvalid,
            _ => unread(envelope, retry),
        })
}
/// Writes `rows` in [`Steps`]: the caller stages them as one change of the
/// dataset, so what it rewrites is never refused for its size.
pub(crate) async fn write_rows(
    config: &Config,
    rows: Vec<RecordBatch>,
) -> Result<Vec<serde_json::Value>> {
    let mut steps = Steps::default();
    for row in rows {
        steps.push(config, row).await?;
    }
    steps.finish(config).await
}

/// Writes `rows` as data files, unbounded: the caller bounds what it holds.
async fn write_fragments(
    config: &Config,
    rows: Vec<RecordBatch>,
) -> Result<Vec<serde_json::Value>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let params = WriteParams {
        store_params: Some(crate::prepare::store_params(config)?),
        ..Default::default()
    };
    // Rows with attribute columns and rows without (a document's marker) are
    // written apart: a fragment has one schema.
    let dimensions = config.embedding.dimensions;
    let element = config.namespace.settings.dense_element;
    let built_in = crate::prepare::schema(dimensions, element).fields().len();
    let mut groups: Vec<(arrow_schema::SchemaRef, Vec<RecordBatch>)> = Vec::new();
    for row in rows {
        let extra: Vec<_> = row
            .schema()
            .fields()
            .iter()
            .skip(built_in)
            .map(|f| arrow_schema::Field::new(f.name(), f.data_type().clone(), true))
            .collect();
        let schema = crate::prepare::schema_with(dimensions, element, extra);
        match groups.iter_mut().find(|(known, _)| *known == schema) {
            Some((_, batches)) => batches.push(row),
            None => groups.push((schema, vec![row])),
        }
    }
    let mut fragments = Vec::new();
    for (schema, batches) in groups {
        // One batch per schema: Lance writes each batch it is given apart, so
        // rows held one by one would cost their write per row.
        let batch = arrow_select::concat::concat_batches(&schema, &batches)
            .map_err(|_| WriterError::FragmentWriteFailed)?;
        drop(batches);
        fragments.extend(
            FragmentCreateBuilder::new(&fyrr_reader::storage::dataset_uri(config))
                .write_params(&params)
                .write_fragments(RecordBatchIterator::new([Ok(batch)], schema))
                .await
                .map_err(|_| WriterError::FragmentWriteFailed)?,
        );
    }
    fragments
        .into_iter()
        .map(|f| serde_json::to_value(f).map_err(|_| WriterError::PreparedFragmentInvalid))
        .collect()
}

pub(crate) const ROW_OVERHEAD_BYTES: u64 = 16384;

/// Adds the rows of `batch`, loaded from storage, to the `(rows, bytes)` held so
/// far, the lists of a multi-vector attribute included, and checks the total
/// against the bounds of a group: a patch holds the stored rows it loads, so
/// those that are too many are refused as they are loaded.
pub(crate) fn hold_rows(config: &Config, held: &mut (u64, u64), batch: &RecordBatch) -> Result<()> {
    let (count, bytes) = row_size(std::slice::from_ref(batch))?;
    held.0 = held.0.saturating_add(count);
    held.1 = held
        .1
        .saturating_add(bytes.saturating_sub(ROW_OVERHEAD_BYTES));
    if held.0 > fyrr_reader::storage::group_max_rows()
        || held.1.saturating_add(ROW_OVERHEAD_BYTES) > config.writer.commit.group_max_bytes.as_u64()
    {
        return Err(WriterError::EnvelopeBoundsInvalid);
    }
    Ok(())
}

pub(crate) fn row_size(rows: &[RecordBatch]) -> Result<(u64, u64)> {
    let count = rows.iter().map(|b| b.num_rows() as u64).sum::<u64>();
    let bytes = rows
        .iter()
        .flat_map(|b| b.columns())
        .try_fold(ROW_OVERHEAD_BYTES, |sum, a| {
            sum.checked_add(column_size(a)?)
                .ok_or(WriterError::EnvelopeBoundsInvalid)
        })?;
    Ok((count, bytes))
}

fn column_size(a: &ArrayRef) -> Result<u64> {
    if let Some(list) = a.as_any().downcast_ref::<ListArray>() {
        let mut bytes = (list.len() as u64 + 1) * 4 + list.len().div_ceil(8) as u64;
        for row in 0..list.len() {
            if !list.is_null(row) {
                bytes += list
                    .value(row)
                    .to_data()
                    .get_slice_memory_size()
                    .map_err(|_| WriterError::ChangedRowsInvalid)? as u64;
            }
        }
        return Ok(bytes);
    }
    let bytes = a.to_data().get_slice_memory_size();
    Ok(bytes.map_err(|_| WriterError::ChangedRowsInvalid)? as u64)
}

/// What a column of strings holds at most in one batch: the offsets of its array, and
/// of the strings of its lists, have 32 bits.
pub(crate) const COLUMN_BYTES: u64 = 3 * 512 * 1024 * 1024;

/// Whether the offsets of an array of `kind` count bytes.
fn of_strings(kind: &arrow_schema::DataType) -> bool {
    use arrow_schema::DataType::{Binary, List, Utf8};
    match kind {
        Utf8 | Binary => true,
        List(item) => matches!(item.data_type(), Utf8 | Binary),
        _ => false,
    }
}
/// Genesis deletes need the same published tombstone authority as later Updates.
pub(crate) async fn initial_deletes(
    config: &Config,
    envelope: &PreparedEnvelope,
    sequence: u64,
) -> Result<Vec<serde_json::Value>> {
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
            marker_row(
                config.embedding.dimensions,
                config.namespace.settings.dense_element,
                &envelope.source_id,
                &d.root_id,
                &state,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    write_rows(config, rows).await
}

/// The exact prepared fragments, including undeclared rows, are checked on both publication paths.
/// `retry`: rows that cannot be read now are `StorageUnavailable`, whatever the source.
pub(crate) async fn verified_staged(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    retry: bool,
) -> Result<RecordBatch> {
    let EnvelopePayload::Content(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    let staged = fragment_rows(config, dataset, envelope, payload, retry).await?;
    let documents: BTreeMap<_, _> = payload
        .documents
        .iter()
        .map(|d| (d.root_id.as_str(), d))
        .collect();
    if documents.len() != payload.documents.len() {
        return Err(WriterError::DuplicateDocumentChange);
    }
    let mut counts = BTreeMap::new();
    let mut keys = BTreeSet::new();
    for row in 0..staged.num_rows() {
        let root = strings(&staged, "root_id")?.value(row);
        let Some(document) = documents.get(root) else {
            return Err(WriterError::ChangedRowsInvalid);
        };
        if strings(&staged, "source_id")?.value(row) != envelope.source_id
            || Some(strings(&staged, "source_revision")?.value(row))
                != document.source_revision.as_deref()
            || document.intent != DocumentIntent::Replace
            || !keys.insert((root, strings(&staged, "record_id")?.value(row)))
            || !valid_vector(&staged, row, config.embedding.dimensions)?
            || strings(&staged, "searchable_text")?.value(row).is_empty()
        {
            return Err(WriterError::ChangedRowsInvalid);
        }
        *counts.entry(root).or_insert(0u32) += 1;
    }
    if payload
        .documents
        .iter()
        .any(|d| counts.get(d.root_id.as_str()).copied().unwrap_or(0) != d.records)
    {
        return Err(WriterError::ChangedRowsInvalid);
    }
    Ok(staged)
}

pub fn complete_read(envelope: &PreparedEnvelope) -> bool {
    match &envelope.payload {
        EnvelopePayload::Permissions(p) => p.complete_read,
        EnvelopePayload::Members(p) => p.complete_read,
        _ => envelope.advances_cursor,
    }
}

/// Per-row permissions are reapplied from their separate revision before content,
/// in the publication `sequence`.
/// The rows of a page of changed roots are read with one scan, [`STEP_ROWS`] at a
/// time, and written in steps of at most a group's rows and bytes, a row alone
/// being a step, so that an envelope is never refused for what it rewrites: the
/// steps are staged as one change of the dataset.
pub(crate) async fn permissions(
    config: &Config,
    dataset: &Dataset,
    envelope: &PreparedEnvelope,
    sequence: u64,
) -> Result<(Vec<String>, Vec<serde_json::Value>)> {
    let EnvelopePayload::Permissions(payload) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
    let roots = payload
        .documents
        .iter()
        .map(|d| d.root_id.clone())
        .collect::<Vec<_>>();
    let previous = states(dataset, &envelope.source_id, &roots).await?;
    let mut steps = Steps::default();
    // Each changed document, with its state and permission.
    let mut writes = Vec::new();
    for document in &payload.documents {
        let mut state = previous.get(&document.root_id).cloned().unwrap_or_default();
        // Only a first publication applies content before permissions. There, as
        // in every other, a delete ends the rights that are published with it.
        if state.deleted && state.publication_sequence == sequence {
            continue;
        }
        if state
            .permission
            .as_ref()
            .is_some_and(|p| p.revision.as_ref() == Some(&document.permission_revision))
        {
            continue;
        }
        let permission = PermissionState {
            revision: Some(document.permission_revision.clone()),
            readers: {
                let mut readers = document.readers.clone();
                for id in &document.containers {
                    readers.push(container_token(config, &envelope.source_id, id)?);
                }
                readers.sort();
                readers.dedup();
                readers
            },
            containers: document.containers.clone(),
        };
        state.permission = Some(permission);
        writes.push((document.root_id.clone(), state));
    }
    // The rows of the changed roots, a page of roots at a time.
    for page in writes.chunks(256) {
        let mut of_root: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
        for (at, (root, ..)) in page.iter().enumerate() {
            of_root.entry(root.as_str()).or_default().push(at);
        }
        let roots: Vec<String> = of_root.keys().map(|root| (*root).to_owned()).collect();
        let mut scan = dataset.scan();
        scan.filter(&keys_filter(&envelope.source_id, &roots))
            .map_err(|_| WriterError::ChangedRowsInvalid)?;
        let mut stream = in_steps(&mut scan)
            .try_into_stream()
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?;
        let mut found = vec![false; page.len()];
        while let Some(rows) = stream
            .try_next()
            .await
            .map_err(|_| WriterError::ChangedRowScanFailed)?
        {
            for row in 0..rows.num_rows() {
                let root = strings(&rows, "root_id")?.value(row);
                for &at in of_root.get(root).ok_or(WriterError::ChangedRowsInvalid)? {
                    let (_, state) = &page[at];
                    let permission = state
                        .permission
                        .as_ref()
                        .ok_or(WriterError::ChangedRowsInvalid)?;
                    found[at] = true;
                    let tokens = if strings(&rows, "source_id")?.value(row)
                        == state_source(&envelope.source_id)
                    {
                        Vec::new()
                    } else {
                        effective_readers(own_readers(&rows, row)?.as_deref(), &permission.readers)
                    };
                    steps
                        .push(config, with_state(&rows.slice(row, 1), state, &tokens)?)
                        .await?;
                }
            }
        }
        for ((root, state), found) in page.iter().zip(found) {
            if !found {
                let marker = marker_row(
                    config.embedding.dimensions,
                    config.namespace.settings.dense_element,
                    &envelope.source_id,
                    root,
                    state,
                )?;
                steps.push(config, marker).await?;
            }
        }
    }
    let changed = writes
        .iter()
        .map(|(root, _)| root.clone())
        .collect::<Vec<_>>();
    Ok((
        deleted(&envelope.source_id, &changed),
        steps.finish(config).await?,
    ))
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

/// The rows that a scan of rows with their metadata reads at a time, and about the
/// bytes of them.
pub(crate) const STEP_ROWS: usize = 64;
const STEP_BYTES: u64 = 64 * 1024 * 1024;
/// What the metadata of a row holds at most, escaped as JSON: the IDs of its document's
/// containers, the tokens of these and of its readers, and those of its section.
const MAX_ROW_METADATA: usize =
    fyrr_core::limits::MAX_READERS * ((2 * fyrr_core::limits::MAX_ID_BYTES + 3) + 3 * 80);
// Lance reads the rows of a step that it found without an index as one batch, whatever
// their bytes: a column of them fits an Arrow array.
const _: () = assert!(STEP_ROWS * MAX_ROW_METADATA < i32::MAX as usize);

/// Reads `scan` a step at a time, in one place for every scan of the commit that reads
/// the metadata of rows. With a bound on bytes Lance joins the batches of no two
/// fragments that an index found.
pub(crate) fn in_steps(
    scan: &mut lance::dataset::scanner::Scanner,
) -> &lance::dataset::scanner::Scanner {
    scan.batch_size(STEP_ROWS)
        .batch_size_bytes(STEP_BYTES)
        .batch_readahead(1)
        .fragment_readahead(1)
}

/// Rows written in steps of at most a group's rows and bytes, and of no column of
/// strings over [`COLUMN_BYTES`], or of one row that is over them alone: the rows of
/// a step not yet written, and the fragments of those written.
pub(crate) struct Steps {
    rows: Vec<RecordBatch>,
    held: (u64, u64),
    /// The bytes of each column of strings held, and their bound.
    columns: Vec<u64>,
    column: u64,
    fragments: Vec<serde_json::Value>,
}

impl Default for Steps {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            held: (0, 0),
            columns: Vec::new(),
            column: COLUMN_BYTES,
            fragments: Vec::new(),
        }
    }
}

impl Steps {
    /// Holds the rows of `batch`, and writes the step held first when a row
    /// would put it over. The rows of `batch` in one step are held as one
    /// slice: a step of one-row batches costs its write per row.
    pub(crate) async fn push(&mut self, config: &Config, batch: RecordBatch) -> Result<()> {
        let mut start = 0;
        for row in 0..batch.num_rows() {
            let one = batch.slice(row, 1);
            let sizes = one.columns().iter().map(column_size);
            let mut sizes = sizes.collect::<Result<Vec<_>>>()?;
            let bytes = sizes.iter().sum::<u64>();
            for (size, field) in sizes.iter_mut().zip(one.schema().fields()) {
                if !of_strings(field.data_type()) {
                    *size = 0;
                }
            }
            if self.columns.len() < sizes.len() {
                self.columns.resize(sizes.len(), 0);
            }
            if (!self.rows.is_empty() || row > start)
                && (self.held.0 + 1 > fyrr_reader::storage::group_max_rows()
                    || (self.columns.iter().zip(&sizes))
                        .any(|(held, size)| held + size > self.column)
                    || ROW_OVERHEAD_BYTES
                        .saturating_add(self.held.1)
                        .saturating_add(bytes)
                        > config.writer.commit.group_max_bytes.as_u64())
            {
                if row > start {
                    self.rows.push(batch.slice(start, row - start));
                }
                start = row;
                self.held = (0, 0);
                self.columns.fill(0);
                let full = std::mem::take(&mut self.rows);
                self.fragments.extend(write_fragments(config, full).await?);
            }
            self.held = (self.held.0 + 1, self.held.1.saturating_add(bytes));
            for (held, size) in self.columns.iter_mut().zip(sizes) {
                *held += size;
            }
        }
        if batch.num_rows() > start {
            self.rows.push(batch.slice(start, batch.num_rows() - start));
        }
        Ok(())
    }

    /// Writes the step held and gives the fragments of every step.
    pub(crate) async fn finish(mut self, config: &Config) -> Result<Vec<serde_json::Value>> {
        self.fragments
            .extend(write_fragments(config, self.rows).await?);
        Ok(self.fragments)
    }
}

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
) -> Result<Option<(Vec<String>, Vec<serde_json::Value>, bool)>> {
    let EnvelopePayload::Reconcile(listing) = &envelope.payload else {
        return Err(WriterError::EnvelopeInvalid);
    };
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
    // The parts of a listing are the links before its last one on the chain its
    // cursor confirmed: one a worker left unconfirmed is never a part. A part
    // that is not there, or is of another read, leaves the listing incomplete.
    let (store, root) = namespace_store(config)?;
    let mut present: BTreeSet<_> = listing.root_ids.iter().cloned().collect();
    let mut previous = envelope.previous.clone();
    for part in (0..listing.part).rev() {
        let Some(id) = previous else {
            return Ok(None);
        };
        let Some(before) = crate::commit::stored_link(store.as_ref(), &root, &id).await? else {
            return Ok(None);
        };
        let Some(p) = part_of(&before, part, envelope) else {
            return Ok(None);
        };
        present.extend(p.root_ids.iter().cloned());
        previous = before.previous;
    }
    // Listing necessarily visits all IDs, but projects no text/vector and bounds the delete output.
    // Of the markers only a purged document's holds rights that a delete ends: a permissions
    // read may name a document before its first content.
    let mut stream = listing_scan(dataset, &envelope.source_id)?
        .try_into_stream()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?;
    let mut selected = BTreeMap::new();
    let mut bytes = 16384u64;
    let mut full = false;
    let mut taken_read = false;
    while let Some(batch) = stream
        .try_next()
        .await
        .map_err(|_| WriterError::ChangedRowScanFailed)?
    {
        for row in 0..batch.num_rows() {
            let root = strings(&batch, "root_id")?.value(row);
            let spared =
                |delivered: &BTreeSet<String>| delivered.contains(&digest(root.as_bytes()));
            // A listed or delivered root, nearly every one, is kept without
            // reading its state.
            if present.contains(root) || spared(&delivered) || selected.contains_key(root) {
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
                    config.embedding.dimensions,
                    config.namespace.settings.dense_element,
                    &envelope.source_id,
                    root,
                    &current,
                )?;
                let estimate = marker.get_array_memory_size() as u64 + 4096;
                if bytes.saturating_add(estimate) > config.writer.commit.group_max_bytes.as_u64() {
                    if selected.is_empty() {
                        return Err(WriterError::EnvelopeBoundsInvalid);
                    }
                    full = true;
                    break;
                }
                bytes += estimate;
                selected.insert(root.to_owned(), marker);
                if selected.len() as u64 >= fyrr_reader::storage::group_max_rows() {
                    break;
                }
            }
        }
        if full || selected.len() as u64 >= fyrr_reader::storage::group_max_rows() {
            break;
        }
    }
    if selected.is_empty() {
        return Ok(Some((Vec::new(), Vec::new(), true)));
    }
    let (roots, rows): (Vec<String>, Vec<_>) = selected.into_iter().unzip();
    Ok(Some((
        deleted(&envelope.source_id, &roots),
        write_rows(config, rows).await?,
        false,
    )))
}

/// The rows of a source that a listing is held against: all of them, so the scan keeps
/// Lance's rows of a batch and its read-ahead. With the bound on bytes, as in
/// [`in_steps`], Lance joins no two fragments that an index found; read early, rows that
/// no index finds are not fetched apart, as one batch whatever their bytes.
fn listing_scan(dataset: &Dataset, source: &str) -> Result<lance::dataset::scanner::Scanner> {
    let mut scan = dataset.scan();
    scan.project(&["source_id", "root_id", "metadata_json"])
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

/// The most roots that one scan of [`verify_publication`] or of the stored state of
/// a content change reads. Each scan reads every fragment that no index covers yet,
/// which a publication of many documents has just written: 50,000 documents in
/// pages of 1,000 read those fragments 50 times.
const PAGE_ROOTS: usize = 10_000;
/// The roots a page takes whatever their rows: a page of [`verify_publication`]
/// holds what it found of each, the IDs of its rows too.
const PAGE_MIN_ROOTS: usize = 1_000;
/// The rows past which a page of more than [`PAGE_MIN_ROOTS`] roots ends: those of
/// 1,000 documents of 50 rows each.
const PAGE_ROWS: u64 = 50_000;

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
fn verified_pages<'a>(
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
            scan.filter(&keys_filter(source_id, page))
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

/// Whether the stored vector of `row` has the namespace's dimension, only finite
/// numbers (of one of the two element types) and a nonzero one.
pub(crate) fn valid_vector(batch: &RecordBatch, row: usize, dimensions: u32) -> Result<bool> {
    let values = batch
        .column_by_name("vector")
        .and_then(|a| a.as_any().downcast_ref::<FixedSizeListArray>())
        .ok_or(WriterError::ChangedRowsInvalid)?
        .value(row);
    Ok(
        fyrr_reader::embedding::stored_values(values.as_ref()).is_some_and(|values| {
            values.len() == dimensions as usize
                && values.iter().all(|v| v.is_finite())
                && values.iter().any(|v| *v != 0.0)
        }),
    )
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
    /// page (#908): 50,000 roots of a row or a few are 5 pages, not 50. Roots of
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
        let roots: Vec<_> = (0..32).map(|n| format!("root-{n}")).collect();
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
                if n + 1 == indexed {
                    use lance_index::IndexType::{BTree, Bitmap};
                    for (column, index) in [("root_id", BTree), ("source_id", Bitmap)] {
                        let params = lance_index::scalar::ScalarIndexParams::default();
                        written
                            .create_index(&[column], index, None, &params, true)
                            .await
                            .unwrap();
                    }
                }
            }
            let dataset = Dataset::open(directory.to_str().unwrap()).await.unwrap();
            let mut step = dataset.scan();
            step.filter(&keys_filter("one", &roots)).unwrap();
            let in_step = if indexed > 0 { 4 } else { STEP_ROWS };
            let listing = listing_scan(&dataset, "one").unwrap();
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
        // a step of one-row batches costs its write per row (#416).
        let mut steps = Steps::default();
        steps.push(&config, batch.clone()).await.unwrap();
        assert_eq!(steps.rows.len(), 1, "a step holds the batch as one slice");
        let (_, one) = row_size(&rows[..1]).unwrap();
        let one = one - ROW_OVERHEAD_BYTES;
        // Two rows fit a group, three do not; the five come as one batch, as
        // the rows of an API envelope do.
        config.writer.commit.group_max_bytes =
            fyrr_core::units::ByteSize::bytes(ROW_OVERHEAD_BYTES + 2 * one + one / 2);
        let mut steps = Steps::default();
        steps.push(&config, batch).await.unwrap();
        let fragments = steps.finish(&config).await.unwrap();
        let sizes: Vec<_> = fragments
            .iter()
            .map(|f| f["physical_rows"].as_u64().unwrap())
            .collect();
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
                .map(|f| f["physical_rows"].as_u64().unwrap())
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
