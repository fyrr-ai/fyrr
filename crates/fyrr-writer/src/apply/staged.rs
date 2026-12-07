//! The checks of what an envelope staged: its files, its table and its rows.
use super::strings;
use crate::{Result, WriterError};
use arrow_array::{Array, FixedSizeListArray, RecordBatch};
use fyrr_core::config::Config;
use fyrr_core::envelope::{
    ContentPayload, DocumentIntent, EnvelopePayload, PreparedEnvelope, TABLE_SCHEMA_VERSION,
};
use fyrr_reader::storage::namespace_store;
use lance::Dataset;
use std::collections::{BTreeMap, BTreeSet};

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
