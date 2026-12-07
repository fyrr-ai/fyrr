//! Rust preparation inside a source's worker; envelope durability precedes cursor advancement.

use crate::{Result, WriterError};
mod page;
use page::content_page;

use crate::embedding::WriterEmbedding;
use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::types::{Float16Type, Float32Type};
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray, Float64Array,
    Int64Array, LargeBinaryArray, ListArray, RecordBatch, RecordBatchIterator, StringArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow_buffer::{Buffer, NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use fyrr_core::config::{Config, DenseElement, PermissionsMode, ProcessEnvironment};
use fyrr_core::connector::{ChangeOp, ConnectorBatch, CursorState, DocumentChange, SyncKind};
use fyrr_core::envelope::*;
use fyrr_core::{Contract, write_contract};
use fyrr_reader::embedding::{digest, identity};
use fyrr_reader::storage::{dataset_uri, namespace_store};
use lance::dataset::WriteParams;
use lance::dataset::fragment::write::FragmentCreateBuilder;
use lance::dataset::progress::WriteFragmentProgress;
use lance::io::{ObjectStoreParams, StorageOptionsAccessor};
use lance_table::format::Fragment;
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, path::Path};
use std::sync::Arc;

/// The `vector` column of `rows`, in the namespace's element type.
pub(crate) fn vector_column<'a>(
    element: DenseElement,
    dimensions: u32,
    rows: impl Iterator<Item = &'a [f32]>,
) -> ArrayRef {
    nullable_vector_column(element, dimensions, rows.map(Some))
}

/// The column of a named vector attribute: a row that is `None` is null.
pub(crate) fn nullable_vector_column<'a>(
    element: DenseElement,
    dimensions: u32,
    rows: impl Iterator<Item = Option<&'a [f32]>>,
) -> ArrayRef {
    // The dimension is at most 8192.
    let dimensions = dimensions as i32;
    match element {
        DenseElement::F16 => Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float16Type, _, _>(
                rows.map(|v| v.map(|v| v.iter().map(|x| Some(half::f16::from_f32(*x))))),
                dimensions,
            ),
        ),
        DenseElement::F32 => Arc::new(
            FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
                rows.map(|v| v.map(|v| v.iter().copied().map(Some))),
                dimensions,
            ),
        ),
    }
}

/// The type of a vector column: fixed-size lists of the element type.
pub(crate) fn vector_type(element: DenseElement, dimensions: u32) -> DataType {
    DataType::FixedSizeList(
        Arc::new(Field::new(
            "item",
            match element {
                DenseElement::F16 => DataType::Float16,
                DenseElement::F32 => DataType::Float32,
            },
            true,
        )),
        dimensions as i32,
    )
}

/// The type of the column of a named vector attribute: a list of vectors when
/// it is multi-vector.
pub(crate) fn named_vector_type(
    element: DenseElement,
    spec: &fyrr_core::attributes::VectorAttribute,
) -> DataType {
    let vector = vector_type(element, spec.dimensions);
    if spec.multi {
        DataType::List(Arc::new(Field::new("item", vector, true)))
    } else {
        vector
    }
}

/// The column of a named vector attribute: a row that is `None` is null. A row
/// of a multi-vector attribute is its vectors one after the other, and a row
/// with none is null too.
pub(crate) fn named_vector_column<'a>(
    element: DenseElement,
    spec: &fyrr_core::attributes::VectorAttribute,
    rows: impl Iterator<Item = Option<&'a [f32]>>,
) -> ArrayRef {
    if !spec.multi {
        return nullable_vector_column(element, spec.dimensions, rows);
    }
    let dimensions = spec.dimensions as usize;
    let mut offsets = vec![0_i32];
    let mut valid = Vec::new();
    let mut vectors = Vec::new();
    for row in rows {
        let row = row.filter(|row| !row.is_empty());
        valid.push(row.is_some());
        vectors.extend(row.into_iter().flat_map(|row| row.chunks_exact(dimensions)));
        // A row holds at most as many vectors as its request's body has bytes.
        offsets.push(i32::try_from(vectors.len()).unwrap_or(i32::MAX));
    }
    let values = nullable_vector_column(element, spec.dimensions, vectors.into_iter().map(Some));
    Arc::new(ListArray::new(
        Arc::new(Field::new(
            "item",
            vector_type(element, spec.dimensions),
            true,
        )),
        OffsetBuffer::new(offsets.into()),
        values,
        Some(NullBuffer::from(valid)),
    ))
}

pub fn schema(dimensions: u32, element: DenseElement) -> Arc<Schema> {
    schema_with(dimensions, element, Vec::new())
}

/// The built-in columns and then `extra`: a namespace's attribute columns.
pub fn schema_with(dimensions: u32, element: DenseElement, extra: Vec<Field>) -> Arc<Schema> {
    let strings = DataType::List(Arc::new(Field::new("item", DataType::Utf8, false)));
    let mut fields = vec![
        Field::new("source_id", DataType::Utf8, false),
        Field::new("root_id", DataType::Utf8, false),
        Field::new("record_id", DataType::Utf8, false),
        Field::new("source_revision", DataType::Utf8, false),
        Field::new("readers", strings.clone(), false),
        Field::new("vector", vector_type(element, dimensions), false),
        Field::new("searchable_text", DataType::Utf8, false),
        Field::new("metadata_json", DataType::Utf8, false),
        Field::new("record_order", DataType::UInt64, true),
        Field::new("connector_map", DataType::LargeBinary, true),
        Field::new("source_uri", DataType::Utf8, true),
        Field::new("source_type", DataType::Utf8, true),
        Field::new("project", DataType::Utf8, true),
        Field::new("author", DataType::Utf8, true),
        Field::new(
            "updated_at",
            DataType::Timestamp(arrow_schema::TimeUnit::Microsecond, Some("UTC".into())),
            true,
        ),
        Field::new("attributes", strings, true),
    ];
    fields.extend(extra);
    Arc::new(Schema::new(fields))
}

pub fn store_params(config: &Config) -> Result<ObjectStoreParams> {
    Ok(ObjectStoreParams {
        storage_options_accessor: Some(Arc::new(StorageOptionsAccessor::with_static_options(
            config
                .storage
                .object_store_options(&ProcessEnvironment)
                .map_err(|_| WriterError::StorageConfigurationInvalid)?
                .into_map()
                .into_iter()
                .collect(),
        ))),
        ..fyrr_reader::storage::native_store_params(None)
    })
}

pub fn chunk_identity() -> ChunkProfileIdentity {
    ChunkProfileIdentity {
        name: "whole-unit-v5".into(),
        max_unit_bytes: 16384,
        overlap_bytes: 0,
        digest: digest(b"whole-unit-v5:utf8:16384:no-overlap:structural-boundaries:stable-section-location-record-identities"),
    }
}

pub async fn put_immutable<T: Contract>(
    store: &dyn ObjectStore,
    path: &Path,
    value: &T,
) -> Result<()> {
    value
        .validate()
        .map_err(|_| WriterError::PublicationInvalid)?;
    put_encoded(store, path, write_contract(value)).await
}

/// Puts `bytes`, the encoding of a checked contract, once: an object that is
/// already there must hold exactly these bytes.
async fn put_encoded(store: &dyn ObjectStore, path: &Path, bytes: Vec<u8>) -> Result<()> {
    // One buffer: the payload shares it, and the comparison reads it.
    let payload = object_store::PutPayload::from(bytes);
    match store
        .put_opts(
            path,
            payload.clone(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(object_store::Error::AlreadyExists { .. })
        | Err(object_store::Error::Precondition { .. }) => {
            let existing = store.get(path).await?.bytes().await?;
            // A payload made from one buffer is one part.
            if payload.as_ref() == std::slice::from_ref(&existing) {
                Ok(())
            } else {
                Err(WriterError::ImmutableObjectConflict)
            }
        }
        Err(_) => Err(WriterError::StorageUnavailable),
    }
}

/// One document-level decision shared by quota admission and fragment preparation.
pub fn quarantine_reason(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    change: &DocumentChange,
) -> Option<&'static str> {
    let text_bytes = change
        .sections
        .iter()
        .map(|s| s.text.len() as u64)
        .sum::<u64>();
    let Ok((work, estimate, column)) = weigh_change(config, source, change) else {
        return Some(WriterError::DocumentInvalid.as_str());
    };
    // A delete carries only its ID: it is never quarantined for its size.
    if change.op != ChangeOp::Delete
        && (work > fyrr_reader::storage::group_max_rows()
            || column > crate::apply::COLUMN_BYTES
            || estimate.saturating_add(16384) > config.writer.commit.group_max_bytes.as_u64()
            || text_bytes > config.writer.document_max_bytes.as_u64())
    {
        return Some("document_oversized");
    }
    let sections = change
        .sections
        .iter()
        .map(|s| {
            s.location.as_ref().map_or_else(
                || change.root_id.clone(),
                |location| serde_json::to_string(location).unwrap_or_default(),
            )
        })
        .collect::<std::collections::BTreeSet<_>>();
    if change.validate().is_err()
        || sections.len() != change.sections.len()
        || change.sections.iter().any(|s| {
            s.text.is_empty()
                || s.text.contains('\0')
                // A vector is the record of one chunk, of the namespace's dimension.
                || s.vector.as_ref().is_some_and(|vector| {
                    crate::chunk::chunks(&s.text).len() != 1
                        || fyrr_reader::embedding::validate(
                            vector,
                            config.embedding.dimensions,
                            config.namespace.settings.dense_element,
                        )
                            .is_err()
                })
        })
    {
        return Some(WriterError::DocumentInvalid.as_str());
    }
    None
}

/// An unchanged observation carries no text or fragments, but keeps the same
/// pending presence of a replacement without rewriting the same revision.
pub enum ContentChange {
    /// A replacement or a delete, with the condition the stored document must meet.
    Write(Box<DocumentChange>, Option<fyrr_core::mcp::Filter>),
    Present(EnvelopeDocument),
    /// Deletes and patches of the documents that match a filter, which the
    /// committer finds when it applies the envelope.
    Where(Box<fyrr_core::envelope::FilterWrites>),
}
impl std::fmt::Debug for ContentChange {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Write(..) => "ContentChange::Write",
            Self::Present(_) => "ContentChange::Present",
            Self::Where(_) => "ContentChange::Where",
        })
    }
}

/// The records one change writes and its estimated size, the unit of an envelope's bounds.
/// The rows of `change`, its bytes in an envelope, and those of the widest column of
/// strings of its rows, as [`weigh_change`] bounds it.
fn weigh(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    change: &ContentChange,
) -> Result<(u64, u64, u64)> {
    match change {
        ContentChange::Write(change, condition) => {
            let (work, estimate, column) = weigh_change(config, source, change)?;
            let condition = match condition {
                Some(condition) => json_bytes(condition)?,
                None => 0,
            };
            Ok((work, estimate + condition, column))
        }
        // The documents it matches are not known yet: only the committer's
        // check of the records it really writes can refuse them.
        ContentChange::Where(writes) => Ok((1, json_bytes(writes)?, 0)),
        ContentChange::Present(document) => {
            let encoded = json_bytes(document)?;
            // The records a patch writes are weighed once for all patches of
            // an envelope, in `check_atomic`.
            let row = if document.intent == DocumentIntent::Patch {
                0
            } else {
                record_estimate(config)
            };
            Ok((1, encoded + row, 0))
        }
    }
}

fn weigh_change(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    change: &DocumentChange,
) -> Result<(u64, u64, u64)> {
    let encoded = json_bytes(change)?;
    // Every record of the document holds its connector map.
    let map = match change
        .metadata
        .as_ref()
        .and_then(|m| m.connector_map.as_ref())
    {
        Some(map) => json_bytes(map)?,
        None => 0,
    };
    let (mut work, mut column) = (1, 0u64);
    if change.op != ChangeOp::Delete {
        work = 0;
        // Every record holds the metadata of the document with its rights: the token of
        // each reader and container, and the ID of each container.
        let distinct =
            |ids: &[String]| ids.iter().collect::<std::collections::BTreeSet<_>>().len() as u64;
        let tokens = distinct(&change.readers) + distinct(&change.containers);
        let metadata = RECORD_METADATA_BYTES
            + json_bytes(&change.metadata).unwrap_or(0)
            + [&change.source_revision, &change.permission_revision]
                .into_iter()
                .flatten()
                .map(|revision| 2 * revision.len() as u64)
                .sum::<u64>()
            + TOKEN_BYTES * tokens
            + json_bytes(&change.containers)?;
        let fixed = source.permissions == PermissionsMode::Fixed;
        let attributes = json_bytes(&change.attributes)?;
        for section in &change.sections {
            let records = crate::chunk::chunks(&section.text).len() as u64;
            // The readers of a row: the source's where they are fixed, and the
            // containers of the document, unless the section states its own, which
            // are in the metadata, too.
            let (own, mut readers, containers) = match &section.readers {
                Some(own) => (own.len() as u64, own.len(), 0),
                None => (0, change.readers.len(), change.containers.len()),
            };
            if fixed {
                readers = source.readers.len();
            }
            let readers = (readers + containers) as u64;
            let widest = (metadata.saturating_sub(map) + TOKEN_BYTES * own)
                .max(TOKEN_BYTES * readers)
                .max(attributes);
            work += records;
            column = column.saturating_add(records.saturating_mul(widest));
        }
    }
    Ok((
        work,
        encoded + work.saturating_mul(record_estimate(config).saturating_add(map)),
        column,
    ))
}

/// The bytes of `value` as compact JSON, counted as they are written: a
/// document is weighed with no copy of its text and vectors.
fn json_bytes<T: serde::Serialize + ?Sized>(value: &T) -> Result<u64> {
    fyrr_core::limits::try_json_len(value)
        .map(|len| len as u64)
        .map_err(|_| WriterError::DocumentInvalid)
}

/// A hashed reader as JSON, and the metadata of a record but for what its document
/// states: IDs, digests, counts and names.
const TOKEN_BYTES: u64 = "\"tok:\",".len() as u64 + 64;
const RECORD_METADATA_BYTES: u64 = 512;

/// What a record adds to the size of an envelope besides its change. A
/// multi-vector attribute adds none: a record holds as many vectors as it
/// carries, which [`listed_bytes`] counts.
fn record_estimate(config: &Config) -> u64 {
    let dimensions = u64::from(config.embedding.dimensions)
        + config
            .namespace
            .settings
            .vectors
            .values()
            .filter(|vector| !vector.multi)
            .map(|vector| u64::from(vector.dimensions))
            .sum::<u64>();
    2048 + dimensions * config.namespace.settings.dense_element.bytes()
}

/// What the lists of the multi-vector attributes in `attributes` hold: the
/// vectors the rows carry, not the room a null row would take.
fn listed_bytes(config: &Config, attributes: &[(String, ArrayRef)]) -> u64 {
    config
        .namespace
        .settings
        .vectors
        .iter()
        .filter(|(_, spec)| spec.multi)
        .filter_map(|(name, spec)| {
            let (_, column) = attributes.iter().find(|(named, _)| named == name)?;
            let lists = column.as_any().downcast_ref::<ListArray>()?;
            Some(lists.values().len() as u64 * u64::from(spec.dimensions))
        })
        .sum::<u64>()
        .saturating_mul(config.namespace.settings.dense_element.bytes())
}

/// Of each multi-vector attribute in `attributes`, the most vectors one row
/// carries; none of an attribute whose rows carry none.
pub(crate) fn longest_lists(
    config: &Config,
    attributes: &[(String, ArrayRef)],
) -> std::collections::BTreeMap<String, u64> {
    config
        .namespace
        .settings
        .vectors
        .iter()
        .filter(|(_, spec)| spec.multi)
        .filter_map(|(name, _)| {
            let (_, column) = attributes.iter().find(|(named, _)| named == name)?;
            let lists = column.as_any().downcast_ref::<ListArray>()?;
            let offsets = lists.value_offsets();
            let longest = offsets.windows(2).map(|row| row[1] - row[0]).max()?;
            Some((name.clone(), u64::try_from(longest).ok()?)).filter(|(_, n)| *n > 0)
        })
        .collect()
}

/// What an envelope weighs before its first change.
const BASE_BYTES: u64 = 16384;

/// What the committer may write for a patched document: its record with the
/// text and every attribute at the largest its type holds, and what any record
/// takes besides. The stored record is what the patch keeps, so this is an upper
/// bound for all but a record with very many readers, which the committer
/// refuses when it is written.
pub(crate) fn patch_bound(config: &Config) -> u64 {
    patch_bytes(
        &config.namespace.settings.attributes,
        record_estimate(config),
    )
}
/// The part of `bound` that an envelope of `taken` bytes may weigh within
/// `max`. The estimate only groups envelopes: a patch is never refused for it
/// alone, and the committer refuses the rows that really overrun the limit.
pub(crate) fn within(bound: u64, max: u64, taken: u64) -> u64 {
    bound.min(max.saturating_sub(taken))
}
fn patch_bytes(attributes: &fyrr_core::attributes::AttributeSchema, record: u64) -> u64 {
    let attributes: u64 = attributes.values().map(|kind| value_bytes(*kind)).sum();
    crate::chunk::MAX_BYTES as u64 + attributes + record
}
/// The most a value of the type `kind` takes in its column.
fn value_bytes(kind: fyrr_core::attributes::AttributeType) -> u64 {
    use fyrr_core::attributes::{AttributeType as T, ElementType as E};
    match kind {
        T::String | T::Bytes => fyrr_core::limits::schema::MAX_VALUE_BYTES as u64,
        T::Int | T::Float | T::Datetime | T::Uint => 8,
        T::Uuid => 16,
        T::Bool => 1,
        // An element takes at least 2 bytes of a row, so a row holds at most
        // `ROW_MAX_BYTES / 2` of them. Strings share the row's bytes besides.
        T::Array(element) => {
            let count = crate::write_api::ROW_MAX_BYTES as u64 / 2;
            match element {
                E::String => crate::write_api::ROW_MAX_BYTES as u64 + 4 * count,
                element => count * value_bytes(element.scalar()),
            }
        }
    }
}

/// Whether `changes` fit the bounds of a single page, which one envelope must.
pub fn check_atomic(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: &[ContentChange],
    attributes: &[(String, ArrayRef)],
) -> Result<()> {
    let mut bytes = BASE_BYTES.saturating_add(listed_bytes(config, attributes));
    let mut column = 0u64;
    for change in changes {
        let (_, estimate, widest) = weigh(config, source, change)?;
        bytes = bytes.saturating_add(estimate);
        column = column.saturating_add(widest);
    }
    let patches = changes
        .iter()
        .filter(|change| {
            matches!(change, ContentChange::Present(d) if d.intent == DocumentIntent::Patch)
        })
        .count() as u64;
    bytes = bytes.saturating_add(within(
        patches.saturating_mul(patch_bound(config)),
        config.writer.commit.group_max_bytes.as_u64(),
        bytes,
    ));
    if bytes > config.writer.commit.group_max_bytes.as_u64() || column > crate::apply::COLUMN_BYTES
    {
        return Err(WriterError::EnvelopeBoundsInvalid);
    }
    Ok(())
}

/// The data files that are written for a page, from before storage has them: an
/// error does not tell whether it does.
#[derive(Debug, Default)]
pub(crate) struct Staged(std::sync::Mutex<Vec<String>>);
#[async_trait::async_trait]
impl WriteFragmentProgress for Staged {
    async fn begin(&self, fragment: &Fragment) -> lance::Result<()> {
        self.add(fragment.files.iter().map(|file| file.path.as_str()));
        Ok(())
    }
    async fn complete(&self, _: &Fragment) -> lance::Result<()> {
        Ok(())
    }
}
impl Staged {
    fn lock(&self) -> std::sync::MutexGuard<'_, Vec<String>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn add<'a>(&self, names: impl Iterator<Item = &'a str>) {
        self.lock().extend(names.map(|name| format!("data/{name}")));
    }

    /// Removes the files, which no version names; maintenance removes what is left
    /// when that fails.
    pub(crate) async fn remove(&self, config: &Config) {
        let Ok((store, root)) = namespace_store(config) else {
            return;
        };
        let files = self.lock().split_off(0);
        for file in files {
            let path = Path::from(format!("{root}/dataset.lance/{file}"));
            let _ = store.delete(&path).await;
        }
    }
}

/// One envelope for all of `changes`, which [`check_atomic`] holds to the
/// bounds of a single page: a request that does not fit is refused, never
/// split, so that it stays atomic. It is never stored: the committer that
/// publishes it gives it its place in the order.
pub(crate) async fn atomic(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    envelope_id: String,
    changes: Vec<ContentChange>,
    cache: &mut WriterEmbedding,
    attributes: &[(String, ArrayRef)],
    staged: &Arc<Staged>,
) -> Result<PreparedEnvelope> {
    let payload = page::stage(
        config, source, changes, &None, cache, false, attributes, staged,
    )
    .await?;
    Ok(PreparedEnvelope {
        schema_version: ENVELOPE_CONTRACT_VERSION,
        envelope_id,
        namespace: config.namespace.name.clone(),
        source_id: source.id.clone(),
        kind: SyncKind::Content,
        sequence: 0,
        rejection_generation: 0,
        cursor: fyrr_core::connector::CursorStep {
            start: None,
            end: "api".into(),
        },
        advances_cursor: false,
        base_head: None,
        created_at: fyrr_core::clock::now(),
        lease_generation: 0,
        previous: None,
        payload: EnvelopePayload::Content(payload),
    })
}

/// Split provider batches by actual inserted-record/delete-intent work, without
/// advancing the opaque provider cursor until the final durable sub-envelope.
/// `changes` in pages that each fit the bounds of a commit group, a change
/// that alone exceeds them in a page of its own.
fn pages(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    changes: Vec<ContentChange>,
) -> Result<Vec<Vec<ContentChange>>> {
    let mut pages = Vec::new();
    let mut page = Vec::new();
    let mut rows = 0u64;
    let mut bytes = 16384u64;
    let mut column = 0u64;
    for change in changes {
        let (work, estimate, widest) = weigh(config, source, &change)?;
        if !page.is_empty()
            && (rows.saturating_add(work) > fyrr_reader::storage::group_max_rows()
                || column.saturating_add(widest) > crate::apply::COLUMN_BYTES
                || bytes.saturating_add(estimate) > config.writer.commit.group_max_bytes.as_u64())
        {
            pages.push(std::mem::take(&mut page));
            rows = 0;
            bytes = 16384;
            column = 0;
        }
        rows = rows.saturating_add(work);
        bytes = bytes.saturating_add(estimate);
        column = column.saturating_add(widest);
        page.push(change);
    }
    if !page.is_empty() || pages.is_empty() {
        pages.push(page);
    }
    Ok(pages)
}

#[allow(clippy::too_many_arguments)]
pub async fn content(
    config: &Config,
    source: &fyrr_core::config::SourceConfig,
    batch: &ConnectorBatch,
    changes: Vec<ContentChange>,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base_head: Option<BaseHead>,
    cache: &mut WriterEmbedding,
    permission_stream: bool,
) -> Result<u64> {
    let pages = pages(config, source, changes)?;
    let count = pages.len();
    let mut quarantined = 0;
    for (index, page) in pages.into_iter().enumerate() {
        let last = index + 1 == count;
        let mut part = batch.clone();
        part.cursor.start = state.cursor.clone();
        if !last {
            part.cursor.end = state.cursor.clone().unwrap_or_default();
        }
        quarantined += content_page(
            config,
            source,
            &part,
            page,
            state,
            lease,
            base_head.clone(),
            cache,
            last,
            permission_stream,
        )
        .await?;
    }
    Ok(quarantined)
}

pub fn initial_cursor(config: &Config, source: &str, kind: SyncKind) -> CursorState {
    CursorState {
        schema_version: fyrr_core::connector::CURSOR_CONTRACT_VERSION,
        namespace: config.namespace.name.clone(),
        source_id: source.into(),
        kind,
        cursor: None,
        sequence: 0,
        rejection_generation: 0,
        // No read has completed yet: the kind is due at once.
        updated_at: chrono::DateTime::UNIX_EPOCH,
        lease: None,
        last: None,
        completed_generation: 0,
    }
}

/// What a permission read is compared with, to leave out what repeats the
/// published rights: a root whose permission revision is the one its rows hold,
/// which the committer would skip, and a container grant equal to the
/// published one. What the read keeps replaces them as it goes, so a later
/// batch is compared with the state the earlier ones make. It is used only
/// when nothing of the source waits to be published.
pub(crate) struct PermissionRepeats {
    dataset: Arc<lance::Dataset>,
    revisions: std::collections::BTreeMap<String, Option<String>>,
    grants: std::collections::BTreeMap<String, fyrr_core::connector::ContainerGrant>,
}

impl PermissionRepeats {
    pub(crate) async fn new(
        config: &Config,
        source: &str,
        dataset: Arc<lance::Dataset>,
    ) -> Result<Self> {
        Ok(Self {
            dataset,
            revisions: Default::default(),
            grants: crate::membership::published_container_grants(config, source).await?,
        })
    }

    /// Leaves out of `batch` the roots and grants that change nothing.
    pub(crate) async fn retain_changes(
        &mut self,
        config: &Config,
        source: &str,
        batch: &mut ConnectorBatch,
    ) -> Result<()> {
        let fyrr_core::connector::BatchBody::PermissionChanges {
            documents,
            container_grants,
        } = &mut batch.body
        else {
            return Err(WriterError::BatchInvalid);
        };
        let mut unknown: Vec<String> = documents
            .iter()
            .filter(|d| !self.revisions.contains_key(&d.root_id))
            .map(|d| d.root_id.clone())
            .collect();
        unknown.sort();
        unknown.dedup();
        if !unknown.is_empty() {
            let states = crate::apply::states(&self.dataset, source, &unknown).await?;
            for root in unknown {
                let revision = states
                    .get(&root)
                    .and_then(|s| s.permission.as_ref())
                    .and_then(|p| p.revision.clone());
                self.revisions.insert(root, revision);
            }
        }
        documents.retain(|d| {
            let repeat = self
                .revisions
                .get(&d.root_id)
                .is_some_and(|r| r.as_ref() == Some(&d.permission_revision));
            if !repeat {
                self.revisions
                    .insert(d.root_id.clone(), Some(d.permission_revision.clone()));
            }
            !repeat
        });
        let mut kept = Vec::new();
        for grant in std::mem::take(container_grants) {
            let mut tokens = grant.clone();
            tokens.readers = grant
                .readers
                .iter()
                .map(|t| crate::apply::reader_token(config, source, t))
                .collect::<Result<_>>()?;
            // Readers are a set: their order and repeats change no right.
            tokens.readers.sort();
            tokens.readers.dedup();
            if self.grants.get(&grant.container_id) != Some(&tokens) {
                self.grants.insert(grant.container_id.clone(), tokens);
                kept.push(grant);
            }
        }
        *container_grants = kept;
        Ok(())
    }
}

/// The permission batches of one read, held until they fill a part. A root or
/// container named twice keeps its last state, as the later batch observed it.
/// The roots go only into parts, which carry no end cursor, so a part is
/// measured exactly as it is put; the envelope that ends the read carries no
/// root, only its cursors, and the configuration makes room for it. What the
/// committer rewrites for the roots is its own to bound, in steps.
#[derive(Debug)]
pub struct HeldPermissions {
    /// Each root with what it adds to an envelope, as estimated: the estimate
    /// only proposes a part, which is measured as it encodes.
    documents: std::collections::BTreeMap<String, (fyrr_core::connector::DocumentPermission, u64)>,
    container_grants:
        std::collections::BTreeMap<String, (fyrr_core::connector::ContainerGrant, u64)>,
    /// The bounds of an envelope, as of a connector batch.
    limits: crate::batch::Limits,
    /// The connector cursor after the last batch of the read.
    end: Option<String>,
    /// Whether a part of the read was put.
    parted: bool,
}

type PermissionRoots = (
    Vec<fyrr_core::connector::DocumentPermission>,
    Vec<fyrr_core::connector::ContainerGrant>,
);

/// What `item` adds to an envelope as `write_contract` lays it out: its lines,
/// each indented by the three levels above it, and the separator after it.
/// The first item of a list adds [`LIST_OPEN`] more.
fn item_bytes<T: serde::Serialize>(item: &T) -> u64 {
    let pretty = serde_json::to_vec_pretty(item)
        .unwrap_or_else(|error| unreachable!("permission roots serialize to JSON: {error}"));
    let lines = pretty.iter().filter(|b| **b == b'\n').count() as u64 + 1;
    pretty.len() as u64 + lines * 6 + 2
}

/// What a list of a permissions payload grows by when it stops being empty:
/// `[]` becomes `[`, a line break, its items with a separator after each but
/// the last, a line break and the indent of its `]`.
const LIST_OPEN: u64 = 4;

impl HeldPermissions {
    pub fn new(limits: crate::batch::Limits) -> Self {
        Self {
            documents: Default::default(),
            container_grants: Default::default(),
            limits,
            end: None,
            parted: false,
        }
    }

    /// Holds `batch`, its readers as tokens. A root that does not fit a part
    /// alone, as the next part would be put, refuses the read.
    pub fn push(
        &mut self,
        config: &Config,
        source: &str,
        batch: ConnectorBatch,
        state: &CursorState,
        base: &Option<BaseHead>,
    ) -> Result<()> {
        let fyrr_core::connector::BatchBody::PermissionChanges {
            documents,
            container_grants,
        } = batch.body
        else {
            return Err(WriterError::BatchInvalid);
        };
        let tokens = |readers: &[String]| -> Result<Vec<String>> {
            readers
                .iter()
                .map(|t| crate::apply::reader_token(config, source, t))
                .collect()
        };
        let largest = self.largest_header(config, source, state, base)?;
        for mut document in documents {
            document.readers = tokens(&document.readers)?;
            let bytes = item_bytes(&document);
            self.alone(largest, bytes)?;
            self.documents
                .insert(document.root_id.clone(), (document, bytes));
        }
        for mut grant in container_grants {
            grant.readers = tokens(&grant.readers)?;
            let bytes = item_bytes(&grant);
            self.alone(largest, bytes)?;
            self.container_grants
                .insert(grant.container_id.clone(), (grant, bytes));
        }
        self.end = Some(batch.cursor.end);
        Ok(())
    }

    /// The bytes of the largest header a part of this read can have, its
    /// lists empty: a `previous` and a sequence of the most digits, its other
    /// fields as they stay through the read.
    fn largest_header(
        &self,
        config: &Config,
        source: &str,
        state: &CursorState,
        base: &Option<BaseHead>,
    ) -> Result<u64> {
        let mut largest = state.clone();
        largest.sequence = u64::MAX - 1;
        largest.last = Some(fyrr_core::connector::LastEnvelope {
            sequence: u64::MAX - 1,
            id: fyrr_core::envelope::envelope_id(
                &config.namespace.name,
                source,
                SyncKind::Permissions,
                0,
                0,
                None,
            ),
        });
        let part = permission_envelope(
            config,
            source,
            (Vec::new(), Vec::new()),
            None,
            false,
            &largest,
            base,
        )?;
        Ok(write_contract(&part).len() as u64)
    }

    /// Refuses a root of `bytes` when it does not fit an otherwise empty part
    /// with the `largest` header. A root that passes fits any part it is put in.
    fn alone(&self, largest: u64, bytes: u64) -> Result<()> {
        if self.limits.max_rows < 1
            || largest.saturating_add(LIST_OPEN + bytes) > self.limits.max_bytes
        {
            return Err(WriterError::PermissionRootOversized);
        }
        Ok(())
    }

    fn len(&self) -> usize {
        self.documents.len() + self.container_grants.len()
    }

    /// The first `count` roots, in order: the documents, then the containers.
    fn first(&self, count: usize) -> PermissionRoots {
        let documents: Vec<_> = self
            .documents
            .values()
            .take(count)
            .map(|(d, _)| d.clone())
            .collect();
        let grants = self
            .container_grants
            .values()
            .take(count - documents.len())
            .map(|(g, _)| g.clone())
            .collect();
        (documents, grants)
    }

    fn drop_first(&mut self, mut count: usize) {
        while count > 0 && self.documents.pop_first().is_some() {
            count -= 1;
        }
        while count > 0 && self.container_grants.pop_first().is_some() {
            count -= 1;
        }
        self.parted = true;
    }

    /// How many of the first roots a part whose header, its lists empty, is
    /// `header` bytes holds: the most that keep it within the bounds of an
    /// envelope, its bytes as `write_contract` lays them out, what the
    /// committer checks, inclusive. Each root adds what [`item_bytes`] counted
    /// and the first of each list [`LIST_OPEN`].
    fn fitting(&self, header: u64) -> usize {
        let documents = self.documents.values().map(|(_, b)| *b);
        let grants = self.container_grants.values().map(|(_, b)| *b);
        let mut total = header;
        let mut count = 0;
        for (at, bytes) in documents.enumerate().chain(grants.enumerate()) {
            let open = if at == 0 { LIST_OPEN } else { 0 };
            let next = total.saturating_add(open + bytes);
            if count as u64 >= self.limits.max_rows || next > self.limits.max_bytes {
                break;
            }
            total = next;
            count += 1;
        }
        count
    }

    /// Puts parts while what is held does not fit one, or, with `all`, until
    /// nothing is held. Each part holds the most of the first roots that fit.
    async fn put_parts(
        &mut self,
        config: &Config,
        source: &str,
        state: &mut CursorState,
        lease: &crate::sync_lease::CursorLease,
        base: &Option<BaseHead>,
        all: bool,
    ) -> Result<()> {
        while self.len() > 0 {
            let mut part = permission_envelope(
                config,
                source,
                (Vec::new(), Vec::new()),
                None,
                false,
                state,
                base,
            )?;
            let count = self.fitting(write_contract(&part).len() as u64);
            if count == self.len() && !all {
                return Ok(());
            }
            if count == 0 {
                return Err(WriterError::PermissionRootOversized);
            }
            let EnvelopePayload::Permissions(payload) = &mut part.payload else {
                unreachable!("a permissions envelope");
            };
            (payload.documents, payload.container_grants) = self.first(count);
            put_envelope(config, part, false, state, lease).await?;
            self.drop_first(count);
        }
        Ok(())
    }
}

/// Puts what a permission read holds over the bounds of an envelope as parts
/// of the read, each within them. A part is not confirmed: the cursor is written
/// only by the envelope that ends the read, which chains after the parts, so
/// the committer publishes the read whole or not at all. A read that fails
/// leaves its parts inert.
pub async fn permission_parts(
    config: &Config,
    source: &str,
    held: &mut HeldPermissions,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base: &Option<BaseHead>,
) -> Result<()> {
    held.put_parts(config, source, state, lease, base, false)
        .await
}

/// Puts what a permission read still holds as parts, then the envelope that
/// ends the read, which holds no root and moves the cursor. A read that
/// replaces a rejection, or that put parts, ends with that envelope; a
/// replacement keeps the connector cursor when the read produced no batch. Any
/// other read that holds no changes moves only the cursor in `state`, which the
/// caller writes as the read ends.
pub async fn permission_end(
    config: &Config,
    source: &str,
    held: &mut HeldPermissions,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
    base: Option<BaseHead>,
    replaces_rejection: bool,
) -> Result<()> {
    if held.len() == 0 && !replaces_rejection && !held.parted {
        if let Some(end) = held.end.take() {
            state.cursor = Some(end);
        }
        return Ok(());
    }
    held.put_parts(config, source, state, lease, &base, true)
        .await?;
    let last = permission_envelope(
        config,
        source,
        (Vec::new(), Vec::new()),
        held.end.clone(),
        true,
        state,
        &base,
    )?;
    put_envelope(config, last, true, state, lease).await
}

/// The permissions envelope of `roots`, as it would be put now: a part, or the
/// envelope that ends the read, which moves the cursor to `end` when there is
/// one.
fn permission_envelope(
    config: &Config,
    source: &str,
    (documents, container_grants): PermissionRoots,
    end: Option<String>,
    complete: bool,
    state: &CursorState,
    base: &Option<BaseHead>,
) -> Result<PreparedEnvelope> {
    let advances = complete && end.is_some();
    let cursor = fyrr_core::connector::CursorStep {
        start: state.cursor.clone(),
        // A part leaves the cursor and carries no end of its own. An end that
        // leaves the cursor keeps the one it has.
        end: if complete {
            end.unwrap_or_else(|| state.cursor.clone().unwrap_or_else(|| "complete".into()))
        } else {
            String::new()
        },
    };
    let payload = EnvelopePayload::Permissions(PermissionsPayload {
        complete_read: complete,
        documents,
        container_grants,
    });
    build_envelope(
        config,
        source,
        SyncKind::Permissions,
        cursor,
        payload,
        advances,
        state,
        base.clone(),
    )
}

/// A members part or a listing part, as one envelope that moves the cursor,
/// unless it ends a read. The cursor write after a listing part confirms it;
/// no part of a members read is confirmed before the write that completes it.
pub async fn non_content(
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
            let bytes = write_contract(batch);
            let hash = digest(&bytes);
            // The lease generation is the cursor's own, so the source is in the key.
            let object = format!("members/{source}-{}-{}.json", link(state).0, &hash[7..]);
            crate::secrets::put(
                config,
                store.as_ref(),
                &object_store::path::Path::from(format!("{root}/{object}")),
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

/// The envelope that is not content that `state` puts next: it follows the one
/// before it in the chain, and carries the generation of the lease it is
/// written under.
#[allow(clippy::too_many_arguments)]
fn build_envelope(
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
        schema_version: ENVELOPE_CONTRACT_VERSION,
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
fn next_id(config: &Config, state: &CursorState, kind: SyncKind, source: &str) -> Result<String> {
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
fn record(state: &mut CursorState, envelope: &PreparedEnvelope) {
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
async fn put_envelope(
    config: &Config,
    envelope: PreparedEnvelope,
    confirmed: bool,
    state: &mut CursorState,
    lease: &crate::sync_lease::CursorLease,
) -> Result<()> {
    let (store, root) = namespace_store(config)?;
    lease.state().await?;
    lease.persist_observed().await?;
    crate::commit::ensure_writable(config, envelope.kind).await?;
    put_immutable(
        store.as_ref(),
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

/// The key, relative to the namespace root, and the digest of a generation.
pub(crate) fn generation_object<T: Contract>(
    kind: &str,
    generation: u64,
    value: &T,
) -> (String, String) {
    named(kind, generation, &write_contract(value))
}

/// The key and the digest of a generation encoded as `bytes`.
fn named(kind: &str, generation: u64, bytes: &[u8]) -> (String, String) {
    let digest = digest(bytes);
    (format!("{kind}/{generation}-{}.json", &digest[7..]), digest)
}

pub(crate) async fn put_generation<T: Contract>(
    store: &dyn ObjectStore,
    root: &Path,
    kind: &str,
    generation: u64,
    value: &T,
) -> Result<fyrr_core::publication::GenerationPointer> {
    value
        .validate()
        .map_err(|_| WriterError::PublicationInvalid)?;
    // Encoded once: the digest names the bytes that are put.
    let bytes = write_contract(value);
    let (object, digest) = named(kind, generation, &bytes);
    put_encoded(store, &Path::from(format!("{root}/{object}")), bytes).await?;
    Ok(fyrr_core::publication::GenerationPointer {
        generation,
        object,
        digest,
    })
}

pub(crate) fn string_lists<'a>(
    lists: impl IntoIterator<Item = &'a [String]>,
) -> arrow_array::ListArray {
    let mut builder = ListBuilder::new(StringBuilder::new()).with_field(Field::new(
        "item",
        DataType::Utf8,
        false,
    ));
    for values in lists {
        for value in values {
            builder.values().append_value(value);
        }
        builder.append(true);
    }
    builder.finish()
}

pub(crate) async fn bind_files(
    store: &dyn ObjectStore,
    root: &Path,
    paths: &[String],
) -> object_store::Result<(Vec<FileRef>, String)> {
    let mut files = Vec::new();
    let mut bound = Vec::new();
    for path in paths {
        let (file_digest, size_bytes) =
            streamed_digest(store, &Path::from(format!("{root}/dataset.lance/{path}"))).await?;
        bound.extend_from_slice(file_digest.as_bytes());
        files.push(FileRef {
            path: path.clone(),
            size_bytes,
        });
    }
    Ok((files, digest(&bound)))
}

/// What a read of a file takes at a time: the file is hashed as it is read,
/// never held whole.
const DIGEST_CHUNK_BYTES: usize = 64 * 1024;

/// The digest and length of the object at `location`, read with one `GET` and
/// hashed part by part. A read that ends before the length the `GET` answered
/// fails, as a whole read of it did.
async fn streamed_digest(
    store: &dyn ObjectStore,
    location: &Path,
) -> object_store::Result<(String, u64)> {
    use futures::TryStreamExt;
    let read = store.get(location).await?;
    let expected = read.range.end - read.range.start;
    let short = |read: u64| object_store::Error::Generic {
        store: "fyrr staged file",
        source: format!("{read} of {expected} bytes read").into(),
    };
    let (digest, read) = match read.payload {
        object_store::GetResultPayload::File(file, path) => {
            let start = read.range.start;
            tokio::task::spawn_blocking(move || {
                use std::io::{Read, Seek, SeekFrom};
                let failed = |error: std::io::Error| object_store::Error::Generic {
                    store: "fyrr staged file",
                    source: format!("{}: {error}", path.display()).into(),
                };
                let mut file = file;
                file.seek(SeekFrom::Start(start)).map_err(failed)?;
                let mut file = file.take(expected);
                let (mut hash, mut read) = (fyrr_core::limits::Digester::default(), 0u64);
                let mut buffer = vec![0; DIGEST_CHUNK_BYTES];
                loop {
                    let n = match file.read(&mut buffer) {
                        Ok(0) => break,
                        Ok(n) => n,
                        Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(failed(error)),
                    };
                    hash.update(&buffer[..n]);
                    read += n as u64;
                }
                Ok((hash.finish(), read))
            })
            .await
            .map_err(|error| object_store::Error::Generic {
                store: "fyrr staged file",
                source: Box::new(error),
            })??
        }
        object_store::GetResultPayload::Stream(mut stream) => {
            let (mut hash, mut read) = (fyrr_core::limits::Digester::default(), 0u64);
            while let Some(part) = stream.try_next().await? {
                hash.update(&part);
                read += part.len() as u64;
            }
            (hash.finish(), read)
        }
    };
    if read != expected {
        return Err(short(read));
    }
    Ok((digest, read))
}

/// Typed attribute columns, built row by row from the values of a request, in
/// the order of `order`.
pub(crate) struct AttributeColumns {
    order: Vec<String>,
    schema: fyrr_core::attributes::AttributeSchema,
    columns: Vec<Vec<fyrr_core::attributes::AttributeValue>>,
}
impl AttributeColumns {
    pub(crate) fn new(schema: &fyrr_core::attributes::AttributeSchema, order: Vec<String>) -> Self {
        Self {
            columns: vec![Vec::new(); order.len()],
            order,
            schema: schema.clone(),
        }
    }

    /// One row: each attribute of the schema takes its value from `values`, or
    /// is null. A value that does not fit its attribute is an error and the
    /// columns are not to be used.
    pub(crate) fn push(
        &mut self,
        values: &serde_json::Map<String, serde_json::Value>,
    ) -> std::result::Result<(), fyrr_core::attributes::AttributeError> {
        for (name, column) in self.order.iter().zip(&mut self.columns) {
            column.push(fyrr_core::attributes::resolve(
                &mut self.schema,
                name,
                values.get(name).unwrap_or(&serde_json::Value::Null),
            )?);
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> Vec<(String, ArrayRef)> {
        let schema = self.schema;
        self.order
            .into_iter()
            .zip(self.columns)
            .map(|(name, values)| {
                let column = attribute_array(schema[&name], values);
                (name, column)
            })
            .collect()
    }
}

/// The column of an attribute of type `kind`: each of `values` is of that type,
/// or null.
fn attribute_array(
    kind: fyrr_core::attributes::AttributeType,
    values: Vec<fyrr_core::attributes::AttributeValue>,
) -> ArrayRef {
    use fyrr_core::attributes::{AttributeType as T, AttributeValue as V};
    match kind {
        T::String => Arc::new(StringArray::from_iter(values.iter().map(|v| match v {
            V::String(text) => Some(text.as_str()),
            _ => None,
        }))),
        T::Int => Arc::new(Int64Array::from_iter(values.iter().map(|v| match v {
            V::Int(number) => Some(*number),
            _ => None,
        }))),
        T::Uint => Arc::new(UInt64Array::from_iter(values.iter().map(|v| match v {
            V::Uint(number) => Some(*number),
            _ => None,
        }))),
        T::Float => Arc::new(Float64Array::from_iter(values.iter().map(|v| match v {
            V::Float(number) => Some(*number),
            _ => None,
        }))),
        T::Bool => Arc::new(BooleanArray::from_iter(values.iter().map(|v| match v {
            V::Bool(flag) => Some(*flag),
            _ => None,
        }))),
        T::Datetime => Arc::new(
            TimestampMicrosecondArray::from_iter(values.iter().map(|v| match v {
                V::Datetime(micros) => Some(*micros),
                _ => None,
            }))
            .with_timezone("UTC"),
        ),
        T::Uuid => Arc::new(FixedSizeBinaryArray::new(
            16,
            Buffer::from_iter(values.iter().flat_map(|v| match v {
                V::Uuid(bytes) => *bytes,
                _ => [0; 16],
            })),
            Some(NullBuffer::from_iter(
                values.iter().map(|v| matches!(v, V::Uuid(_))),
            )),
        )),
        T::Bytes => Arc::new(BinaryArray::from_iter(values.iter().map(|v| match v {
            V::Bytes(bytes) => Some(bytes.as_slice()),
            _ => None,
        }))),
        T::Array(element) => {
            let lengths: Vec<usize> = values
                .iter()
                .map(|v| match v {
                    V::Array(items) => items.len(),
                    _ => 0,
                })
                .collect();
            let present = NullBuffer::from_iter(values.iter().map(|v| matches!(v, V::Array(_))));
            // The elements move out of the values: they are not copied.
            let items: Vec<V> = values
                .into_iter()
                .flat_map(|v| match v {
                    V::Array(items) => items,
                    _ => Vec::new(),
                })
                .collect();
            Arc::new(ListArray::new(
                Arc::new(Field::new("item", element.scalar().arrow_type(), false)),
                OffsetBuffer::from_lengths(lengths),
                attribute_array(element.scalar(), items),
                Some(present),
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A store whose reads of `data/cut.lance` end early or fail part way.
    #[derive(Debug)]
    struct Cut {
        inner: Arc<dyn ObjectStore>,
        fail: bool,
    }
    impl std::fmt::Display for Cut {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("cut store")
        }
    }
    #[async_trait::async_trait]
    impl ObjectStore for Cut {
        async fn put_opts(
            &self,
            path: &Path,
            payload: object_store::PutPayload,
            options: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(path, payload, options).await
        }
        async fn put_multipart_opts(
            &self,
            path: &Path,
            options: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(path, options).await
        }
        async fn get_opts(
            &self,
            path: &Path,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            let mut read = self.inner.get_opts(path, options).await?;
            if path.as_ref().ends_with("cut.lance") {
                let bytes = read.bytes().await?;
                let half = bytes.slice(..bytes.len() / 2);
                let rest = if self.fail {
                    Err(object_store::Error::Generic {
                        store: "cut",
                        source: "the read failed part way".into(),
                    })
                } else {
                    Ok(half.slice(..0))
                };
                read = object_store::GetResult {
                    payload: object_store::GetResultPayload::Stream(Box::pin(
                        futures::stream::iter([Ok(half), rest]),
                    )),
                    ..read_meta(self.inner.as_ref(), path).await?
                };
            }
            Ok(read)
        }
        fn delete_stream(
            &self,
            paths: futures::stream::BoxStream<'static, object_store::Result<Path>>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<Path>> {
            self.inner.delete_stream(paths)
        }
        fn list(
            &self,
            prefix: Option<&Path>,
        ) -> futures::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&Path>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &Path,
            to: &Path,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }
    /// A fresh `GET` of `path`, for its metadata and range.
    async fn read_meta(
        store: &dyn ObjectStore,
        path: &Path,
    ) -> object_store::Result<object_store::GetResult> {
        store.get(path).await
    }

    /// The binding of staged files is computed as it was over each whole file:
    /// the digest of each file, in order, their lengths, on a store that answers
    /// with files (local) and one that answers with a stream (S3). A missing,
    /// changed, cut or failing file is not bound as the one written.
    #[tokio::test]
    async fn staged_files_are_bound_part_by_part_as_whole() {
        let directory = std::env::temp_dir().join(format!(
            "fyrr-bind-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let local: Arc<dyn ObjectStore> =
            Arc::new(object_store::local::LocalFileSystem::new_with_prefix(&directory).unwrap());
        let memory: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("ns");
        // Empty, one byte, a chunk and one byte more, and three chunks and a half.
        let sizes = [
            0,
            1,
            DIGEST_CHUNK_BYTES + 1,
            3 * DIGEST_CHUNK_BYTES + DIGEST_CHUNK_BYTES / 2,
        ];
        let contents: Vec<Vec<u8>> = sizes
            .iter()
            .enumerate()
            .map(|(n, &size)| (0..size).map(|i| (i * 31 + n * 7) as u8).collect())
            .collect();
        let paths: Vec<String> = (0..sizes.len())
            .map(|n| format!("data/{n}.lance"))
            .collect();
        let mut whole = Vec::new();
        for bytes in &contents {
            whole.extend_from_slice(digest(bytes).as_bytes());
        }
        let expected = (
            paths
                .iter()
                .zip(&sizes)
                .map(|(path, &size)| FileRef {
                    path: path.clone(),
                    size_bytes: size as u64,
                })
                .collect::<Vec<_>>(),
            digest(&whole),
        );
        for store in [&local, &memory] {
            for (path, bytes) in paths.iter().zip(&contents) {
                store
                    .put(
                        &Path::from(format!("{root}/dataset.lance/{path}")),
                        bytes.clone().into(),
                    )
                    .await
                    .unwrap();
            }
            assert_eq!(
                bind_files(store.as_ref(), &root, &paths).await.unwrap(),
                expected
            );
            // Another order binds otherwise.
            let reversed: Vec<_> = paths.iter().rev().cloned().collect();
            assert_ne!(
                bind_files(store.as_ref(), &root, &reversed)
                    .await
                    .unwrap()
                    .1,
                expected.1
            );
            // A missing file.
            let missing = [String::from("data/missing.lance")];
            assert!(matches!(
                bind_files(store.as_ref(), &root, &missing).await,
                Err(object_store::Error::NotFound { .. })
            ));
            // A changed byte.
            let mut changed = contents[3].clone();
            changed[DIGEST_CHUNK_BYTES * 2] ^= 1;
            store
                .put(
                    &Path::from(format!("{root}/dataset.lance/data/3.lance")),
                    changed.into(),
                )
                .await
                .unwrap();
            let (files, binding) = bind_files(store.as_ref(), &root, &paths).await.unwrap();
            assert_eq!(files, expected.0);
            assert_ne!(binding, expected.1);
        }
        // A read that ends early, or fails part way, binds nothing.
        for fail in [false, true] {
            let cut = Cut {
                inner: memory.clone(),
                fail,
            };
            cut.put(
                &Path::from(format!("{root}/dataset.lance/data/cut.lance")),
                contents[3].clone().into(),
            )
            .await
            .unwrap();
            let cut_paths = [String::from("data/cut.lance")];
            assert!(
                bind_files(&cut, &root, &cut_paths).await.is_err(),
                "fail {fail}"
            );
        }
        std::fs::remove_dir_all(directory).unwrap();
    }
    #[test]
    fn a_patch_of_a_number_is_weighed_by_the_width_of_the_numbers_of_its_namespace() {
        use fyrr_core::attributes::{AttributeSchema, AttributeType, ElementType};
        let floats: AttributeSchema = (0..64)
            .map(|n| (format!("f{n}"), AttributeType::Float))
            .collect();
        // 16 KiB of text, 64 numbers of 8 bytes and the part of any record.
        let record = 2048 + 1024 * 2;
        assert_eq!(patch_bytes(&floats, record), 16384 + 64 * 8 + record);
        assert!(patch_bytes(&floats, record) < 256 * 1024);
        // A namespace of arrays weighs 4 MiB a patch, which is not held against
        // a request in a group of 256 KiB: a patch of a number still fits.
        let arrays: AttributeSchema = (0..64)
            .map(|n| (format!("a{n}"), AttributeType::Array(ElementType::Uint)))
            .collect();
        let bound = patch_bytes(&arrays, record);
        assert!(bound > 256 * 1024);
        let taken = BASE_BYTES + 100;
        assert!(taken + within(bound, 256 * 1024, taken) <= 256 * 1024);
        assert_eq!(within(5, 256 * 1024, taken), 5, "a small bound is kept");
        // The patches of an envelope share one clamp, so a delete beside them
        // still fits: 100 bytes of patch and 3 KiB of delete.
        let taken = taken + 3 * 1024;
        assert!(taken + within(2 * bound, 256 * 1024, taken) <= 256 * 1024);
        // Each other type takes the most its column can hold of it.
        let weigh = |kind| {
            patch_bytes(&AttributeSchema::from([("a".into(), kind)]), record) - (16384 + record)
        };
        assert_eq!(weigh(AttributeType::Uint), 8);
        assert_eq!(weigh(AttributeType::Uuid), 16);
        assert_eq!(weigh(AttributeType::Bool), 1);
        assert_eq!(weigh(AttributeType::String), 4096);
        assert_eq!(weigh(AttributeType::Bytes), 4096);
        assert_eq!(
            weigh(AttributeType::Array(ElementType::Float)),
            (1 << 19) * 8
        );
        assert_eq!(
            weigh(AttributeType::Array(ElementType::String)),
            (1 << 20) + 4 * (1 << 19)
        );
    }
    #[test]
    fn a_multi_vector_attribute_weighs_the_vectors_its_rows_carry_not_the_room_of_one() {
        let head = "[namespace]\nname='multi'\n[storage]\nuri='file:///x'\n\
                    [embedding]\nendpoint='http://127.0.0.1:9/v1'\n[namespace.write_api]\n";
        let declared: String = (0..16)
            .map(|n| format!("[namespace.vectors.m{n}]\ndimensions=8192\nmulti=true\n"))
            .collect();
        let multi = fyrr_core::config::parse(&format!("{head}{declared}"))
            .unwrap()
            .config;
        let plain = fyrr_core::config::parse(head).unwrap().config;
        // A record with no list takes no more room than one without the attributes.
        assert_eq!(record_estimate(&multi), record_estimate(&plain));
        // Two rows carry vectors, two carry none, one of them an empty list.
        let spec = &multi.namespace.settings.vectors["m0"];
        let flat = vec![0.5_f32; 2 * 8192];
        let column = named_vector_column(
            multi.namespace.settings.dense_element,
            spec,
            [
                None,
                Some(flat.as_slice()),
                Some(&[][..]),
                Some(&flat[..8192]),
            ]
            .into_iter(),
        );
        let attributes = [("m0".to_owned(), column)];
        assert_eq!(
            listed_bytes(&multi, &attributes),
            3 * 8192 * multi.namespace.settings.dense_element.bytes()
        );
        assert_eq!(listed_bytes(&multi, &[]), 0);
        assert_eq!(listed_bytes(&plain, &attributes), 0);
    }
    /// A source of each of `modes`; a fixed one has the most readers.
    fn with_sources(modes: &[&str]) -> Config {
        let mut text = String::from(
            "[namespace]\nname='rights'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
        );
        for mode in modes {
            let rights = match *mode {
                "fixed" => "readers=['grp:a']\n",
                _ => "[sources.intervals]\npermissions='5m'\n",
            };
            text +=
                &format!("[[sources]]\nid='{mode}'\ntype='test'\npermissions='{mode}'\n{rights}");
        }
        let mut config = fyrr_core::config::parse(&text).unwrap().config;
        for source in &mut config.sources {
            if !source.readers.is_empty() {
                source.readers = vec!["grp:a".into(); fyrr_core::limits::MAX_READERS];
            }
        }
        config
    }
    #[test]
    fn a_page_holds_the_connector_map_of_every_record_within_its_bounds() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='maps'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n\
             [writer]\ndocument_max_bytes='64KiB'\n\
             [writer.commit]\ngroup_max_bytes='1MiB'\n",
        )
        .unwrap()
        .config;
        let map = "m".repeat(16_000);
        let change = |n: usize| -> DocumentChange {
            serde_json::from_value(serde_json::json!({
                "op": "upsert", "root_id": format!("doc-{n}"), "source_revision": "r1",
                "metadata": {"source_uri": "u", "source_type": "t", "connector_map": {"m": map}},
                "sections": [{"text": "a"}, {"text": "b"}, {"text": "c"}],
            }))
            .unwrap()
        };
        let pages = pages(
            &config,
            &with_sources(&["sync"]).sources[0],
            (0..64)
                .map(|n| ContentChange::Write(Box::new(change(n)), None))
                .collect(),
        )
        .unwrap();
        // 64 documents of three records hold 3 MiB of maps: no page of 1 MiB
        // takes them all.
        assert!(pages.len() > 3, "{} pages", pages.len());
        assert_eq!(pages.iter().map(Vec::len).sum::<usize>(), 64);
        let stored = serde_json::to_vec(&serde_json::json!({"m": map}))
            .unwrap()
            .len();
        for page in &pages {
            assert!(
                (page.len() * 3 * stored) as u64 <= config.writer.commit.group_max_bytes.as_u64()
            );
        }
    }
    /// Roots of every shape a permission read holds: escapes, text outside
    /// ASCII, no readers, containers, and grants after documents.
    fn held_roots() -> HeldPermissions {
        let mut held = HeldPermissions::new(crate::batch::Limits {
            max_rows: 256,
            max_bytes: u64::MAX,
            document_max_bytes: u64::MAX,
            row_error: None,
            retention_days: None,
        });
        // Readers as they are held: tokens of the hashing key's digest width.
        let token = |t: &str| digest(t.as_bytes());
        let ids = [
            "a",
            "quote\"back\\slash",
            "line\nbreak\u{1}",
            "žluťoučký kůň 🐎",
            "x",
        ];
        for (n, id) in ids.iter().enumerate() {
            let document = fyrr_core::connector::DocumentPermission {
                root_id: (*id).into(),
                permission_revision: format!("r{n}é"),
                readers: (0..n).map(|r| token(&format!("grp:g{r}"))).collect(),
                containers: (0..n % 3).map(|c| format!("folder/{c}ü")).collect(),
            };
            let bytes = item_bytes(&document);
            held.documents
                .insert(document.root_id.clone(), (document, bytes));
        }
        for (n, id) in ["f1", "ß/\"\t"].iter().enumerate() {
            let grant = fyrr_core::connector::ContainerGrant {
                container_id: (*id).into(),
                container_kind: "folder".into(),
                permission_revision: format!("g{n}"),
                readers: (0..n * 2).map(|r| token(&format!("usr:u{r}"))).collect(),
            };
            let bytes = item_bytes(&grant);
            held.container_grants
                .insert(grant.container_id.clone(), (grant, bytes));
        }
        held
    }

    /// A part's bytes are its header's, its lists empty, and what its roots
    /// add, to the byte: `fitting` takes, for any bound on bytes or rows, the
    /// most roots whose envelope, as it is put, is within it, as main found
    /// by encoding each candidate part.
    #[test]
    fn a_permission_part_holds_the_most_roots_whose_encoding_fits() {
        let config = with_sources(&["sync"]);
        let mut held = held_roots();
        let state = initial_cursor(&config, "sync", SyncKind::Permissions);
        let header = permission_envelope(
            &config,
            "sync",
            (Vec::new(), Vec::new()),
            None,
            false,
            &state,
            &None,
        )
        .unwrap();
        let header_bytes = write_contract(&header).len() as u64;
        let encoded: Vec<u64> = (0..=held.len())
            .map(|count| {
                let mut part = header.clone();
                let EnvelopePayload::Permissions(payload) = &mut part.payload else {
                    unreachable!()
                };
                (payload.documents, payload.container_grants) = held.first(count);
                write_contract(&part).len() as u64
            })
            .collect();
        for max_rows in [1, 3, 5, 6, 256] {
            for &size in &encoded {
                for max_bytes in [size - 1, size, size + 1] {
                    held.limits.max_rows = max_rows;
                    held.limits.max_bytes = max_bytes;
                    let most = (0..=held.len())
                        .filter(|&k| k as u64 <= max_rows && encoded[k] <= max_bytes)
                        .max()
                        .unwrap_or(0);
                    assert_eq!(
                        held.fitting(header_bytes),
                        most,
                        "{max_rows} rows, {max_bytes} bytes"
                    );
                }
            }
        }
        // A root alone: the largest header and the root, as main encoded it.
        let largest = held.largest_header(&config, "sync", &state, &None).unwrap();
        for (document, bytes) in held
            .documents
            .values()
            .map(|(d, b)| (d.clone(), *b))
            .collect::<Vec<_>>()
        {
            let mut part = header.clone();
            let EnvelopePayload::Permissions(payload) = &mut part.payload else {
                unreachable!()
            };
            payload.documents = vec![document];
            let alone = write_contract(&part).len() as u64 - write_contract(&header).len() as u64;
            assert_eq!(alone, LIST_OPEN + bytes);
            held.limits.max_bytes = largest + LIST_OPEN + bytes;
            assert!(held.alone(largest, bytes).is_ok());
            held.limits.max_bytes -= 1;
            assert_eq!(
                held.alone(largest, bytes),
                Err(WriterError::PermissionRootOversized)
            );
        }
    }

    /// A delete carries only its ID, so no size quarantines it, while an upsert that
    /// weighs as much is quarantined. A delete that is invalid still is.
    #[test]
    fn a_delete_is_never_quarantined_for_its_size() {
        let mut config = with_sources(&["sync"]);
        let source = config.sources[0].clone();
        let change =
            |value: serde_json::Value| -> DocumentChange { serde_json::from_value(value).unwrap() };
        let delete = change(serde_json::json!({
            "op": "delete", "root_id": "doc", "source_revision": "r2",
        }));
        let upsert = change(serde_json::json!({
            "op": "upsert", "root_id": "doc", "source_revision": "r2",
            "metadata": {"source_uri": "u", "source_type": "t"},
            "sections": [{"text": "a"}],
        }));
        assert_eq!(quarantine_reason(&config, &source, &delete), None);
        assert_eq!(quarantine_reason(&config, &source, &upsert), None);
        // A group that holds no record.
        config.writer.commit.group_max_bytes = fyrr_core::units::ByteSize::bytes(1);
        assert_eq!(quarantine_reason(&config, &source, &delete), None);
        assert_eq!(
            quarantine_reason(&config, &source, &upsert),
            Some("document_oversized")
        );
        let mut invalid = delete.clone();
        invalid.sections = upsert.sections.clone();
        assert_eq!(
            quarantine_reason(&config, &source, &invalid),
            Some(WriterError::DocumentInvalid.as_str())
        );
    }

    /// Each record holds the rights of its document: what one Arrow array cannot hold of
    /// them is on no page, though the changes themselves are small.
    #[test]
    fn a_page_holds_the_rights_of_every_record_within_one_array() {
        let config = fyrr_core::config::parse(
            "[namespace]\nname='rights'\n[storage]\nuri='file:///x'\n\
             [embedding]\nendpoint='http://127.0.0.1:9/v1'\ndimensions=8\n",
        )
        .unwrap()
        .config;
        let own = with_sources(&["sync"]).sources.remove(0);
        // 16,384 containers of 512 bytes in each of `records` records.
        let change = |id: &str, records: usize| -> DocumentChange {
            let containers: Vec<_> = (0..fyrr_core::limits::MAX_READERS)
                .map(|n| format!("{n:0>512}"))
                .collect();
            let sections: Vec<_> = (0..records)
                .map(|n| serde_json::json!({"text": "a", "location": {"kind": "heading", "label": n.to_string()}}))
                .collect();
            let change: DocumentChange = serde_json::from_value(serde_json::json!({
                "op": "upsert", "root_id": id, "source_revision": "r1",
                "metadata": {"source_uri": "u", "source_type": "t", "labels": []},
                "containers": containers, "sections": sections,
            }))
            .unwrap();
            change
        };
        assert_eq!(quarantine_reason(&config, &own, &change("a", 100)), None);
        let over = quarantine_reason(&config, &own, &change("a", 200));
        assert_eq!(over, Some("document_oversized"));
        let write = |id| ContentChange::Write(Box::new(change(id, 100)), None);
        assert!(check_atomic(&config, &own, &[write("a")], &[]).is_ok());
        assert!(check_atomic(&config, &own, &[write("a"), write("b")], &[]).is_err());
        let pages = pages(&config, &own, vec![write("a"), write("b")]).unwrap();
        assert_eq!(pages.len(), 2);

        // The readers of a fixed source are in its own rows alone.
        let config = with_sources(&["sync", "fixed"]);
        let plain = |records: usize, containers: usize| -> DocumentChange {
            let mut change = change("a", records);
            change.containers.clear();
            change
                .containers
                .extend((0..containers).map(|n| n.to_string()));
            change
        };
        let (other, fixed) = (&config.sources[0], &config.sources[1]);
        assert_eq!(quarantine_reason(&config, other, &plain(1385, 0)), None);
        assert_eq!(
            quarantine_reason(&config, fixed, &plain(1385, 0)),
            Some("document_oversized")
        );
        let write = || ContentChange::Write(Box::new(plain(1000, 0)), None);
        let of = |source| {
            super::pages(&config, source, vec![write(), write()])
                .unwrap()
                .len()
        };
        assert_eq!((of(other), of(fixed)), (1, 2));
        // They are beside its containers: 2,228,224,000 bytes of one column.
        let max = fyrr_core::limits::MAX_READERS;
        let (_, _, column) = weigh_change(&config, fixed, &plain(1000, max)).unwrap();
        assert!(column >= 2_228_224_000, "{column}");
    }
    #[tokio::test]
    async fn only_a_table_of_this_major_with_connector_maps_is_committed() {
        let envelope: PreparedEnvelope = fyrr_core::parse_contract(include_bytes!(
            "../../../fixtures/contracts/prepared-envelope/content.json"
        ))
        .unwrap();
        let EnvelopePayload::Content(mut payload) = envelope.payload else {
            panic!("a content envelope");
        };
        payload.table_schema_version = fyrr_core::SchemaVersion::new(1, 2);
        assert!(matches!(
            crate::apply::check_table(&payload, None),
            Err(WriterError::NamespaceLayoutOld)
        ));
        payload.table_schema_version = fyrr_core::envelope::TABLE_SCHEMA_VERSION;
        assert!(crate::apply::check_table(&payload, None).is_ok());
        let table = |name: &'static str, schema: Arc<Schema>| async move {
            let rows = RecordBatch::new_empty(schema.clone());
            lance::Dataset::write(
                RecordBatchIterator::new(vec![Ok(rows)], schema),
                &format!("memory://{name}"),
                None,
            )
            .await
            .unwrap()
        };
        let current = schema(8, DenseElement::F16);
        // The table before 2.0 held a digest of the map in `connector_map_ref`.
        let old = Arc::new(Schema::new(
            current
                .fields()
                .iter()
                .filter(|f| f.name() != "connector_map")
                .map(|f| f.as_ref().clone())
                .chain([Field::new("connector_map_ref", DataType::Utf8, true)])
                .collect::<Vec<_>>(),
        ));
        assert!(matches!(
            crate::apply::check_table(&payload, Some(&table("old", old).await)),
            Err(WriterError::NamespaceLayoutOld)
        ));
        assert!(
            crate::apply::check_table(&payload, Some(&table("current", current).await)).is_ok()
        );
    }
    #[test]
    fn the_table_holds_exactly_the_reserved_built_in_columns() {
        let schema = schema(8, DenseElement::F16);
        let names: Vec<_> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        assert_eq!(names, fyrr_core::attributes::BUILT_IN_COLUMNS);
    }
    #[tokio::test]
    async fn generation_pointer_reads_the_immutable_object_and_checks_its_digest() {
        let config = &crate::lease::tests::local_config("generation-pointer").0;
        let store = object_store::memory::InMemory::new();
        let root = Path::from("namespace");
        let policy: fyrr_core::publication::PolicyArtifact = fyrr_core::parse_contract(
            include_bytes!("../../../fixtures/contracts/policy-artifact/valid.json"),
        )
        .unwrap();
        let pointer = put_generation(&store, &root, "policy", policy.generation, &policy)
            .await
            .unwrap();
        let read: std::sync::Arc<fyrr_core::publication::PolicyArtifact> =
            fyrr_reader::storage::artifact(config, &store, &root, "incarnation", &pointer)
                .await
                .unwrap();
        assert_eq!(*read, policy);
        store
            .put(
                &Path::from(format!("{root}/{}", pointer.object)),
                b"{}".to_vec().into(),
            )
            .await
            .unwrap();
        assert_eq!(
            fyrr_reader::storage::artifact::<fyrr_core::publication::PolicyArtifact>(
                config,
                &store,
                &root,
                "another incarnation",
                &pointer
            )
            .await
            .unwrap_err(),
            fyrr_reader::storage::StorageError::AuthorizationUnavailable
        );
    }

    /// The envelope after the last sequence is refused, not numbered again.
    #[test]
    fn a_cursor_at_its_last_sequence_puts_no_envelope() {
        let (config, _) = crate::lease::tests::local_config("sequence-limit");
        let mut state = initial_cursor(&config, "docs", SyncKind::Content);
        state.sequence = u64::MAX;
        assert_eq!(
            next_id(&config, &state, SyncKind::Content, "docs").unwrap_err(),
            WriterError::CursorSequenceOverflow
        );
        state.sequence = u64::MAX - 1;
        next_id(&config, &state, SyncKind::Content, "docs").unwrap();
    }
}
