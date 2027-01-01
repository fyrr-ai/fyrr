//! Validates what a provider hands over, at the boundary:
//! the batch header as a versioned contract document and content rows as
//! Arrow, checked against this build's schema and then row by row with the
//! same semantic rules as the JSON contract. Messages name fields, never
//! values.

use crate::{Result, WriterError};
use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Int64Type, TimestampMicrosecondType, UInt32Type};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, StringArray, StructArray};
use chrono::{DateTime, Utc};
use fyrr_core::connector::{
    BatchBody, ChangeOp, ConnectorBatch, DocumentChange, DocumentMetadata, Location, Section,
    SyncKind, check_document_changes_schema,
};
use fyrr_core::parse_contract;
use fyrr_core::version::Contract;
use serde::Serialize;
use std::collections::BTreeMap;

/// Only group scans can report unread parts on a listing.
pub(crate) fn group_listing(source: &fyrr_core::config::SourceConfig) -> bool {
    match source.provider.as_str() {
        "outlook-calendar" => source.scope.contains_key("group_id"),
        "gitlab" | "outlook" => source.scope.contains_key("group_id"),
        "gmail" | "google-calendar" => source.scope.contains_key("group"),
        "onedrive" => source.scope.contains_key("group_id"),
        _ => false,
    }
}

/// Bounds of one content batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct Limits {
    pub max_rows: u64,
    /// The bytes of an envelope, counted across every Arrow buffer.
    pub max_bytes: u64,
    /// `writer.document_max_bytes`: larger documents would be quarantined.
    pub document_max_bytes: u64,
    pub row_error: Option<u64>,
    pub retention_days: Option<u32>,
}

impl Limits {
    pub(crate) fn for_source(
        config: &fyrr_core::config::Config,
        source: &fyrr_core::config::SourceConfig,
    ) -> Self {
        Self {
            max_rows: fyrr_storage::group_max_rows().min(256),
            max_bytes: config.writer.envelope_max_bytes().as_u64(),
            document_max_bytes: config.writer.document_max_bytes.as_u64(),
            row_error: source.row_error,
            retention_days: source.retention_days,
        }
    }
}

/// Only counts and a configuration signal may leave the Jira cursor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SkippedProjects {
    team_managed: u32,
    service: u32,
    public_browse: u32,
    pub configuration_error: bool,
}

impl std::fmt::Display for SkippedProjects {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "skipped projects ({} team-managed, {} service, {} public){}",
            self.team_managed,
            self.service,
            self.public_browse,
            if self.configuration_error {
                " — no supported Jira project in scope"
            } else {
                ""
            }
        )
    }
}

impl SkippedProjects {
    pub(crate) fn read(provider: &str, kind: SyncKind, cursor: Option<&str>) -> Option<Self> {
        #[derive(serde::Deserialize)]
        struct Counts {
            skipped_projects: SkippedProjects,
        }
        if provider != "jira" {
            return None;
        }
        let mut cursor = cursor?;
        if kind == SyncKind::Reconcile {
            // Listing cursors start with the listing ID and part.
            cursor = cursor.splitn(3, ':').nth(2)?;
        }
        serde_json::from_str::<Counts>(cursor)
            .ok()
            .map(|c| c.skipped_projects)
    }
}

/// What one sync kind produced; counts only, never values.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KindStats {
    pub batches: u64,
    pub upserts: u64,
    pub deletes: u64,
    pub sections: u64,
    pub text_bytes: u64,
    /// Documents above `document_max_bytes` (quarantined in a real sync).
    pub oversized: u64,
    #[serde(default)]
    pub quarantined: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub quarantine_entries: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub without_text: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub too_large: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unsupported_type: Option<u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unread_parts: fyrr_core::connector::UnreadParts,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub embedding_text_refused: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped_projects: Option<SkippedProjects>,
    pub permission_documents: u64,
    pub container_grants: u64,
    pub users: u64,
    pub groups: u64,
    #[serde(default)]
    pub members_complete: bool,
    pub listed_root_ids: u64,
    /// Worker-only count for the latest listing, if this run saw part zero.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub listing_from_start: Option<u64>,
    /// Whether the last listing part was final and complete.
    pub listing_complete: bool,
    /// Whether the last batch moved the cursor.
    pub cursor_advanced: bool,
}

impl KindStats {
    /// Worker reports are untrusted. Only the envelope's fixed reason codes may leave.
    pub(crate) fn valid_quarantine(&self) -> bool {
        let total = self
            .quarantine_entries
            .iter()
            .try_fold(0_u64, |sum, (code, &n)| match code.as_str() {
                "document_invalid"
                | "document_oversized"
                | "embedding_text_refused"
                | "pre_index_failed"
                | "pre_index_skipped"
                    if n > 0 =>
                {
                    sum.checked_add(n)
                }
                _ => None,
            });
        total == Some(self.quarantined)
    }
}

/// Checks batches of one sync kind of one source, in order.
#[derive(Debug)]
pub(crate) struct BatchChecker {
    source_id: String,
    kind: SyncKind,
    pub(crate) limits: Limits,
    cursor: Option<String>,
    /// The listing and the part of it that the next batch must hold.
    listing: Option<(String, u32)>,
    pub stats: KindStats,
}

/// Why the checker refused a batch: a code of its own, which the worker reports
/// as it is, or a description, which it reports as `batch_rejected`. A
/// description never selects a code.
#[derive(Debug)]
pub(crate) enum BatchRejection {
    Code(WriterError),
    Invalid(String),
}
impl From<WriterError> for BatchRejection {
    fn from(code: WriterError) -> Self {
        Self::Code(code)
    }
}
impl From<String> for BatchRejection {
    fn from(description: String) -> Self {
        Self::Invalid(description)
    }
}
impl From<&str> for BatchRejection {
    fn from(description: &str) -> Self {
        Self::Invalid(description.to_owned())
    }
}
impl std::fmt::Display for BatchRejection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Code(code) => f.write_str(code.as_str()),
            Self::Invalid(description) => f.write_str(description),
        }
    }
}

impl BatchChecker {
    pub(crate) fn new(
        source_id: &str,
        kind: SyncKind,
        limits: Limits,
        cursor: Option<String>,
    ) -> Self {
        Self {
            source_id: source_id.to_owned(),
            kind,
            limits,
            cursor,
            listing: None,
            stats: KindStats::default(),
        }
    }

    /// Refusals and withheld mailboxes explicitly revoke access. Only
    /// transient failures omit permissions. A listing needs every part.
    pub(crate) fn covers_all_parts(&self) -> bool {
        if self.kind == SyncKind::Permissions {
            !self
                .stats
                .unread_parts
                .contains_key(&fyrr_core::connector::UnreadReason::TransientFailure)
        } else {
            self.stats.unread_parts.is_empty()
        }
    }

    pub(crate) fn finish(mut self, provider: &str) -> KindStats {
        self.stats.skipped_projects =
            SkippedProjects::read(provider, self.kind, self.cursor.as_deref());
        self.stats
    }

    /// Checks one batch: `header` is the contract JSON (content rows
    /// excluded), `rows` the Arrow rows of a content batch. Returns the
    /// batch, a content one with the changes of its rows.
    pub(crate) fn check(
        &mut self,
        header: &str,
        rows: Option<&RecordBatch>,
    ) -> Result<ConnectorBatch, BatchRejection> {
        self.check_inner(header, rows, false)
    }

    pub(crate) fn check_prepared(
        &mut self,
        header: &str,
        rows: Option<&RecordBatch>,
    ) -> Result<ConnectorBatch, BatchRejection> {
        self.check_inner(header, rows, true)
    }

    fn check_inner(
        &mut self,
        header: &str,
        rows: Option<&RecordBatch>,
        quarantine: bool,
    ) -> Result<ConnectorBatch, BatchRejection> {
        if header.len() as u64 > self.limits.max_bytes {
            return Err(WriterError::BatchHeaderExceedsLimit.into());
        }
        let mut batch: ConnectorBatch =
            parse_contract(header.as_bytes()).map_err(|error| error.to_string())?;
        if batch.source_id != self.source_id {
            return Err("source_id differs from the source being synced".into());
        }
        if batch.kind != self.kind {
            return Err(format!(
                "kind differs from the sync being run ({})",
                self.kind.as_str()
            )
            .into());
        }
        if batch.cursor.start != self.cursor {
            return Err("cursor.start does not continue from the previous cursor".into());
        }
        match (&mut batch.body, rows) {
            (BatchBody::DocumentChanges { changes }, Some(rows)) => {
                if !changes.is_empty() {
                    return Err("content rows travel as Arrow, not in the header".into());
                }
                if rows.num_rows() as u64 > self.limits.max_rows {
                    return Err("a content batch has too many rows".into());
                }
                // Includes nullable extensions and nested buffers, before any
                // row or text is copied into Rust objects.
                if rows_bytes(rows).is_none_or(|bytes| bytes > self.limits.max_bytes) {
                    return Err("a content batch has too many bytes (Arrow buffers)".into());
                }
                *changes = document_changes(rows)?;
                // The header passed alone; now the whole batch with its rows.
                if !quarantine {
                    batch.validate()?;
                } else {
                    let mut roots = std::collections::BTreeSet::new();
                    if changes.iter().any(|c| !roots.insert(&c.root_id)) {
                        return Err(WriterError::DuplicateDocumentChange.into());
                    }
                }
            }
            (BatchBody::DocumentChanges { .. }, None) => {
                return Err("a content batch needs Arrow rows".into());
            }
            (_, Some(_)) => return Err("only content batches carry Arrow rows".into()),
            (_, None) => {}
        }
        let items = match &batch.body {
            BatchBody::DocumentChanges { changes } => changes.len(),
            BatchBody::PermissionChanges {
                documents,
                container_grants,
            } => documents.len() + container_grants.len(),
            BatchBody::PrincipalSnapshot(p) => p.users.len() + p.groups.len(),
            BatchBody::Listing(p) => p.root_ids.len(),
        };
        if items as u64 > self.limits.max_rows {
            return Err(WriterError::BatchRowsExceedLimit.into());
        }
        match &batch.body {
            BatchBody::DocumentChanges { changes } => self.count_content(changes)?,
            BatchBody::PermissionChanges {
                documents,
                container_grants,
            } => {
                self.stats.permission_documents += documents.len() as u64;
                self.stats.container_grants += container_grants.len() as u64;
            }
            BatchBody::PrincipalSnapshot(snapshot) => {
                self.stats.users += snapshot.users.len() as u64;
                self.stats.groups += snapshot.groups.len() as u64;
                self.stats.members_complete = snapshot.last;
            }
            BatchBody::Listing(listing) => {
                if batch.cursor.start.is_none() && listing.part > 0 {
                    return Err("a listing starts at part 0".into());
                }
                let at = (listing.listing_id.clone(), listing.part);
                if self.listing.as_ref().is_some_and(|next| next != &at) {
                    return Err("a listing part does not follow the one before it".into());
                }
                let next_listing = if listing.last {
                    None
                } else {
                    let next =
                        at.1.checked_add(1)
                            .ok_or("a listing part number overflows u32")?;
                    Some((at.0, next))
                };
                let count = listing.root_ids.len() as u64;
                if self.listing.is_none() {
                    self.stats.listing_from_start = (listing.part == 0).then_some(0);
                }
                if let Some(total) = &mut self.stats.listing_from_start {
                    *total += count;
                }
                self.listing = next_listing;
                self.stats.listed_root_ids += count;
                self.stats.listing_complete = listing.last && listing.complete;
            }
        }
        self.stats.batches += 1;
        self.stats.cursor_advanced = batch.cursor.start.as_deref() != Some(&batch.cursor.end);
        self.cursor = Some(batch.cursor.end.clone());
        Ok(batch)
    }

    fn count_content(&mut self, changes: &[DocumentChange]) -> Result<(), BatchRejection> {
        if changes.len() as u64 > self.limits.max_rows {
            return Err(format!(
                "a content batch has {} rows, more than {}",
                changes.len(),
                self.limits.max_rows
            )
            .into());
        }
        let mut upserts = 0u64;
        let mut deletes = 0u64;
        let mut oversized = 0u64;
        let mut sections = 0u64;
        let mut batch_bytes = 0u64;
        for change in changes {
            match change.op {
                ChangeOp::Upsert => upserts += 1,
                ChangeOp::Delete => deletes += 1,
            }
            let bytes: u64 = change
                .sections
                .iter()
                .map(|section| section.text.len() as u64)
                .sum();
            if bytes > self.limits.document_max_bytes {
                oversized += 1;
            }
            sections += change.sections.len() as u64;
            batch_bytes = batch_bytes.saturating_add(bytes);
        }
        if batch_bytes > self.limits.max_bytes {
            return Err(format!(
                "a content batch holds {batch_bytes} text bytes, more than {}",
                self.limits.max_bytes
            )
            .into());
        }
        self.stats.upserts += upserts;
        self.stats.deletes += deletes;
        self.stats.oversized += oversized;
        self.stats.sections += sections;
        self.stats.text_bytes += batch_bytes;
        Ok(())
    }
}

/// The bytes held by the buffers of `rows` (data, offsets and validity, nested
/// ones included); `None` when the sum overflows.
pub(crate) fn rows_bytes(rows: &RecordBatch) -> Option<u64> {
    fn data_bytes(data: &arrow_data::ArrayData) -> Option<u64> {
        let own = data
            .buffers()
            .iter()
            .map(|buffer| buffer.len() as u64)
            .chain(data.nulls().map(|nulls| nulls.buffer().len() as u64));
        let mut total = 0u64;
        for bytes in own {
            total = total.checked_add(bytes)?;
        }
        for child in data.child_data() {
            total = total.checked_add(data_bytes(child)?)?;
        }
        Some(total)
    }
    rows.columns().iter().try_fold(0u64, |total, column| {
        total.checked_add(data_bytes(&column.to_data())?)
    })
}

/// Reads document-change rows after checking their schema (contract name,
/// known major, every field's type and nullability).
pub(crate) fn document_changes(rows: &RecordBatch) -> Result<Vec<DocumentChange>, String> {
    check_document_changes_schema(rows.schema().as_ref()).map_err(|error| error.to_string())?;
    let columns = Columns::new(rows)?;
    (0..rows.num_rows())
        .map(|row| {
            columns
                .change(row)
                .map_err(|error| format!("row {row}: {error}"))
        })
        .collect()
}

fn column<'a>(rows: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef, String> {
    rows.column_by_name(name)
        .ok_or_else(|| format!("missing field {name}"))
}

fn strings<'a>(array: &'a dyn Array, field: &str) -> Result<&'a StringArray, String> {
    array
        .as_string_opt::<i32>()
        .ok_or_else(|| format!("field {field} is not utf8"))
}

fn lists<'a>(array: &'a dyn Array, field: &str) -> Result<&'a ListArray, String> {
    array
        .as_list_opt::<i32>()
        .ok_or_else(|| format!("field {field} is not a list"))
}

/// A required string: a null in a non-nullable field is a contract violation
/// that pyarrow does not prevent.
fn required(array: &StringArray, row: usize, field: &str) -> Result<String, String> {
    if array.is_null(row) {
        return Err(format!("field {field} is not nullable but holds a null"));
    }
    Ok(array.value(row).to_owned())
}

fn optional(array: &StringArray, row: usize) -> Option<String> {
    array.is_valid(row).then(|| array.value(row).to_owned())
}

/// The positions in a list's values of the items of its cell `row`.
fn cell(array: &ListArray, row: usize) -> std::ops::Range<usize> {
    let offsets = array.value_offsets();
    offsets[row] as usize..offsets[row + 1] as usize
}

/// A list of strings, with its items' array resolved once.
#[derive(Clone, Copy)]
struct StringLists<'a> {
    lists: &'a ListArray,
    items: &'a StringArray,
    field: &'static str,
}

impl<'a> StringLists<'a> {
    fn new(lists: &'a ListArray, field: &'static str) -> Result<Self, String> {
        let items = strings(lists.values().as_ref(), field)?;
        Ok(Self {
            lists,
            items,
            field,
        })
    }

    /// The strings of the cell `row`; `nullable_cell` decides whether a null list
    /// is allowed (then `None`). List items are never nullable in the contract.
    fn cell(&self, row: usize, nullable_cell: bool) -> Result<Option<Vec<String>>, String> {
        let field = self.field;
        if self.lists.is_null(row) {
            if nullable_cell {
                return Ok(None);
            }
            return Err(format!("field {field} is not nullable but holds a null"));
        }
        let mut values = Vec::new();
        for index in cell(self.lists, row) {
            if self.items.is_null(index) {
                return Err(format!("field {field}[] is not nullable but holds a null"));
            }
            values.push(self.items.value(index).to_owned());
        }
        Ok(Some(values))
    }
}

/// A list of float32, with its items' array resolved once.
#[derive(Clone, Copy)]
struct FloatLists<'a> {
    lists: &'a ListArray,
    items: &'a arrow_array::Float32Array,
    field: &'static str,
}

impl<'a> FloatLists<'a> {
    fn new(lists: &'a ListArray, field: &'static str) -> Result<Self, String> {
        let items = lists
            .values()
            .as_primitive_opt::<Float32Type>()
            .ok_or_else(|| format!("field {field} is not float32"))?;
        Ok(Self {
            lists,
            items,
            field,
        })
    }

    /// The numbers of a nullable list cell, whose items are never null.
    fn cell(&self, row: usize) -> Result<Option<Vec<f32>>, String> {
        if self.lists.is_null(row) {
            return Ok(None);
        }
        let at = cell(self.lists, row);
        if self.items.null_count() > 0 && at.clone().any(|index| self.items.is_null(index)) {
            return Err(format!(
                "field {}[] is not nullable but holds a null",
                self.field
            ));
        }
        Ok(Some(self.items.values()[at].to_vec()))
    }
}

/// The sections of every row: their list, and the arrays of all its items.
struct Sections<'a> {
    lists: &'a ListArray,
    items: &'a StructArray,
    text: &'a StringArray,
    kind: &'a StringArray,
    label: &'a StringArray,
    index: &'a arrow_array::UInt32Array,
    readers: StringLists<'a>,
    vectors: FloatLists<'a>,
}

impl<'a> Sections<'a> {
    fn new(list: &'a ListArray) -> Result<Self, String> {
        let items: &StructArray = list
            .values()
            .as_struct_opt()
            .ok_or("field sections[] is not a struct")?;
        let field = |name: &str| {
            items
                .column_by_name(name)
                .ok_or_else(|| format!("missing field sections[].{name}"))
        };
        Ok(Self {
            lists: list,
            items,
            text: strings(field("text")?.as_ref(), "sections[].text")?,
            kind: strings(field("location_kind")?.as_ref(), "sections[].location_kind")?,
            label: strings(
                field("location_label")?.as_ref(),
                "sections[].location_label",
            )?,
            index: field("location_index")?
                .as_primitive_opt::<UInt32Type>()
                .ok_or("field sections[].location_index is not uint32")?,
            readers: StringLists::new(
                lists(field("readers")?.as_ref(), "sections[].readers")?,
                "sections[].readers",
            )?,
            vectors: FloatLists::new(
                lists(field("vector")?.as_ref(), "sections[].vector")?,
                "sections[].vector",
            )?,
        })
    }
}

struct Columns<'a> {
    op: &'a StringArray,
    root_id: &'a StringArray,
    source_revision: &'a StringArray,
    revision_order: &'a arrow_array::Int64Array,
    expected_prior_revision: &'a StringArray,
    permission_revision: &'a StringArray,
    readers: StringLists<'a>,
    containers: StringLists<'a>,
    source_uri: &'a StringArray,
    source_type: &'a StringArray,
    texts: [(&'static str, &'a StringArray); 5],
    labels: StringLists<'a>,
    created_at: &'a dyn Array,
    updated_at: &'a dyn Array,
    connector_map: &'a StringArray,
    attributes: StringLists<'a>,
    sections: Sections<'a>,
}

impl<'a> Columns<'a> {
    fn new(rows: &'a RecordBatch) -> Result<Self, String> {
        let text = |name: &'static str| -> Result<&'a StringArray, String> {
            strings(column(rows, name)?.as_ref(), name)
        };
        let list = |name: &'static str| -> Result<StringLists<'a>, String> {
            StringLists::new(lists(column(rows, name)?.as_ref(), name)?, name)
        };
        Ok(Self {
            op: text("op")?,
            root_id: text("root_id")?,
            source_revision: text("source_revision")?,
            revision_order: column(rows, "revision_order")?
                .as_primitive_opt::<Int64Type>()
                .ok_or("field revision_order is not int64")?,
            expected_prior_revision: text("expected_prior_revision")?,
            permission_revision: text("permission_revision")?,
            readers: list("readers")?,
            containers: list("containers")?,
            source_uri: text("source_uri")?,
            source_type: text("source_type")?,
            texts: [
                ("title", text("title")?),
                ("author", text("author")?),
                ("team", text("team")?),
                ("project", text("project")?),
                ("status", text("status")?),
            ],
            labels: list("labels")?,
            created_at: column(rows, "created_at")?.as_ref(),
            updated_at: column(rows, "updated_at")?.as_ref(),
            connector_map: text("connector_map")?,
            attributes: list("attributes")?,
            sections: Sections::new(lists(column(rows, "sections")?.as_ref(), "sections")?)?,
        })
    }

    fn change(&self, row: usize) -> Result<DocumentChange, String> {
        let op = match required(self.op, row, "op")?.as_str() {
            "upsert" => ChangeOp::Upsert,
            "delete" => ChangeOp::Delete,
            _ => return Err("op must be upsert or delete".into()),
        };
        let revision_order = self.revision_order;
        let list = |lists: StringLists<'_>| lists.cell(row, false).map(Option::unwrap_or_default);
        let source_uri = optional(self.source_uri, row);
        let source_type = optional(self.source_type, row);
        let [title, author, team, project, status] =
            self.texts.map(|(_, array)| optional(array, row));
        let labels = list(self.labels)?;
        let created_at = instant(self.created_at, row, "created_at")?;
        let updated_at = instant(self.updated_at, row, "updated_at")?;
        let connector_map = match optional(self.connector_map, row) {
            None => None,
            Some(text) => Some(
                serde_json::from_str(&text)
                    .map_err(|_| "field connector_map is not a JSON object".to_owned())?,
            ),
        };
        let has_metadata = source_uri.is_some()
            || source_type.is_some()
            || [&title, &author, &team, &project, &status]
                .iter()
                .any(|value| value.is_some())
            || !labels.is_empty()
            || created_at.is_some()
            || updated_at.is_some()
            || connector_map.is_some();
        let metadata = if has_metadata {
            Some(DocumentMetadata {
                source_uri: source_uri.ok_or("field source_uri is null on a row with metadata")?,
                source_type: source_type
                    .ok_or("field source_type is null on a row with metadata")?,
                title,
                author,
                team,
                project,
                status,
                labels,
                created_at,
                updated_at,
                connector_map,
            })
        } else {
            None
        };
        Ok(DocumentChange {
            op,
            root_id: required(self.root_id, row, "root_id")?,
            source_revision: optional(self.source_revision, row),
            revision_order: revision_order
                .is_valid(row)
                .then(|| revision_order.value(row)),
            expected_prior_revision: optional(self.expected_prior_revision, row),
            permission_revision: optional(self.permission_revision, row),
            readers: list(self.readers)?,
            containers: list(self.containers)?,
            metadata,
            attributes: list(self.attributes)?,
            sections: self.sections(row)?,
        })
    }

    fn sections(&self, row: usize) -> Result<Vec<Section>, String> {
        let Sections {
            lists,
            items,
            text,
            kind,
            label,
            index,
            readers,
            vectors,
        } = &self.sections;
        if lists.is_null(row) {
            return Err("field sections is not nullable but holds a null".into());
        }
        let at = cell(lists, row);
        if items.null_count() > 0 && at.clone().any(|at| items.is_null(at)) {
            return Err("field sections[] is not nullable but holds a null".into());
        }
        at.map(|at| {
            let location = match optional(kind, at) {
                Some(kind) => Some(Location {
                    kind,
                    label: optional(label, at),
                    index: index.is_valid(at).then(|| index.value(at)),
                }),
                None if label.is_valid(at) || index.is_valid(at) => {
                    return Err(
                        "sections[]: a location label or index needs location_kind".to_owned()
                    );
                }
                None => None,
            };
            Ok(Section {
                text: required(text, at, "sections[].text")?,
                location,
                readers: readers.cell(at, true)?,
                vector: vectors.cell(at)?,
            })
        })
        .collect()
    }
}

fn instant(array: &dyn Array, row: usize, field: &str) -> Result<Option<DateTime<Utc>>, String> {
    let values = array
        .as_primitive_opt::<TimestampMicrosecondType>()
        .ok_or_else(|| format!("field {field} is not a microsecond timestamp"))?;
    if values.is_null(row) {
        return Ok(None);
    }
    DateTime::from_timestamp_micros(values.value(row))
        .map(Some)
        .ok_or_else(|| format!("field {field} is out of range"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::builder::{ListBuilder, StringBuilder};
    use arrow_array::{Int64Array, TimestampMicrosecondArray, TimestampSecondArray, UInt32Array};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use fyrr_core::connector::{ARROW_VERSION_KEY, document_changes_arrow_schema};
    use serde_json::json;
    use std::sync::Arc;

    /// An empty, contract-exact batch.
    fn empty_document_changes() -> RecordBatch {
        RecordBatch::new_empty(Arc::new(document_changes_arrow_schema()))
    }

    const SENTINEL: &str = "SENTINEL-batch-8e21";

    fn limits() -> Limits {
        Limits {
            max_rows: 10,
            max_bytes: 64 << 10,
            document_max_bytes: 20,
            row_error: None,
            retention_days: None,
        }
    }

    /// One row; nulls in non-nullable fields cannot be built safely in Rust
    /// and are covered end to end with pyarrow producers.
    struct Row {
        op: &'static str,
        root_id: String,
        readers: Vec<String>,
        title: Option<String>,
        sections: Vec<String>,
        attributes: Vec<String>,
        connector_map: Option<String>,
    }

    impl Default for Row {
        fn default() -> Self {
            Self {
                op: "upsert",
                root_id: "doc-1".into(),
                readers: vec!["grp:eng".into()],
                title: Some("Title".into()),
                sections: vec!["Body text.".into()],
                attributes: vec!["k=v".into()],
                connector_map: Some("{\"a\":1}".into()),
            }
        }
    }

    fn item() -> Arc<Field> {
        Arc::new(Field::new("item", DataType::Utf8, false))
    }

    fn string_lists(values: Vec<Vec<String>>) -> ArrayRef {
        let mut builder = ListBuilder::new(StringBuilder::new()).with_field(item());
        for value in values {
            for entry in value {
                builder.values().append_value(entry);
            }
            builder.append(true);
        }
        Arc::new(builder.finish())
    }

    fn sections(rows: &[Row]) -> ArrayRef {
        let schema = document_changes_arrow_schema();
        let DataType::List(section_item) = schema
            .field_with_name("sections")
            .expect("sections")
            .data_type()
            .clone()
        else {
            unreachable!("sections is a list")
        };
        let DataType::Struct(fields) = section_item.data_type().clone() else {
            unreachable!("sections items are structs")
        };
        let texts: Vec<String> = rows.iter().flat_map(|row| row.sections.clone()).collect();
        let count = texts.len();
        let children: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(texts)),
            Arc::new(StringArray::from(vec![Some("heading"); count])),
            Arc::new(StringArray::new_null(count)),
            Arc::new(UInt32Array::new_null(count)),
            Arc::new(ListArray::new_null(item(), count)),
            Arc::new(ListArray::new_null(
                Arc::new(Field::new("item", DataType::Float32, false)),
                count,
            )),
        ];
        let structs = StructArray::try_new(fields, children, None).expect("sections");
        Arc::new(ListArray::new(
            section_item,
            arrow_buffer::OffsetBuffer::from_lengths(rows.iter().map(|row| row.sections.len())),
            Arc::new(structs),
            None,
        ))
    }

    fn build(rows: &[Row]) -> RecordBatch {
        let count = rows.len();
        let text =
            |values: Vec<Option<String>>| -> ArrayRef { Arc::new(StringArray::from(values)) };
        let nulls = || -> ArrayRef { Arc::new(StringArray::new_null(count)) };
        let empty = || string_lists(vec![Vec::new(); count]);
        let columns: Vec<ArrayRef> = vec![
            text(rows.iter().map(|row| Some(row.op.to_owned())).collect()),
            text(rows.iter().map(|row| Some(row.root_id.clone())).collect()),
            text(vec![Some("r1".to_owned()); count]),
            Arc::new(Int64Array::new_null(count)),
            nulls(),
            nulls(),
            string_lists(rows.iter().map(|row| row.readers.clone()).collect()),
            empty(),
            text(vec![Some("x://doc".to_owned()); count]),
            text(vec![Some("test.doc".to_owned()); count]),
            text(rows.iter().map(|row| row.title.clone()).collect()),
            nulls(),
            nulls(),
            nulls(),
            nulls(),
            empty(),
            Arc::new(
                TimestampMicrosecondArray::from(vec![Some(1_759_225_272_512_000); count])
                    .with_timezone("UTC"),
            ),
            Arc::new(TimestampMicrosecondArray::new_null(count).with_timezone("UTC")),
            text(rows.iter().map(|row| row.connector_map.clone()).collect()),
            string_lists(rows.iter().map(|row| row.attributes.clone()).collect()),
            sections(rows),
        ];
        RecordBatch::try_new(Arc::new(document_changes_arrow_schema()), columns)
            .expect("contract batch")
    }

    fn header(start: Option<&str>, end: &str) -> String {
        json!({
            "schema_version": "1.0",
            "source_id": "src",
            "kind": "content",
            "cursor": { "start": start, "end": end },
            "body": { "type": "document_changes", "changes": [] }
        })
        .to_string()
    }

    fn checker() -> BatchChecker {
        BatchChecker::new("src", SyncKind::Content, limits(), None)
    }

    #[test]
    fn contract_rows_convert_and_count() {
        let rows = build(&[
            Row::default(),
            Row {
                root_id: "doc-2".into(),
                sections: vec!["x".repeat(30)],
                ..Row::default()
            },
        ]);
        let changes = document_changes(&rows).expect("valid rows");
        let metadata = changes[0].metadata.as_ref().expect("metadata");
        assert_eq!(metadata.title.as_deref(), Some("Title"));
        assert_eq!(
            metadata.created_at.map(|instant| instant.to_rfc3339()),
            Some("2025-09-30T09:41:12.512+00:00".to_owned())
        );
        let mut checker = checker();
        checker
            .check(&header(None, "c1"), Some(&rows))
            .expect("first batch");
        checker
            .check(&header(Some("c1"), "c2"), Some(&build(&[Row::default()])))
            .expect("second batch");
        assert_eq!(checker.stats.batches, 2);
        assert_eq!(checker.stats.upserts, 3);
        assert_eq!(
            checker.stats.oversized, 1,
            "30 bytes exceed document_max_bytes 20"
        );
        assert!(checker.stats.cursor_advanced);
    }

    /// `batch` without the section vector column, stamped `version`.
    fn without_section_vector(batch: &RecordBatch, version: &str) -> RecordBatch {
        let schema = batch.schema();
        let at = schema.index_of("sections").expect("sections");
        let list = batch.column(at).as_list::<i32>();
        let (fields, mut children, _) = list.values().as_struct().clone().into_parts();
        let kept = fields.len() - 1;
        children.truncate(kept);
        let fields: Fields = fields.iter().take(kept).cloned().collect();
        let structs = StructArray::try_new(fields.clone(), children, None).expect("sections");
        let item = Arc::new(Field::new("item", DataType::Struct(fields), false));
        let sections: ArrayRef = Arc::new(ListArray::new(
            item.clone(),
            list.offsets().clone(),
            Arc::new(structs),
            None,
        ));
        let mut fields: Vec<Arc<Field>> = schema.fields().iter().cloned().collect();
        fields[at] = Arc::new(Field::new("sections", DataType::List(item), false));
        let mut metadata = schema.metadata().clone();
        metadata.insert(ARROW_VERSION_KEY.into(), version.into());
        let mut columns = batch.columns().to_vec();
        columns[at] = sections;
        RecordBatch::try_new(
            Arc::new(Schema::new(fields).with_metadata(metadata)),
            columns,
        )
        .expect("batch without the vector column")
    }

    #[test]
    fn a_batch_without_the_vector_column_is_refused() {
        let rows = build(&[Row::default()]);
        for version in ["1.3", "1.4"] {
            let error =
                document_changes(&without_section_vector(&rows, version)).expect_err(version);
            assert!(error.contains("sections[].vector"), "{version}: {error}");
        }
    }

    #[test]
    fn violations_are_refused_without_values() {
        for (row, expected) in [
            (
                Row {
                    readers: vec![format!("bad:{SENTINEL}")],
                    ..Row::default()
                },
                "usr:<id> or grp:<id>",
            ),
            (
                Row {
                    attributes: vec![SENTINEL.to_owned()],
                    ..Row::default()
                },
                "key=value",
            ),
            (
                Row {
                    sections: vec![],
                    ..Row::default()
                },
                "at least one section",
            ),
            (
                Row {
                    connector_map: Some(format!("not json {SENTINEL}")),
                    ..Row::default()
                },
                "connector_map is not a JSON object",
            ),
            (
                Row {
                    op: "upsertx",
                    ..Row::default()
                },
                "op must be upsert or delete",
            ),
            (
                Row {
                    title: Some(format!(" {SENTINEL}")),
                    ..Row::default()
                },
                "surrounding whitespace",
            ),
            (
                Row {
                    root_id: format!("{SENTINEL}\n"),
                    ..Row::default()
                },
                "surrounding whitespace",
            ),
        ] {
            let error = checker()
                .check(&header(None, "c1"), Some(&build(&[row])))
                .expect_err(expected)
                .to_string();
            assert!(error.contains(expected), "{error}");
            assert!(!error.contains(SENTINEL), "{error}");
        }
        let error = checker()
            .check(
                &header(None, "c1"),
                Some(&build(&[Row::default(), Row::default()])),
            )
            .expect_err("duplicate")
            .to_string();
        assert!(error.contains("appears twice"), "{error}");
    }

    /// A prepared read keeps a row it cannot store out of its envelope, but a
    /// batch that names one root twice is refused whole.
    #[test]
    fn a_prepared_batch_that_names_a_root_twice_is_refused() {
        let rows = build(&[Row::default(), Row::default()]);
        let error = checker()
            .check_prepared(&header(None, "c1"), Some(&rows))
            .expect_err("duplicate")
            .to_string();
        assert_eq!(error, "duplicate_document_change");
    }

    #[test]
    fn cursors_chain_and_bounds_hold() {
        let mut checker = checker();
        let error = checker
            .check(
                &header(Some("elsewhere"), "c1"),
                Some(&build(&[Row::default()])),
            )
            .expect_err("broken chain")
            .to_string();
        assert!(error.contains("cursor.start"), "{error}");
        let many: Vec<Row> = (0..11)
            .map(|index| Row {
                root_id: format!("d{index}"),
                ..Row::default()
            })
            .collect();
        let error = checker
            .check(&header(None, "c1"), Some(&build(&many)))
            .expect_err("too many rows")
            .to_string();
        assert!(error.contains("too many rows"), "{error}");
        let error = checker
            .check(&header(None, "c1"), None)
            .expect_err("no rows")
            .to_string();
        assert!(error.contains("needs Arrow rows"), "{error}");
    }

    #[test]
    fn producer_schemas_must_match_the_contract() {
        let rows = build(&[Row::default()]);
        let loose: Fields = rows
            .schema()
            .fields()
            .iter()
            .map(|field| field.as_ref().clone().with_nullable(true))
            .collect();
        let loose = RecordBatch::try_new(Arc::new(Schema::new(loose)), rows.columns().to_vec())
            .expect("batch");
        let error = document_changes(&loose).expect_err("pyarrow defaults");
        assert!(error.contains("fyrr.contract"), "{error}");
        assert_eq!(
            document_changes(&empty_document_changes()).expect("empty"),
            Vec::new()
        );
    }

    #[test]
    fn other_kinds_carry_no_rows() {
        let listing = json!({
            "schema_version": "1.0", "source_id": "src", "kind": "reconcile",
            "cursor": { "start": null, "end": "l1" },
            "body": { "type": "listing", "listing_id": "l", "part": 0, "last": true, "complete": true, "root_ids": ["a", "b"] }
        })
        .to_string();
        let mut checker = BatchChecker::new("src", SyncKind::Reconcile, limits(), None);
        checker.check(&listing, None).expect("listing");
        assert_eq!(checker.stats.listed_root_ids, 2);
        assert!(checker.stats.listing_complete);
        use fyrr_core::connector::UnreadReason::{Forbidden, NotFound, TransientFailure};
        let mut permissions = BatchChecker::new("src", SyncKind::Permissions, limits(), None);
        assert!(checker.covers_all_parts() && permissions.covers_all_parts());
        for reason in [Forbidden, NotFound, TransientFailure] {
            checker.stats.unread_parts.insert(reason, 1);
            permissions.stats.unread_parts.insert(reason, 1);
            assert!(!checker.covers_all_parts());
            assert_eq!(permissions.covers_all_parts(), reason != TransientFailure);
        }
        let mut checker = BatchChecker::new("src", SyncKind::Reconcile, limits(), None);
        let error = checker
            .check(&listing, Some(&empty_document_changes()))
            .expect_err("rows")
            .to_string();
        assert!(error.contains("only content batches"), "{error}");
        let mut checker = BatchChecker::new("other", SyncKind::Reconcile, limits(), None);
        assert!(checker.check(&listing, None).is_err());
        let late = listing.replace("\"part\":0", "\"part\":1");
        let mut checker = BatchChecker::new("src", SyncKind::Reconcile, limits(), None);
        let error = checker
            .check(&late, None)
            .expect_err("no part 0")
            .to_string();
        assert!(error.contains("starts at part 0"), "{error}");
        let part = |id: &str, part: u32, start: serde_json::Value| {
            json!({
                "schema_version": "1.0", "source_id": "src", "kind": "reconcile",
                "cursor": { "start": start, "end": format!("{id}{part}") },
                "body": { "type": "listing", "listing_id": id, "part": part, "last": part == 2, "complete": false, "root_ids": [] }
            })
            .to_string()
        };
        let mut checker = BatchChecker::new("src", SyncKind::Reconcile, limits(), None);
        for (at, start) in [(0, json!(null)), (1, json!("l0")), (2, json!("l1"))] {
            checker.check(&part("l", at, start), None).expect("part");
        }
        // The next listing of the read, after the last part of this one.
        checker
            .check(&part("m", 0, json!("l2")), None)
            .expect("next");
        for (id, at) in [("l", 2), ("l", 0), ("m", 1)] {
            let mut checker = BatchChecker::new("src", SyncKind::Reconcile, limits(), None);
            checker
                .check(&part("l", 0, json!(null)), None)
                .expect("part 0");
            let error = checker
                .check(&part(id, at, json!("l0")), None)
                .expect_err("not the next part")
                .to_string();
            assert!(error.contains("does not follow"), "{id} {at}: {error}");
        }
        // One that goes on from its cursor is judged by the commit.
        let mut checker =
            BatchChecker::new("src", SyncKind::Reconcile, limits(), Some("l0".into()));
        checker
            .check(&part("l", 1, json!("l0")), None)
            .expect("resumed");
    }

    /// The documented rule of text: some, at most `most` bytes, no Unicode
    /// whitespace at either end and no C0 or C1 control character.
    fn text_ok(value: &str, most: usize) -> bool {
        let control = |c: char| u32::from(c) < 0x20 || (0x7f..=0x9f).contains(&u32::from(c));
        let edge = |c: Option<char>| c.is_some_and(char::is_whitespace);
        !value.is_empty()
            && value.len() <= most
            && !edge(value.chars().next())
            && !edge(value.chars().next_back())
            && !value.chars().any(control)
    }

    /// Whether a row is one the contract takes, by its documented rules.
    fn row_ok(row: &Row) -> bool {
        let reader = |value: &String| {
            text_ok(value, fyrr_core::limits::MAX_READER_REF_BYTES)
                && ["usr:", "grp:"]
                    .iter()
                    .any(|kind| value.strip_prefix(kind).is_some_and(|id| !id.is_empty()))
        };
        let attribute = |value: &String| {
            text_ok(value, fyrr_core::limits::MAX_ATTRIBUTE_BYTES)
                && value.split_once('=').is_some_and(|(key, rest)| {
                    !rest.is_empty()
                        && (1..=fyrr_core::limits::MAX_ATTRIBUTE_KEY_BYTES).contains(&key.len())
                        && key.chars().all(|c| {
                            c.is_ascii_lowercase() || c.is_ascii_digit() || ".-_".contains(c)
                        })
                })
        };
        text_ok(&row.root_id, fyrr_core::limits::MAX_ID_BYTES)
            && row.readers.iter().all(reader)
            && row
                .title
                .as_ref()
                .is_none_or(|title| text_ok(title, fyrr_core::limits::MAX_METADATA_VALUE_BYTES))
            && row.attributes.iter().all(attribute)
            && !row.sections.is_empty()
    }

    /// A generated value: mostly `valid`, else text of letters around `edge`
    /// bytes, `valid` with whitespace or a control character after it, or any
    /// text.
    fn field(rng: &mut fyrr_test_support::testgen::Rng, valid: &str, edge: usize) -> String {
        if rng.chance(0.85) {
            return valid.to_owned();
        }
        match rng.below(3) {
            0 => {
                let chars = rng.size(edge);
                rng.text_from(&['a', 'é', '中', '-'], chars)
            }
            1 => format!("{valid}{}", rng.char_from(&[' ', '\n', '\0', '\u{85}'])),
            _ => rng.text(edge),
        }
    }

    /// A generated row: an id, readers, a title and attributes that are
    /// valid, empty, too long or hold whitespace and control characters, a
    /// root of an earlier row now and then, and no section or some.
    fn generated_row(rng: &mut fyrr_test_support::testgen::Rng, roots: &[String]) -> Row {
        use fyrr_core::limits::{MAX_ID_BYTES, MAX_METADATA_VALUE_BYTES, MAX_READER_REF_BYTES};
        let root_id = if !roots.is_empty() && rng.chance(0.1) {
            rng.pick(roots).clone()
        } else {
            let valid = format!("doc-{}", rng.below(1_000));
            field(rng, &valid, MAX_ID_BYTES)
        };
        let readers = (0..rng.below(3))
            .map(|_| field(rng, "grp:eng", MAX_READER_REF_BYTES))
            .collect();
        let title = rng
            .chance(0.7)
            .then(|| field(rng, "Title", MAX_METADATA_VALUE_BYTES));
        let attributes = (0..rng.below(3)).map(|_| field(rng, "k=v", 32)).collect();
        let sections = (0..rng.below(4).min(2)).map(|_| rng.text(16)).collect();
        Row {
            op: "upsert",
            root_id,
            readers,
            title,
            sections,
            attributes,
            connector_map: None,
        }
    }

    /// What a check answered: the changes it read, or why it refused.
    fn answer(rows: &RecordBatch) -> Result<Vec<DocumentChange>, String> {
        match checker().check(&header(None, "c1"), Some(rows)) {
            Ok(ConnectorBatch {
                body: BatchBody::DocumentChanges { changes },
                ..
            }) => Ok(changes),
            Ok(other) => panic!("{other:?}"),
            Err(rejection) => Err(rejection.to_string()),
        }
    }

    /// Generated content batches: one is taken exactly when every row meets
    /// the documented rules and no root comes twice, and its changes read
    /// back the rows' values. A refusal names the first row at fault, and a
    /// prepared read refuses a repeated root by its code. The columns in any
    /// order read the same; a column repeated is refused.
    #[test]
    fn generated_rows_are_taken_exactly_by_the_documented_rules() {
        let mut rng = fyrr_test_support::testgen::Rng::new(2718);
        let mut taken = 0;
        for case in 0..2_000 {
            let mut rows: Vec<Row> = Vec::new();
            for _ in 0..rng.between(1, 5) {
                let roots: Vec<String> = rows.iter().map(|row| row.root_id.clone()).collect();
                rows.push(generated_row(&mut rng, &roots));
            }
            let batch = build(&rows);
            let context = format!(
                "case {case}: {:?}",
                rows.iter()
                    .map(|row| (
                        &row.root_id,
                        &row.readers,
                        &row.title,
                        &row.attributes,
                        &row.sections
                    ))
                    .collect::<Vec<_>>()
            );
            let answered = answer(&batch);
            // The columns in another order.
            let mut order: Vec<usize> = (0..batch.num_columns()).collect();
            rng.shuffle(&mut order);
            let schema = batch.schema();
            let reordered = RecordBatch::try_new(
                Arc::new(
                    Schema::new(
                        order
                            .iter()
                            .map(|at| schema.field(*at).clone())
                            .collect::<Vec<_>>(),
                    )
                    .with_metadata(schema.metadata().clone()),
                ),
                order.iter().map(|at| batch.column(*at).clone()).collect(),
            )
            .unwrap();
            assert_eq!(answer(&reordered), answered, "{context}: columns {order:?}");
            // One column twice, the second of other rows' values.
            let at = rng.index(batch.num_columns());
            let mut fields: Vec<Field> =
                schema.fields().iter().map(|f| f.as_ref().clone()).collect();
            fields.push(schema.field(at).clone());
            let mut columns = batch.columns().to_vec();
            let column = batch.column(at);
            columns.push(
                arrow_select::concat::concat(&[
                    &column.slice(1, column.len() - 1),
                    &column.slice(0, 1),
                ])
                .unwrap(),
            );
            let repeated = RecordBatch::try_new(
                Arc::new(Schema::new(fields).with_metadata(schema.metadata().clone())),
                columns,
            )
            .unwrap();
            assert!(
                answer(&repeated).is_err(),
                "{context}: {} twice",
                schema.field(at).name()
            );
            // The first row at fault: invalid, or a root that came before.
            let fault = (0..rows.len()).find(|at| {
                !row_ok(&rows[*at])
                    || rows[..*at]
                        .iter()
                        .any(|row| row.root_id == rows[*at].root_id)
            });
            match (fault, answered) {
                (None, Ok(changes)) => {
                    taken += 1;
                    assert_eq!(changes.len(), rows.len(), "{context}");
                    for (change, row) in changes.iter().zip(&rows) {
                        let metadata = change.metadata.as_ref().unwrap();
                        let sections: Vec<&String> = change
                            .sections
                            .iter()
                            .map(|section| &section.text)
                            .collect();
                        assert_eq!(
                            (
                                &change.root_id,
                                &change.readers,
                                &metadata.title,
                                &change.attributes
                            ),
                            (&row.root_id, &row.readers, &row.title, &row.attributes),
                            "{context}"
                        );
                        assert_eq!(
                            sections,
                            row.sections.iter().collect::<Vec<_>>(),
                            "{context}"
                        );
                    }
                }
                (Some(fault), Err(error)) => {
                    assert!(
                        error.starts_with(&format!("changes[{fault}]: ")),
                        "{context}: {error}, fault at {fault}"
                    );
                }
                (fault, answered) => panic!("{context}: fault {fault:?}, answered {answered:?}"),
            }
            let repeats = (1..rows.len())
                .any(|at| rows[..at].iter().any(|row| row.root_id == rows[at].root_id));
            if repeats {
                let prepared = checker()
                    .check_prepared(&header(None, "c1"), Some(&batch))
                    .map(drop)
                    .map_err(|rejection| rejection.to_string());
                assert_eq!(
                    prepared,
                    Err("duplicate_document_change".to_owned()),
                    "{context}"
                );
            }
        }
        assert!((200..1_800).contains(&taken), "{taken} taken");
    }

    #[test]
    fn rejected_batches_keep_state_intact_and_non_microsecond_timestamps_fail_cleanly() {
        // Oversized text bytes in `count_content` must not mutate `stats`.
        let mut checker = BatchChecker::new(
            "src",
            SyncKind::Content,
            Limits {
                max_bytes: 5,
                ..limits()
            },
            None,
        );
        let changes = document_changes(&build(&[Row::default()])).unwrap();
        assert!(checker.count_content(&changes).is_err());
        assert_eq!(checker.stats, KindStats::default());

        // Out-of-order listing part must not clear `listing` or mutate `stats`.
        let part = |id: &str, part: u32, last: bool, start: serde_json::Value| {
            json!({
                "schema_version": "1.0", "source_id": "src", "kind": "reconcile",
                "cursor": { "start": start, "end": format!("{id}{part}") },
                "body": { "type": "listing", "listing_id": id, "part": part, "last": last, "complete": last, "root_ids": ["a"] }
            })
            .to_string()
        };
        let mut listing = BatchChecker::new("src", SyncKind::Reconcile, limits(), None);
        listing
            .check(&part("l", 0, false, json!(null)), None)
            .unwrap();
        let before = listing.stats.clone();
        assert!(
            listing
                .check(&part("l", 2, false, json!("l0")), None)
                .is_err()
        );
        assert_eq!(listing.stats, before);
        assert_eq!(listing.listing, Some(("l".into(), 1)));
        // A second out-of-order part is still rejected, and expected part 1 succeeds.
        assert!(
            listing
                .check(&part("l", 3, false, json!("l0")), None)
                .is_err()
        );
        listing
            .check(&part("l", 1, true, json!("l0")), None)
            .unwrap();

        // Non-final `u32::MAX` listing part returns an overflow error without mutating state.
        let mut overflow =
            BatchChecker::new("src", SyncKind::Reconcile, limits(), Some("c0".into()));
        let err = overflow
            .check(&part("l", u32::MAX, false, json!("c0")), None)
            .unwrap_err()
            .to_string();
        assert!(err.contains("overflow"), "{err}");
        assert_eq!(overflow.stats, KindStats::default());
        assert!(overflow.listing.is_none());

        // Non-microsecond Arrow timestamp returns an error rather than panicking.
        let seconds = TimestampSecondArray::from(vec![Some(1_759_225_272)]).with_timezone("UTC");
        let err = instant(&seconds, 0, "created_at").unwrap_err();
        assert!(err.contains("microsecond timestamp"), "{err}");
    }
}
