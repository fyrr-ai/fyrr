use super::*;
use crate::excerpt::FieldTerms;
use arrow_array::{ArrayRef, BooleanArray, FixedSizeListArray, Float64Array};
use arrow_array::{
    BinaryArray, FixedSizeBinaryArray, Int64Array, ListArray, TimestampMicrosecondArray,
    UInt64Array,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use fyrr_core::attributes::{AttributeType, CONNECTOR_COLUMNS, format_uuid};
use fyrr_core::mcp::HitAttributes;
use serde_json::Value;

/// Everything shared by hits of the same row, including any requested vector.
#[derive(Clone)]
struct RowMetadata {
    common: fyrr_core::connector::DocumentMetadata,
    record_uri: Option<String>,
    revision: String,
    bytes: u64,
    attributes: Option<HitAttributes>,
}
type ExcerptJob = (usize, usize, Arc<crate::excerpt::Terms>, u32);
struct HydrationRows {
    metadata: BTreeMap<u64, RowMetadata>,
    text: Option<StringArray>,
    text_rows: BTreeMap<u64, usize>,
}

fn row_positions(batch: &RecordBatch) -> Result<BTreeMap<u64, usize>> {
    Ok(ids(batch)?
        .values()
        .iter()
        .enumerate()
        .map(|(row, id)| (*id, row))
        .collect())
}

/// The rows once each, in order: sub-queries may select a row several times.
fn unique(rows: impl Iterator<Item = u64>) -> Vec<u64> {
    let mut seen = BTreeSet::new();
    rows.filter(|row| seen.insert(*row)).collect()
}
struct RenderedHits {
    hits: Vec<SearchHit>,
    omitted_bytes: u64,
    excerpt_jobs: Vec<ExcerptJob>,
    /// Hit and text positions can differ for repeated rows and mixed outputs.
    highlights: Vec<(usize, usize, Arc<crate::excerpt::Terms>)>,
}

/// A row's stored metadata as a hit reads it, in one pass: the record revision
/// and text length, and the common metadata but the connector's map, which only
/// `fetch` returns. The writer's private state is skipped unread.
#[derive(serde::Deserialize)]
struct StoredRow {
    #[serde(rename = "_fyrr_record_uri")]
    record_uri: Option<String>,
    #[serde(rename = "_fyrr_record_revision")]
    revision: String,
    #[serde(rename = "_fyrr_text_utf8_bytes")]
    bytes: u64,
    source_uri: String,
    source_type: String,
    #[serde(default)]
    title: Option<String>,
    #[serde(default)]
    author: Option<String>,
    #[serde(default)]
    team: Option<String>,
    #[serde(default)]
    project: Option<String>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    labels: Vec<String>,
    #[serde(default)]
    created_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default)]
    updated_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// The typed columns available to connector rows of a batch.
#[derive(Default)]
pub(crate) struct ConnectorColumns<'a> {
    title: Option<&'a StringArray>,
    team: Option<&'a StringArray>,
    status: Option<&'a StringArray>,
    labels: Option<&'a ListArray>,
    created_at: Option<&'a TimestampMicrosecondArray>,
}
impl ConnectorColumns<'_> {
    pub(crate) fn apply(
        &self,
        source: &str,
        row: usize,
        metadata: &mut fyrr_core::connector::DocumentMetadata,
    ) -> Result<()> {
        if source == fyrr_core::connector::API_SOURCE_ID {
            return Ok(());
        }
        let text = |array: &StringArray| (!array.is_null(row)).then(|| array.value(row).to_owned());
        if let Some(title) = self.title {
            metadata.title = text(title);
        }
        if let Some(team) = self.team {
            metadata.team = text(team);
        }
        if let Some(status) = self.status {
            metadata.status = text(status);
        }
        if let Some(labels) = self.labels {
            metadata.labels = if labels.is_null(row) {
                Vec::new()
            } else {
                let items = labels.value(row);
                let items = items
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or(PublicationRowsInvalid)?;
                (0..items.len())
                    .map(|item| items.value(item).to_owned())
                    .collect()
            };
        }
        if let Some(created) = self.created_at {
            metadata.created_at = if created.is_null(row) {
                None
            } else {
                Some(
                    chrono::DateTime::from_timestamp_micros(created.value(row))
                        .ok_or(PublicationRowsInvalid)?,
                )
            };
        }
        Ok(())
    }
}

impl PreparedReader {
    pub(crate) async fn rows_by_id(
        &self,
        row_ids: &[u64],
        columns: &[&str],
        projection_error: ReaderError,
    ) -> Result<RecordBatch> {
        self.authorization()?;
        if row_ids.iter().any(|id| !self.selected_rows().selected(*id)) {
            return Err(AuthorizationUnavailable);
        }
        let columns: Vec<_> = columns
            .iter()
            .copied()
            .chain(std::iter::once("_rowid"))
            .collect();
        let projection = self
            .dataset
            .schema()
            .project_preserve_system_columns(&columns)
            .map_err(|_| projection_error)?;
        #[cfg(test)]
        {
            if let Some(takes) = crate::sync::lock(&self.test_hooks.takes).as_mut() {
                takes.push((
                    columns.iter().map(|name| (*name).to_owned()).collect(),
                    row_ids.len(),
                ));
            }
            self.test_hooks.hydration.wait_once().await;
        }
        // Validate the projection before performing the native take.
        let batch = self
            .dataset
            .take_builder(row_ids, projection)
            .map_err(|_| projection_error)?
            .execute()
            .await
            .map_err(|_| StorageUnavailable)?;
        if batch.num_rows() != row_ids.len() {
            return Err(StorageUnavailable);
        }
        Ok(batch)
    }

    /// The columns `fields` returns: the attributes it includes, or every one
    /// of the namespace but those it excludes. Only a namespace with a
    /// vector column can return it.
    pub(super) fn returned_columns(&self, fields: Option<&ReturnFields>) -> Result<Vec<String>> {
        let declared = &self.manifest.settings.namespace.attributes;
        match fields {
            Some(ReturnFields {
                include: Some(names),
                ..
            }) => {
                let mut columns: Vec<String> = Vec::new();
                for name in names {
                    if name == "vector" && self.manifest.settings.embedding.is_none() {
                        return Err(NamespaceHasNoVectors);
                    }
                    if name != "vector" && !declared.contains_key(name) {
                        return Err(InvalidArgument);
                    }
                    if !columns.contains(name) {
                        columns.push(name.clone());
                    }
                }
                Ok(columns)
            }
            Some(ReturnFields {
                exclude: Some(names),
                ..
            }) => Ok(declared
                .keys()
                .filter(|name| !names.contains(name))
                .cloned()
                .collect()),
            _ => Ok(Vec::new()),
        }
    }

    /// API attributes can share the names and types of connector metadata.
    pub(crate) fn connector_columns(&self) -> Vec<&'static str> {
        if !self.manifest.has_connector_sources() {
            return Vec::new();
        }
        let attributes = &self.manifest.settings.namespace.attributes;
        CONNECTOR_COLUMNS
            .into_iter()
            .filter_map(|(name, kind)| (attributes.get(name) == Some(&kind)).then_some(name))
            .collect()
    }

    pub(crate) fn connector_arrays<'a>(
        &self,
        batch: &'a RecordBatch,
    ) -> Result<ConnectorColumns<'a>> {
        let mut columns = ConnectorColumns::default();
        for name in self.connector_columns() {
            match name {
                "title" => columns.title = Some(strings(batch, name)?),
                "team" => columns.team = Some(strings(batch, name)?),
                "status" => columns.status = Some(strings(batch, name)?),
                "labels" => columns.labels = Some(column(batch, name, PublicationRowsInvalid)?),
                "created_at" => {
                    columns.created_at = Some(column(batch, name, PublicationRowsInvalid)?);
                }
                _ => return Err(PublicationRowsInvalid),
            }
        }
        Ok(columns)
    }

    /// One row's values of the returned columns; a missing value is `null`.
    fn row_attributes(
        &self,
        batch: &RecordBatch,
        row: usize,
        columns: &[String],
    ) -> Result<HitAttributes> {
        let mut fields = serde_json::Map::new();
        let mut vector = None;
        for name in columns {
            let array = batch.column_by_name(name).ok_or(PublicationRowsInvalid)?;
            let value = if array.is_null(row) {
                Value::Null
            } else if name == "vector" {
                vector = Some(returned_vector(array, row)?);
                continue;
            } else {
                let kind = self.manifest.settings.namespace.attributes.get(name);
                scalar_json(array, *kind.ok_or(PublicationRowsInvalid)?, row)?
            };
            fields.insert(name.clone(), value);
        }
        Ok(match vector {
            Some(vector) => HitAttributes::WithVector { vector, fields },
            None => HitAttributes::Fields(fields),
        })
    }

    pub(crate) async fn hydrate_selected(
        &mut self,
        selected: Vec<SelectedHit<'_>>,
        degraded: Vec<Lane>,
        mut telemetry: Telemetry,
        recency_text: Option<(u32, OutputMode)>,
        fields: Option<&ReturnFields>,
        snippets: &[Vec<FieldTerms>],
    ) -> Result<SearchOutput> {
        let start = Instant::now();
        let before = self.mirror.counters();
        // The widest request is a listing's window (16 queries of 20 hits is less).
        if selected.len() > fyrr_core::limits::mcp::MAX_LISTING_WINDOW as usize
            || selected
                .iter()
                .any(|r| !self.selected_rows().selected(r.candidate.row_id))
        {
            return Err(AuthorizationUnavailable);
        }
        let mut hits = Vec::new();
        let mut omitted_bytes = 0u64;
        if !selected.is_empty() {
            let columns = self.returned_columns(fields)?;
            let (selected, mut rows) = self
                .hydration_rows(selected, recency_text, &columns)
                .await?;
            self.stage(&mut telemetry, "hydration", start, before);
            let (start, before) = (Instant::now(), self.mirror.counters());
            let mut rendered = self.render_hits(selected, &mut rows, fields, snippets)?;
            if !rendered.excerpt_jobs.is_empty() {
                let text = rows.text.as_ref().ok_or(StorageUnavailable)?;
                let pin = Arc::new(self.generation.publication.mirror_pin.request()?);
                let scratch = self.current.response_claim.clone();
                // Share Arrow buffers and query terms; each CPU task only reads
                // already admitted text. Small agent outputs stay inline. No
                // waiting or source I/O runs on Lance's compute pool.
                let batches =
                    futures::future::join_all(rendered.excerpt_jobs.chunks(8).map(|jobs| {
                        let jobs = jobs.to_vec();
                        let text = text.clone();
                        // A cancelled async caller cannot cancel CPU work already
                        // queued. Retain its execution and memory claims until that
                        // work ends, including batch scratch and retired pins.
                        let claims = (
                            pin.clone(),
                            self.generation.reservation.clone(),
                            scratch.clone(),
                            self.current.execution_slot.clone(),
                        );
                        lance_core::utils::tokio::spawn_cpu(move || {
                            let _claims = claims;
                            jobs.into_iter()
                                .map(|(hit, row, terms, cap)| {
                                    let excerpt = terms
                                        .select(text.value(row), cap)
                                        .map_err(|_| ConfigurationInvalid)?;
                                    Ok::<_, ReaderError>((hit, excerpt))
                                })
                                .collect::<Result<Vec<_>, _>>()
                        })
                    }))
                    .await;
                for batch in batches {
                    for (hit, excerpt) in batch? {
                        // The serial loop counted the entire record as omitted;
                        // account for the returned bytes once selection finishes.
                        rendered.omitted_bytes = rendered
                            .omitted_bytes
                            .checked_sub(excerpt.text.len() as u64)
                            .ok_or(PublicationRowsInvalid)?;
                        rendered.hits[hit].excerpt = Some(excerpt);
                    }
                }
            }
            for (hit, row, terms) in rendered.highlights {
                let text = rows.text.as_ref().ok_or(StorageUnavailable)?;
                let excerpt = rendered.hits[hit]
                    .excerpt
                    .as_mut()
                    .ok_or(StorageUnavailable)?;
                terms
                    .highlight(text.value(row), excerpt)
                    .map_err(|_| ConfigurationInvalid)?;
            }
            self.stage(&mut telemetry, "excerpts", start, before);
            hits = rendered.hits;
            omitted_bytes = rendered.omitted_bytes;
        }
        Ok(SearchOutput {
            hits,
            truncated: None,
            identifier: None,
            metadata: {
                let mut metadata = self.metadata(telemetry);
                metadata.degraded = degraded;
                metadata.omitted_bytes = omitted_bytes;
                metadata
            },
        })
    }

    /// Estimate the fixed part of one hit before reading its columns.
    fn projected_bytes(&self, fields: &[String]) -> Result<u64> {
        let settings = &self.manifest.settings;
        let mut bytes = 0u64;
        for name in fields {
            // Column data, the owned hit, and its JSON encoding. The vector
            // stays packed in the hit but is written as double precision.
            let value = if name == "vector" {
                u64::from(settings.vector_dimensions()) * (4 + 4 + 25)
            } else {
                match settings
                    .namespace
                    .attributes
                    .get(name)
                    .ok_or(PublicationRowsInvalid)?
                {
                    AttributeType::String | AttributeType::Bytes => {
                        3 * fyrr_core::limits::schema::MAX_VALUE_BYTES as u64
                    }
                    // List payloads have no fixed width. Charge them below
                    // once Lance has supplied their offsets.
                    _ => 128,
                }
            };
            bytes += value + 2 * name.len() as u64 + std::mem::size_of::<Value>() as u64;
        }
        Ok(bytes)
    }

    fn reserve_response(&mut self, bytes: u64) -> Result<()> {
        if bytes != 0 {
            let more = self.namespace.budget.try_claim(bytes).ok_or(Busy)?;
            // Excerpt tasks and the transport share the claim only after hydration.
            match &mut self.current.response_claim {
                Some(claim) => Arc::get_mut(claim).ok_or(Busy)?.merge(more),
                slot @ None => *slot = Some(Arc::new(more)),
            }
        }
        Ok(())
    }

    async fn hydration_rows<'q>(
        &mut self,
        mut selected: Vec<SelectedHit<'q>>,
        recency_text: Option<(u32, OutputMode)>,
        returned: &[String],
    ) -> Result<(Vec<SelectedHit<'q>>, HydrationRows)> {
        let row_ids = unique(selected.iter().map(|r| r.candidate.row_id));
        // Private per-record metadata permits projection without any text.
        let all_text = recency_text.map_or_else(
            || {
                selected
                    .iter()
                    .all(|hit| hit.output != OutputMode::Metadata)
            },
            |(count, output)| count as usize >= selected.len() && output != OutputMode::Metadata,
        );
        // A single-source page can rank on roots alone (or defer roots too when
        // no tie crosses the page cutoff). Complete deferred identities in the
        // same authorized take as the payload.
        let mut columns = vec!["metadata_json"];
        let deferred_record = selected.iter().any(|hit| hit.candidate.record.is_none());
        let deferred_root = selected.iter().any(|hit| hit.defer_root);
        if deferred_record || deferred_root {
            columns.push("source_id");
        }
        if deferred_root {
            columns.push("root_id");
        }
        if deferred_record {
            columns.push("record_id");
        }
        let checked = selected.first().is_some_and(|hit| hit.identifier.is_some());
        if all_text && !checked {
            columns.push("searchable_text");
        }
        columns.extend(returned.iter().map(String::as_str));
        columns.extend(
            self.connector_columns()
                .into_iter()
                .filter(|name| !returned.iter().any(|r| r == name)),
        );
        let hits = selected.len() as u64;
        let covered = if self.current.response_claim.is_some() {
            query::BATCH_HIT_BYTES * hits
        } else {
            0
        };
        let fixed = self.projected_bytes(returned)? * hits;
        self.reserve_response(fixed.saturating_sub(covered))?;
        let batch = self
            .rows_by_id(&row_ids, &columns, PublicationInvalid)
            .await?;
        let mut metadata = BTreeMap::new();
        let rows = row_positions(&batch)?;
        // A take reads each row once. Unfused queries can return its array
        // several times, with a separate set of JSON values for each hit.
        let mut arrays = 0u64;
        for name in returned {
            let Some(items) = batch
                .column_by_name(name)
                .ok_or(PublicationRowsInvalid)?
                .as_any()
                .downcast_ref::<ListArray>()
            else {
                continue;
            };
            let mut add = |bytes: usize, len: usize| {
                arrays = arrays
                    .saturating_add((bytes as u64).saturating_mul(3))
                    .saturating_add(
                        (len as u64).saturating_mul(std::mem::size_of::<Value>() as u64),
                    );
            };
            if selected.len() == rows.len() {
                add(items.get_buffer_memory_size(), items.values().len());
            } else {
                for hit in &selected {
                    let row = *rows.get(&hit.candidate.row_id).ok_or(StorageUnavailable)?;
                    let values = items.value(row);
                    let bytes = values
                        .to_data()
                        .get_slice_memory_size()
                        .map_err(|_| PublicationRowsInvalid)?;
                    add(bytes, values.len());
                }
            }
        }
        self.reserve_response(arrays.saturating_sub(covered.saturating_sub(fixed)))?;
        if deferred_record || deferred_root {
            let sources = strings(&batch, "source_id")?;
            let roots = deferred_root
                .then(|| strings(&batch, "root_id"))
                .transpose()?;
            let records = deferred_record
                .then(|| strings(&batch, "record_id"))
                .transpose()?;
            for hit in &mut selected {
                let candidate = &mut hit.candidate;
                let row = *rows.get(&candidate.row_id).ok_or(StorageUnavailable)?;
                if sources.value(row) != candidate.source {
                    return Err(StorageUnavailable);
                }
                if hit.defer_root {
                    roots
                        .ok_or(StorageUnavailable)?
                        .value(row)
                        .clone_into(&mut candidate.root);
                    hit.defer_root = false;
                }
                if candidate.record.is_none() {
                    candidate.record =
                        Some(records.ok_or(StorageUnavailable)?.value(row).to_owned());
                }
            }
            // Internal score ties inside a deferred single-source page use the
            // hydrated roots to match `retrieval::sorted`'s deterministic order.
            if deferred_root && recency_text.is_none() {
                selected.sort_by(|a, b| {
                    b.candidate
                        .score
                        .total_cmp(&a.candidate.score)
                        .then_with(|| {
                            (&a.candidate.source, &a.candidate.root)
                                .cmp(&(&b.candidate.source, &b.candidate.root))
                        })
                });
            }
        }
        let texts = strings(&batch, "metadata_json")?;
        let connector = self.connector_arrays(&batch)?;
        // A row that several sub-queries select is read once: what is read here
        // depends on the row alone, and the excerpts stay per hit.
        for hit in &selected {
            let row_id = hit.candidate.row_id;
            let std::collections::btree_map::Entry::Vacant(slot) = metadata.entry(row_id) else {
                continue;
            };
            let row = *rows.get(&row_id).ok_or(StorageUnavailable)?;
            let stored: StoredRow =
                serde_json::from_str(texts.value(row)).map_err(|_| PublicationRowsInvalid)?;
            fyrr_core::limits::check_digest("record_revision", &stored.revision)
                .map_err(|_| PublicationRowsInvalid)?;
            let mut common = fyrr_core::connector::DocumentMetadata {
                source_uri: stored.source_uri,
                source_type: stored.source_type,
                title: stored.title,
                author: stored.author,
                team: stored.team,
                project: stored.project,
                status: stored.status,
                labels: stored.labels,
                created_at: stored.created_at,
                updated_at: stored.updated_at,
                connector_map: None,
            };
            connector.apply(&hit.candidate.source, row, &mut common)?;
            slot.insert(RowMetadata {
                common,
                record_uri: stored.record_uri,
                revision: if self.current.chatgpt_search {
                    crate::tools::match_revision(texts.value(row))?
                } else {
                    stored.revision
                },
                bytes: stored.bytes,
                attributes: (!returned.is_empty())
                    .then(|| self.row_attributes(&batch, row, returned))
                    .transpose()?,
            });
        }
        if let Some((count, output)) = recency_text {
            selected.sort_by(|a, b| {
                metadata[&b.candidate.row_id]
                    .common
                    .updated_at
                    .cmp(&metadata[&a.candidate.row_id].common.updated_at)
                    .then(
                        (&a.candidate.source, &a.candidate.root, &a.candidate.record).cmp(&(
                            &b.candidate.source,
                            &b.candidate.root,
                            &b.candidate.record,
                        )),
                    )
            });
            for (rank, hit) in selected.iter_mut().enumerate() {
                hit.output = if rank < count as usize {
                    output
                } else {
                    OutputMode::Metadata
                };
            }
        }
        // Keep only the text buffers. A uniform page already has a row map
        // for its authorized take, even if a tie changed the ranking order.
        let (text, text_rows) = if checked {
            let mut rows = BTreeMap::new();
            let mut texts = Vec::with_capacity(selected.len());
            for hit in &selected {
                rows.insert(hit.candidate.row_id, texts.len());
                texts.push(
                    hit.identifier
                        .as_ref()
                        .ok_or(SearchResultInvalid)?
                        .0
                        .as_str(),
                );
            }
            (Some(StringArray::from(texts)), rows)
        } else if all_text {
            (Some(strings(&batch, "searchable_text")?.clone()), rows)
        } else {
            let text_ids = unique(
                selected
                    .iter()
                    .filter(|hit| hit.output != OutputMode::Metadata)
                    .map(|hit| hit.candidate.row_id),
            );
            if text_ids.is_empty() {
                (None, BTreeMap::new())
            } else {
                let batch = self
                    .rows_by_id(&text_ids, &["searchable_text"], PublicationInvalid)
                    .await?;
                (
                    Some(strings(&batch, "searchable_text")?.clone()),
                    row_positions(&batch)?,
                )
            }
        };
        Ok((
            selected,
            HydrationRows {
                metadata,
                text,
                text_rows,
            },
        ))
    }

    fn render_hits(
        &self,
        selected: Vec<SelectedHit<'_>>,
        rows: &mut HydrationRows,
        fields: Option<&ReturnFields>,
        snippets: &[Vec<FieldTerms>],
    ) -> Result<RenderedHits> {
        let HydrationRows {
            metadata,
            text: records,
            text_rows,
        } = rows;
        let scores = fields.is_some_and(|fields| fields.scores);
        // Move each row into its last hit. Only a batch that repeats a row
        // needs to track last uses or copy a payload for an earlier hit.
        let mut last = BTreeMap::new();
        if selected.len() != metadata.len() {
            for (index, hit) in selected.iter().enumerate() {
                last.insert(hit.candidate.row_id, index);
            }
        }
        let mut hits = Vec::with_capacity(selected.len());
        let mut omitted_bytes = 0u64;
        let mut excerpt_terms: BTreeMap<&str, Arc<crate::excerpt::Terms>> = BTreeMap::new();
        let excerpts = selected
            .iter()
            .filter(|hit| hit.output == OutputMode::Excerpt)
            .count();
        let parallel_excerpts = excerpts > 8;
        // Excerpts are selected with the tokens of the index analyzer, as highlights match.
        let tokenizer = (excerpts > 0)
            .then(|| {
                self.generation
                    .publication
                    .tokenizers
                    .get(&self.published().settings().analyzer)
                    .map_err(|_| ConfigurationInvalid)
            })
            .transpose()?;
        let mut excerpt_jobs = Vec::new();
        let mut highlights = Vec::new();
        for (index, hit) in selected.into_iter().enumerate() {
            if hit.defer_root {
                return Err(StorageUnavailable);
            }
            let candidate = hit.candidate;
            let record = candidate.record.ok_or(StorageUnavailable)?;
            let RowMetadata {
                common: metadata,
                record_uri,
                revision,
                bytes: length,
                attributes,
            } = if last.get(&candidate.row_id).is_some_and(|&i| i > index) {
                metadata.get(&candidate.row_id).cloned()
            } else {
                metadata.remove(&candidate.row_id)
            }
            .ok_or(StorageUnavailable)?;
            let text_row = text_rows.get(&candidate.row_id).copied();
            let text = if let Some(row) = text_row {
                Some(records.as_ref().ok_or(StorageUnavailable)?.value(row))
            } else {
                None
            };
            if let Some(text) = text
                && (length != text.len() as u64
                    || revision
                        != record_revision(&candidate.source, &candidate.root, &record, text))
            {
                return Err(PublicationRowsInvalid);
            }
            let terms = if hit.output == OutputMode::Excerpt {
                Some(match excerpt_terms.entry(hit.query) {
                    std::collections::btree_map::Entry::Occupied(entry) => entry.get().clone(),
                    std::collections::btree_map::Entry::Vacant(entry) => entry
                        .insert(Arc::new(
                            crate::excerpt::Terms::new(
                                tokenizer.as_deref().ok_or(ConfigurationInvalid)?,
                                &self.published().settings().analyzer,
                                hit.query,
                            )
                            .map_err(|_| ConfigurationInvalid)?,
                        ))
                        .clone(),
                })
            } else {
                None
            };
            let mut lines = None;
            let excerpt = if let Some(terms) = terms {
                let row = text_row.ok_or(StorageUnavailable)?;
                if fields.is_some_and(|fields| fields.highlights) {
                    highlights.push((index, row, terms.clone()));
                }
                if let Some((_, (excerpt, found))) = hit.identifier {
                    lines = Some(found);
                    Some(excerpt)
                } else if parallel_excerpts {
                    excerpt_jobs.push((index, row, terms, hit.excerpt_chars));
                    None
                } else {
                    Some(
                        terms
                            .select(text.ok_or(StorageUnavailable)?, hit.excerpt_chars)
                            .map_err(|_| ConfigurationInvalid)?,
                    )
                }
            } else {
                None
            };
            let content = if hit.output == OutputMode::Content {
                Some(text.ok_or(StorageUnavailable)?.to_owned())
            } else {
                None
            };
            let returned = match (&content, &lines, &excerpt) {
                (Some(text), ..) => text.len(),
                (_, Some(lines), _) => lines.iter().map(|line| line.text.len()).sum(),
                (.., excerpt) => excerpt.as_ref().map_or(0, |e| e.text.len()),
            } as u64;
            omitted_bytes = omitted_bytes
                .checked_add(length.saturating_sub(returned))
                .ok_or(PublicationRowsInvalid)?;
            let snippet = if candidate.lexical.is_some()
                && let Some(fields) = snippets.get(hit.query_index.unwrap_or_default() as usize)
            {
                matching_field(
                    fields,
                    text.filter(|_| hit.output != OutputMode::Metadata),
                    attributes.as_ref(),
                    hit.excerpt_chars,
                )?
            } else {
                None
            };
            hits.push(SearchHit {
                query_index: hit.query_index,
                source_id: candidate.source,
                root_id: candidate.root,
                record_id: record,
                revision,
                source_uri: metadata.source_uri,
                record_uri,
                source_type: metadata.source_type,
                title: metadata.title,
                author: metadata.author,
                team: metadata.team,
                project: metadata.project,
                status: metadata.status,
                labels: metadata.labels,
                created_at: metadata.created_at.map(McpTime),
                updated_at: metadata.updated_at.map(McpTime),
                score: candidate.score,
                excerpt,
                lines,
                snippet,
                content,
                attributes,
                lexical_score: candidate.lexical.filter(|_| scores),
                distance: candidate.distance.filter(|_| scores),
            });
        }
        Ok(RenderedHits {
            hits,
            omitted_bytes,
            excerpt_jobs,
            highlights,
        })
    }
}

/// Inspect only values already selected for this hit. A batch can share the
/// row even when another query is the only one returning its body.
fn matching_field(
    fields: &[FieldTerms],
    body: Option<&str>,
    attributes: Option<&HitAttributes>,
    cap: u32,
) -> Result<Option<Snippet>> {
    let attributes = attributes.map(|a| match a {
        HitAttributes::Fields(fields) | HitAttributes::WithVector { fields, .. } => fields,
    });
    for terms in fields {
        let snippet = |text, index| {
            terms
                .snippet(text, index, cap)
                .map_err(|_| ConfigurationInvalid)
        };
        let value = attributes.and_then(|a| a.get(&terms.field));
        let scalar = if terms.field == "searchable_text" {
            body
        } else {
            value.and_then(Value::as_str)
        };
        if let Some(text) = scalar
            && let Some(found) = snippet(text, None)?
        {
            return Ok(Some(found));
        }
        if let Some(values) = value.and_then(Value::as_array) {
            for (i, value) in values.iter().enumerate() {
                let index = u32::try_from(i).map_err(|_| PublicationRowsInvalid)?;
                if let Some(text) = value.as_str()
                    && let Some(found) = snippet(text, Some(index))?
                {
                    return Ok(Some(found));
                }
            }
        }
    }
    Ok(None)
}

/// Keep the returned vector packed until serialization.
fn returned_vector(array: &ArrayRef, row: usize) -> Result<Vec<f32>> {
    let list = array
        .as_any()
        .downcast_ref::<FixedSizeListArray>()
        .ok_or(PublicationRowsInvalid)?;
    crate::embedding::stored_values(list.value(row).as_ref()).ok_or(PublicationRowsInvalid)
}

/// A typed attribute's value, as the JSON type of its kind.
fn scalar_json(array: &ArrayRef, kind: AttributeType, row: usize) -> Result<Value> {
    let any = array.as_any();
    Ok(match kind {
        AttributeType::String => Value::String(
            any.downcast_ref::<StringArray>()
                .ok_or(PublicationRowsInvalid)?
                .value(row)
                .to_owned(),
        ),
        AttributeType::Int => any
            .downcast_ref::<Int64Array>()
            .ok_or(PublicationRowsInvalid)?
            .value(row)
            .into(),
        AttributeType::Float => any
            .downcast_ref::<Float64Array>()
            .ok_or(PublicationRowsInvalid)?
            .value(row)
            .into(),
        AttributeType::Bool => any
            .downcast_ref::<BooleanArray>()
            .ok_or(PublicationRowsInvalid)?
            .value(row)
            .into(),
        AttributeType::Datetime => {
            let micros = any
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or(PublicationRowsInvalid)?
                .value(row);
            let time =
                chrono::DateTime::from_timestamp_micros(micros).ok_or(PublicationRowsInvalid)?;
            Value::String(McpTime(time).to_string())
        }
        AttributeType::Uint => any
            .downcast_ref::<UInt64Array>()
            .ok_or(PublicationRowsInvalid)?
            .value(row)
            .into(),
        AttributeType::Uuid => Value::String(format_uuid(
            any.downcast_ref::<FixedSizeBinaryArray>()
                .ok_or(PublicationRowsInvalid)?
                .value(row)
                .try_into()
                .map_err(|_| PublicationRowsInvalid)?,
        )),
        AttributeType::Bytes => Value::String(
            STANDARD.encode(
                any.downcast_ref::<BinaryArray>()
                    .ok_or(PublicationRowsInvalid)?
                    .value(row),
            ),
        ),
        AttributeType::Array(element) => {
            let items = any
                .downcast_ref::<ListArray>()
                .ok_or(PublicationRowsInvalid)?
                .value(row);
            Value::Array(
                (0..items.len())
                    .map(|item| scalar_json(&items, element.scalar(), item))
                    .collect::<Result<_>>()?,
            )
        }
    })
}
