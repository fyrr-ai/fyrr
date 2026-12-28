use super::fetch::SharedFetch;
use super::*;
use fyrr_core::limits::record_revision;
use std::fmt::Write as _;

// Older publications can lack the length. Such a row is read and clipped
// normally; it contributes no bytes to the conservative lookahead.
#[derive(Deserialize)]
struct RecordSize {
    #[serde(default, rename = "_fyrr_text_utf8_bytes")]
    bytes: Option<usize>,
}

#[derive(Deserialize)]
struct RecordLink {
    #[serde(rename = "_fyrr_record_uri")]
    record_uri: Option<String>,
}

pub(super) fn text_size(metadata: &str) -> Option<usize> {
    serde_json::from_str::<RecordSize>(metadata).ok()?.bytes
}

/// The rows after `position`, whose record has the order `order`, in the order
/// of [`PreparedReader::locator_scan`]. A record cut short is read again from
/// its offset, so it is included.
pub(super) fn cursor_boundary(position: &CursorPosition, order: u64) -> String {
    let (source, root, record) = &position.after;
    let op = if position.offset > 0 { ">=" } else { ">" };
    format!(
        " AND (source_id>{s} OR (source_id={s} AND root_id>{r}) OR (source_id={s} AND \
            root_id={r} AND (record_order>{order} OR (record_order={order} AND \
            record_id{op}{rec}))))",
        s = sql(source),
        r = sql(root),
        rec = sql(record),
    )
}

/// The characters of `text`, and the byte offsets of its characters `begin`
/// and `end` (its length past the last), in one pass.
pub(super) fn char_bounds(text: &str, begin: usize, end: usize) -> (usize, usize, usize) {
    let (mut length, mut begin_byte, mut end_byte) = (0, text.len(), text.len());
    for (byte, _) in text.char_indices() {
        if length == begin {
            begin_byte = byte;
        }
        if length == end {
            end_byte = byte;
        }
        length += 1;
    }
    (length, begin_byte, end_byte)
}

/// Look up the cursor by root and record. API publications need only
/// the root index. Match the source in Rust to avoid its broad bitmap.
pub(super) async fn cursor_order(
    dataset: &lance::Dataset,
    position: &CursorPosition,
) -> Result<u64> {
    let (source, root, record) = &position.after;
    let mut lookup = dataset.scan();
    lookup
        .project(&["source_id", "record_order"])
        .map_err(|_| IncompatibleIndex)?;
    lookup
        .filter(&format!(
            "root_id={} AND record_id={}",
            sql(root),
            sql(record)
        ))
        .map_err(|_| IncompatibleIndex)?;
    let keys = lookup
        .try_into_batch()
        .await
        .map_err(|_| PreparedReader::scan_failed(&lookup))?;
    let sources = strings(&keys, "source_id")?;
    let positions = column::<UInt64Array>(&keys, "record_order", IncompatibleIndex)?;
    let row = (0..keys.num_rows())
        .find(|row| sources.is_valid(*row) && sources.value(*row) == source)
        .ok_or(StaleCursor)?;
    if positions.is_null(row) {
        return Err(StaleCursor);
    }
    Ok(positions.value(row))
}

impl PreparedReader {
    /// The keys of the rows among the `lookup` locators that meet `predicate`,
    /// in document order.
    pub(super) fn locator_scan(
        &self,
        predicate: &str,
        lookup: &RowAddrMask,
    ) -> Result<lance::dataset::scanner::Scanner> {
        let mut scan = self.dataset.scan();
        let mut columns = vec!["source_id", "root_id", "record_id", "record_order"];
        if lookup.max_len() != Some(1) {
            columns.push("metadata_json");
            // Sort and limit locators before reading potentially large JSON on broad roots.
            let style = lance::dataset::scanner::MaterializationStyle::all_early_except(
                &["metadata_json"],
                self.dataset.schema(),
            )
            .map_err(|_| IncompatibleIndex)?;
            scan.materialization_style(style);
        }
        scan.project(&columns).map_err(|_| IncompatibleIndex)?;
        scan.filter(predicate)
            .map_err(|_| IncompatibleIndex)?
            .with_row_id()
            .with_row_id_prefilter(lookup.clone())
            // The explicit locator mask supplies the scan input. Scalar
            // planning would build broad grant/source index expressions that
            // this masked scan later discards; retain the exact SQL refinement.
            .use_scalar_index(false);
        // Refine current grants, exact source/root/window and cursor over only
        // admitted index locators; authorization still precedes sort and limits.
        scan.order_by(Some(vec![
            ordering("source_id", true),
            ordering("root_id", true),
            ordering("record_order", true),
            ordering("record_id", true),
        ]))
        .map_err(|_| IncompatibleIndex)?;
        Ok(scan)
    }

    /// Scan only authorized keys. Keep the first page for a stale place and
    /// a rolling page for a late hit, then take the selected text just once.
    async fn match_page(
        scan: &mut lance::dataset::scanner::Scanner,
        place: &str,
        limits: FetchPageLimits,
    ) -> Result<(RecordBatch, Option<usize>, u64)> {
        use lance::deps::datafusion::arrow::compute::concat_batches;
        use lance_io::stream::RecordBatchStream;
        use std::collections::VecDeque;

        scan.batch_size(limits.records + 1).batch_readahead(1);
        let mut stream = scan
            .try_into_stream()
            .await
            .map_err(|_| Self::scan_failed(scan))?;
        let mut prefix = Vec::new();
        let mut page = VecDeque::new();
        let mut bytes = 0;
        let mut skipped = 0;
        let mut before = None;
        let mut first_page = false;
        'scan: while let Some(keys) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            let metadata = strings(&keys, "metadata_json")?;
            for row in 0..keys.num_rows() {
                let meta = metadata.value(row);
                let size = text_size(meta).ok_or(PublicationRowsInvalid)?;
                let key = keys.slice(row, 1);
                if before.is_none() {
                    if prefix.len() <= limits.records {
                        prefix.push(key.clone());
                    }
                    if match_revision(meta)? == place {
                        // Never shift a first page that already contains the full hit.
                        first_page = skipped == 0
                            && page.len() < limits.records
                            && bytes + size <= limits.bytes;
                        before = Some((page.len(), bytes));
                    }
                }
                page.push_back((key, size));
                bytes += size;
                while page.len() > limits.records || bytes > limits.bytes {
                    // Once the hit has context on both sides, leave the last
                    // row for the normal UTF-8 clipping and lookahead logic.
                    if let Some((count, length)) = before
                        && (first_page
                            || (count <= limits.records / 2 && length <= limits.bytes / 2))
                    {
                        break 'scan;
                    }
                    let (_, removed) = page.pop_front().ok_or(PublicationRowsInvalid)?;
                    if let Some((count, length)) = &mut before {
                        *count -= 1;
                        *length -= removed;
                    }
                    bytes -= removed;
                    skipped += removed as u64;
                }
            }
        }
        let selected = if before.is_none() {
            skipped = 0;
            prefix
        } else {
            page.into_iter().map(|(key, _)| key).collect()
        };
        let keys = concat_batches(&stream.schema(), &selected).map_err(|_| StorageUnavailable)?;
        Ok((keys, before.map(|(count, _)| count), skipped))
    }

    /// A page of the document `selector` names, from `position` on, and the
    /// position the next page starts at when one follows.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn fetch_page(
        &self,
        selector: &FetchSelector,
        window: Option<&FetchWindow>,
        position: &CursorPosition,
        mut telemetry: Telemetry,
        limits: FetchPageLimits,
        lookup: &RowAddrMask,
        shared: Option<&SharedFetch>,
    ) -> Result<(FetchOutput, Option<CursorPosition>)> {
        let continues = !position.after.0.is_empty();
        let mut matched = None;
        let mut skipped_bytes = 0;
        let (keys, stage, counters) = {
            let mut predicate = self.request_predicate()?;
            match selector {
                FetchSelector::Documents { .. } => return Err(StaleCursor),
                FetchSelector::Uri(uri) => {
                    let _ = write!(predicate, " AND source_uri={}", sql(uri));
                }
                FetchSelector::SourceRoot { source, root } => {
                    let _ = write!(
                        predicate,
                        " AND source_id={} AND root_id={}",
                        sql(source),
                        sql(root)
                    );
                }
            }
            if let Some(window) = window {
                let _ = write!(predicate, " AND record_id={}", sql(&window.record_id));
            }
            let stage = Instant::now();
            let counters = self.mirror.counters();
            if continues {
                self.append_cursor_boundary(position, &mut predicate)
                    .await?;
            }

            let keys = if let Some(SharedFetch { keys, .. }) = shared {
                if continues {
                    return Err(StaleCursor);
                }
                let sources = strings(keys, "source_id")?;
                let roots = strings(keys, "root_id")?;
                let records = strings(keys, "record_id")?;
                let FetchSelector::SourceRoot { source, root } = selector else {
                    return Err(StaleCursor);
                };
                // The lookup sorted each document's records together. A slice
                // shares its Arrow buffers, including metadata, with the list.
                let matches = |row: usize| {
                    sources.value(row) == source
                        && roots.value(row) == root
                        && window.is_none_or(|window| records.value(row) == window.record_id)
                };
                let mut selected = (0..keys.num_rows()).skip_while(|row| !matches(*row));
                let start = selected.next().unwrap_or(keys.num_rows());
                let count = if start == keys.num_rows() {
                    0
                } else {
                    1 + selected
                        .take(limits.records)
                        .take_while(|row| matches(*row))
                        .count()
                };
                keys.slice(start, count)
            } else {
                // Keep text out of the sorted lookup and its lookahead row.
                let mut scan = self.locator_scan(&predicate, lookup)?;
                if let Some(place) = &self.current.chatgpt_place
                    && lookup.max_len() != Some(1)
                {
                    let keys;
                    (keys, matched, skipped_bytes) =
                        Self::match_page(&mut scan, place, limits).await?;
                    keys
                } else {
                    scan.limit(Some((limits.records + 1) as i64), None)
                        .map_err(|_| IncompatibleIndex)?;
                    scan.try_into_batch()
                        .await
                        .map_err(|_| Self::scan_failed(&scan))?
                }
            };
            (keys, stage, counters)
        };
        let positions = column::<UInt64Array>(&keys, "record_order", IncompatibleIndex)?;
        if positions.null_count() != 0 {
            return Err(IncompatibleIndex);
        }
        let mut row_ids = Vec::new();
        let mut roots = BTreeSet::new();
        let meta = keys
            .column_by_name("metadata_json")
            .map(|_| strings(&keys, "metadata_json"))
            .transpose()?;
        let sources = strings(&keys, "source_id")?;
        let roots_column = strings(&keys, "root_id")?;
        let records = strings(&keys, "record_id")?;
        let key_ids = ids(&keys)?;
        let mut remaining = limits.bytes;
        for row in 0..keys.num_rows() {
            let key = (sources.value(row), roots_column.value(row));
            if row_ids.len() == limits.records
                || (!roots.contains(&key) && roots.len() == FETCH_MAX_DOCUMENTS as usize)
            {
                break;
            }
            let size = meta.and_then(|m| text_size(m.value(row)));
            let after = &position.after;
            let resumed = (after.0.as_str(), after.1.as_str(), after.2.as_str())
                == (key.0, key.1, records.value(row));
            // Offsets count characters. Four bytes per skipped character
            // underestimates the remaining text, so the page can still fill.
            let skipped = if resumed {
                position.offset.saturating_mul(4)
            } else {
                0
            };
            let min_bytes = size.unwrap_or(0).saturating_sub(skipped);
            if remaining == 0 && min_bytes > 0 && !row_ids.is_empty() {
                break;
            }
            remaining = remaining.saturating_sub(min_bytes);
            roots.insert(key);
            let id = key_ids.value(row);
            if !self.selected_rows().selected(id) {
                return Err(AuthorizationUnavailable);
            }
            row_ids.push(id);
        }
        self.stage(&mut telemetry, "fetch_lookup", stage, counters);
        let mut result = FetchOutput {
            documents: vec![],
            next_cursor: None,
            document_changed: false,
            window: None,
            metadata: self.metadata(telemetry),
        };
        if row_ids.is_empty() {
            return Ok((result, None));
        }
        let batch = match shared.and_then(|page| page.payload.as_ref()) {
            Some(batch) => batch.clone(),
            None => {
                self.fetch_payload(&row_ids, meta.is_none(), &mut result.metadata.telemetry)
                    .await?
            }
        };
        if let Some(place) = &self.current.chatgpt_place
            && meta.is_none()
        {
            matched = (match_revision(strings(&batch, "metadata_json")?.value(0))? == *place)
                .then_some(0);
        }
        let (mut output, next) = self.format_fetch_page(
            window,
            position.clone(),
            limits,
            (keys, batch, row_ids),
            result,
        )?;
        output.metadata.omitted_bytes += skipped_bytes;
        if self.current.chatgpt_place.is_some() {
            output.document_changed = matched.is_none();
            // The ChatGPT formatter needs the winning record when the wire
            // budget is tighter than a page. Carry its span across the worker.
            if let Some(index) = matched
                && self.namespace.config.reader.max_response_bytes.is_some()
            {
                let record = output
                    .documents
                    .first()
                    .and_then(|d| d.records.get(index))
                    .ok_or(StorageUnavailable)?;
                output.window = Some(ServedWindow {
                    record_id: record.record_id.clone(),
                    start: 0,
                    end: u32::try_from(record.text.chars().count())
                        .map_err(|_| StorageUnavailable)?,
                });
            }
        }
        Ok((output, next))
    }

    pub(super) async fn fetch_payload(
        &self,
        rows: &[u64],
        include_metadata: bool,
        telemetry: &mut Telemetry,
    ) -> Result<RecordBatch> {
        let start = Instant::now();
        let counters = self.mirror.counters();
        let mut columns = vec!["searchable_text", "connector_map"];
        if include_metadata {
            columns.push("metadata_json");
        }
        columns.extend(self.connector_columns());
        let batch = self.rows_by_id(rows, &columns, IncompatibleIndex).await?;
        self.stage(telemetry, "fetch_hydration", start, counters);
        Ok(batch)
    }

    async fn append_cursor_boundary(
        &self,
        position: &CursorPosition,
        predicate: &mut String,
    ) -> Result<()> {
        // The authenticated cursor names a record already returned to this subject.
        // Resolve only its internal order, even if that record is now denied. This
        // permits continuation under new grants without exposing sibling ordinals.
        let order = cursor_order(&self.dataset, position).await?;
        predicate.push_str(&cursor_boundary(position, order));
        Ok(())
    }

    /// The page of `row_ids`, and the position after it when more follows.
    fn format_fetch_page(
        &self,
        window: Option<&FetchWindow>,
        mut position: CursorPosition,
        limits: FetchPageLimits,
        (keys, batch, row_ids): (RecordBatch, RecordBatch, Vec<u64>),
        mut result: FetchOutput,
    ) -> Result<(FetchOutput, Option<CursorPosition>)> {
        let rows: BTreeMap<_, _> = ids(&batch)?
            .values()
            .iter()
            .enumerate()
            .map(|(row, id)| (*id, row))
            .collect();
        let format_start = Instant::now();
        let format_counters = self.mirror.counters();
        let mut used = 0;
        let mut more = keys.num_rows() > row_ids.len();
        // Identities came from the authorized lookup at the same immutable
        // pin. Do not read their columns a second time during payload take.
        let sources = strings(&keys, "source_id")?;
        let roots = strings(&keys, "root_id")?;
        let records = strings(&keys, "record_id")?;
        let texts = strings(&batch, "searchable_text")?;
        let (metadata, by_key) = match keys.column_by_name("metadata_json") {
            Some(_) => (strings(&keys, "metadata_json")?, true),
            None => (strings(&batch, "metadata_json")?, false),
        };
        let connectors = (
            self.connector_arrays(&batch)?,
            column::<arrow_array::LargeBinaryArray>(
                &batch,
                "connector_map",
                PublicationRowsInvalid,
            )?,
        );
        for (key, id) in row_ids.into_iter().enumerate() {
            let row = *rows.get(&id).ok_or(StorageUnavailable)?;
            let source = sources.value(key);
            let root = roots.value(key);
            let record = records.value(key);
            let full = texts.value(row);
            let token = record_revision(source, root, record, full);
            let (text, span_start) = if let Some(window) = window {
                if token.as_str() != window.revision.as_str() {
                    result.document_changed = true;
                    if !limits.list {
                        return Ok((result, None));
                    }
                }
                if result.document_changed {
                    ("", 0)
                } else {
                    // A context end past the text ends at the text.
                    let (begin, end) = match (window.end, window.context) {
                        (Some(end), None) => (window.start as usize, end as usize),
                        (None, Some(context)) => (
                            (window.start as usize).saturating_sub(context as usize),
                            (window.start as usize).saturating_add(context as usize),
                        ),
                        _ => return Err(InvalidArgument),
                    };
                    let begin = if limits.list && !position.after.0.is_empty() {
                        begin.max(position.offset)
                    } else {
                        begin
                    };
                    let (length, begin_byte, end_byte) = char_bounds(full, begin, end);
                    if window.start as usize > length
                        || window.end.is_some_and(|end| end as usize > length)
                    {
                        return Err(InvalidArgument);
                    }
                    (&full[begin_byte..end_byte], begin)
                }
            } else {
                let after = &position.after;
                let offset = if (after.0.as_str(), after.1.as_str(), after.2.as_str())
                    == (source, root, record)
                {
                    position.offset
                } else {
                    0
                };
                let begin = full
                    .char_indices()
                    .nth(offset)
                    .map_or(full.len(), |(i, _)| i);
                (&full[begin..], offset)
            };

            let served = clip(text, limits.bytes - used);
            if served.is_empty() && !text.is_empty() {
                more = true;
                break;
            }
            let metadata = metadata.value(if by_key { key } else { row });
            self.append_fetch_document(source, root, metadata, row, &connectors, &mut result)?;
            if !result.document_changed {
                result
                    .documents
                    .last_mut()
                    .ok_or(StorageUnavailable)?
                    .records
                    .push(FetchedRecord {
                        record_id: record.into(),
                        revision: token,
                        record_uri: serde_json::from_str::<RecordLink>(metadata)
                            .map_err(|_| StorageUnavailable)?
                            .record_uri,
                        text: served.into(),
                    });
            }
            used += served.len();
            let cut = served.len() < text.len();
            // Only a cut record or a window needs the served characters counted.
            let served_end = if cut || window.is_some() {
                span_start + served.chars().count()
            } else {
                0
            };
            position.after = (source.into(), root.into(), record.into());
            position.offset = if cut { served_end } else { 0 };
            result.metadata.omitted_bytes += (text.len() - served.len()) as u64;
            if window.is_some() {
                if !result.document_changed {
                    result.window = Some(ServedWindow {
                        record_id: record.into(),
                        start: u32::try_from(span_start).map_err(|_| StorageUnavailable)?,
                        end: u32::try_from(served_end).map_err(|_| StorageUnavailable)?,
                    });
                }
                let next = (limits.list && served.len() < text.len()).then_some(position);
                self.stage(
                    &mut result.metadata.telemetry,
                    "fetch_records",
                    format_start,
                    format_counters,
                );
                return Ok((result, next));
            }
            if served.len() < text.len() {
                more = true;
                break;
            }
        }
        self.stage(
            &mut result.metadata.telemetry,
            "fetch_records",
            format_start,
            format_counters,
        );
        Ok((result, more.then_some(position)))
    }

    fn append_fetch_document(
        &self,
        source: &str,
        root: &str,
        metadata: &str,
        row: usize,
        (connectors, maps): &(
            crate::search::ConnectorColumns<'_>,
            &arrow_array::LargeBinaryArray,
        ),
        result: &mut FetchOutput,
    ) -> Result<()> {
        // The metadata of a document is that of its first record.
        if result
            .documents
            .last()
            .is_none_or(|d| d.source_id != source || d.root_id != root)
        {
            let common: Option<DocumentMetadata> =
                serde_json::from_str(metadata).map_err(|_| StorageUnavailable)?;
            let mut common = common.ok_or(StorageUnavailable)?;
            connectors.apply(source, row, &mut common)?;
            let connector_map = if maps.is_null(row) {
                None
            } else {
                Some(serde_json::from_slice(maps.value(row)).map_err(|_| StorageUnavailable)?)
            };
            result.documents.push(FetchedDocument {
                document_changed: None,
                window: None,
                source_id: source.into(),
                root_id: root.into(),
                source_uri: common.source_uri,
                source_type: common.source_type,
                title: common.title,
                author: common.author,
                team: common.team,
                project: common.project,
                status: common.status,
                labels: common.labels,
                created_at: common.created_at.map(McpTime),
                updated_at: common.updated_at.map(McpTime),
                connector_map,
                records: vec![],
            });
        }

        Ok(())
    }
}
