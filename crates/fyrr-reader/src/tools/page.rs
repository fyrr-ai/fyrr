use super::fetch::SharedFetch;
use super::*;
use std::fmt::Write as _;

// Older publications can lack the length. Such a row is read and clipped
// normally; it contributes no bytes to the conservative lookahead.
#[derive(Deserialize)]
struct RecordSize {
    #[serde(default, rename = "_fyrr_text_utf8_bytes")]
    bytes: Option<usize>,
}
pub(super) fn text_size(metadata: &str) -> Option<usize> {
    serde_json::from_str::<RecordSize>(metadata).ok()?.bytes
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
                scan.limit(Some((limits.records + 1) as i64), None)
                    .map_err(|_| IncompatibleIndex)?;
                scan.try_into_batch()
                    .await
                    .map_err(|_| Self::scan_failed(&scan))?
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
            let id = ids(&keys)?.value(row);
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
        self.format_fetch_page(
            window,
            position.clone(),
            limits,
            (keys, batch, row_ids),
            result,
        )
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
        let (source, root, record) = &position.after;
        // The authenticated cursor names a record already returned to this subject.
        // Resolve only its internal order, even if that record is now denied. This
        // permits continuation under new grants without exposing sibling ordinals.
        let mut lookup = self.dataset.scan();
        lookup
            .project(&["record_order"])
            .map_err(|_| IncompatibleIndex)?;
        lookup
            .filter(&format!(
                "source_id={} AND root_id={} AND record_id={}",
                sql(source),
                sql(root),
                sql(record)
            ))
            .map_err(|_| IncompatibleIndex)?;
        lookup.limit(Some(1), None).map_err(|_| IncompatibleIndex)?;
        let key = lookup
            .try_into_batch()
            .await
            .map_err(|_| Self::scan_failed(&lookup))?;
        let positions = column::<UInt64Array>(&key, "record_order", IncompatibleIndex)?;
        if positions.len() != 1 || positions.is_null(0) {
            return Err(StaleCursor);
        }
        let op = if position.offset > 0 { ">=" } else { ">" };
        let _ = write!(
            predicate,
            " AND (source_id>{s} OR (source_id={s} AND root_id>{r}) OR (source_id={s} AND \
                root_id={r} AND record_order{op}{i}))",
            s = sql(source),
            r = sql(root),
            i = positions.value(0)
        );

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
        for (key, id) in row_ids.into_iter().enumerate() {
            let row = *rows.get(&id).ok_or(StorageUnavailable)?;
            // Identities came from the authorized lookup at the same immutable
            // pin. Do not read their columns a second time during payload take.
            let source = strings(&keys, "source_id")?.value(key);
            let root = strings(&keys, "root_id")?.value(key);
            let record = strings(&keys, "record_id")?.value(key);
            let full = strings(&batch, "searchable_text")?.value(row);
            let token = revision(source, root, record, full);
            let (text, span_start) = if let Some(window) = window {
                if token.as_str() != window.revision.as_str() {
                    result.document_changed = true;
                    if !limits.list {
                        return Ok((result, None));
                    }
                }
                let length = full.chars().count();
                if !result.document_changed
                    && (window.start as usize > length
                        || window.end.is_some_and(|end| end as usize > length))
                {
                    return Err(InvalidArgument);
                }
                let (begin, end) = if result.document_changed {
                    (0, 0)
                } else {
                    match (window.end, window.context) {
                        (Some(end), None) => (window.start as usize, end as usize),
                        (None, Some(context)) => (
                            (window.start as usize).saturating_sub(context as usize),
                            (window.start as usize + context as usize).min(length),
                        ),
                        _ => return Err(InvalidArgument),
                    }
                };
                let begin =
                    if limits.list && !result.document_changed && !position.after.0.is_empty() {
                        begin.max(position.offset)
                    } else {
                        begin
                    };
                let begin_byte = full
                    .char_indices()
                    .nth(begin)
                    .map_or(full.len(), |(i, _)| i);
                let end_byte = full.char_indices().nth(end).map_or(full.len(), |(i, _)| i);
                (&full[begin_byte..end_byte], begin)
            } else {
                let offset = if position.after == (source.into(), root.into(), record.into()) {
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
            self.append_fetch_document(
                source,
                root,
                if keys.column_by_name("metadata_json").is_some() {
                    strings(&keys, "metadata_json")?.value(key)
                } else {
                    strings(&batch, "metadata_json")?.value(row)
                },
                row,
                &batch,
                &mut result,
            )?;
            if !result.document_changed {
                result
                    .documents
                    .last_mut()
                    .ok_or(StorageUnavailable)?
                    .records
                    .push(FetchedRecord {
                        record_id: record.into(),
                        revision: token,
                        text: served.into(),
                    });
            }
            used += served.len();
            position.after = (source.into(), root.into(), record.into());
            position.offset = if served.len() < text.len() {
                span_start + served.chars().count()
            } else {
                0
            };
            result.metadata.omitted_bytes += (text.len() - served.len()) as u64;
            if window.is_some() {
                if !result.document_changed {
                    result.window = Some(ServedWindow {
                        record_id: record.into(),
                        start: u32::try_from(span_start).map_err(|_| StorageUnavailable)?,
                        end: u32::try_from(span_start + served.chars().count())
                            .map_err(|_| StorageUnavailable)?,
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
        batch: &RecordBatch,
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
            self.connector_arrays(batch)?.apply(row, &mut common)?;
            let maps: &arrow_array::LargeBinaryArray =
                column(batch, "connector_map", PublicationRowsInvalid)?;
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
