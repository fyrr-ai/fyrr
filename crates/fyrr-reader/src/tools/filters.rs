use super::*;
use crate::filter::{published_filter, scalar_type, selection_filter};
use crate::search::FilterSelection;
use arrow_row::{RowConverter, SortField};
use arrow_schema::SortOptions;
use fyrr_core::attributes::AttributeType;
use lance::dataset::scanner::ColumnOrdering;
use lance::deps::datafusion::physical_plan::{
    ExecutionPlan,
    execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions},
};
use lance::io::exec::{
    filtered_read::{EvaluatedIndex, FilteredReadExec},
    scalar_index::ScalarIndexExec,
};
use lance_datafusion::exec::{RecordBatchExec, execute_plan};
use lance_index::scalar::{
    FullTextSearchQuery,
    inverted::query::{FtsQuery, MatchQuery, Operator, PhraseQuery},
};
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::{Arc, Weak};

mod plan;

/// A query can share a broad filter with a different ranking request on
/// the same immutable input mask. A weak reference neither retains a grant
/// nor lets a different grant reuse its address after eviction.
struct FilterKey(String);

type PendingScan = tokio::sync::OnceCell<Arc<RowAddrMask>>;

/// Only overlapping workers on one publication can share a scan. They keep
/// the grant alive, so its address in the key cannot be reused until they
/// drop the cell. The next join prunes dead entries, including cancellations.
#[derive(Debug, Default)]
pub(crate) struct ContainsScans(std::sync::Mutex<HashMap<String, Weak<PendingScan>>>);

impl ContainsScans {
    fn join(&self, key: &FilterKey) -> Arc<PendingScan> {
        let mut scans = crate::sync::lock(&self.0);
        scans.retain(|_, scan| scan.strong_count() != 0);
        if let Some(scan) = scans.get(&key.0).and_then(Weak::upgrade) {
            return scan;
        }
        let scan = Arc::default();
        scans.insert(key.0.clone(), Arc::downgrade(&scan));
        scan
    }
}

struct FilterRows {
    input: Weak<RowAddrMask>,
    rows: Arc<RowAddrMask>,
}

impl lance_core::cache::CacheKey for FilterKey {
    type ValueType = FilterRows;
    fn key(&self) -> std::borrow::Cow<'_, str> {
        self.0.as_str().into()
    }
    fn type_name() -> &'static str {
        "fyrr.filter_rows"
    }
}

impl lance::cache::DeepSizeOf for FilterRows {
    fn deep_size_of_children(&self, _: &mut lance_core::deepsize::Context) -> usize {
        // Charge spare bitmap capacity and per-container overhead as for an admission.
        crate::search::row_masks::memory_bound(&self.rows)
    }
}

/// What a full-text scan of a `contains` or `phrase` condition holds: Lance
/// keeps every match until the scan ends, with a vector of the frequencies of
/// the query's terms, and decodes the positions a phrase needs, one row at a
/// time (#336). Measured on the heap: 157 bytes per match and about 8 per slot
/// of the frequency vector, whose capacity is the next power of two of the
/// terms (33 to 64 terms: 650 bytes, 65: 1,171); 4.4 bytes per position of a
/// phrase term in the row being matched; besides the index the native cache
/// holds, eight concurrent scans of 1,000,000 rows held at most 144 MiB each.
/// A scan claims 16 MiB, per match it may hold 160 bytes and 10 per frequency
/// slot, and per phrase term 5 bytes for each position a row can hold.
const CONTAINS_SCAN_BYTES: u64 = 16 * 1024 * 1024;
const CONTAINS_MATCH_BYTES: u64 = 160;
const CONTAINS_TERM_BYTES: u64 = 10;
const CONTAINS_POSITION_BYTES: u64 = 5;

/// One `contains` or `phrase` condition: its query and what the scan of it may
/// hold.
pub(crate) struct ContainsScan {
    pub(crate) query: FtsQuery,
    /// The partitions and documents of each segment of its index. Lance keeps
    /// up to the limit in each partition; a document is a row, or an element
    /// of an array.
    pub(crate) segments: Vec<(u64, u64)>,
    /// The rows no segment covers, which Lance searches flat.
    pub(crate) unindexed: u64,
    /// Whether a row can match once per element of an array.
    pub(crate) array: bool,
    /// The terms of the query, each repeat counted.
    pub(crate) terms: u64,
    /// The positions one term can have in one row, for a phrase; else 0.
    pub(crate) positions: u64,
}
type Condition<'a> = (&'a Contains, &'a str, bool);

/// Adjacent conditions that can share a scan. Keep their original operators
/// for individual scans if the combined query exceeds the memory budget.
pub(crate) struct ContainsStep<'a> {
    pub(crate) attribute: &'a str,
    conditions: &'a [Condition<'a>],
}
impl ContainsStep<'_> {
    pub(crate) fn joined(&self) -> String {
        self.conditions
            .iter()
            .map(|(_, text, _)| *text)
            .collect::<Vec<_>>()
            .join(" ")
    }
}
impl ContainsScan {
    fn term_slots(terms: u64) -> u64 {
        terms.max(1).checked_next_power_of_two().unwrap_or(u64::MAX)
    }

    /// What the scan with a limit of `bound` matches may hold. A selected row
    /// matches a string or a phrase once, so a scan of them holds at most the
    /// bound, one more than the selection; an array's elements can match more,
    /// up to the bound in each partition and the documents of each segment.
    pub(crate) fn claim(&self, bound: u64) -> u64 {
        let indexed = self
            .segments
            .iter()
            .map(|&(partitions, documents)| partitions.saturating_mul(bound).min(documents))
            .fold(0u64, u64::saturating_add);
        let unindexed = if self.array && self.unindexed > 0 {
            bound
        } else {
            bound.min(self.unindexed)
        };
        let mut matches = indexed.saturating_add(unindexed);
        if !self.array {
            matches = matches.min(bound);
        }
        let slots = Self::term_slots(self.terms);
        let per_match =
            CONTAINS_MATCH_BYTES.saturating_add(CONTAINS_TERM_BYTES.saturating_mul(slots));
        // Every partition, and the rows none covers, may match a row at once.
        let searches = self
            .segments
            .iter()
            .map(|&(partitions, _)| partitions)
            .fold(u64::from(self.unindexed > 0), u64::saturating_add);
        let positions = CONTAINS_POSITION_BYTES
            .saturating_mul(self.positions)
            .saturating_mul(self.terms)
            .saturating_mul(searches);
        per_match
            .saturating_mul(matches)
            .saturating_add(positions)
            .saturating_add(CONTAINS_SCAN_BYTES)
    }
}

impl PreparedReader {
    pub(crate) fn metadata(&self, telemetry: Telemetry) -> ResponseMetadata {
        ResponseMetadata {
            schema_version: MCP_CONTRACT_VERSION,
            publication_id: self.manifest.publication_id.clone(),
            committed_at: McpTime(self.manifest.committed_at),
            degraded: vec![],
            stale_version: false,
            omitted_bytes: 0,
            telemetry,
        }
    }
    pub(crate) fn finish_metadata(
        &self,
        metadata: &mut ResponseMetadata,
        start: Instant,
        before: crate::mirror::IoSnapshot,
    ) {
        let after = self.mirror.counters();
        metadata.stale_version = self
            .head
            .content
            .as_ref()
            .is_some_and(|p| p.sequence != self.manifest.sequence);
        metadata.telemetry.s3_requests = after.requests - before.requests;
        metadata.telemetry.s3_bytes = after.bytes - before.bytes;
        // Counted from the arrival of the request, with what admitting it read.
        metadata.telemetry.cache = if after.requests > 0 {
            CacheState::Cold
        } else if after.hits > before.hits {
            CacheState::Warm
        } else {
            CacheState::Hot
        };
        metadata
            .telemetry
            .stage_us
            .insert("total".into(), micros(start.elapsed()));
    }
    /// Keep the exact, physical matches of live fragments as bitmaps. A
    /// complement, a whole fragment or a result needing refinement stays
    /// with Lance, which also handles coverage gaps and deletion vectors.
    fn indexed_rows(
        dataset: &lance::Dataset,
        index: &EvaluatedIndex,
    ) -> Option<(RowAddrTreeMap, u64)> {
        let result = index.index_result();
        if !result.is_exact()
            || !dataset
                .fragment_bitmap()
                .is_subset(index.applicable_fragments())
        {
            return None;
        }
        let matches = result.upper.allow_list()?;
        let mut allowed = RowAddrTreeMap::new();
        let mut count = 0;
        for fragment in dataset.iter_fragments() {
            let id = u32::try_from(fragment.id).ok()?;
            if matches.get(&id).is_none() {
                continue;
            }
            let bitmap = matches.get_fragment_bitmap(id)?;
            if bitmap.is_empty() {
                continue;
            }
            let size = fragment.physical_rows?;
            if bitmap.max().is_some_and(|offset| offset as usize >= size) {
                return None;
            }
            count += bitmap.len();
            allowed.insert_bitmap(id, bitmap.clone());
        }
        Some((allowed, count))
    }

    /// Reuse an exact scalar result for a row-ID scan. On partial coverage,
    /// feed the evaluated batch back to the read so it executes the index once.
    pub(crate) async fn exact_index_rows(
        dataset: &lance::Dataset,
        plan: &mut Arc<dyn ExecutionPlan>,
    ) -> Result<Option<(RowAddrTreeMap, u64)>> {
        if let Some(read) = plan.downcast_ref::<FilteredReadExec>()
            && read.options().refine_filter.is_none()
            && read.options().overlay_block.is_none()
            && let Some(input) = read.index_input()
            && let Some(scalar) = input.downcast_ref::<ScalarIndexExec>()
            && !scalar.expr().needs_recheck()
            && !dataset.manifest().uses_stable_row_ids()
            && dataset.iter_fragments().all(|f| f.deletion_file.is_none())
        {
            let mut stream = input
                .execute(0, Arc::default())
                .map_err(|_| StorageUnavailable)?;
            let batch = stream
                .try_next()
                .await
                .map_err(|_| StorageUnavailable)?
                .ok_or(StorageUnavailable)?;
            let index = EvaluatedIndex::try_from_arrow(&batch).map_err(|_| StorageUnavailable)?;
            if let Some(rows) = Self::indexed_rows(dataset, &index) {
                return Ok(Some(rows));
            }
            *plan = Arc::clone(plan)
                .replace_children(
                    vec![Arc::new(RecordBatchExec::new(batch))],
                    ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
                )
                .map_err(|_| StorageUnavailable)?;
        }
        Ok(None)
    }

    /// The rows of `dataset` that satisfy `predicate`, which is the admission
    /// predicate and the request filter. The scan carries no row mask, so
    /// Lance answers both sides from their scalar indexes; an external mask
    /// would demote the whole filter to a read of every admitted row. The
    /// predicate was built from the same state as `admitted`, and every row it
    /// selects is checked against `admitted`, so a row outside the admission
    /// fails closed.
    pub(crate) async fn filter_rows(
        dataset: &lance::Dataset,
        predicate: &str,
        admitted: &RowAddrMask,
    ) -> Result<RowAddrTreeMap> {
        let scan = Self::filter_scan(dataset, predicate)?;
        let mut plan = scan
            .create_plan()
            .await
            .map_err(|_| Self::scan_failed(&scan))?;
        if let Some((allowed, _)) = Self::exact_index_rows(dataset, &mut plan).await? {
            if !admitted.selects_all(&allowed) {
                return Err(AuthorizationUnavailable);
            }
            return Ok(allowed);
        }
        let mut allowed = RowAddrTreeMap::new();
        let mut stream = execute_plan(plan, Default::default()).map_err(|_| StorageUnavailable)?;
        while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            let batch = ids(&batch)?.values();
            crate::search::row_masks::admit_checked(&mut allowed, batch, admitted)?;
        }
        Ok(allowed)
    }
    /// Records the time of a request's row mask of `kind` and its `rows`, which
    /// are rows the grant admits: a row outside it is never counted
    /// (`fyrr_reader_filter_mask_seconds`).
    pub(crate) fn mask_measured(kind: &'static str, started: Instant, rows: u64) {
        crate::metrics::observe(
            &crate::metrics::FILTER_MASK,
            &[("kind", kind)],
            started.elapsed(),
        );
        if rows > 0 {
            crate::metrics::add(
                &crate::metrics::FILTER_MASK_ROWS,
                &[("kind", kind)],
                i64::try_from(rows).unwrap_or(i64::MAX),
            );
        }
    }
    /// What a scan that takes a request's predicate answers when it fails:
    /// `incompatible_index` when Lance refuses the predicate, which Lance 15
    /// parses only when it plans the scan (`Scanner::filter` keeps the SQL),
    /// else `storage_unavailable`. A refused predicate fails every plan, so
    /// the check runs after a failure only.
    pub(crate) fn scan_failed(scan: &lance::dataset::scanner::Scanner) -> ReaderError {
        if scan.get_expr_filter().is_err() {
            IncompatibleIndex
        } else {
            StorageUnavailable
        }
    }
    /// The scan of `filter_rows`: no projection and no row mask.
    pub(crate) fn filter_scan(
        dataset: &lance::Dataset,
        predicate: &str,
    ) -> Result<lance::dataset::scanner::Scanner> {
        let mut scan = dataset.scan();
        scan.project::<&str>(&[]).map_err(|_| IncompatibleIndex)?;
        scan.filter(predicate)
            .map_err(|_| IncompatibleIndex)?
            .with_row_id();
        Ok(scan)
    }
    /// `present` is a declared vector attribute whose rows alone may be
    /// selected: a text query of it must not find, through its lexical lane,
    /// a row that has no vector to rank it by.
    pub(crate) async fn apply_filters(
        &mut self,
        tree: Option<&Filter>,
        present: Option<&str>,
    ) -> Result<()> {
        let sql = tree
            .map(|tree| published_filter(tree, &self.manifest))
            .transpose()?;
        if let Some(predicate) = selection_filter(sql, present) {
            let eligible = self.scan_filter(&predicate).await?;
            self.current.filter = Some(FilterSelection::Sql {
                predicate,
                eligible,
            });
        }
        Ok(())
    }
    fn filter_key(
        &self,
        input: &Arc<RowAddrMask>,
        kind: &str,
        condition: impl Serialize,
    ) -> FilterKey {
        use fyrr_core::limits::{Json, digest_json};
        FilterKey(digest_json(
            &(
                &self.manifest.publication_id,
                Arc::as_ptr(input) as usize,
                kind,
                condition,
            ),
            Json::Compact,
        ))
    }

    /// A cached first condition can reduce the memory claim of every
    /// subsequent scan. Only broad_filter may use the cached selection.
    async fn cached_union(&self, attribute: &str, any: &str) -> bool {
        let key = self.filter_key(self.selected_rows(), "contains", (attribute, any, false));
        self.dataset
            .session()
            .file_metadata_cache()
            .peek_resident_with_key(&key)
            .await
    }

    fn broad_threshold(total: u64) -> u64 {
        total / 2
    }

    /// Share a pending contains scan or a completed broad selection only
    /// on the same publication and grant.
    /// The session's bounded, in-memory metadata cache holds only the digest
    /// and row addresses. Narrow, often unique filters would displace indexes.
    async fn broad_filter<F: Future<Output = Result<RowAddrMask>>>(
        &self,
        input: &Arc<RowAddrMask>,
        kind: &'static str,
        condition: impl Serialize,
        scan: impl FnOnce() -> F,
    ) -> Result<Arc<RowAddrMask>> {
        // Keep the large Lance future off the request stack. Cache hits and
        // waiters never construct it.
        let scan = || Box::pin(scan());
        // An intermediate selection is private to one request.
        if self.generation_state != crate::generation::GenerationState::WarmReady
            || !Arc::ptr_eq(input, self.rows.eligible())
        {
            return scan().await.map(Arc::new);
        }
        let started = Instant::now();
        let session = self.dataset.session();
        let cache = session.file_metadata_cache();
        let key = self.filter_key(input, kind, condition);
        let grant = Arc::downgrade(input);
        if let Some(hit) = cache.get_with_key(&key).await
            && hit.input.ptr_eq(&grant)
        {
            Self::mask_measured(kind, started, hit.rows.max_len().unwrap_or(0));
            return Ok(Arc::clone(&hit.rows));
        }
        let mut scanned = false;
        let load = async {
            scanned = true;
            let rows = Arc::new(scan().await?);
            if let (Some(matches), Some(total)) = (rows.max_len(), input.max_len())
                && matches > 0
                && matches >= Self::broad_threshold(total)
            {
                cache
                    .insert_with_key(
                        &key,
                        Arc::new(FilterRows {
                            input: grant,
                            rows: Arc::clone(&rows),
                        }),
                    )
                    .await;
            }
            Ok::<_, ReaderError>(rows)
        };
        if kind != "contains" {
            return load.await;
        }
        // Only the initializer claims scan memory. If it is cancelled, a
        // waiter can start its own scan under its own deadline and budget.
        let pending = self.generation.publication.contains_scans.join(&key);
        let rows = pending.get_or_try_init(|| load).await?;
        if !scanned {
            Self::mask_measured(kind, started, rows.max_len().unwrap_or(0));
        }
        Ok(Arc::clone(rows))
    }

    /// Scans the admitted rows matching the SQL from [`selection_filter`].
    pub(crate) async fn scan_filter(&self, filter: &str) -> Result<Arc<RowAddrMask>> {
        let predicate = format!("({}) AND ({filter})", self.admission_predicate()?);
        #[cfg(test)]
        self.test_hooks.filter_scan.wait_once().await;
        let admitted = self.rows.eligible();
        self.broad_filter(admitted, "filter", filter, || async {
            let _turn = self.scan_turn().await?;
            let started = Instant::now();
            // The scalar indexes know the grant, but not the version's
            // withdrawals. Apply those before checking or counting the rows.
            let hidden = self.hidden_rows();
            let rows = if hidden.is_empty() {
                Self::filter_rows(&self.dataset, &predicate, admitted).await?
            } else {
                let rows =
                    Self::filter_rows(&self.dataset, &predicate, &RowAddrMask::all_rows()).await?;
                let visible = rows - crate::search::row_masks::withdrawn(hidden);
                if !admitted.selects_all(&visible) {
                    return Err(AuthorizationUnavailable);
                }
                visible
            };
            let mask = RowAddrMask::from_allowed(rows);
            Self::mask_measured("filter", started, mask.max_len().unwrap_or(0));
            Ok(mask)
        })
        .await
    }
    /// Narrows the selection to the rows whose full-text attributes meet every
    /// `contains` condition and whose text holds the `phrase`. Each scan takes
    /// the selection so far as its row mask: the caller's admission and the
    /// filter bound it, and every row it returns is checked against it. SQL alone
    /// cannot describe the resulting intersection.
    pub(crate) async fn apply_contains(
        &mut self,
        contains: Option<&[Contains]>,
        phrase: Option<&Phrase>,
    ) -> Result<()> {
        let contains = contains.unwrap_or_default();
        // Validate every condition before any short-circuit so invalid
        // arguments are still refused when no row is selected.
        let mut validated = Vec::with_capacity(contains.len());
        for condition in contains {
            self.check_full_text(&condition.attribute)?;
            let (text, all) = condition.text().ok_or(InvalidArgument)?;
            validated.push((condition, text, all));
        }
        if phrase.is_some() && !self.manifest.settings.namespace.fts_positions {
            return Err(InvalidArgument);
        }
        if validated.is_empty() && phrase.is_none() {
            return Ok(());
        }
        let mut selected = if self.selected_rows().max_len() == Some(0) {
            Arc::new(RowAddrMask::allow_nothing())
        } else {
            Arc::clone(self.selected_rows())
        };
        {
            let mut steps = self.contains_steps(&mut validated).await;
            while selected.max_len() != Some(0)
                && let Some(step) = steps.next()
            {
                if step.conditions.len() > 1 {
                    let scan = self
                        .contains_query(step.attribute, &step.joined(), true)
                        .await?;
                    match Self::contains_rows(
                        &self.dataset,
                        scan,
                        &selected,
                        &self.namespace.budget,
                    )
                    .await
                    {
                        // A combined match can need more memory than the original scans.
                        Err(Busy) => {}
                        rows => {
                            selected = Arc::new(rows?);
                            continue;
                        }
                    }
                }
                for &(_, text, all) in step.conditions {
                    if selected.max_len() == Some(0) {
                        break;
                    }
                    selected = self
                        .broad_filter(
                            &selected,
                            "contains",
                            (step.attribute, text, all),
                            || async {
                                #[cfg(test)]
                                self.test_hooks.filter_scan.wait_once().await;
                                let scan = self.contains_query(step.attribute, text, all).await?;
                                Self::contains_rows(
                                    &self.dataset,
                                    scan,
                                    &selected,
                                    &self.namespace.budget,
                                )
                                .await
                            },
                        )
                        .await?;
                }
            }
        }
        if let Some(phrase) = phrase
            && selected.max_len() != Some(0)
        {
            let scan = self.phrase_query(phrase).await?;
            selected = Arc::new(
                Self::contains_rows(&self.dataset, scan, &selected, &self.namespace.budget).await?,
            );
        }
        if selected.max_len() == Some(0) {
            selected = Arc::new(RowAddrMask::allow_nothing());
        }
        self.restrict_to_matches(selected);
        Ok(())
    }
    /// The rows of `selected` that the condition matches. The scan returns a
    /// row once for each matching element of an array, so the matches can
    /// outnumber the rows: it is bounded by what it has claimed, at first one
    /// match per selected row and one more, and a scan that reaches the bound
    /// runs again with four times as much. `Busy` when the budget has no room.
    pub(crate) async fn contains_rows(
        dataset: &lance::Dataset,
        condition: ContainsScan,
        selected: &RowAddrMask,
        budget: &crate::generation::MemoryPool,
    ) -> Result<RowAddrMask> {
        Self::scan_contains(dataset, &condition, selected, budget, false).await
    }

    /// Only the lexical lane can return hits. If none of its matches pass
    /// the filter, one admitted filter match is enough to distinguish an
    /// empty search from an empty selection. Neither mask may be cached.
    pub(crate) async fn filter_lexical_matches(
        &self,
        attribute: &str,
        any: &str,
        matches: &RowAddrMask,
    ) -> Result<RowAddrMask> {
        self.check_full_text(attribute)?;
        let filter = self.contains_query(attribute, any, false).await?;
        let budget = &self.namespace.budget;
        if matches.max_len() != Some(0) {
            let rows = Self::scan_contains(&self.dataset, &filter, matches, budget, false).await?;
            if rows.max_len() != Some(0) {
                return Ok(rows);
            }
        }
        Self::scan_contains(&self.dataset, &filter, self.selected_rows(), budget, true).await
    }

    async fn scan_contains(
        dataset: &lance::Dataset,
        condition: &ContainsScan,
        selected: &RowAddrMask,
        budget: &crate::generation::MemoryPool,
        first_only: bool,
    ) -> Result<RowAddrMask> {
        let rows = selected.max_len().unwrap_or_else(|| {
            dataset
                .manifest()
                .fragments
                .iter()
                .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
                .sum()
        });
        // A string or a phrase matches a row at most once: one more than the
        // rows is never reached.
        let mut bound = if first_only {
            1
        } else {
            rows.saturating_add(1)
        };
        let (started, mut scanned) = (Instant::now(), 0u64);
        loop {
            let _claim = budget.try_claim(condition.claim(bound)).ok_or(Busy)?;
            let mut scan = dataset.scan();
            scan.project::<&str>(&[]).map_err(|_| IncompatibleIndex)?;
            scan.prefilter(true)
                .with_row_id_prefilter(selected.clone())
                .with_row_id();
            let limit = i64::try_from(bound).map_err(|_| Busy)?;
            scan.full_text_search(
                FullTextSearchQuery::new_query(condition.query.clone()).limit(Some(limit)),
            )
            .map_err(|_| IncompatibleIndex)?;
            let mut stream = scan
                .try_into_stream()
                .await
                .map_err(|_| StorageUnavailable)?;
            let (mut allowed, mut matches) = (RowAddrTreeMap::new(), 0u64);
            while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
                let batch = ids(&batch)?.values();
                crate::search::row_masks::admit_checked(&mut allowed, batch, selected)?;
                matches += batch.len() as u64;
            }
            scanned += matches;
            if first_only || matches < bound {
                Self::mask_measured("contains", started, scanned);
                return Ok(RowAddrMask::from_allowed(allowed));
            }
            bound = bound.saturating_mul(4);
        }
    }
    /// The partitions and documents of each segment of the full-text index
    /// `name` of `column`, and the rows no segment covers.
    #[cfg(test)]
    pub(crate) async fn index_segments(
        dataset: &lance::Dataset,
        indexes: &[lance_table::format::IndexMetadata],
        name: &str,
        column: &str,
    ) -> Result<(Vec<(u64, u64)>, u64)> {
        let cached =
            crate::search::open_fts_stats(dataset, indexes, name, column, IncompatibleIndex)
                .await?;
        Ok((cached.stats, cached.unindexed))
    }
    /// The scan of a condition on the full-text index `index` of `column`,
    /// whose analyzer cuts `text` into the terms the scan looks up.
    async fn contains_scan(
        &self,
        query: FtsQuery,
        (index, column): (&str, &str),
        analyzer: &fyrr_core::attributes::analyzer::Analyzer,
        text: &str,
        array: bool,
    ) -> Result<ContainsScan> {
        let cached = self
            .generation
            .publication
            .fts_indexes
            .get_or_open(
                &self.dataset,
                &self.generation.publication.indexes,
                index,
                column,
                IncompatibleIndex,
            )
            .await?;
        let (segments, unindexed) = (cached.stats.clone(), cached.unindexed);
        let positions = if matches!(query, FtsQuery::Phrase(_)) {
            // A row is one unit of text; a term and a separator take two bytes.
            u64::from(self.manifest.chunk_profile.max_unit_bytes).div_ceil(2)
        } else {
            0
        };
        let tokenizer = self
            .generation
            .publication
            .tokenizers
            .get(analyzer)
            .map_err(|_| IncompatibleIndex)?;
        Ok(ContainsScan {
            query,
            segments,
            unindexed,
            array,
            terms: crate::excerpt::search_tokens(&*tokenizer, text)
                .map_err(|_| IncompatibleIndex)?,
            positions,
        })
    }
    /// Whether a query may read the full-text index of an attribute: the
    /// manifest records one.
    pub(crate) fn check_full_text(&self, attribute: &str) -> Result<()> {
        self.manifest
            .settings
            .namespace
            .attribute_indexes
            .get(attribute)
            .filter(|index| index.full_text)
            .map(|_| ())
            .ok_or(InvalidArgument)
    }
    /// The phrase query on the index of `searchable_text`, which needs the
    /// positions the namespace may not store (`apply_contains` validates this).
    async fn phrase_query(&self, phrase: &Phrase) -> Result<ContainsScan> {
        let settings = &self.manifest.settings.namespace;
        let query = FtsQuery::Phrase(
            PhraseQuery::new(phrase.text.clone())
                .with_column(Some("searchable_text".into()))
                .with_slop(phrase.slop()),
        );
        self.contains_scan(
            query,
            (
                fyrr_core::layout::NamespaceLayout::FTS_INDEX,
                "searchable_text",
            ),
            &settings.analyzer,
            &phrase.text,
            false,
        )
        .await
    }
    /// The analyzer of the full-text index of `attribute`: the writer builds
    /// it with the attribute's own, or with the namespace's.
    pub(crate) fn full_text_analyzer(
        &self,
        attribute: &str,
    ) -> &fyrr_core::attributes::analyzer::Analyzer {
        let settings = &self.manifest.settings.namespace;
        settings
            .attribute_indexes
            .get(attribute)
            .and_then(|index| index.analyzer.as_ref())
            .unwrap_or(&settings.analyzer)
    }
    /// The full-text query of a validated condition on `attribute`: a match
    /// query on the attribute's index, joined by AND or OR.
    pub(crate) async fn contains_query(
        &self,
        attribute: &str,
        text: &str,
        all: bool,
    ) -> Result<ContainsScan> {
        let query = FtsQuery::Match(
            MatchQuery::new(text.into())
                .with_column(Some(attribute.into()))
                .with_operator(if all { Operator::And } else { Operator::Or }),
        );
        let array = matches!(
            self.manifest.settings.namespace.attributes.get(attribute),
            Some(AttributeType::Array(_))
        );
        let mut scan = self
            .contains_scan(
                query,
                (
                    &fyrr_core::attributes::attribute_index_name(
                        attribute,
                        fyrr_core::attributes::IndexOption::FullText,
                    ),
                    attribute,
                ),
                self.full_text_analyzer(attribute),
                text,
                array,
            )
            .await?;
        // One term has the same matches under either operator. Lance's OR
        // can walk a sparse allow-list instead of the entire posting list.
        if all
            && !array
            && scan.terms == 1
            && self.generation_state == crate::generation::GenerationState::WarmReady
            && let FtsQuery::Match(query) = &mut scan.query
        {
            query.operator = Operator::Or;
        }
        Ok(scan)
    }
    /// Listing and counts bypass the admission mask. Preserve scalar index
    /// selection and discard withdrawals before ordering, limits and grouping.
    fn visible_batch(&self, batch: RecordBatch) -> Result<RecordBatch> {
        let hidden = self.hidden_rows();
        if hidden.is_empty() {
            return Ok(batch);
        }
        let keep = arrow_array::BooleanArray::from_iter(ids(&batch)?.values().iter().map(|id| {
            let i = hidden.partition_point(|[_, end]| end <= id);
            Some(hidden.get(i).is_none_or(|[start, _]| id < start))
        }));
        lance::deps::datafusion::arrow::compute::filter_record_batch(&batch, &keep)
            .map_err(|_| PublicationRowsInvalid)
    }

    /// The permission predicate, and the request's filter beside it.
    fn filtered_predicate(&self, filter: Option<&Filter>) -> Result<String> {
        let predicate = self.admission_predicate()?;
        let Some(filter) = filter else {
            return Ok(predicate);
        };
        Ok(format!(
            "({predicate}) AND ({})",
            published_filter(filter, &self.manifest)?
        ))
    }
    pub(crate) async fn listing(
        &mut self,
        args: &QueryRequest,
        telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        // No row mask: Lance selects the rows from the scalar indexes of the
        // predicate, which alone bounds them.
        let predicate =
            self.filtered_predicate(args.search.filter_tree().as_ref().map(ComposedFilter::tree))?;
        // `order_by` names scalar fields only: the labels, an array attribute
        // and a `bytes` attribute are not orderable here. The document key
        // makes the order total.
        let mut order = match &args.search.order_by {
            Some(keys) => keys
                .iter()
                .map(|key| {
                    scalar_type(&key.field, &self.manifest.settings.namespace.attributes)?;
                    Ok(ordering(&key.field, key.direction == SortDirection::Asc))
                })
                .collect::<Result<Vec<_>>>()?,
            None => vec![ordering("updated_at", false)],
        };
        order.extend([
            ordering("source_id", true),
            ordering("root_id", true),
            ordering("record_id", true),
        ]);
        let limit = args.effective_limit() as usize;
        let offset = args.search.offset.unwrap_or(0) as usize;
        let page_end = offset + limit;
        // One unsorted scan keeps the first `offset + limit` documents.
        let columns: BTreeSet<&str> = order.iter().map(|key| key.column_name.as_str()).collect();
        let mut scan = self.dataset.scan();
        scan.project(&columns.into_iter().collect::<Vec<_>>())
            .map_err(|_| IncompatibleIndex)?;
        scan.filter(&predicate)
            .map_err(|_| IncompatibleIndex)?
            .with_row_id();
        let mut stream = scan
            .try_into_stream()
            .await
            .map_err(|_| Self::scan_failed(&scan))?;
        let mut page = FirstDocuments::new(&order, page_end);
        while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            page.push(&self.visible_batch(batch)?)?;
        }
        // The offset counts documents, not rows: a connector document has
        // several records.
        let selected: Vec<Candidate> = page.kept.into_values().skip(offset).collect();
        self.admit_page(selected.iter().map(|row| row.row_id));
        self.hydrate_selected(
            selected
                .into_iter()
                .enumerate()
                .map(|(rank, candidate)| crate::search::SelectedHit {
                    candidate,
                    defer_root: false,
                    identifier: None,
                    query: "",
                    query_index: None,
                    output: if rank
                        < args.search.text_hits.unwrap_or(args.effective_limit()) as usize
                    {
                        args.search.output.unwrap_or(OutputMode::Excerpt)
                    } else {
                        OutputMode::Metadata
                    },
                    excerpt_chars: args
                        .search
                        .excerpt_chars
                        .unwrap_or(fyrr_core::limits::mcp::EXCERPT_CODEPOINTS),
                })
                .collect(),
            vec![],
            telemetry,
            None,
            args.members.fields.as_ref(),
            &[],
        )
        .await
    }
    /// Read mutable cursors only after the permission-filtered scan, before
    /// the final grant check. A read can be newer than the pinned publication.
    async fn source_reads(&self, sources: &mut SourceReads) -> Result<()> {
        use fyrr_core::connector::{API_SOURCE_ID, CursorState, SyncKind};
        use fyrr_storage::{StorageError, cursor_path, read_optional_contract};

        let kind = SyncKind::Content;
        for (id, at) in &mut sources.last_read_at {
            if id == API_SOURCE_ID {
                continue;
            }
            let path = cursor_path(&self.namespace.control_root, id, kind);
            let cursor =
                match read_optional_contract::<CursorState>(self.control_store.as_ref(), &path)
                    .await
                {
                    Ok(Some(cursor)) => cursor,
                    Ok(None)
                    | Err(StorageError::PublicationInvalid | StorageError::NamespaceLayoutOld) => {
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
            if cursor.namespace != self.manifest.namespace
                || cursor.source_id != *id
                || cursor.kind != kind
                || cursor.updated_at <= chrono::DateTime::UNIX_EPOCH
            {
                continue;
            }
            // A restored cursor behind the published chain cannot date its last read.
            if let Some(end) = self
                .manifest
                .chains
                .get(id)
                .and_then(|kinds| kinds.get(&kind))
                && cursor
                    .last
                    .as_ref()
                    .is_none_or(|last| last.sequence <= end.sequence && last != end)
            {
                continue;
            }
            *at = Some(McpTime(cursor.updated_at));
        }
        Ok(())
    }

    /// Scans once the documents the caller may read and `filter` selects, and
    /// calls `visit` with each batch and the rows in it that are the first row
    /// of a document, which hold `columns`. Group by `source_id` and `root_id`
    /// unless the writer verified one record per document. In that case the
    /// scan can skip reading the key. Counts are of documents, and the scan stops at
    /// `scan_limit_exceeded` when more than `reader.filter_count_max_rows` readable
    /// rows match. The permission predicate alone bounds the scan, so `visit`
    /// never sees a hidden row and the caller's row mask is not built.
    pub(crate) async fn scan_documents(
        &mut self,
        filter: Option<&Filter>,
        columns: &[&str],
        mut sources: Option<&mut SourceReads>,
        mut visit: impl FnMut(&RecordBatch, &[usize]) -> Result<()>,
    ) -> Result<ResponseMetadata> {
        let (start, before, mut telemetry, _pin) = self.request_prologue(false).await?;
        let outcome = async {
            let stage = Instant::now();
            let counters = self.mirror.counters();
            let predicate = self.filtered_predicate(filter)?;
            let one_row = self.manifest.document_layout().one_record_per_document;
            let key: &[&str] = if one_row {
                &[]
            } else {
                &["source_id", "root_id"]
            };
            let mut projection: BTreeSet<&str> = key.iter().chain(columns).copied().collect();
            if sources.is_some() {
                projection.insert("source_id");
            }
            let mut scan = self.dataset.scan();
            scan.project(&projection.into_iter().collect::<Vec<_>>())
                .map_err(|_| IncompatibleIndex)?;
            scan.filter(&predicate).map_err(|_| IncompatibleIndex)?;
            let hidden = self.hidden_rows();
            if !hidden.is_empty() {
                scan.with_row_id();
            }
            let skipped = hidden.iter().map(|[start, end]| end - start).sum::<u64>();
            let limit = self.namespace.config.reader.filter_count_max_rows as u64 + skipped + 1;
            scan.limit(Some(limit as i64), None)
                .map_err(|_| IncompatibleIndex)?;
            let mut stream = scan
                .try_into_stream()
                .await
                .map_err(|_| Self::scan_failed(&scan))?;
            let mut seen = Documents::new(&self.namespace.budget.dedup);
            let mut rows = Vec::new();
            let mut cost = 0;
            while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
                let batch = self.visible_batch(batch)?;
                cost += batch.num_rows();
                if cost > self.namespace.config.reader.filter_count_max_rows {
                    return Err(ScanLimitExceeded);
                }
                if one_row {
                    rows.clear();
                    rows.extend(0..batch.num_rows());
                } else {
                    new_documents(&batch, &mut seen, &mut rows)?;
                }
                #[cfg(test)]
                self.test_hooks.filter_scan.wait_once().await;
                if !rows.is_empty() {
                    if let Some(sources) = &mut sources {
                        let ids = strings(&batch, "source_id")?;
                        for &row in &rows {
                            let id = ids.value(row);
                            if !sources.last_read_at.contains_key(id) {
                                sources.last_read_at.insert(id.to_owned(), None);
                            }
                        }
                    }
                    visit(&batch, &rows)?;
                }
            }
            telemetry.filter_rows_scanned = cost as u64;
            self.stage(&mut telemetry, "filter_counts", stage, counters);
            if let Some(sources) = sources {
                let stage = Instant::now();
                let counters = self.mirror.counters();
                self.source_reads(sources).await?;
                self.stage(&mut telemetry, "source_reads", stage, counters);
            }
            Ok(self.metadata(telemetry))
        }
        .await;
        let stage = Instant::now();
        let counters = self.mirror.counters();
        if self.interrupted().await? {
            return Err(AuthorizationUnavailable);
        }
        let mut metadata = outcome?;
        self.stage(
            &mut metadata.telemetry,
            "output_authorization",
            stage,
            counters,
        );
        self.finish_metadata(&mut metadata, start, before);
        Ok(metadata)
    }
    pub async fn list_filters(&mut self, args: &ListFiltersInput) -> Result<ListFiltersOutput> {
        use arrow_array::{ListArray, StringArray};
        use fyrr_core::limits::mcp::{MAX_ATTRIBUTE_FILTER_VALUE_BYTES, MAX_ATTRIBUTE_FILTERS};

        fn count(map: &mut BTreeMap<String, u64>, value: &str) {
            if map.len() <= LIST_FILTERS_MAX_VALUES {
                match map.get_mut(value) {
                    Some(count) => *count += 1,
                    None => {
                        map.insert(value.to_owned(), 1);
                    }
                }
            }
        }

        args.validate().map_err(|_| InvalidArgument)?;
        let mut counts: [BTreeMap<String, u64>; 3] = Default::default();
        let mut attributes = BTreeMap::<String, BTreeMap<String, u64>>::new();
        let mut attributes_truncated = false;
        let columns = ["project", "source_type", "author", "attributes"];
        let mut sources = args.include_sources.unwrap_or(false).then(|| SourceReads {
            last_read_at: BTreeMap::new(),
            note:
                "Not listed can mean not connected or not allowed. Empty sources are also omitted."
                    .into(),
        });
        let metadata = self
            .scan_documents(None, &columns, sources.as_mut(), |batch, rows| {
                for (map, column) in counts.iter_mut().zip(columns) {
                    let values = strings(batch, column)?;
                    for &row in rows {
                        if values.is_valid(row) {
                            count(map, values.value(row));
                        }
                    }
                }
                let lists: &ListArray = column(batch, "attributes", PublicationRowsInvalid)?;
                let labels = lists
                    .values()
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or(PublicationRowsInvalid)?;
                let mut seen = HashSet::new();
                for &row in rows {
                    if lists.is_null(row) {
                        continue;
                    }
                    seen.clear();
                    let offsets = lists.value_offsets();
                    for i in offsets[row] as usize..offsets[row + 1] as usize {
                        let label = labels.value(i);
                        if !seen.insert(label) {
                            continue;
                        }
                        let (key, value) = label.split_once('=').ok_or(PublicationRowsInvalid)?;
                        if key.starts_with('@') || value.len() > MAX_ATTRIBUTE_FILTER_VALUE_BYTES {
                            continue;
                        }
                        if let Some(map) = attributes.get_mut(key) {
                            count(map, value);
                            continue;
                        }
                        // Retain the same keys in any scan order. A dropped key
                        // can never move back into the first set.
                        if attributes.len() == MAX_ATTRIBUTE_FILTERS {
                            attributes_truncated = true;
                            if attributes
                                .last_key_value()
                                .is_some_and(|(last, _)| key > last.as_str())
                            {
                                continue;
                            }
                            attributes.pop_last();
                        }
                        count(attributes.entry(key.to_owned()).or_default(), value);
                    }
                }
                Ok(())
            })
            .await?;
        let values = |map: BTreeMap<String, u64>| {
            if map.len() > LIST_FILTERS_MAX_VALUES {
                FilterValues {
                    status: FilterStatus::TooMany,
                    values: vec![],
                }
            } else {
                FilterValues {
                    status: FilterStatus::Values,
                    values: map
                        .into_iter()
                        .map(|(value, count)| FilterValue { value, count })
                        .collect(),
                }
            }
        };
        let [projects, source_types, authors] = counts;
        Ok(ListFiltersOutput {
            projects: values(projects),
            source_types: values(source_types),
            authors: values(authors),
            attributes: attributes
                .into_iter()
                .map(|(key, map)| (key, values(map)))
                .collect(),
            attributes_truncated,
            sources,
            metadata,
        })
    }
}

/// The documents a scan has visited, one allocation each: the bytes of their
/// `source_id`, prefixed by its length so that no two documents share a key,
/// and of their `root_id`.
struct Documents<'a> {
    pool: &'a tokio::sync::Semaphore,
    seen: HashSet<Box<[u8]>>,
    key: Vec<u8>,
    retained: usize,
    // Drop the keys and scratch space before returning their pages.
    claim: Option<tokio::sync::SemaphorePermit<'a>>,
}
impl<'a> Documents<'a> {
    fn new(pool: &'a tokio::sync::Semaphore) -> Self {
        Self {
            pool,
            seen: HashSet::new(),
            key: Vec::new(),
            // Two table control tails and allocation headers for both
            // tables and both scratch buffers during growth.
            retained: 128,
            claim: None,
        }
    }

    /// Reserve before either allocation. Keep the high-water claim through
    /// the scan, including across batches. Never wait for another scan.
    fn reserve(&mut self, extra: usize) -> Result<()> {
        let pages = crate::generation::pages(self.retained + self.key.capacity() + extra);
        let held = self.claim.as_ref().map_or(0, |p| p.num_permits());
        if pages as usize > held {
            let more = self
                .pool
                .try_acquire_many(pages - u32::try_from(held).map_err(|_| Busy)?)
                .map_err(|_| Busy)?;
            match &mut self.claim {
                Some(claim) => claim.merge(more),
                None => self.claim = Some(more),
            }
        }
        Ok(())
    }

    /// Keep a full key for equality, even when hashes collide.
    fn insert(&mut self, source: &str, root: &str) -> Result<bool> {
        // Allow four slots per key for the old and doubled hash tables
        // during growth, including control bytes, plus allocation overhead.
        const OVERHEAD: usize = 4 * (size_of::<Box<[u8]>>() + 1) + 32;
        self.key.clear();
        let size = size_of::<usize>() + source.len() + root.len();
        if size > self.key.capacity() {
            self.reserve(size)?;
            self.key.try_reserve_exact(size).map_err(|_| Busy)?;
        }
        self.key.extend_from_slice(&source.len().to_le_bytes());
        self.key.extend_from_slice(source.as_bytes());
        self.key.extend_from_slice(root.as_bytes());
        if self.seen.contains(self.key.as_slice()) {
            return Ok(false);
        }
        self.reserve(size + OVERHEAD)?;
        self.retained += size + OVERHEAD;
        Ok(self.seen.insert(self.key.as_slice().into()))
    }
}

/// The first `page_end` documents in `order` of the rows pushed to it, in
/// whatever order the rows arrive: a document is where its first row is, and
/// its hit is that row. A row after the last kept document is dropped, so it
/// holds the page, not every row that matches.
struct FirstDocuments<'a> {
    order: &'a [ColumnOrdering],
    page_end: usize,
    /// Byte-comparable keys in the order Lance would sort the rows in, made
    /// for the types of the first batch.
    keys: Option<RowConverter>,
    /// The kept rows by the bytes of their key, which compare as the keys do.
    kept: BTreeMap<Arc<[u8]>, Candidate>,
    /// The key of each kept document by the hash of the document. A document
    /// whose hash another kept document holds is in `collided`; the kept row
    /// tells them apart.
    documents: HashMap<u64, Arc<[u8]>>,
    collided: Vec<Arc<[u8]>>,
    hasher: std::hash::RandomState,
}
impl<'a> FirstDocuments<'a> {
    fn new(order: &'a [ColumnOrdering], page_end: usize) -> Self {
        Self {
            order,
            page_end,
            keys: None,
            kept: BTreeMap::new(),
            documents: HashMap::new(),
            collided: Vec::new(),
            hasher: std::hash::RandomState::new(),
        }
    }
    /// The key of the kept row of the document of `source` and `root`.
    fn kept_key(&self, hash: u64, source: &str, root: &str) -> Option<Arc<[u8]>> {
        let same = |key: &&Arc<[u8]>| {
            self.kept
                .get(*key)
                .is_some_and(|hit| hit.source == source && hit.root == root)
        };
        let key = self.documents.get(&hash).filter(same);
        key.or_else(|| self.collided.iter().find(same)).cloned()
    }
    fn forget(&mut self, hash: u64, key: &Arc<[u8]>) {
        if self.documents.get(&hash) == Some(key) {
            self.documents.remove(&hash);
        } else {
            self.collided.retain(|other| other != key);
        }
    }
    fn push(&mut self, batch: &RecordBatch) -> Result<()> {
        let page_end = self.page_end;
        let arrays = self
            .order
            .iter()
            .map(|key| {
                batch
                    .column_by_name(&key.column_name)
                    .cloned()
                    .ok_or(PublicationRowsInvalid)
            })
            .collect::<Result<Vec<_>>>()?;
        let keys: &RowConverter = match self.keys {
            Some(ref keys) => keys,
            None => self.keys.insert(
                RowConverter::new(
                    self.order
                        .iter()
                        .zip(&arrays)
                        .map(|(key, array)| {
                            SortField::new_with_options(
                                array.data_type().clone(),
                                SortOptions {
                                    descending: !key.ascending,
                                    nulls_first: key.nulls_first,
                                },
                            )
                        })
                        .collect(),
                )
                .map_err(|_| PublicationRowsInvalid)?,
            ),
        };
        let rows = keys
            .convert_columns(&arrays)
            .map_err(|_| PublicationRowsInvalid)?;
        let (sources, roots) = (strings(batch, "source_id")?, strings(batch, "root_id")?);
        let (row_ids, records) = (ids(batch)?, strings(batch, "record_id")?);
        let behind = |kept: &BTreeMap<Arc<[u8]>, Candidate>, key: &[u8]| {
            kept.len() == page_end
                && kept
                    .last_key_value()
                    .is_some_and(|(last, _)| key >= &**last)
        };
        // The rows ahead of the last kept one. A batch adds at most
        // `page_end` documents, and only the best rows that hold them need an
        // order: select that many rows, twice as many while they hold fewer.
        let mut ahead: Vec<usize> = (0..batch.num_rows())
            .filter(|row| !behind(&self.kept, rows.row(*row).as_ref()))
            .collect();
        let by_key = |a: &usize, b: &usize| rows.row(*a).cmp(&rows.row(*b));
        let mut best = page_end.min(ahead.len());
        loop {
            if best < ahead.len() {
                ahead.select_nth_unstable_by(best, by_key);
            }
            let held: HashSet<_> = ahead[..best]
                .iter()
                .map(|row| (sources.value(*row), roots.value(*row)))
                .collect();
            if held.len() >= page_end || best == ahead.len() {
                ahead.truncate(best);
                ahead.sort_unstable_by(by_key);
                break;
            }
            best = (best * 2).min(ahead.len());
        }
        let mut taken = HashSet::new();
        for row in ahead {
            let key = rows.row(row);
            let key = key.as_ref();
            let (source, root) = (sources.value(row), roots.value(row));
            // A better row of the document came first in this batch.
            if !taken.insert((source, root)) {
                continue;
            }
            if taken.len() > page_end || behind(&self.kept, key) {
                break;
            }
            let hash = self.hasher.hash_one((source, root));
            // A row of the document kept from an earlier batch.
            if let Some(earlier) = self.kept_key(hash, source, root) {
                if key >= &*earlier {
                    continue;
                }
                self.kept.remove(&earlier);
                self.forget(hash, &earlier);
            }
            let key: Arc<[u8]> = key.into();
            match self.documents.entry(hash) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(key.clone());
                }
                std::collections::hash_map::Entry::Occupied(_) => self.collided.push(key.clone()),
            }
            self.kept.insert(
                key,
                Candidate {
                    row_id: row_ids.value(row),
                    source: source.into(),
                    root: root.into(),
                    record: Some(records.value(row).into()),
                    score: 0.0,
                    lexical: None,
                    distance: None,
                },
            );
            if self.kept.len() > page_end
                && let Some((dropped_key, dropped)) = self.kept.pop_last()
            {
                let hash = self.hasher.hash_one((&*dropped.source, &*dropped.root));
                self.forget(hash, &dropped_key);
            }
        }
        Ok(())
    }
}

/// Sets `rows` to the rows of `batch` whose document (`source_id`, `root_id`)
/// `seen` does not hold yet, and adds them to `seen`. The records of a
/// document mostly follow one another: a row of the same document as the row
/// before it is seen, and is skipped without a lookup.
fn new_documents(
    batch: &RecordBatch,
    seen: &mut Documents<'_>,
    rows: &mut Vec<usize>,
) -> Result<()> {
    rows.clear();
    let (sources, roots) = (strings(batch, "source_id")?, strings(batch, "root_id")?);
    for row in 0..batch.num_rows() {
        let key = (sources.value(row), roots.value(row));
        if row > 0 && key == (sources.value(row - 1), roots.value(row - 1)) {
            continue;
        }
        if seen.insert(key.0, key.1)? {
            rows.push(row);
        }
    }
    Ok(())
}

#[cfg(test)]
mod scan_tests;
