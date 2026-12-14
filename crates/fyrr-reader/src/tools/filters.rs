use super::*;
use crate::search::FilterSelection;
use arrow_row::{RowConverter, SortField};
use arrow_schema::SortOptions;
use fyrr_core::attributes::{AttributeSchema, AttributeType, parse_datetime, parse_uuid};
use fyrr_core::limits::mcp::{MAX_REGEX_BYTES, MAX_REGEX_PROGRAM_BYTES};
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
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;
use std::sync::{Arc, Weak};

/// The scalar type of a built-in field or of an attribute the namespace
/// declares. An attribute name is a plain column name, and only a declared one
/// gets here.
pub(super) fn field_type(field: &str, attributes: &AttributeSchema) -> Result<AttributeType> {
    match field {
        "source_id" | "root_id" | "source_type" | "project" | "author" => Ok(AttributeType::String),
        "updated_at" => Ok(AttributeType::Datetime),
        name => attributes.get(name).copied().ok_or(InvalidArgument),
    }
}

/// The type of a field that holds one ordered scalar: not the labels, an array
/// or a `bytes` attribute. `order_by` and `aggregate` take these only.
pub(super) fn scalar_type(field: &str, attributes: &AttributeSchema) -> Result<AttributeType> {
    match field_type(field, attributes)? {
        AttributeType::Array(_) | AttributeType::Bytes => Err(InvalidArgument),
        kind => Ok(kind),
    }
}

fn comparison_sql(comparison: &Comparison, attributes: &AttributeSchema) -> Result<String> {
    let Comparison { field, op, value } = comparison;
    let kind = match field.as_str() {
        // The connector labels `key=value`: a set test and nothing else.
        "attributes" if *op == Op::In => {
            return Ok(format!(
                "array_has_any(attributes,[{}])",
                literals(AttributeType::String, value)?.join(",")
            ));
        }
        name => field_type(name, attributes)?,
    };
    // A `bytes` attribute is stored and nothing else.
    if kind == AttributeType::Bytes {
        return Err(InvalidArgument);
    }
    // Backticks make the name a column whatever it spells: an attribute can be
    // called `true`, `null`, `case` or `not`.
    let column = format!("`{field}`");
    if value.is_null() {
        return match op {
            Op::Eq => Ok(format!("{column} IS NULL")),
            Op::Ne => Ok(format!("{column} IS NOT NULL")),
            _ => Err(InvalidArgument),
        };
    }
    let symbol = match op {
        Op::StartsWith | Op::NotStartsWith | Op::Matches | Op::NotMatches => {
            return text_sql(&column, kind, *op, value);
        }
        Op::Contains | Op::NotContains if kind == AttributeType::String => {
            return text_sql(&column, kind, *op, value);
        }
        Op::Contains | Op::NotContains | Op::ContainsAny | Op::ContainsAll | Op::ContainsNone => {
            return array_sql(&column, kind, *op, value);
        }
        Op::In => {
            return Ok(format!(
                "{column} IN ({})",
                literals(kind, value)?.join(",")
            ));
        }
        Op::NotIn => {
            return Ok(format!(
                "{column} NOT IN ({})",
                literals(kind, value)?.join(",")
            ));
        }
        Op::Eq => "=",
        Op::Ne => "<>",
        Op::Lt => "<",
        Op::Lte => "<=",
        Op::Gt => ">",
        Op::Gte => ">=",
    };
    Ok(format!("{column} {symbol} {}", literal(kind, value)?))
}

/// A test of the text of a `string`: a prefix, a substring or a regular
/// expression, or its negation. Lance answers `starts_with` from a B-tree and
/// `contains` and `regexp_like` from an n-gram index; a missing value matches
/// neither side, as in every other comparison.
fn text_sql(column: &str, kind: AttributeType, op: Op, value: &Value) -> Result<String> {
    let (AttributeType::String, Value::String(pattern)) = (kind, value) else {
        return Err(InvalidArgument);
    };
    let (function, negated) = match op {
        Op::StartsWith => ("starts_with", false),
        Op::NotStartsWith => ("starts_with", true),
        Op::Contains => ("contains", false),
        Op::NotContains => ("contains", true),
        Op::Matches => ("regexp_like", false),
        Op::NotMatches => ("regexp_like", true),
        _ => return Err(InvalidArgument),
    };
    // DataFusion rewrites a test with an empty prefix or substring, or an
    // expression that matches everything, into `IS NOT NULL`, which breaks the
    // rule that a missing value fails every test and its negation.
    if pattern.is_empty() {
        return Err(InvalidArgument);
    }
    let test = if function == "regexp_like" {
        // The pattern is untrusted. The regex engine runs in time linear in the
        // text, so the compile bounds are what keeps a request cheap; Lance
        // compiles it with the engine's own, larger limit. The `(?-m)` prefix
        // and the `m` flag change nothing for the engine, and keep
        // DataFusion's simplifier from turning a plain pattern into a `LIKE`
        // that does not escape a backslash. What is checked is what runs.
        if pattern.len() > MAX_REGEX_BYTES {
            return Err(InvalidArgument);
        }
        if turns_on_case_folding(pattern) {
            return Err(InvalidArgument);
        }
        let expression = format!("(?-m){pattern}");
        regex::RegexBuilder::new(&expression)
            .multi_line(true)
            .size_limit(MAX_REGEX_PROGRAM_BYTES)
            .build()
            .map_err(|_| InvalidArgument)?;
        format!("regexp_like({column},{},'m')", sql(&expression))
    } else {
        format!("{function}({column},{})", sql(pattern))
    };
    Ok(if negated { format!("NOT {test}") } else { test })
}

/// Whether a regular expression turns on case-insensitive matching with an
/// inline `i` flag: `(?i)`, `(?i:...)`, `(?mi)` and the like. Matching is
/// case-sensitive, and no flag changes that. A pattern that does not parse has
/// no flag to find; the compile that follows refuses it.
fn turns_on_case_folding(pattern: &str) -> bool {
    use regex_syntax::ast::{self, Ast, Flag, FlagsItemKind, GroupKind};

    struct Folding(bool);

    impl Folding {
        fn scan(&mut self, flags: &ast::Flags) {
            let mut negated = false;
            for item in &flags.items {
                match item.kind {
                    FlagsItemKind::Negation => negated = true,
                    FlagsItemKind::Flag(Flag::CaseInsensitive) if !negated => self.0 = true,
                    FlagsItemKind::Flag(_) => {}
                }
            }
        }
    }

    impl ast::Visitor for Folding {
        type Output = bool;
        type Err = std::convert::Infallible;

        fn finish(self) -> Result<bool, Self::Err> {
            Ok(self.0)
        }

        fn visit_pre(&mut self, node: &Ast) -> Result<(), Self::Err> {
            match node {
                Ast::Flags(set) => self.scan(&set.flags),
                Ast::Group(group) => {
                    if let GroupKind::NonCapturing(flags) = &group.kind {
                        self.scan(flags);
                    }
                }
                _ => {}
            }
            Ok(())
        }
    }

    ast::parse::Parser::new()
        .parse(pattern)
        .is_ok_and(|tree| ast::visit(&tree, Folding(false)).unwrap_or_else(|never| match never {}))
}

/// A test of the elements of an array attribute. A scalar attribute has none,
/// and a value is a literal of the element type.
fn array_sql(column: &str, kind: AttributeType, op: Op, value: &Value) -> Result<String> {
    let AttributeType::Array(element) = kind else {
        return Err(InvalidArgument);
    };
    let element = element.scalar();
    Ok(match op {
        Op::Contains => format!("array_has({column},{})", literal(element, value)?),
        Op::NotContains => format!("NOT array_has({column},{})", literal(element, value)?),
        Op::ContainsAny | Op::ContainsNone => {
            let mut values = literals(element, value)?;
            if values.iter().any(is_zero) {
                values.extend(["0.0".into(), "-0.0".into()]);
            }
            let negation = if op == Op::ContainsNone { "NOT " } else { "" };
            format!("{negation}array_has_any({column},[{}])", values.join(","))
        }
        Op::ContainsAll => {
            let (zeros, values): (Vec<_>, Vec<_>) =
                literals(element, value)?.into_iter().partition(is_zero);
            let mut tests = Vec::new();
            if !zeros.is_empty() {
                tests.push(format!("array_has({column},0.0)"));
            }
            if !values.is_empty() {
                tests.push(format!("array_has_all({column},[{}])", values.join(",")));
            }
            format!("({})", tests.join(" AND "))
        }
        _ => return Err(InvalidArgument),
    })
}

/// Whether a literal is a zero of a `float`, whose sign decides nothing:
/// `array_has` takes the two for one value, `array_has_any` and `array_has_all`
/// do not (see `lance_pin`).
fn is_zero(literal: &String) -> bool {
    literal == "0.0" || literal == "-0.0"
}

/// The values of a test of several: one or more literals of `kind`.
fn literals(kind: AttributeType, values: &Value) -> Result<Vec<String>> {
    let values = values.as_array().ok_or(InvalidArgument)?;
    if values.is_empty() {
        return Err(InvalidArgument);
    }
    values.iter().map(|value| literal(kind, value)).collect()
}

fn literal(kind: AttributeType, value: &Value) -> Result<String> {
    match (kind, value) {
        (AttributeType::String, Value::String(text)) => Ok(sql(text)),
        (AttributeType::Int, Value::Number(number)) => number
            .as_i64()
            .map(|number| number.to_string())
            .ok_or(InvalidArgument),
        (AttributeType::Float, Value::Number(number)) => number
            .as_f64()
            .map(|number| format!("{number:?}"))
            .ok_or(InvalidArgument),
        // The casts keep the literal of the column's type, which an array
        // function needs and Lance's indexes answer (see `lance_pin`).
        (AttributeType::Uint, Value::Number(number)) => number
            .as_u64()
            .map(|number| format!("CAST({number} AS BIGINT UNSIGNED)"))
            .ok_or(InvalidArgument),
        (AttributeType::Bool, Value::Bool(flag)) => Ok(flag.to_string()),
        (AttributeType::Uuid, Value::String(text)) => {
            let bytes = parse_uuid(text).ok_or(InvalidArgument)?;
            Ok(format!(
                "arrow_cast(X'{}', 'FixedSizeBinary(16)')",
                hex::encode(bytes)
            ))
        }
        (AttributeType::Datetime, Value::String(text)) => {
            let time = parse_datetime(text).ok_or(InvalidArgument)?;
            Ok(format!(
                // Microseconds, as stored: a bare literal is nanoseconds and
                // overflows past the year 2262.
                "timestamp(6) '{}'",
                time.format("%Y-%m-%d %H:%M:%S%.6f")
            ))
        }
        _ => Err(InvalidArgument),
    }
}

/// The SQL a selection narrows the admitted rows by: the compiled filter tree
/// `sql`, and, for a lane that reads one, the vector attribute `present` a row
/// holds. None narrows nothing.
pub(crate) fn selection_filter(sql: Option<String>, present: Option<&str>) -> Option<String> {
    // Backticks make the name a column whatever it spells (`null`, `order`).
    Some(match (sql, present) {
        (None, None) => return None,
        (Some(sql), None) => sql,
        (None, Some(name)) => format!("`{name}` IS NOT NULL"),
        (Some(sql), Some(name)) => format!("({sql}) AND `{name}` IS NOT NULL"),
    })
}

/// The SQL of a filter tree. Every comparison names a built-in field or an
/// attribute of the namespace and holds values of that field's type, or the
/// request is `invalid_argument`. A comparison with a missing (null) value
/// is never true, `ne` and `not_in` included, and `not` keeps it that way:
/// SQL three-valued logic, which Lance's scalar indexes follow.
pub fn filter_sql(filter: &Filter, attributes: &AttributeSchema) -> Result<String> {
    let joined = |nodes: &[Filter], keyword: &str| -> Result<String> {
        let parts = nodes
            .iter()
            .map(|node| filter_sql(node, attributes).map(|sql| format!("({sql})")))
            .collect::<Result<Vec<_>>>()?;
        Ok(parts.join(keyword))
    };
    match filter {
        Filter::And { and } => joined(and, " AND "),
        Filter::Or { or } => joined(or, " OR "),
        Filter::Not { not } => Ok(format!("NOT ({})", filter_sql(not, attributes)?)),
        Filter::Compare(comparison) => comparison_sql(comparison, attributes),
    }
}

/// A query can share a broad filter with a different ranking request on
/// the same immutable input mask. A weak reference neither retains a grant
/// nor lets a different grant reuse its address after eviction.
struct FilterKey(String);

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
/// Adjacent conditions that can share a scan. Keep their original operators
/// for individual scans if the combined query exceeds the memory budget.
pub(crate) struct ContainsStep<'a> {
    pub(crate) attribute: &'a str,
    conditions: &'a [(&'a Contains, &'a str, bool)],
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
        let slots = self
            .terms
            .max(1)
            .checked_next_power_of_two()
            .unwrap_or(u64::MAX);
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
        let started = Instant::now();
        let scan = Self::filter_scan(dataset, predicate)?;
        let mut plan = scan
            .create_plan()
            .await
            .map_err(|_| Self::scan_failed(&scan))?;
        if let Some((allowed, count)) = Self::exact_index_rows(dataset, &mut plan).await? {
            if !admitted.selects_all(&allowed) {
                return Err(AuthorizationUnavailable);
            }
            Self::mask_measured("filter", started, count);
            return Ok(allowed);
        }
        let (mut allowed, mut scanned) = (RowAddrTreeMap::new(), 0u64);
        let mut stream = execute_plan(plan, Default::default()).map_err(|_| StorageUnavailable)?;
        while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            let batch = ids(&batch)?.values();
            scanned += batch.len() as u64;
            crate::search::row_masks::admit_checked(&mut allowed, batch, admitted)?;
        }
        Self::mask_measured("filter", started, scanned);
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
            .map(|tree| filter_sql(tree, &self.manifest.settings.namespace.attributes))
            .transpose()?;
        if let Some(filter) = selection_filter(sql, present) {
            self.current.filter = Some(self.scan_filter(filter).await?);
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

    /// Reuse only a completed selection on the same publication and grant.
    /// The session's bounded, in-memory metadata cache holds only the digest
    /// and row addresses. Narrow, often unique filters would displace indexes.
    async fn broad_filter(
        &self,
        input: &Arc<RowAddrMask>,
        kind: &'static str,
        condition: impl Serialize,
        scan: impl Future<Output = Result<RowAddrMask>>,
    ) -> Result<Arc<RowAddrMask>> {
        // An intermediate selection is private to one request.
        if self.generation_state != crate::generation::GenerationState::WarmReady
            || !Arc::ptr_eq(input, self.rows.eligible())
        {
            return scan.await.map(Arc::new);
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
        let rows = Arc::new(scan.await?);
        if let (Some(matches), Some(total)) = (rows.max_len(), input.max_len())
            && matches > 0
            && matches >= total / 2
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
        Ok(rows)
    }

    /// Scans the admitted rows matching the SQL from [`selection_filter`].
    pub(crate) async fn scan_filter(&self, filter: String) -> Result<FilterSelection> {
        let predicate = format!("({}) AND ({filter})", self.admission_predicate()?);
        #[cfg(test)]
        self.test_hooks.filter_scan.wait_once().await;
        let admitted = self.rows.eligible();
        let eligible = self
            .broad_filter(admitted, "filter", &filter, async {
                Self::filter_rows(&self.dataset, &predicate, admitted)
                    .await
                    .map(RowAddrMask::from_allowed)
            })
            .await?;
        Ok(FilterSelection {
            predicate: filter,
            eligible,
            masked: false,
        })
    }
    /// Narrows the selection to the rows whose full-text attributes meet every
    /// `contains` condition and whose text holds the `phrase`. Each scan takes
    /// the selection so far as its row mask: the caller's admission and the
    /// filter bound it, and every row it returns is checked against it. No SQL
    /// describes the result, so the selection is marked `masked`.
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
        self.order_contains(&mut validated).await;
        {
            let mut steps = self.contains_steps(&validated);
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
                        .broad_filter(&selected, "contains", (step.attribute, text, all), async {
                            let scan = self.contains_query(step.attribute, text, all).await?;
                            Self::contains_rows(
                                &self.dataset,
                                scan,
                                &selected,
                                &self.namespace.budget,
                            )
                            .await
                        })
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
        self.current.filter = Some(FilterSelection {
            predicate: self
                .current
                .filter
                .as_ref()
                .map_or_else(|| "true".into(), |filter| filter.predicate.clone()),
            eligible: selected,
            masked: true,
        });
        Ok(())
    }
    /// Choose scan order after validation and before grouping adjacent conditions.
    pub(crate) async fn order_contains(&self, validated: &mut [(&Contains, &str, bool)]) {
        // A broad OR can materialize almost the whole index. Run a rarer
        // condition first on the same local scalar index. At most two terms
        // cost no more than the original multi-term OR on that input.
        if let [(left, any, false), (right, other, all)] = &*validated
            && left.attribute == right.attribute
            && self
                .broad_before_rare(&left.attribute, any, other, *all)
                .await
                .is_some()
        {
            validated.swap(0, 1);
        }
    }

    /// Return the estimated frequency of an uncached OR only if the
    /// second condition is selective enough to run first.
    pub(crate) async fn broad_before_rare(
        &self,
        attribute: &str,
        any: &str,
        other: &str,
        all: bool,
    ) -> Option<u64> {
        if self.generation_state != crate::generation::GenerationState::WarmReady
            || self.selected_rows().max_len() == Some(0)
            || !matches!(
                self.manifest.settings.namespace.attributes.get(attribute),
                Some(AttributeType::String)
            )
        {
            return None;
        }
        // A cached first condition needs no scan and can reduce the
        // memory claim for the second. Only broad_filter may use it.
        let key = self.filter_key(self.selected_rows(), "contains", (attribute, any, false));
        if self
            .dataset
            .session()
            .file_metadata_cache()
            .peek_resident_with_key(&key)
            .await
        {
            return None;
        }
        let (broad, rare) = self.match_frequencies(attribute, any, other, all).await?;
        // Counts include other subjects' rows. Only move a condition
        // that is sparse even relative to this request's input mask.
        let rows = self.selected_rows().max_len()?;
        (rare < broad && rare <= broad.min(rows).div_ceil(10)).then_some(broad)
    }
    /// Plan only the next run of adjacent scalar AND conditions. Preserve scan
    /// order and skip tokenization after an earlier condition empties the mask.
    /// Two array conditions can match different elements of the same row.
    pub(crate) fn contains_steps<'a>(
        &'a self,
        mut validated: &'a [(&'a Contains, &'a str, bool)],
    ) -> impl Iterator<Item = ContainsStep<'a>> + 'a {
        std::iter::from_fn(move || {
            let attribute = validated.first()?.0.attribute.as_str();
            let count = self.conjunction_len(attribute, validated).max(1);
            let (conditions, rest) = validated.split_at(count);
            validated = rest;
            Some(ContainsStep {
                attribute,
                conditions,
            })
        })
    }
    /// A space separates words for the simple and whitespace tokenizers.
    /// A single-token `any` is a conjunction too. An empty condition must
    /// still match nothing, even next to a real word.
    fn conjunction_len(&self, attribute: &str, conditions: &[(&Contains, &str, bool)]) -> usize {
        use fyrr_core::attributes::analyzer::Tokenizer;
        // A combined match can read the next posting list even when the
        // first has no visible rows. Only do that on a fully local mirror.
        if self.generation_state != crate::generation::GenerationState::WarmReady
            || conditions
                .get(1)
                .is_none_or(|(next, _, _)| next.attribute != attribute)
            || !matches!(
                self.manifest.settings.namespace.attributes.get(attribute),
                Some(AttributeType::String)
            )
        {
            return 0;
        }
        let analyzer = self.full_text_analyzer(attribute);
        if !matches!(
            analyzer.tokenizer,
            Tokenizer::Simple | Tokenizer::Whitespace
        ) {
            return 0;
        }
        let Ok(tokenizer) = self.generation.publication.tokenizers.get(analyzer) else {
            return 0;
        };
        let mut tokenizer = tokenizer.box_clone();
        conditions
            .iter()
            .take_while(|(condition, text, all)| {
                if condition.attribute != attribute {
                    return false;
                }
                let mut stream = tokenizer.token_stream_for_search(text);
                matches!(stream.try_next(), Ok(Some(_)))
                    && (*all || matches!(stream.try_next(), Ok(None)))
            })
            .count()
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
    /// The permission predicate, and the request's filter beside it.
    fn filtered_predicate(&self, filter: Option<&Filter>) -> Result<String> {
        let predicate = self.admission_predicate()?;
        let Some(filter) = filter else {
            return Ok(predicate);
        };
        let attributes = &self.manifest.settings.namespace.attributes;
        Ok(format!(
            "({predicate}) AND ({})",
            filter_sql(filter, attributes)?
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
            page.push(&batch)?;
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
        )
        .await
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
            let projection: BTreeSet<&str> = key.iter().chain(columns).copied().collect();
            #[cfg(test)]
            self.test_hooks.filter_scan.wait_once().await;
            let mut scan = self.dataset.scan();
            scan.project(&projection.into_iter().collect::<Vec<_>>())
                .map_err(|_| IncompatibleIndex)?;
            scan.filter(&predicate).map_err(|_| IncompatibleIndex)?;
            scan.limit(
                Some((self.config.reader.filter_count_max_rows + 1) as i64),
                None,
            )
            .map_err(|_| IncompatibleIndex)?;
            let mut stream = scan
                .try_into_stream()
                .await
                .map_err(|_| Self::scan_failed(&scan))?;
            let mut seen = Documents::default();
            let mut rows = Vec::new();
            let mut cost = 0;
            while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
                cost += batch.num_rows();
                if cost > self.config.reader.filter_count_max_rows {
                    return Err(ScanLimitExceeded);
                }
                if one_row {
                    rows.clear();
                    rows.extend(0..batch.num_rows());
                } else {
                    new_documents(&batch, &mut seen, &mut rows)?;
                }
                if !rows.is_empty() {
                    visit(&batch, &rows)?;
                }
            }
            telemetry.filter_rows_scanned = cost as u64;
            self.stage(&mut telemetry, "filter_counts", stage, counters);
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
        args.validate().map_err(|_| InvalidArgument)?;
        let mut counts: [BTreeMap<String, u64>; 3] = Default::default();
        let columns = ["project", "source_type", "author"];
        let metadata = self
            .scan_documents(None, &columns, |batch, rows| {
                for (map, column) in counts.iter_mut().zip(columns) {
                    let values = strings(batch, column)?;
                    for row in rows {
                        if values.is_null(*row) || map.len() > LIST_FILTERS_MAX_VALUES {
                            continue;
                        }
                        // A value counted before is not copied again.
                        let value = values.value(*row);
                        match map.get_mut(value) {
                            Some(count) => *count += 1,
                            None => {
                                map.insert(value.to_owned(), 1);
                            }
                        }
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
            metadata,
        })
    }
}

/// The documents a scan has visited, one allocation each: the bytes of their
/// `source_id`, prefixed by its length so that no two documents share a key,
/// and of their `root_id`.
#[derive(Default)]
struct Documents {
    seen: std::collections::HashSet<Box<[u8]>>,
    key: Vec<u8>,
}
impl Documents {
    /// Adds the document of `source` and `root`; whether it is new.
    fn insert(&mut self, source: &str, root: &str) -> bool {
        self.key.clear();
        self.key.extend_from_slice(&source.len().to_le_bytes());
        self.key.extend_from_slice(source.as_bytes());
        self.key.extend_from_slice(root.as_bytes());
        !self.seen.contains(self.key.as_slice()) && self.seen.insert(self.key.as_slice().into())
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
fn new_documents(batch: &RecordBatch, seen: &mut Documents, rows: &mut Vec<usize>) -> Result<()> {
    rows.clear();
    let (sources, roots) = (strings(batch, "source_id")?, strings(batch, "root_id")?);
    for row in 0..batch.num_rows() {
        let key = (sources.value(row), roots.value(row));
        if row > 0 && key == (sources.value(row - 1), roots.value(row - 1)) {
            continue;
        }
        if seen.insert(key.0, key.1) {
            rows.push(row);
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod scan_tests;
