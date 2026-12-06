use super::*;
use crate::search::FilterSelection;
use chrono::{DateTime, Utc};
use fyrr_core::attributes::{AttributeSchema, AttributeType, parse_uuid};
use fyrr_core::limits::mcp::{MAX_REGEX_BYTES, MAX_REGEX_PROGRAM_BYTES};
use lance_index::scalar::{
    FullTextSearchQuery,
    inverted::query::{FtsQuery, MatchQuery, Operator, PhraseQuery},
};
use serde_json::Value;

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
            let time = DateTime::parse_from_rfc3339(text).map_err(|_| InvalidArgument)?;
            Ok(format!(
                // Microseconds, as stored: a bare literal is nanoseconds and
                // overflows past the year 2262.
                "timestamp(6) '{}'",
                time.with_timezone(&Utc).format("%Y-%m-%d %H:%M:%S%.6f")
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
    /// The documents of the segments that hold one of the query's terms, the
    /// sum of the terms' posting lists: no more can match, whatever the
    /// operator, a phrase or the deletions since. None when not known.
    pub(crate) documents: Option<u64>,
    /// Whether a row can match once per element of an array.
    pub(crate) array: bool,
    /// The terms of the query, each repeat counted.
    pub(crate) terms: u64,
    /// The positions one term can have in one row, for a phrase; else 0.
    pub(crate) positions: u64,
}
impl ContainsScan {
    /// What the scan with a limit of `bound` matches may hold. A selected row
    /// matches a string or a phrase once, so a scan of them holds at most the
    /// bound, one more than the selection; an array's elements can match more,
    /// up to the bound in each partition and the documents of each segment.
    pub(crate) fn claim(&self, bound: u64) -> u64 {
        let mut indexed = self
            .segments
            .iter()
            .map(|&(partitions, documents)| partitions.saturating_mul(bound).min(documents))
            .fold(0u64, u64::saturating_add);
        if let Some(documents) = self.documents {
            indexed = indexed.min(documents);
        }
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
        let (mut allowed, mut scanned) = (RowAddrTreeMap::new(), 0u64);
        let mut stream = scan
            .try_into_stream()
            .await
            .map_err(|_| StorageUnavailable)?;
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
        match selection_filter(sql, present) {
            Some(filter) => self.apply_filter_sql(filter).await,
            None => Ok(()),
        }
    }
    /// Narrows the selection to the admitted rows that `filter`, the SQL of a
    /// filter tree and of a present vector ([`selection_filter`]), selects.
    pub(crate) async fn apply_filter_sql(&mut self, filter: String) -> Result<()> {
        let predicate = format!("({}) AND ({filter})", self.admission_predicate()?);
        #[cfg(test)]
        self.test_hooks.filter_scan.wait_once().await;
        let allowed =
            Self::filter_rows(&self.dataset, &predicate, &self.admission.eligible).await?;
        self.filter_selection = Some(FilterSelection {
            predicate: filter,
            eligible: RowAddrMask::from_allowed(allowed),
            masked: false,
        });
        Ok(())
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
        let mut queries = Vec::new();
        for condition in contains.unwrap_or_default() {
            queries.push(self.contains_query(condition).await?);
        }
        if let Some(phrase) = phrase {
            queries.push(self.phrase_query(phrase).await?);
        }
        if queries.is_empty() {
            return Ok(());
        }
        let mut selected = self.selected_rows().clone();
        for scan in queries {
            selected =
                Self::contains_rows(&self.dataset, scan, &selected, &self.preparation_budget)
                    .await?;
        }
        self.filter_selection = Some(FilterSelection {
            predicate: self
                .filter_selection
                .as_ref()
                .map_or_else(|| "true".into(), |filter| filter.predicate.clone()),
            eligible: selected,
            masked: true,
        });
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
        let mut bound = rows.saturating_add(1);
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
            if matches < bound {
                Self::mask_measured("contains", started, scanned);
                return Ok(RowAddrMask::from_allowed(allowed));
            }
            bound = bound.saturating_mul(4);
        }
    }
    /// The partitions and documents of each segment of the full-text index
    /// `name` of `column`, and the rows no segment covers.
    pub(crate) async fn index_segments(
        dataset: &lance::Dataset,
        indexes: &[lance_table::format::IndexMetadata],
        name: &str,
        column: &str,
    ) -> Result<(Vec<(u64, u64)>, u64)> {
        use lance::index::DatasetIndexInternalExt;
        use lance_index::metrics::NoOpMetricsCollector;
        use lance_index::scalar::inverted::InvertedIndex;
        let segments: Vec<_> = indexes.iter().filter(|i| i.name == name).collect();
        let mut out = Vec::with_capacity(segments.len());
        for segment in &segments {
            let index = dataset
                .open_generic_index(column, &segment.uuid, &NoOpMetricsCollector)
                .await
                .map_err(|_| IncompatibleIndex)?;
            let inverted = index
                .as_any()
                .downcast_ref::<InvertedIndex>()
                .ok_or(IncompatibleIndex)?;
            let documents = index
                .statistics()
                .ok()
                .and_then(|statistics| statistics["num_docs"].as_u64())
                .ok_or(IncompatibleIndex)?;
            out.push((inverted.partition_count() as u64, documents));
        }
        let covered = |fragment: u64| {
            u32::try_from(fragment).is_ok_and(|id| {
                segments.iter().any(|segment| {
                    segment
                        .fragment_bitmap
                        .as_ref()
                        .is_some_and(|bitmap| bitmap.contains(id))
                })
            })
        };
        let unindexed = dataset
            .manifest()
            .fragments
            .iter()
            .filter(|fragment| !covered(fragment.id))
            .map(|fragment| fragment.physical_rows.unwrap_or(0) as u64)
            .fold(0u64, u64::saturating_add);
        Ok((out, unindexed))
    }
    /// The documents of the full-text index `name` of `column` that hold one of
    /// the terms the index's own tokenizer cuts `text` into, as Lance looks them
    /// up: the sum of their posting lists over every segment. None when there
    /// is no segment, no term, or the lengths are not read.
    pub(crate) async fn term_documents(
        dataset: &lance::Dataset,
        indexes: &[lance_table::format::IndexMetadata],
        name: &str,
        column: &str,
        text: &str,
    ) -> Option<u64> {
        use lance::index::DatasetIndexInternalExt;
        use lance_index::metrics::NoOpMetricsCollector;
        use lance_index::scalar::inverted::{
            InvertedIndex, prepare_bm25_query,
            query::{FtsSearchParams, Tokens},
            tokenizer::document_tokenizer::DocType,
        };
        let mut segments = Vec::new();
        for segment in indexes.iter().filter(|i| i.name == name) {
            let index = dataset
                .open_generic_index(column, &segment.uuid, &NoOpMetricsCollector)
                .await
                .ok()?;
            let inverted = index.as_any().downcast_ref::<InvertedIndex>()?;
            segments.push(std::sync::Arc::new(inverted.clone()));
        }
        let mut tokenizer = segments.first()?.tokenizer();
        let mut terms = Vec::new();
        let mut stream = tokenizer.token_stream_for_search(text);
        while let Some(token) = stream.try_next().ok()? {
            terms.push(token.text.clone());
        }
        drop(stream);
        terms.sort_unstable();
        terms.dedup();
        if terms.is_empty() {
            return None;
        }
        let prepared = prepare_bm25_query(
            &segments,
            Tokens::new(terms, DocType::Text),
            &FtsSearchParams::new(),
            None,
            None,
        )
        .await
        .ok()?;
        let documents = prepared.scorer().token_docs.values();
        Some(
            documents
                .map(|&count| count as u64)
                .fold(0, u64::saturating_add),
        )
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
        let (segments, unindexed) =
            Self::index_segments(&self.dataset, &self.indexes, index, column).await?;
        let documents =
            Self::term_documents(&self.dataset, &self.indexes, index, column, text).await;
        let positions = if matches!(query, FtsQuery::Phrase(_)) {
            // A row is one unit of text; a term and a separator take two bytes.
            u64::from(self.manifest.chunk_profile.max_unit_bytes).div_ceil(2)
        } else {
            0
        };
        let tokenizer = self
            .tokenizers
            .get(analyzer)
            .map_err(|_| IncompatibleIndex)?;
        Ok(ContainsScan {
            query,
            segments,
            unindexed,
            documents,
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
    /// positions the namespace may not store.
    async fn phrase_query(&self, phrase: &Phrase) -> Result<ContainsScan> {
        let settings = &self.manifest.settings.namespace;
        if !settings.fts_positions {
            return Err(InvalidArgument);
        }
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
    /// The full-text query of one condition: a match query on the attribute's
    /// index, joined by AND or OR.
    async fn contains_query(&self, condition: &Contains) -> Result<ContainsScan> {
        self.check_full_text(&condition.attribute)?;
        let (text, all) = condition.text().ok_or(InvalidArgument)?;
        let query = FtsQuery::Match(
            MatchQuery::new(text.into())
                .with_column(Some(condition.attribute.clone()))
                .with_operator(if all { Operator::And } else { Operator::Or }),
        );
        let settings = &self.manifest.settings.namespace;
        // The writer builds an attribute's index with its own analyzer, or
        // with the namespace's.
        let analyzer = settings
            .attribute_indexes
            .get(&condition.attribute)
            .and_then(|index| index.analyzer.as_ref())
            .unwrap_or(&settings.analyzer);
        let array = matches!(
            settings.attributes.get(&condition.attribute),
            Some(AttributeType::Array(_))
        );
        self.contains_scan(
            query,
            (
                &fyrr_core::attributes::attribute_index_name(
                    &condition.attribute,
                    fyrr_core::attributes::IndexOption::FullText,
                ),
                &condition.attribute,
            ),
            analyzer,
            text,
            array,
        )
        .await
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
        args: &SearchInput,
        telemetry: Telemetry,
    ) -> Result<SearchOutput> {
        // No row mask: Lance selects the rows from the scalar indexes of the
        // predicate, which alone bounds them.
        let predicate = self.filtered_predicate(args.filter_tree().as_ref())?;
        let mut scan = self.dataset.scan();
        scan.project(&["source_id", "root_id", "record_id"])
            .map_err(|_| IncompatibleIndex)?;
        scan.filter(&predicate)
            .map_err(|_| IncompatibleIndex)?
            .with_row_id();
        // `order_by` names scalar fields only: the labels, an array attribute
        // and a `bytes` attribute are not orderable here. The document key
        // makes the order total.
        let mut order = match &args.order_by {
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
        scan.order_by(Some(order)).map_err(|_| IncompatibleIndex)?;
        let mut stream = scan
            .try_into_stream()
            .await
            .map_err(|_| StorageUnavailable)?;
        let mut selected = Vec::new();
        let mut roots = BTreeSet::new();
        let limit = args.effective_limit() as usize;
        let offset = args.offset.unwrap_or(0) as usize;
        'scan: while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
            for row in 0..batch.num_rows() {
                let source = strings(&batch, "source_id")?.value(row);
                let root = strings(&batch, "root_id")?.value(row);
                // The offset counts documents, not rows: a connector document
                // has several records, so Lance's own offset would skip rows.
                if !roots.insert((source.to_owned(), root.to_owned())) || roots.len() <= offset {
                    continue;
                }
                selected.push(Candidate {
                    row_id: ids(&batch)?.value(row),
                    source: source.into(),
                    root: root.into(),
                    record: strings(&batch, "record_id")?.value(row).into(),
                    score: 0.0,
                    lexical: None,
                    distance: None,
                });
                if selected.len() == limit {
                    break 'scan;
                }
            }
        }
        self.admit_page(selected.iter().map(|row| row.row_id).collect());
        self.hydrate_selected(
            selected
                .into_iter()
                .enumerate()
                .map(|(rank, candidate)| crate::search::SelectedHit {
                    candidate,
                    query: "",
                    query_index: None,
                    output: if rank < args.text_hits.unwrap_or(args.effective_limit()) as usize {
                        args.output.unwrap_or(OutputMode::Excerpt)
                    } else {
                        OutputMode::Metadata
                    },
                    excerpt_chars: args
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
    /// of a document, which hold `columns`. A document has several rows; the
    /// document key is `source_id` and `root_id`. Counts are of documents, and the scan stops at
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
            let projection: BTreeSet<&str> = ["source_id", "root_id"]
                .into_iter()
                .chain(columns.iter().copied())
                .collect();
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
                .map_err(|_| StorageUnavailable)?;
            let mut seen = Documents::default();
            let mut rows = Vec::new();
            let mut cost = 0;
            while let Some(batch) = stream.try_next().await.map_err(|_| StorageUnavailable)? {
                cost += batch.num_rows();
                if cost > self.config.reader.filter_count_max_rows {
                    return Err(ScanLimitExceeded);
                }
                new_documents(&batch, &mut seen, &mut rows)?;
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
