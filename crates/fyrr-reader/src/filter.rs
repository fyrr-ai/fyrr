//! The pure compiler of a filter tree into the SQL of a scan.
use crate::error::*;
use fyrr_core::attributes::{AttributeSchema, AttributeType, parse_datetime, parse_uuid};
use fyrr_core::limits::mcp::{MAX_REGEX_BYTES, MAX_REGEX_PROGRAM_BYTES};
use fyrr_core::mcp::{Comparison, Filter, Op};
use fyrr_core::publication::{ContentManifest, EmptyMetadata};
use fyrr_storage::sql;
use serde_json::Value;

/// The scalar type of a built-in field or of an attribute the namespace
/// declares. An attribute name is a plain column name, and only a declared one
/// gets here.
pub(crate) fn field_type(field: &str, attributes: &AttributeSchema) -> Result<AttributeType> {
    match field {
        "source_id" | "root_id" | "source_type" | "project" | "author" => Ok(AttributeType::String),
        "updated_at" => Ok(AttributeType::Datetime),
        name => attributes.get(name).copied().ok_or(InvalidArgument),
    }
}

/// The type of a field that holds one ordered scalar: not the labels, an array
/// or a `bytes` attribute. `order_by` and `aggregate` take these only.
pub(crate) fn scalar_type(field: &str, attributes: &AttributeSchema) -> Result<AttributeType> {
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
    if kind == AttributeType::Datetime {
        // For a bound between stored microseconds, < t means <= floor(t)
        // and >= t means > floor(t). No rounding past year 9999.
        let (stamp, exact) = timestamp(value)?;
        let symbol = match (op, exact) {
            (Op::Lt, false) => "<=",
            (Op::Gte, false) => ">",
            _ => symbol,
        };
        return Ok(format!("{column} {symbol} {stamp}"));
    }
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

/// The stored microsecond literal and whether it represents the input exactly.
/// A bare timestamp literal is nanoseconds and overflows past the year 2262.
fn timestamp(value: &Value) -> Result<(String, bool)> {
    let time = value
        .as_str()
        .and_then(parse_datetime)
        .ok_or(InvalidArgument)?;
    Ok((
        format!("timestamp(6) '{}'", time.format("%Y-%m-%d %H:%M:%S%.6f")),
        time.timestamp_subsec_nanos().is_multiple_of(1_000),
    ))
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
        (AttributeType::Datetime, _) => timestamp(value).map(|(stamp, _)| stamp),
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
    compile(filter, attributes, None, false)
}

pub(crate) fn published_filter(filter: &Filter, manifest: &ContentManifest) -> Result<String> {
    compile(
        filter,
        &manifest.settings.namespace.attributes,
        manifest.stats.empty_metadata.as_ref(),
        false,
    )
}

fn compile(
    filter: &Filter,
    attributes: &AttributeSchema,
    empty: Option<&EmptyMetadata>,
    negated: bool,
) -> Result<String> {
    let joined = |nodes: &[Filter], keyword: &str| -> Result<String> {
        let parts = nodes
            .iter()
            .map(|node| compile(node, attributes, empty, negated).map(|sql| format!("({sql})")))
            .collect::<Result<Vec<_>>>()?;
        Ok(parts.join(keyword))
    };
    match filter {
        Filter::And { and } => joined(and, " AND "),
        Filter::Or { or } => joined(or, " OR "),
        Filter::Not { not } => Ok(format!(
            "NOT ({})",
            compile(not, attributes, empty, !negated)?
        )),
        Filter::Compare(comparison) => {
            let sql = comparison_sql(comparison, attributes)?;
            if !empty.is_some_and(|proof| proof.proves_empty(&comparison.field)) {
                return Ok(sql);
            }
            // Only TRUE selects a row. A null comparison is UNKNOWN even
            // under NOT, so replace it with FALSE in positive positions and
            // TRUE under an odd number of NOTs. Empty lists really fail IN.
            let matches = if comparison.field == "attributes" {
                false
            } else if comparison.value.is_null() {
                comparison.op == Op::Eq
            } else {
                negated
            };
            Ok(matches.to_string())
        }
    }
}
