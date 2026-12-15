//! The filter grammar of `filter` arguments.

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::bounded_text;
use crate::limits::mcp::*;

/// A filter tree: `and` and `or` of one or more filters, `not` of one, or a
/// comparison of a field with a value. At most [`MAX_FILTER_NODES`] nodes in
/// [`MAX_FILTER_DEPTH`] levels. It is read from the request in one pass that
/// stops at the first bound it exceeds.
// The doc above is the published schema's description. The pass walks a
// `Value`: the filter's JSON is read whole before it.
#[derive(Debug, Clone, PartialEq, Serialize, JsonSchema)]
#[serde(untagged, deny_unknown_fields)]
pub enum Filter {
    And {
        #[schemars(length(min = 1))]
        and: Vec<Filter>,
    },
    Or {
        #[schemars(length(min = 1))]
        or: Vec<Filter>,
    },
    Not {
        not: Box<Filter>,
    },
    Compare(Comparison),
}

/// A field compared with a value; `in` and `not_in` take an array of values.
/// The reader checks the field and the value against the namespace's schema.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Comparison {
    #[schemars(length(min = 1, max = MAX_NAME_BYTES), extend("x-maxUtf8Bytes" = MAX_NAME_BYTES))]
    pub field: String,
    pub op: Op,
    pub value: Value,
}

/// How a field is compared with a value. `starts_with`, `matches` and their
/// negations test the text of a `string`; `contains` and `not_contains` test
/// the text of a `string` or one element of an array. The last three test the
/// elements of an array attribute and apply to nothing else.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Eq,
    Ne,
    In,
    NotIn,
    Lt,
    Lte,
    Gt,
    Gte,
    Contains,
    NotContains,
    StartsWith,
    NotStartsWith,
    Matches,
    NotMatches,
    ContainsAny,
    ContainsAll,
    ContainsNone,
}

impl<'de> Deserialize<'de> for Filter {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut nodes = MAX_FILTER_NODES;
        Self::parse::<false>(
            Value::deserialize(deserializer)?,
            &mut nodes,
            MAX_FILTER_DEPTH,
        )
        .map_err(serde::de::Error::custom)
    }
}

/// The condition of a write as the request gives it: within the bounds of a
/// [`Filter`], but a comparison's value may be `{"row": "<attribute>"}`, which
/// the writer binds to the incoming row. Its tree is not exposed, so that an
/// unbound reference is not passed on as a filter.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct WriteCondition(Filter);

/// A filter is a condition as it is.
impl From<Filter> for WriteCondition {
    fn from(filter: Filter) -> Self {
        Self(filter)
    }
}

impl TryFrom<Value> for WriteCondition {
    type Error = &'static str;

    fn try_from(value: Value) -> Result<Self, Self::Error> {
        let mut nodes = MAX_FILTER_NODES;
        Filter::parse::<true>(value, &mut nodes, MAX_FILTER_DEPTH).map(Self)
    }
}

impl<'de> Deserialize<'de> for WriteCondition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::try_from(Value::deserialize(deserializer)?).map_err(serde::de::Error::custom)
    }
}

/// The filters of a search joined into one tree. Each was bounded where the
/// request was read; the whole is not held to those bounds, so it is no
/// [`Filter`] to store or send.
#[derive(Debug, PartialEq)]
pub struct ComposedFilter(pub(super) Filter);

impl ComposedFilter {
    /// The tree, to compile.
    pub fn tree(&self) -> &Filter {
        &self.0
    }
}

impl Filter {
    fn parse_group<const ROW: bool>(
        items: Value,
        nodes: &mut usize,
        depth: usize,
    ) -> Result<Vec<Filter>, &'static str> {
        let Value::Array(items) = items else {
            return Err("filter group is not an array");
        };
        if items.is_empty() {
            return Err("filter group is empty");
        }
        items
            .into_iter()
            .map(|item| Self::parse::<ROW>(item, nodes, depth))
            .collect()
    }

    /// Takes the request's JSON apart without copying it: every node spends one
    /// of `nodes` and one level of `depth`. Never reports a value.
    fn parse<const ROW: bool>(
        value: Value,
        nodes: &mut usize,
        depth: usize,
    ) -> Result<Self, &'static str> {
        *nodes = nodes.checked_sub(1).ok_or("filter has too many nodes")?;
        let depth = depth.checked_sub(1).ok_or("filter is nested too deeply")?;
        let Value::Object(mut object) = value else {
            return Err("filter node is not an object");
        };
        if object.len() == 1 {
            if let Some(items) = object.remove("and") {
                return Ok(Self::And {
                    and: Self::parse_group::<ROW>(items, nodes, depth)?,
                });
            }
            if let Some(items) = object.remove("or") {
                return Ok(Self::Or {
                    or: Self::parse_group::<ROW>(items, nodes, depth)?,
                });
            }
            if let Some(inner) = object.remove("not") {
                return Ok(Self::Not {
                    not: Box::new(Self::parse::<ROW>(inner, nodes, depth)?),
                });
            }
        }
        let comparison: Comparison = serde_json::from_value(Value::Object(object))
            .map_err(|_| "filter comparison is not a field, an op and a value")?;
        let scalar = |value: &Value| match value {
            Value::String(text) => text.len() <= crate::limits::schema::MAX_VALUE_BYTES,
            Value::Null | Value::Bool(_) | Value::Number(_) => true,
            _ => false,
        };
        let value_fits = match &comparison.value {
            Value::Array(values) => {
                (1..=MAX_FILTER_VALUES).contains(&values.len()) && values.iter().all(scalar)
            }
            Value::Object(reference) if ROW => {
                reference.len() == 1
                    && reference
                        .get("row")
                        .and_then(Value::as_str)
                        .is_some_and(|name| bounded_text(name, MAX_NAME_BYTES))
            }
            value => scalar(value),
        };
        if bounded_text(&comparison.field, MAX_NAME_BYTES) && value_fits {
            Ok(Self::Compare(comparison))
        } else {
            Err("filter comparison is out of bounds")
        }
    }
}
