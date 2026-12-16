//! The filter grammar of `filter` arguments.

use schemars::JsonSchema;
use std::fmt;

use serde::de::{DeserializeSeed, Error as _, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::bounded_text;
use crate::limits::mcp::*;

/// A filter tree: `and` and `or` of one or more filters, `not` of one, or a
/// comparison of a field with a value. At most [`MAX_FILTER_NODES`] nodes in
/// [`MAX_FILTER_DEPTH`] levels. It is read from the request in one pass that
/// stops at the first bound it exceeds.
// The doc above is the published schema's description.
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

// A refusal names the member a request failed at, and a filter's is the
// filter: it is read whole first, so that an error inside it names no deeper
// member. A body too large to hold as a tree reads its filters with
// `Filter::streamed`.
impl<'de> Deserialize<'de> for Filter {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::streamed(Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

impl Filter {
    /// The filter, read as the request streams by: the first bound it
    /// exceeds stops the reading, so no more of it is held than its bounds
    /// allow.
    pub fn streamed<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut nodes = MAX_FILTER_NODES;
        Node::<false> {
            nodes: &mut nodes,
            depth: MAX_FILTER_DEPTH,
        }
        .deserialize(deserializer)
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

impl<'de> Deserialize<'de> for WriteCondition {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let mut nodes = MAX_FILTER_NODES;
        Node::<true> {
            nodes: &mut nodes,
            depth: MAX_FILTER_DEPTH,
        }
        .deserialize(deserializer)
        .map(Self)
    }
}

impl WriteCondition {
    /// The filter the condition is for one row: each reference
    /// `{"row": "<attribute>"}` becomes what `value_of` gives for the
    /// attribute. `None` where it gives none, or where the filter that results
    /// is not within the bounds of one.
    pub fn bind<'a>(&self, mut value_of: impl FnMut(&str) -> Option<&'a Value>) -> Option<Filter> {
        fn bound<'a>(
            node: &Filter,
            value_of: &mut impl FnMut(&str) -> Option<&'a Value>,
        ) -> Option<Filter> {
            Some(match node {
                Filter::And { and } => Filter::And {
                    and: and
                        .iter()
                        .map(|node| bound(node, value_of))
                        .collect::<Option<_>>()?,
                },
                Filter::Or { or } => Filter::Or {
                    or: or
                        .iter()
                        .map(|node| bound(node, value_of))
                        .collect::<Option<_>>()?,
                },
                Filter::Not { not } => Filter::Not {
                    not: Box::new(bound(not, value_of)?),
                },
                // A row's attributes have not yet been checked. Read each
                // borrowed value within the same bounds as a literal.
                Filter::Compare(comparison) => Filter::Compare(Comparison {
                    field: comparison.field.clone(),
                    op: comparison.op,
                    value: match comparison.value.get("row") {
                        Some(name) => Operand {
                            row: false,
                            list: true,
                        }
                        .deserialize(value_of(name.as_str()?)?)
                        .ok()?,
                        None => comparison.value.clone(),
                    },
                }),
            })
        }
        Filter::streamed(serde_json::to_value(bound(&self.0, &mut value_of)?).ok()?).ok()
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

const SHAPE: &str = "filter node is not a group, a `not` or a field, an op and a value";
const OUT_OF_BOUNDS: &str = "filter comparison is out of bounds";

/// A node of a filter, read as the request streams by: it spends one of
/// `nodes` and one level of `depth` before it is read, and the first bound
/// it exceeds stops the reading, so no more of a filter is held than its
/// bounds allow: a text is measured before it is copied, and a list of
/// values ends at its bound before the next value is read. `ROW` lets a
/// comparison's value be a row reference. Its own errors quote no value;
/// serde's may.
struct Node<'a, const ROW: bool> {
    nodes: &'a mut usize,
    depth: usize,
}

impl<'de, const ROW: bool> DeserializeSeed<'de> for Node<'_, ROW> {
    type Value = Filter;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Filter, D::Error> {
        *self.nodes = self
            .nodes
            .checked_sub(1)
            .ok_or_else(|| D::Error::custom("filter has too many nodes"))?;
        let depth = self
            .depth
            .checked_sub(1)
            .ok_or_else(|| D::Error::custom("filter is nested too deeply"))?;
        deserializer.deserialize_map(Node::<ROW> {
            nodes: self.nodes,
            depth,
        })
    }
}

/// The members of a filter node.
#[derive(Deserialize)]
#[serde(field_identifier, rename_all = "snake_case")]
enum Key {
    And,
    Or,
    Not,
    Field,
    Op,
    Value,
}

impl<'de, const ROW: bool> Visitor<'de> for Node<'_, ROW> {
    type Value = Filter;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a filter node")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Filter, A::Error> {
        let Self { nodes, depth } = self;
        let (mut field, mut op, mut value) = (None, None, None);
        let mut first = true;
        while let Some(key) = map.next_key::<Key>()? {
            let group = match key {
                Key::And if first => Filter::And {
                    and: map.next_value_seed(Group::<ROW> { nodes, depth })?,
                },
                Key::Or if first => Filter::Or {
                    or: map.next_value_seed(Group::<ROW> { nodes, depth })?,
                },
                Key::Not if first => Filter::Not {
                    not: Box::new(map.next_value_seed(Node::<ROW> { nodes, depth })?),
                },
                Key::Field if field.is_none() => {
                    field = Some(map.next_value_seed(Name)?);
                    first = false;
                    continue;
                }
                Key::Op if op.is_none() => {
                    op = Some(map.next_value::<Op>()?);
                    first = false;
                    continue;
                }
                Key::Value if value.is_none() => {
                    value = Some(map.next_value_seed(Operand {
                        row: ROW,
                        list: true,
                    })?);
                    first = false;
                    continue;
                }
                _ => return Err(A::Error::custom(SHAPE)),
            };
            // A group or a `not` is the only member of its node.
            return match map.next_key::<Key>()? {
                None => Ok(group),
                Some(_) => Err(A::Error::custom(SHAPE)),
            };
        }
        match (field, op, value) {
            (Some(field), Some(op), Some(value)) => {
                Ok(Filter::Compare(Comparison { field, op, value }))
            }
            _ => Err(A::Error::custom(SHAPE)),
        }
    }
}

/// The filters of an `and` or an `or`: one or more.
struct Group<'a, const ROW: bool> {
    nodes: &'a mut usize,
    depth: usize,
}

impl<'de, const ROW: bool> DeserializeSeed<'de> for Group<'_, ROW> {
    type Value = Vec<Filter>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Vec<Filter>, D::Error> {
        deserializer.deserialize_seq(self)
    }
}

impl<'de, const ROW: bool> Visitor<'de> for Group<'_, ROW> {
    type Value = Vec<Filter>;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a list of filters")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Vec<Filter>, A::Error> {
        let mut filters = Vec::new();
        while let Some(filter) = seq.next_element_seed(Node::<ROW> {
            nodes: &mut *self.nodes,
            depth: self.depth,
        })? {
            filters.push(filter);
        }
        if filters.is_empty() {
            return Err(A::Error::custom("filter group is empty"));
        }
        Ok(filters)
    }
}

/// The value of a comparison: a scalar, a text of at most `MAX_VALUE_BYTES`
/// included; where `list`, 1 to [`MAX_FILTER_VALUES`] scalars; where `row`,
/// a reference `{"row": "<attribute>"}`. A list is read no further than its
/// bound.
#[derive(Clone, Copy)]
struct Operand {
    row: bool,
    list: bool,
}

impl<'de> DeserializeSeed<'de> for Operand {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        deserializer.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Operand {
    type Value = Value;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a filter value")
    }

    fn visit_bool<E>(self, value: bool) -> Result<Value, E> {
        Ok(Value::Bool(value))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    // As `serde_json::Value` reads a float: one it cannot hold is `null`.
    fn visit_f64<E>(self, value: f64) -> Result<Value, E> {
        Ok(Value::from(value))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Value, E> {
        if value.len() <= crate::limits::schema::MAX_VALUE_BYTES {
            Ok(Value::String(value.to_owned()))
        } else {
            Err(E::custom(OUT_OF_BOUNDS))
        }
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        if !self.list {
            return Err(A::Error::custom(OUT_OF_BOUNDS));
        }
        let scalar = Operand {
            row: false,
            list: false,
        };
        let mut values = Vec::new();
        while values.len() < MAX_FILTER_VALUES {
            let Some(value) = seq.next_element_seed(scalar)? else {
                break;
            };
            values.push(value);
        }
        if values.len() == MAX_FILTER_VALUES {
            // One more is refused before it is read.
            seq.next_element_seed(Refused)?;
        }
        if values.is_empty() {
            return Err(A::Error::custom(OUT_OF_BOUNDS));
        }
        Ok(Value::Array(values))
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        #[derive(Deserialize)]
        #[serde(field_identifier, rename_all = "snake_case")]
        enum Reference {
            Row,
        }
        let name = match map.next_key::<Reference>()? {
            Some(Reference::Row) if self.row => map.next_value_seed(Name)?,
            _ => return Err(A::Error::custom(OUT_OF_BOUNDS)),
        };
        if map.next_key::<Reference>()?.is_some() {
            return Err(A::Error::custom(OUT_OF_BOUNDS));
        }
        Ok(serde_json::json!({ "row": name }))
    }
}

/// A field or attribute name: a text of 1 to [`MAX_NAME_BYTES`] bytes,
/// measured before it is copied.
struct Name;

impl<'de> DeserializeSeed<'de> for Name {
    type Value = String;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<String, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for Name {
    type Value = String;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a name")
    }

    fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<String, E> {
        if bounded_text(value, MAX_NAME_BYTES) {
            Ok(value.to_owned())
        } else {
            Err(E::custom(OUT_OF_BOUNDS))
        }
    }
}

/// A value past a bound: refused before it is read.
struct Refused;

impl<'de> DeserializeSeed<'de> for Refused {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, _: D) -> Result<(), D::Error> {
        Err(D::Error::custom(OUT_OF_BOUNDS))
    }
}
