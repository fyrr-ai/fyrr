//! The `aggregate` arguments, their validation and the output.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Filter, Member, Refused, ResponseMetadata, bounded_text, check, check_deadline};
use crate::limits::mcp::*;

/// `aggregate` arguments, of the MCP tool and the JSON route alike.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AggregateInput {
    /// The aggregates to compute, in the order of every group's `values`.
    #[schemars(length(min = 1, max = MAX_AGGREGATIONS))]
    pub aggregations: Vec<Aggregation>,
    /// Scalar fields to group by; without any, the whole selection is one group.
    #[schemars(length(min = 1, max = MAX_GROUP_BY_FIELDS), inner(length(min = 1, max = MAX_NAME_BYTES)))]
    pub group_by: Option<Vec<String>>,
    /// The documents to aggregate, as in `search`.
    pub filter: Option<Filter>,
    /// Deadline in milliseconds; default 10000.
    #[schemars(range(min = 1, max = MAX_DEADLINE_MS))]
    pub deadline_ms: Option<u32>,
}

/// One aggregate: `count` takes an optional field, the others need one.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Aggregation {
    pub op: AggregateOp,
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub field: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AggregateOp {
    Count,
    Sum,
    Avg,
    Min,
    Max,
}

/// The `aggregate` result: groups in key order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AggregateOutput {
    pub groups: Vec<AggregateGroup>,
    pub metadata: ResponseMetadata,
}

/// One group: its values of the `group_by` fields and its aggregates, both in
/// request order. A `null` aggregate is one over no value.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AggregateGroup {
    pub key: Vec<Value>,
    pub values: Vec<Value>,
}

impl AggregateInput {
    pub fn validate(&self) -> Result<(), Refused> {
        check(
            (1..=MAX_AGGREGATIONS).contains(&self.aggregations.len()),
            || Member::named("aggregations"),
        )?;
        if let Some(group_by) = &self.group_by {
            check((1..=MAX_GROUP_BY_FIELDS).contains(&group_by.len()), || {
                Member::named("group_by")
            })?;
            for (at, field) in group_by.iter().enumerate() {
                check(bounded_text(field, MAX_NAME_BYTES), || {
                    Member::named("group_by").at(at)
                })?;
            }
        }
        for (at, aggregation) in self.aggregations.iter().enumerate() {
            let valid = match &aggregation.field {
                Some(field) => bounded_text(field, MAX_NAME_BYTES),
                None => aggregation.op == AggregateOp::Count,
            };
            check(valid, || Member::named("aggregations").at(at).then("field"))?;
        }
        check_deadline(self.deadline_ms)
    }
}
