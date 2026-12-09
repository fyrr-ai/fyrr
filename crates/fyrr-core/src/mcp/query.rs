//! The query members only the HTTP route takes: return fields, boosts,
//! value caps, sub-queries and fusion.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{Filter, McpTime, bounded_text, dense_key, valid_dense_key, valid_query_text};
use crate::limits::mcp::*;
use crate::units::ConfigDuration;

/// The members of the JSON `query` request that are no `search` tool arguments,
/// declared once: the schema of the route flattens them next to `SearchInput`, and
/// the route splits them off the body with [`QueryMembers::split`].
#[derive(Debug, Clone, Default, PartialEq, Deserialize, JsonSchema)]
pub struct QueryMembers {
    /// What a hit returns besides its document fields.
    pub fields: Option<ReturnFields>,
    /// With `queries`: one ranking of all sub-queries instead of their round-robin merge.
    pub fusion: Option<Fusion>,
    /// Switches the configured reranker off, or names what it scores; with a listing only `"enabled": false`.
    pub rerank: Option<RerankChoice>,
    /// 1-16 searches of their own, each with its filter, ranking and limit, instead of `query`, `queries` and `vector`.
    #[schemars(length(min = 1, max = MAX_QUERIES))]
    pub sub_queries: Option<Vec<SubQuery>>,
    /// With `query`: `all` ranks only the documents that hold every term; default `any`.
    pub query_match: Option<TermMatch>,
    /// With `query` or `queries`: the edits of a character (insert, delete, substitute) a term of the text ranking may differ by from a word of a document; default 0. `auto` is 0 up to 2 characters of the term, 1 up to 5, 2 above. The first character is always exact. Not with `query_match` `all`, also not `0`.
    pub query_fuzziness: Option<Fuzziness>,
    /// With `query` or `queries`: 1-8 attributes with a full-text index that the text ranking scores, each with a weight; default `searchable_text`. A string array attribute stands alone.
    #[schemars(length(min = 1, max = MAX_QUERY_ATTRIBUTES))]
    pub query_attributes: Option<Vec<QueryAttribute>>,
    /// Conditions on full-text attributes, each also required of a hit, like `filter`. Not with a listing.
    #[schemars(length(min = 1, max = MAX_CONTAINS))]
    pub contains: Option<Vec<Contains>>,
    /// 1-8 terms added to the relevance score of a text or vector ranking: a weight times a function of an attribute. Not with a listing, `sub_queries` or `fusion`.
    #[schemars(length(min = 1, max = MAX_BOOSTS))]
    pub boosts: Option<Vec<Boost>>,
    /// `false` returns every matching record, not the best one of each document; default `true`. Not with a listing, `queries` or `sub_queries`.
    pub group_documents: Option<bool>,
    /// 1-4 caps of at most `max` hits per value of an attribute; the total `limit` still applies. Not with a listing, `queries` or `sub_queries`.
    #[schemars(length(min = 1, max = MAX_CAPS))]
    pub caps: Option<Vec<ValueCap>>,
}

impl QueryMembers {
    /// Splits the members off the arguments of a JSON `query` request: the members,
    /// and the arguments of the `search` tool that are left. `None` when a member does
    /// not decode.
    pub fn split(arguments: serde_json::Value) -> Option<(Self, serde_json::Value)> {
        #[derive(Deserialize)]
        struct Split {
            #[serde(flatten)]
            members: QueryMembers,
            #[serde(flatten)]
            rest: serde_json::Map<String, serde_json::Value>,
        }
        let split: Split = serde_json::from_value(arguments).ok()?;
        Some((split.members, serde_json::Value::Object(split.rest)))
    }
}

/// The `query_match` member of a JSON `query` request: whether a document
/// needs every term of the text query or any one of them. Default `any`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TermMatch {
    All,
    Any,
}

/// The `query_fuzziness` member of a JSON `query` request: how many edits of a
/// character a term of the text query may differ by from a word of a document.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(untagged)]
pub enum Fuzziness {
    Edits(#[schemars(range(max = MAX_FUZZINESS))] u32),
    Auto(AutoFuzziness),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AutoFuzziness {
    Auto,
}

impl Fuzziness {
    pub(super) fn is_valid(self) -> bool {
        matches!(self, Self::Edits(0..=MAX_FUZZINESS) | Self::Auto(_))
    }
}

/// One condition of the `contains` member of a JSON `query` request, on the
/// full-text index of a string or string array attribute. Exactly one of `all`
/// and `any`, not blank.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(extend("oneOf" = [
    {"required": ["all"], "properties": {"all": {"type": "string"}}},
    {"required": ["any"], "properties": {"any": {"type": "string"}}},
]))]
pub struct Contains {
    /// A string or string array attribute with a full-text index.
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub attribute: String,
    /// The value, or one element of an array, holds every token of this text, 1-4096 UTF-8 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub all: Option<String>,
    /// The value, or one element of an array, holds at least one token of this text, 1-4096 UTF-8 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub any: Option<String>,
}

/// The `phrase` argument of `search` and the JSON `query` request: a condition on the text of the
/// document, also required of a hit, like `filter`. The tokens of `text`, as the
/// full-text analyzer cuts them, occur in the document in this order. Needs a
/// namespace with `fts_positions`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Phrase {
    /// 1-4096 UTF-8 bytes.
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub text: String,
    /// Tokens allowed between two tokens of the phrase; only 0 (adjacent) until a newer Lance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0, max = MAX_PHRASE_SLOP))]
    pub slop: Option<u32>,
}

impl Phrase {
    pub fn slop(&self) -> u32 {
        self.slop.unwrap_or(0)
    }
    pub(super) fn is_valid(&self) -> bool {
        valid_query_text(&self.text) && (0..=MAX_PHRASE_SLOP).contains(&self.slop())
    }
}

/// One member of the `query_attributes` member of a JSON `query` request: an
/// attribute with a full-text index that the text ranking scores, and how much
/// its score counts. A document scores the sum of the weighted scores of the
/// attributes it matches.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryAttribute {
    /// `searchable_text`, the text of the document, or a `string` or string
    /// array attribute with a full-text index.
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub attribute: String,
    /// 0.000001 to 100; default 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = MIN_QUERY_ATTRIBUTE_WEIGHT, max = MAX_QUERY_ATTRIBUTE_WEIGHT))]
    pub weight: Option<f64>,
}

impl QueryAttribute {
    pub fn weight(&self) -> f64 {
        self.weight.unwrap_or(1.0)
    }
    pub(super) fn is_valid(&self) -> bool {
        bounded_text(&self.attribute, MAX_NAME_BYTES)
            && (MIN_QUERY_ATTRIBUTE_WEIGHT..=f64::from(MAX_QUERY_ATTRIBUTE_WEIGHT))
                .contains(&self.weight())
    }
}

impl Contains {
    /// The text and whether it must hold all of its tokens.
    pub fn text(&self) -> Option<(&str, bool)> {
        match (&self.all, &self.any) {
            (Some(text), None) => Some((text, true)),
            (None, Some(text)) => Some((text, false)),
            _ => None,
        }
    }
    pub(super) fn is_valid(&self) -> bool {
        bounded_text(&self.attribute, MAX_NAME_BYTES)
            && self.text().is_some_and(|(text, _)| valid_query_text(text))
    }
}

/// One term of the `boosts` member of a JSON `query` request: a weight times a
/// function of an attribute of the document, added to its relevance score. The
/// score of a text, vector or fused ranking lies between 0 and 1, and each
/// function lies between 0 and 1 too, so a weight is the most a term can add.
/// A document without a value of the attribute gets 0 from the term.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(tag = "function", rename_all = "snake_case", deny_unknown_fields)]
pub enum Boost {
    /// `weight * x / (x + midpoint)` for a numeric attribute `x`: half the
    /// weight at the midpoint, the whole of it as `x` grows. A negative `x`
    /// counts as 0.
    Attribute {
        /// An `int`, `uint` or `float` attribute.
        #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
        attribute: String,
        /// 0 to 1000000.
        #[schemars(range(min = 0, max = MAX_BOOST_WEIGHT))]
        weight: f64,
        /// Greater than 0, the value of `x` that earns half the weight.
        midpoint: f64,
    },
    /// `weight * midpoint / (midpoint + d)`, where `d` is the distance of a
    /// `datetime` attribute from `origin`, before or after it: the whole
    /// weight at the origin, half of it a midpoint away. The reader has no
    /// clock, so the request names the origin, usually the time it is sent.
    Recency {
        /// A `datetime` attribute, or `updated_at`.
        #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
        attribute: String,
        /// 0 to 1000000.
        #[schemars(range(min = 0, max = MAX_BOOST_WEIGHT))]
        weight: f64,
        /// Greater than 0: an integer followed by ms, s, m, h or d.
        midpoint: ConfigDuration,
        /// RFC 3339.
        origin: McpTime,
    },
}

impl Boost {
    pub fn attribute(&self) -> &str {
        match self {
            Self::Attribute { attribute, .. } | Self::Recency { attribute, .. } => attribute,
        }
    }
    pub fn weight(&self) -> f64 {
        match self {
            Self::Attribute { weight, .. } | Self::Recency { weight, .. } => *weight,
        }
    }
    pub(super) fn is_valid(&self) -> bool {
        let positive_midpoint = match self {
            Self::Attribute { midpoint, .. } => midpoint.is_finite() && *midpoint > 0.0,
            Self::Recency { midpoint, .. } => midpoint.as_millis() > 0,
        };
        bounded_text(self.attribute(), MAX_NAME_BYTES)
            && (0.0..=f64::from(MAX_BOOST_WEIGHT)).contains(&self.weight())
            && positive_midpoint
    }
}

/// One member of the `caps` member of a JSON `query` request: at most `max`
/// hits for each value of `attribute`. A hit that has no value of it is not
/// capped.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ValueCap {
    /// `author`, `project`, `source_type` or a declared `string` attribute.
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub attribute: String,
    /// 1 to 75.
    #[schemars(range(min = 1, max = MAX_SEARCH_LIMIT))]
    pub max: u32,
}

/// One member of `sub_queries` in a JSON `query` request: a search of its own
/// by text, by vector, or by both as in the `search` tool, with its own
/// filter and limit. The filter arguments and `filter` of the request apply to
/// every sub-query as well.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SubQuery {
    /// Query text, 1-4096 UTF-8 bytes.
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub query: Option<String>,
    /// Query vector of the namespace's dimensions, instead of an embedding of query.
    pub vector: Option<Vec<f32>>,
    /// Query vectors of a multi-vector `vector_attribute`, searched as one query. Not with vector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_QUERY_VECTORS))]
    pub vectors: Option<Vec<Vec<f32>>>,
    /// Named vector attribute this sub-query searches; default the built-in `vector`. Text needs an attribute with `from`, else send `vector`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub vector_attribute: Option<String>,
    /// Filter tree of this sub-query, joined by `and` with the request's filters.
    pub filter: Option<Filter>,
    /// Hits of this sub-query. Without `fusion` the limits add up to at most the namespace's `max_documents`.
    #[schemars(range(min = 1, max = MAX_SEARCH_LIMIT))]
    pub limit: u32,
}

/// The `fusion` member of a JSON `query` request with `queries` or
/// `sub_queries`: one ranking of the documents of all sub-queries, in place of
/// their round-robin merge or their answers one after the other.
/// A document scores the sum of `weight / (rank_constant + rank)` over the
/// sub-queries that return it, rank counted from 1.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Fusion {
    pub method: FusionMethod,
    /// Default 60.
    #[schemars(range(min = 1))]
    pub rank_constant: Option<u32>,
    /// One weight per sub-query, in request order; default 1 each.
    pub weights: Option<Vec<f64>>,
}

/// How sub-queries are fused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FusionMethod {
    /// Reciprocal rank fusion.
    Rrf,
}

/// The `rerank` member of a JSON `query` request: it applies to the namespace's
/// configured reranker, within that reranker's candidate count, deadline and
/// spend limit. A namespace without a reranker refuses it.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RerankChoice {
    /// `false` skips the reranker for this request; default `true`.
    pub enabled: Option<bool>,
    /// The attribute whose value is scored: a string attribute, or the text
    /// attribute of the namespace. Default the text of the record.
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub attribute: Option<String>,
    /// The text candidates are scored against, 1-4096 UTF-8 bytes. Default the
    /// text of each sub-query; with it a search by vector alone is reranked too.
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub query: Option<String>,
}

impl Fusion {
    pub(super) fn valid_for(&self, lists: usize) -> bool {
        self.rank_constant() != 0
            && self.weights.as_ref().is_none_or(|weights| {
                weights.len() == lists
                    && weights
                        .iter()
                        .all(|w| (0.0..=MAX_FUSION_WEIGHT).contains(w))
            })
    }

    pub fn rank_constant(&self) -> u32 {
        self.rank_constant.unwrap_or(DEFAULT_RANK_CONSTANT)
    }
    /// The weight of sub-query `index`.
    pub fn weight(&self, index: usize) -> f64 {
        self.weights.as_ref().map_or(1.0, |weights| weights[index])
    }
}

impl RerankChoice {
    pub fn on(&self) -> bool {
        self.enabled.unwrap_or(true)
    }
    pub(crate) fn validate(&self) -> Result<(), &'static str> {
        if self
            .attribute
            .as_ref()
            .is_none_or(|name| bounded_text(name, MAX_NAME_BYTES))
            && self.query.as_deref().is_none_or(valid_query_text)
        {
            Ok(())
        } else {
            Err("invalid_argument")
        }
    }
}

/// What a hit returns besides the document fields: the `fields` member of a
/// JSON `query` request. `include` names the attributes to return, `exclude`
/// the ones to leave out of all of them (an empty list leaves out none). The
/// vector of a row is returned only when `include` names `vector`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ReturnFields {
    pub include: Option<Vec<String>>,
    pub exclude: Option<Vec<String>>,
    /// Report the lexical score and the vector distance of each hit.
    #[serde(default)]
    pub scores: bool,
    /// Report the ranges of the query terms in each excerpt, as the index analyzer matches them.
    #[serde(default)]
    pub highlights: bool,
}

impl ReturnFields {
    pub(super) fn is_valid(&self) -> bool {
        let names = |names: &Vec<String>| {
            names.len() <= crate::limits::schema::MAX_ATTRIBUTES + 1
                && names.iter().all(|name| bounded_text(name, MAX_NAME_BYTES))
        };
        self.include
            .as_ref()
            .is_none_or(|n| !n.is_empty() && names(n))
            && self.exclude.as_ref().is_none_or(names)
            && !(self.include.is_some() && self.exclude.is_some())
    }
}

impl SubQuery {
    /// Whether the query brings `vector` or `vectors`.
    pub fn has_dense(&self) -> bool {
        self.vector.is_some() || self.vectors.is_some()
    }
    /// The numbers of the dense query: `vector`, or `vectors` one after the
    /// other.
    pub fn dense_key(&self) -> Option<std::borrow::Cow<'_, [f32]>> {
        dense_key(&self.vector, &self.vectors)
    }
    pub(super) fn valid(&self) -> bool {
        (self.query.is_some() || self.has_dense())
            && self.query.as_deref().is_none_or(valid_query_text)
            && valid_dense_key(&self.vector, &self.vectors, &self.vector_attribute)
            && self
                .vector_attribute
                .as_ref()
                .is_none_or(|name| bounded_text(name, MAX_NAME_BYTES))
            && (1..=MAX_SEARCH_LIMIT).contains(&self.limit)
    }
}
