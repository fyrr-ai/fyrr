//! The `search` arguments and their validation.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    Boost, Comparison, Contains, DocumentKey, Filter, McpTime, Op, Phrase, QueryMembers, SubQuery,
    TermMatch, bounded_text, bounded_values, valid_deadline,
};
use crate::config::DIMENSIONS_MAX;
use crate::limits::mcp::*;

/// `search` arguments.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchInput {
    /// Query text, 1-4096 UTF-8 bytes. Omit only for a filter-only listing with order=updated_at or order_by.
    #[schemars(length(min = 1, max = 4096), extend("x-maxUtf8Bytes" = 4096))]
    pub query: Option<String>,
    /// Alternative to query: 2–16 queries, sharing filters and deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 2, max = 16), inner(length(min = 1, max = 4096)))]
    pub queries: Option<Vec<String>>,
    /// Query vector of the namespace's dimensions, instead of an embedding of query. Without query the search is dense only and makes no embedding call.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector: Option<Vec<f32>>,
    /// Query vectors of a multi-vector `vector_attribute`, 1-32 of its dimensions, searched as one query. Not with vector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_QUERY_VECTORS))]
    pub vectors: Option<Vec<Vec<f32>>>,
    /// Exact search: score every row that passes the filter and the caller's permissions instead of probing the index. Refused as invalid_argument when more rows pass than the bound of an exact search.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exact: Option<bool>,
    /// Named vector attribute the dense search reads; default the built-in `vector`. Text needs an attribute with `from`, else send `vector`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = 128))]
    pub vector_attribute: Option<String>,
    /// Hits carrying text, at most `limit`; default all. Per query before deduplication; with `sub_queries` per sub-query and unbounded; with `fusion` over the fused ranking. Not with output metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_hits: Option<u32>,
    /// Excerpt length in Unicode codepoints; default 1200; excerpt output only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 1200))]
    pub excerpt_chars: Option<u32>,
    /// Hits per query; default 50 for query, default/max 20 for queries. A listing takes up to 1000 less its offset.
    #[schemars(range(min = 1, max = MAX_LISTING_WINDOW))]
    pub limit: Option<u32>,
    /// Documents a listing skips: only without query or queries, and offset plus limit is at most 1000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(max = MAX_LISTING_WINDOW))]
    pub offset: Option<u32>,
    /// Text per hit; default excerpt.
    pub output: Option<OutputMode>,
    /// Default relevance; updated_at sorts newest first, null dates last.
    pub order: Option<SearchOrder>,
    /// Listing order without query or queries, instead of order: 1-4 keys, the first most significant.
    /// Nulls sort first ascending and last descending; ties are broken by the document key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_ORDER_KEYS))]
    pub order_by: Option<Vec<OrderKey>>,
    /// Source IDs.
    #[schemars(length(min = 1, max = 64), inner(length(min = 1, max = 512)))]
    pub sources: Option<Vec<String>>,
    /// Source types.
    #[schemars(length(min = 1, max = 64), inner(length(min = 1, max = 512)))]
    pub source_types: Option<Vec<String>>,
    /// Project IDs.
    #[schemars(length(min = 1, max = 64), inner(length(min = 1, max = 512)))]
    pub projects: Option<Vec<String>>,
    /// Authors.
    #[schemars(length(min = 1, max = 64), inner(length(min = 1, max = 512)))]
    pub authors: Option<Vec<String>>,
    /// Exclusive lower bound on updated_at (RFC 3339).
    pub updated_after: Option<McpTime>,
    /// Exclusive upper bound on updated_at (RFC 3339).
    pub updated_before: Option<McpTime>,
    /// Connector attributes; a hit matches every entry.
    #[schemars(length(min = 1, max = 16))]
    pub attributes: Option<Vec<AttributeFilter>>,
    /// Documents to omit, e.g. ones already returned.
    #[schemars(length(min = 1, max = 100))]
    pub exclude: Option<Vec<DocumentKey>>,
    /// Filter tree of `and`, `or`, `not` and comparisons; a hit also matches the arguments above.
    pub filter: Option<Filter>,
    /// With query, queries, vector or vectors: the tokens of `text` occur in the document next to one another in this order; also required of a hit, like filter. Needs `fts_positions` on the namespace. Not with a listing or `sub_queries`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phrase: Option<Phrase>,
    /// Deadline in milliseconds; default 10000.
    #[schemars(range(min = 1, max = 300_000))]
    pub deadline_ms: Option<u32>,
    /// The members of the HTTP `query` route that are no tool arguments; set by that route.
    #[serde(skip)]
    pub members: QueryMembers,
}

/// How much text a hit carries.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema, clap::ValueEnum,
)]
#[serde(rename_all = "snake_case")]
pub enum OutputMode {
    Metadata,
    Excerpt,
    Content,
}

/// Result order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SearchOrder {
    Relevance,
    UpdatedAt,
}

/// A built-in field or a typed attribute of the namespace to sort by. The
/// reader refuses a field it does not know or whose values are not an orderable
/// scalar: the connector labels, an array or `bytes`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrderKey {
    #[schemars(length(min = 1, max = 128))]
    pub field: String,
    pub direction: SortDirection,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SortDirection {
    Asc,
    Desc,
}

/// Equality (one value) or IN (several values) on one connector attribute.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AttributeFilter {
    #[schemars(length(min = 1, max = 128), regex(pattern = "^[a-z0-9._-]+$"))]
    pub key: String,
    #[schemars(length(min = 1, max = 64), inner(length(min = 1, max = 384)))]
    pub values: Vec<String>,
}

impl SearchInput {
    /// The one filter tree of the request: the filter arguments (`sources`,
    /// `source_types`, `projects`, `authors`, `updated_after`, `updated_before`,
    /// `attributes` and `exclude`) and `filter`, joined by `and`. A connector
    /// attribute `key=value` is a label of the field `attributes`.
    pub fn filter_tree(&self) -> Option<Filter> {
        let compare = |field: &str, op, value: Value| {
            Filter::Compare(Comparison {
                field: field.into(),
                op,
                value,
            })
        };
        let mut terms = Vec::new();
        for (field, values) in [
            ("source_id", &self.sources),
            ("source_type", &self.source_types),
            ("project", &self.projects),
            ("author", &self.authors),
        ] {
            if let Some(values) = values {
                terms.push(compare(field, Op::In, json!(values)));
            }
        }
        for (op, bound) in [(Op::Gt, self.updated_after), (Op::Lt, self.updated_before)] {
            if let Some(bound) = bound {
                terms.push(compare("updated_at", op, json!(bound)));
            }
        }
        for attribute in self.attributes.iter().flatten() {
            let labels: Vec<_> = attribute
                .values
                .iter()
                .map(|value| format!("{}={value}", attribute.key))
                .collect();
            terms.push(compare("attributes", Op::In, json!(labels)));
        }
        if let Some(excluded) = &self.exclude {
            let documents = excluded
                .iter()
                .map(|key| Filter::And {
                    and: vec![
                        compare("source_id", Op::Eq, json!(key.source_id)),
                        compare("root_id", Op::Eq, json!(key.root_id)),
                    ],
                })
                .collect();
            terms.push(Filter::Not {
                not: Box::new(Filter::Or { or: documents }),
            });
        }
        terms.extend(self.filter.clone());
        match terms.len() {
            0 => None,
            1 => terms.pop(),
            _ => Some(Filter::And { and: terms }),
        }
    }
    /// Whether the request searches by query text or by sub-queries, not by a vector alone or as a listing.
    pub fn has_text(&self) -> bool {
        self.query.is_some() || self.queries.is_some() || self.members.sub_queries.is_some()
    }
    /// Whether the request has no ranking: it orders by scalar fields alone.
    pub fn is_listing(&self) -> bool {
        !self.has_text() && !self.has_dense()
    }
    /// The filter tree of one sub-query: the request's and the sub-query's own,
    /// joined by `and`.
    pub fn sub_query_filter(&self, sub: &SubQuery) -> Option<Filter> {
        match (self.filter_tree(), sub.filter.clone()) {
            (Some(request), Some(own)) => Some(Filter::And {
                and: vec![request, own],
            }),
            (request, own) => request.or(own),
        }
    }
    pub fn effective_limit(&self) -> u32 {
        self.limit.unwrap_or(
            if self.queries.is_some() || self.members.sub_queries.is_some() {
                MULTI_QUERY_LIMIT
            } else {
                DEFAULT_SEARCH_LIMIT
            },
        )
    }
    pub fn validate(&self) -> Result<(), &'static str> {
        let listing = self.is_listing();
        let max_limit = if listing {
            MAX_LISTING_WINDOW
        } else {
            MAX_SEARCH_LIMIT
        };
        let valid = self
            .query
            .as_ref()
            .is_none_or(|q| bounded_text(q, MAX_QUERY_BYTES) && !q.trim().is_empty())
            && self.queries.as_ref().is_none_or(|queries| {
                self.query.is_none()
                    && !self.has_dense()
                    && self.order != Some(SearchOrder::UpdatedAt)
                    && self.order_by.is_none()
                    && (2..=MAX_QUERIES).contains(&queries.len())
                    && queries
                        .iter()
                        .all(|q| bounded_text(q, MAX_QUERY_BYTES) && !q.trim().is_empty())
            })
            && self.members.sub_queries.as_ref().is_none_or(|subs| {
                self.query.is_none()
                    && self.queries.is_none()
                    && !self.has_dense()
                    && self.order.is_none()
                    && self.order_by.is_none()
                    && self.exact.is_none()
                    && self.vector_attribute.is_none()
                    && (1..=MAX_QUERIES).contains(&subs.len())
                    && subs.iter().all(SubQuery::valid)
                    // The request's limit sizes the fused answer, and only that.
                    && (self.members.fusion.is_some() || self.limit.is_none())
            })
            && (self.has_text()
                || self.has_dense()
                || self.order == Some(SearchOrder::UpdatedAt)
                || self.order_by.is_some())
            && valid_dense_key(&self.vector, &self.vectors, &self.vector_attribute)
            && self
                .exact
                .is_none_or(|_| self.has_text() || self.has_dense())
            && self.vector_attribute.as_ref().is_none_or(|name| {
                bounded_text(name, crate::limits::schema::MAX_NAME_BYTES)
                    && (self.has_text() || self.has_dense())
            })
            && self.order_by.as_ref().is_none_or(|keys| {
                self.query.is_none()
                    && !self.has_dense()
                    && self.order.is_none()
                    && (1..=MAX_ORDER_KEYS).contains(&keys.len())
                    && keys.iter().all(|key| bounded_text(&key.field, 128))
            })
            && (self.queries.is_none() || self.limit.is_none_or(|v| v <= MULTI_QUERY_LIMIT))
            && self.members.fusion.as_ref().is_none_or(|fusion| {
                let lists = self
                    .queries
                    .as_ref()
                    .map(Vec::len)
                    .or(self.members.sub_queries.as_ref().map(Vec::len));
                lists.is_some_and(|lists| {
                    fusion.rank_constant != Some(0)
                        && fusion.weights.as_ref().is_none_or(|weights| {
                            weights.len() == lists
                                && weights
                                    .iter()
                                    .all(|w| (0.0..=MAX_FUSION_WEIGHT).contains(w))
                        })
                })
            })
            // A listing has no ranking to rerank.
            && self
                .members
                .rerank
                .as_ref()
                .is_none_or(|r| r.validate().is_ok() && (!listing || !r.on()))
            // A sub-query has its own filter and ranking, which these do not reach.
            && self.members.query_match.is_none_or(|_| self.has_text() && self.members.sub_queries.is_none())
            && self.members.query_fuzziness.is_none_or(|fuzziness| {
                // Lance ranks a query that needs one of several words for each of several
                // terms by all their postings: seconds of CPU for common words.
                // `0` is refused where another value is, as `query_match: "any"` is.
                fuzziness.is_valid()
                    && self.has_text()
                    && self.members.sub_queries.is_none()
                    && self.members.query_match != Some(TermMatch::All)
            })
            && self.members.query_attributes.as_ref().is_none_or(|attributes| {
                // Only a text ranking has attributes to score, and a sub-query has its own.
                self.has_text()
                    && self.members.sub_queries.is_none()
                    && (1..=MAX_QUERY_ATTRIBUTES).contains(&attributes.len())
                    && attributes.iter().enumerate().all(|(i, a)| {
                        a.is_valid() && attributes[..i].iter().all(|b| b.attribute != a.attribute)
                    })
            })
            && self.phrase.as_ref().is_none_or(|phrase| {
                // A listing has no ranking to narrow, and a sub-query has its own filter.
                !listing && self.members.sub_queries.is_none() && phrase.is_valid()
            })
            && self.members.contains.as_ref().is_none_or(|conditions| {
                // A listing has no ranking to narrow, and it reads by predicate.
                !listing
                    && self.members.sub_queries.is_none()
                    && (1..=MAX_CONTAINS).contains(&conditions.len())
                    && conditions.iter().all(Contains::is_valid)
            })
            && self.members.boosts.as_ref().is_none_or(|boosts| {
                // A listing has no ranking to boost, a sub-query has its own, and
                // a fusion of `queries` ranks by position in each list, not by score.
                !listing
                    && self.members.sub_queries.is_none()
                    && self.members.fusion.is_none()
                    && (1..=MAX_BOOSTS).contains(&boosts.len())
                    && boosts.iter().all(Boost::is_valid)
            })
            // A listing has no ranking to select from, and `queries` and
            // `sub_queries` merge several of them: a cap or a record per hit would
            // count over the merge or over each list. Grouping on is the default.
            && (self.members.group_documents != Some(false) && self.members.caps.is_none()
                || !listing && self.queries.is_none() && self.members.sub_queries.is_none())
            && self.members.caps.as_ref().is_none_or(|caps| {
                (1..=MAX_CAPS).contains(&caps.len())
                    && caps.iter().enumerate().all(|(i, cap)| {
                        bounded_text(&cap.attribute, 128)
                            && (1..=MAX_SEARCH_LIMIT).contains(&cap.max)
                            && caps[..i].iter().all(|c| c.attribute != cap.attribute)
                    })
            })
            && self.text_hits.is_none_or(|v| {
                self.output != Some(OutputMode::Metadata)
                    && (v <= self.effective_limit() || self.members.sub_queries.is_some())
            })
            && self.excerpt_chars.is_none_or(|v| {
                (1..=EXCERPT_CODEPOINTS).contains(&v)
                    && self.output.unwrap_or(OutputMode::Excerpt) == OutputMode::Excerpt
            })
            && self.limit.is_none_or(|v| (1..=max_limit).contains(&v))
            && if listing {
                self.offset
                    .unwrap_or(0)
                    .saturating_add(self.effective_limit())
                    <= MAX_LISTING_WINDOW
            } else {
                self.offset.is_none()
            }
            && valid_deadline(self.deadline_ms)
            && [
                &self.sources,
                &self.source_types,
                &self.projects,
                &self.authors,
            ]
            .into_iter()
            .all(bounded_values)
            && !matches!((self.updated_after,self.updated_before), (Some(a),Some(b)) if a >= b)
            && self.exclude.as_ref().is_none_or(|v| {
                (1..=MAX_EXCLUSIONS).contains(&v.len())
                    && v.iter()
                        .all(|k| bounded_text(&k.source_id, 512) && bounded_text(&k.root_id, 512))
            })
            && self.attributes.as_ref().is_none_or(|v| {
                (1..=MAX_ATTRIBUTE_FILTERS).contains(&v.len())
                    && v.iter().all(|a| {
                        bounded_text(&a.key, 128)
                            && a.key.bytes().all(|b| {
                                b.is_ascii_lowercase()
                                    || b.is_ascii_digit()
                                    || matches!(b, b'.' | b'_' | b'-')
                            })
                            && (1..=MAX_FILTER_VALUES).contains(&a.values.len())
                            && a.values.iter().all(|s| bounded_text(s, 384))
                    })
            });
        if valid {
            Ok(())
        } else {
            Err("invalid_argument")
        }
    }
}

/// The dense query of a request: its `vector`, or its `vectors` one after the
/// other, as Lance takes the query vectors of a multi-vector search.
pub(super) fn dense_key<'a>(
    vector: &'a Option<Vec<f32>>,
    vectors: &Option<Vec<Vec<f32>>>,
) -> Option<std::borrow::Cow<'a, [f32]>> {
    match (vector, vectors) {
        (Some(vector), _) => Some(vector.as_slice().into()),
        (None, Some(vectors)) => Some(vectors.concat().into()),
        (None, None) => None,
    }
}

/// Whether `vector` or `vectors` is shaped as a query: `vectors` name a
/// `vector_attribute`, come without `vector`, and hold 1 to
/// [`MAX_QUERY_VECTORS`] vectors of one length. Whether the attribute is
/// multi-vector, and of what length its vectors are, is the reader's to check.
pub(super) fn valid_dense_key(
    vector: &Option<Vec<f32>>,
    vectors: &Option<Vec<Vec<f32>>>,
    attribute: &Option<String>,
) -> bool {
    let length = |vector: &Vec<f32>| {
        u64::try_from(vector.len()).is_ok_and(|n| (1..=DIMENSIONS_MAX).contains(&n))
    };
    vector.as_ref().is_none_or(length)
        && vectors.as_ref().is_none_or(|vectors| {
            vector.is_none()
                && attribute.is_some()
                && (1..=MAX_QUERY_VECTORS).contains(&vectors.len())
                && vectors
                    .iter()
                    .all(|each| length(each) && each.len() == vectors[0].len())
        })
}

impl SearchInput {
    /// Whether the query brings `vector` or `vectors`.
    pub(crate) fn has_dense(&self) -> bool {
        self.vector.is_some() || self.vectors.is_some()
    }
    /// The numbers of the dense query: `vector`, or `vectors` one after the
    /// other.
    pub fn dense_key(&self) -> Option<std::borrow::Cow<'_, [f32]>> {
        dense_key(&self.vector, &self.vectors)
    }
}
