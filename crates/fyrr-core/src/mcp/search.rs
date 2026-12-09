//! The `search` arguments and their validation.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    Boost, Comparison, Contains, DocumentKey, Filter, McpTime, Op, Phrase, QueryMembers, SubQuery,
    TermMatch, bounded_text, bounded_values, valid_deadline, valid_query_text,
};
use crate::config::DIMENSIONS_MAX;
use crate::http_api::QueryRequest;
use crate::limits::mcp::*;

fn query_item_byte_limit(schema: &mut schemars::Schema) {
    if let Some(items) = schema.get_mut("items") {
        items["x-maxUtf8Bytes"] = MAX_QUERY_BYTES.into();
    }
}

/// `search` arguments.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchInput {
    /// Query text, 1-4096 UTF-8 bytes. Omit only for a filter-only listing with order=updated_at or order_by.
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub query: Option<String>,
    /// Alternative to query: 2–16 queries, sharing filters and deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = MIN_QUERIES, max = MAX_QUERIES), inner(length(min = 1, max = MAX_QUERY_BYTES)), transform = query_item_byte_limit)]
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
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
    pub vector_attribute: Option<String>,
    /// Hits carrying text, at most `limit`; default all. Per query before deduplication; with `sub_queries` per sub-query and unbounded; with `fusion` over the fused ranking. Not with output metadata.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_hits: Option<u32>,
    /// Excerpt length in Unicode codepoints; default 1200; excerpt output only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = EXCERPT_CODEPOINTS))]
    pub excerpt_chars: Option<u32>,
    /// Hits per query; default 50 for query, default/max 20 for queries. A listing takes up to 1000 less its offset.
    #[schemars(range(min = 1, max = MAX_LISTING_WINDOW))]
    pub limit: Option<u32>,
    /// Documents a listing skips: only without query or queries, and offset plus limit is at most 1000.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(max = MAX_LISTING_WINDOW - 1))]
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
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_FILTER_VALUE_BYTES)))]
    pub sources: Option<Vec<String>>,
    /// Source types.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_FILTER_VALUE_BYTES)))]
    pub source_types: Option<Vec<String>>,
    /// Project IDs.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_FILTER_VALUE_BYTES)))]
    pub projects: Option<Vec<String>>,
    /// Authors.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_FILTER_VALUE_BYTES)))]
    pub authors: Option<Vec<String>>,
    /// Exclusive lower bound on updated_at (RFC 3339).
    pub updated_after: Option<McpTime>,
    /// Exclusive upper bound on updated_at (RFC 3339).
    pub updated_before: Option<McpTime>,
    /// Connector attributes; a hit matches every entry.
    #[schemars(length(min = 1, max = MAX_ATTRIBUTE_FILTERS))]
    pub attributes: Option<Vec<AttributeFilter>>,
    /// Documents to omit, e.g. ones already returned.
    #[schemars(length(min = 1, max = MAX_EXCLUSIONS))]
    pub exclude: Option<Vec<DocumentKey>>,
    /// Filter tree of `and`, `or`, `not` and comparisons; a hit also matches the arguments above.
    pub filter: Option<Filter>,
    /// With query, queries, vector or vectors: the tokens of `text` occur in the document next to one another in this order; also required of a hit, like filter. Needs `fts_positions` on the namespace. Not with a listing or `sub_queries`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phrase: Option<Phrase>,
    /// Deadline in milliseconds; default 10000.
    #[schemars(range(min = 1, max = MAX_DEADLINE_MS))]
    pub deadline_ms: Option<u32>,
}

/// How much text a hit carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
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
    #[schemars(length(min = 1, max = MAX_NAME_BYTES))]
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
    #[schemars(length(min = 1, max = MAX_ATTRIBUTE_KEY_BYTES), regex(pattern = "^[a-z0-9._-]+$"))]
    pub key: String,
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_ATTRIBUTE_FILTER_VALUE_BYTES)))]
    pub values: Vec<String>,
}

#[derive(Clone, Copy)]
enum SearchMode<'a> {
    Listing,
    /// One text, vector, or hybrid search.
    Single(Option<&'a str>),
    Queries(&'a [String]),
    SubQueries(&'a [SubQuery]),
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
    /// The `limit` of the request, or its default: one for several queries,
    /// or sub-queries, and one for a single search.
    fn limit_or_default(&self, sub_queries: bool) -> u32 {
        self.limit
            .unwrap_or(if self.queries.is_some() || sub_queries {
                MULTI_QUERY_LIMIT
            } else {
                DEFAULT_SEARCH_LIMIT
            })
    }

    fn valid_input(&self, mode: SearchMode<'_>, members: &QueryMembers) -> bool {
        use SearchMode::*;
        let valid = match mode {
            Listing => {
                self.exact.is_none()
                    && self.vector_attribute.is_none()
                    && match &self.order_by {
                        Some(keys) => {
                            self.order.is_none()
                                && (1..=MAX_ORDER_KEYS).contains(&keys.len())
                                && keys
                                    .iter()
                                    .all(|key| bounded_text(&key.field, MAX_NAME_BYTES))
                        }
                        None => self.order == Some(SearchOrder::UpdatedAt),
                    }
            }
            Single(text) => self.order_by.is_none() && text.is_none_or(valid_query_text),
            Queries(queries) => {
                self.order_by.is_none()
                    && self.order != Some(SearchOrder::UpdatedAt)
                    && (MIN_QUERIES..=MAX_QUERIES).contains(&queries.len())
                    && queries.iter().all(|q| valid_query_text(q))
            }
            SubQueries(subs) => {
                // Only a fused answer has a shared limit.
                self.order.is_none()
                    && self.order_by.is_none()
                    && self.exact.is_none()
                    && self.vector_attribute.is_none()
                    && (1..=MAX_QUERIES).contains(&subs.len())
                    && subs.iter().all(SubQuery::valid)
                    && (members.fusion.is_some() || self.limit.is_none())
            }
        };
        valid
            && valid_dense_key(&self.vector, &self.vectors, &self.vector_attribute)
            && self
                .vector_attribute
                .as_ref()
                .is_none_or(|name| bounded_text(name, MAX_NAME_BYTES))
    }

    fn valid_ranking(&self, mode: SearchMode<'_>, members: &QueryMembers) -> bool {
        use SearchMode::*;
        let text = matches!(mode, Single(Some(_)) | Queries(_));
        let request_ranking = matches!(mode, Single(_) | Queries(_));
        if let Some(fusion) = &members.fusion {
            let count = match mode {
                Queries(queries) => queries.len(),
                SubQueries(subs) => subs.len(),
                _ => return false,
            };
            if !fusion.valid_for(count) {
                return false;
            }
        }
        // Lance scores a fuzzy conjunction using all postings of each term.
        members
            .rerank
            .as_ref()
            .is_none_or(|r| r.validate().is_ok() && (!matches!(mode, Listing) || !r.on()))
            && (members.query_match.is_none() || text)
            && members
                .query_fuzziness
                .is_none_or(|f| text && f.is_valid() && members.query_match != Some(TermMatch::All))
            && members.query_attributes.as_ref().is_none_or(|attributes| {
                text && (1..=MAX_QUERY_ATTRIBUTES).contains(&attributes.len())
                    && attributes.iter().enumerate().all(|(i, a)| {
                        a.is_valid() && attributes[..i].iter().all(|b| b.attribute != a.attribute)
                    })
            })
            && self
                .phrase
                .as_ref()
                .is_none_or(|phrase| request_ranking && phrase.is_valid())
            && members.contains.as_ref().is_none_or(|conditions| {
                request_ranking
                    && (1..=MAX_CONTAINS).contains(&conditions.len())
                    && conditions.iter().all(Contains::is_valid)
            })
            && members.boosts.as_ref().is_none_or(|boosts| {
                request_ranking
                    && members.fusion.is_none()
                    && (1..=MAX_BOOSTS).contains(&boosts.len())
                    && boosts.iter().all(Boost::is_valid)
            })
            && (members.group_documents != Some(false) || matches!(mode, Single(_)))
            && members.caps.as_ref().is_none_or(|caps| {
                matches!(mode, Single(_))
                    && (1..=MAX_CAPS).contains(&caps.len())
                    && caps.iter().enumerate().all(|(i, cap)| {
                        bounded_text(&cap.attribute, MAX_NAME_BYTES)
                            && (1..=MAX_SEARCH_LIMIT).contains(&cap.max)
                            && caps[..i].iter().all(|c| c.attribute != cap.attribute)
                    })
            })
    }

    fn valid_output(&self, mode: SearchMode<'_>, members: &QueryMembers) -> bool {
        use SearchMode::*;
        let max_limit = match mode {
            Listing => MAX_LISTING_WINDOW,
            Queries(_) => MULTI_QUERY_LIMIT,
            Single(_) | SubQueries(_) => MAX_SEARCH_LIMIT,
        };
        let effective_limit = self.limit_or_default(members.sub_queries.is_some());
        members
            .fields
            .as_ref()
            .is_none_or(super::ReturnFields::is_valid)
            && self.limit.is_none_or(|v| (1..=max_limit).contains(&v))
            && self.text_hits.is_none_or(|v| {
                self.output != Some(OutputMode::Metadata)
                    && (matches!(mode, SubQueries(_)) || v <= effective_limit)
            })
            && self.excerpt_chars.is_none_or(|v| {
                (1..=EXCERPT_CODEPOINTS).contains(&v)
                    && self.output.unwrap_or(OutputMode::Excerpt) == OutputMode::Excerpt
            })
            && match mode {
                Listing => {
                    self.offset.unwrap_or(0).saturating_add(effective_limit) <= MAX_LISTING_WINDOW
                }
                _ => self.offset.is_none(),
            }
    }

    fn valid_filters(&self) -> bool {
        [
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
                    && v.iter().all(|k| {
                        bounded_text(&k.source_id, MAX_ID_BYTES)
                            && bounded_text(&k.root_id, MAX_ID_BYTES)
                    })
            })
            && self.attributes.as_ref().is_none_or(|v| {
                (1..=MAX_ATTRIBUTE_FILTERS).contains(&v.len())
                    && v.iter().all(|a| {
                        bounded_text(&a.key, MAX_ATTRIBUTE_KEY_BYTES)
                            && a.key.bytes().all(|b| {
                                b.is_ascii_lowercase()
                                    || b.is_ascii_digit()
                                    || matches!(b, b'.' | b'_' | b'-')
                            })
                            && (1..=MAX_FILTER_VALUES).contains(&a.values.len())
                            && a.values
                                .iter()
                                .all(|s| bounded_text(s, MAX_ATTRIBUTE_FILTER_VALUE_BYTES))
                    })
            })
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

impl QueryRequest {
    /// Whether the request searches by query text or by sub-queries, not by a vector alone or as a listing.
    pub fn has_text(&self) -> bool {
        self.search.query.is_some()
            || self.search.queries.is_some()
            || self.members.sub_queries.is_some()
    }
    /// Whether the request has no ranking: it orders by scalar fields alone.
    pub fn is_listing(&self) -> bool {
        !self.has_text() && !self.search.has_dense()
    }
    pub fn effective_limit(&self) -> u32 {
        self.search
            .limit_or_default(self.members.sub_queries.is_some())
    }
    pub fn validate(&self) -> Result<(), &'static str> {
        use SearchMode::*;
        let (search, members) = (&self.search, &self.members);
        let mode = match (
            search.query.as_deref(),
            search.queries.as_deref(),
            members.sub_queries.as_deref(),
            search.has_dense(),
        ) {
            (None, None, None, false) => Listing,
            (text, None, None, _) => Single(text),
            (None, Some(queries), None, false) => Queries(queries),
            (None, None, Some(subs), false) => SubQueries(subs),
            _ => return Err("invalid_argument"),
        };
        if search.valid_input(mode, members)
            && search.valid_ranking(mode, members)
            && search.valid_output(mode, members)
            && search.valid_filters()
            && valid_deadline(search.deadline_ms)
        {
            Ok(())
        } else {
            Err("invalid_argument")
        }
    }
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
