//! The `search` arguments and their validation.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    Comparison, ComposedFilter, DocumentKey, Filter, McpTime, Member, Op, Phrase, QueryMembers,
    Refused, Retrieval, SubQuery, TermMatch, bounded_text, check, check_deadline, check_values,
    valid_query_text,
};
use crate::config::DIMENSIONS_MAX;
use crate::connector::is_attribute_key;
use crate::http_api::QueryRequest;
use crate::limits::MAX_METADATA_VALUE_BYTES;
use crate::limits::mcp::*;

fn query_item_byte_limit(schema: &mut schemars::Schema) {
    if let Some(items) = schema.get_mut("items") {
        items["x-maxUtf8Bytes"] = MAX_QUERY_BYTES.into();
    }
}

/// `search` arguments.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, JsonSchema)]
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
    #[schemars(length(min = 1, max = DIMENSIONS_MAX))]
    pub vector: Option<Vec<f32>>,
    /// Query vectors of a multi-vector `vector_attribute`, 1-32 of its dimensions, searched as one query. Not with vector.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_QUERY_VECTORS), inner(length(min = 1, max = DIMENSIONS_MAX)))]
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
    /// With `query` or `queries`: `all` requires every term in the lexical lane only. Default `any`. To find the uses of a code name, send the name as `query` with `identifier`: each hit has every line with that whole, case-sensitive name, and `identifier.complete` says whether lines are left out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub query_match: Option<TermMatch>,
    /// With `query_match` `identifier`: the `next_cursor` of the previous answer, with the same arguments.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Text per hit; default excerpt.
    pub output: Option<OutputMode>,
    /// Default relevance; updated_at sorts newest first, null dates last. With query or a vector it sorts only the `limit` most relevant hits, so newer matches can be missing; without them it lists the newest documents.
    pub order: Option<SearchOrder>,
    /// Listing order without query or queries, instead of order: 1-4 keys, the first most significant.
    /// Nulls sort first ascending and last descending; ties are broken by the document key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(min = 1, max = MAX_ORDER_KEYS))]
    pub order_by: Option<Vec<OrderKey>>,
    /// Source IDs.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_ID_BYTES)))]
    pub sources: Option<Vec<String>>,
    /// Source types.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_ID_BYTES)))]
    pub source_types: Option<Vec<String>>,
    /// Project IDs.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_METADATA_VALUE_BYTES)))]
    pub projects: Option<Vec<String>>,
    /// Authors.
    #[schemars(length(min = 1, max = MAX_FILTER_VALUES), inner(length(min = 1, max = MAX_METADATA_VALUE_BYTES)))]
    pub authors: Option<Vec<String>>,
    /// Match your linked account as author or assignee. Requires a person with a linked account.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub me: Option<AccountRole>,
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

/// Which account on the document must belong to the caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum AccountRole {
    Author,
    Assignee,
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
    pub fn filter_tree(&self) -> Option<ComposedFilter> {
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
                // Keep the instant until the comparison is compiled. McpTime's
                // output format drops fractions below a microsecond.
                terms.push(compare("updated_at", op, json!(bound.0)));
            }
        }
        for attribute in self.attributes.iter().flatten() {
            let labels = attribute
                .values
                .iter()
                .map(|value| Value::String(format!("{}={value}", attribute.key)))
                .collect();
            terms.push(compare("attributes", Op::In, Value::Array(labels)));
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
        let tree = match terms.len() {
            0 => None,
            1 => terms.pop(),
            _ => Some(Filter::And { and: terms }),
        };
        tree.map(ComposedFilter)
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

    fn check_input(&self, mode: SearchMode<'_>, members: &QueryMembers) -> Result<(), Refused> {
        use SearchMode::*;
        let named = Member::named;
        match mode {
            Listing => {
                check(members.retrieval.is_none(), || named("retrieval"))?;
                check(self.exact.is_none(), || named("exact"))?;
                check(self.vector_attribute.is_none(), || {
                    named("vector_attribute")
                })?;
                match &self.order_by {
                    Some(keys) => {
                        check(self.order.is_none(), || named("order"))?;
                        check((1..=MAX_ORDER_KEYS).contains(&keys.len()), || {
                            named("order_by")
                        })?;
                        for (at, key) in keys.iter().enumerate() {
                            check(bounded_text(&key.field, MAX_NAME_BYTES), || {
                                named("order_by").at(at).then("field")
                            })?;
                        }
                    }
                    None => check(self.order == Some(SearchOrder::UpdatedAt), || {
                        named("order")
                    })?,
                }
            }
            Single(text) => {
                check(self.order_by.is_none(), || named("order_by"))?;
                check(text.is_none_or(valid_query_text), || named("query"))?;
            }
            Queries(queries) => {
                check(self.order_by.is_none(), || named("order_by"))?;
                check(self.order != Some(SearchOrder::UpdatedAt), || {
                    named("order")
                })?;
                check((MIN_QUERIES..=MAX_QUERIES).contains(&queries.len()), || {
                    named("queries")
                })?;
                for (at, query) in queries.iter().enumerate() {
                    check(valid_query_text(query), || named("queries").at(at))?;
                }
            }
            SubQueries(subs) => {
                check(members.retrieval.is_none(), || named("retrieval"))?;
                check(self.order.is_none(), || named("order"))?;
                check(self.order_by.is_none(), || named("order_by"))?;
                check(self.exact.is_none(), || named("exact"))?;
                check(self.vector_attribute.is_none(), || {
                    named("vector_attribute")
                })?;
                check((1..=MAX_QUERIES).contains(&subs.len()), || {
                    named("sub_queries")
                })?;
                for (at, sub) in subs.iter().enumerate() {
                    sub.check()
                        .map_err(|member| member.within(named("sub_queries").at(at)))?;
                }
                // Only a fused answer has a shared limit.
                check(members.fusion.is_some() || self.limit.is_none(), || {
                    named("limit")
                })?;
            }
        }
        check(
            members.retrieval != Some(Retrieval::Lexical) || self.exact.is_none(),
            || named("exact"),
        )?;
        check_dense_key(
            &self.vector,
            &self.vectors,
            &self.vector_attribute,
            members.retrieval,
        )?;
        check(
            self.vector_attribute
                .as_ref()
                .is_none_or(|name| bounded_text(name, MAX_NAME_BYTES)),
            || named("vector_attribute"),
        )
    }

    fn check_ranking(&self, mode: SearchMode<'_>, members: &QueryMembers) -> Result<(), Refused> {
        use SearchMode::*;
        let named = Member::named;
        let text = matches!(mode, Single(Some(_)) | Queries(_))
            && members.retrieval != Some(Retrieval::Vector);
        let request_ranking = matches!(mode, Single(_) | Queries(_));
        if let Some(fusion) = &members.fusion {
            match mode {
                Single(Some(_)) if members.retrieval.is_none() => fusion
                    .check_single()
                    .map_err(|member| member.within(named("fusion")))?,
                Queries(queries) => fusion
                    .check_for(queries.len())
                    .map_err(|member| member.within(named("fusion")))?,
                SubQueries(subs) => fusion
                    .check_for(subs.len())
                    .map_err(|member| member.within(named("fusion")))?,
                _ => return Err(named("fusion").into()),
            }
        }
        if let Some(rerank) = &members.rerank {
            rerank
                .check()
                .map_err(|member| member.within(named("rerank")))?;
            check(!matches!(mode, Listing) || !rerank.on(), || named("rerank"))?;
        }
        check(self.query_match.is_none() || text, || named("query_match"))?;
        // Lance scores a fuzzy conjunction using all postings of each term.
        check(
            members.query_fuzziness.is_none_or(|fuzziness| {
                text && fuzziness.is_valid() && self.query_match != Some(TermMatch::All)
            }),
            || named("query_fuzziness"),
        )?;
        if let Some(attributes) = &members.query_attributes {
            check(
                text && (1..=MAX_QUERY_ATTRIBUTES).contains(&attributes.len()),
                || named("query_attributes"),
            )?;
            for (at, attribute) in attributes.iter().enumerate() {
                let here = || named("query_attributes").at(at);
                attribute.check().map_err(|member| member.within(here()))?;
                check(
                    attributes[..at]
                        .iter()
                        .all(|before| before.attribute != attribute.attribute),
                    || here().then("attribute"),
                )?;
            }
        }
        if let Some(phrase) = &self.phrase {
            check(request_ranking, || named("phrase"))?;
            phrase
                .check()
                .map_err(|member| member.within(named("phrase")))?;
        }
        if let Some(conditions) = &members.contains {
            check(
                request_ranking && (1..=MAX_CONTAINS).contains(&conditions.len()),
                || named("contains"),
            )?;
            for (at, condition) in conditions.iter().enumerate() {
                let here = || named("contains").at(at);
                condition.check().map_err(|member| Refused {
                    member: Some(member.map_or_else(here, |member| member.within(here()))),
                })?;
            }
        }
        if let Some(boosts) = &members.boosts {
            check(
                request_ranking
                    && (matches!(mode, Single(_)) || members.fusion.is_none())
                    && (1..=MAX_BOOSTS).contains(&boosts.len()),
                || named("boosts"),
            )?;
            for (at, boost) in boosts.iter().enumerate() {
                boost
                    .check()
                    .map_err(|member| member.within(named("boosts").at(at)))?;
            }
        }
        check(
            members.group_documents != Some(false) || matches!(mode, Single(_)),
            || named("group_documents"),
        )?;
        if let Some(caps) = &members.caps {
            check(
                matches!(mode, Single(_)) && (1..=MAX_CAPS).contains(&caps.len()),
                || named("caps"),
            )?;
            for (at, cap) in caps.iter().enumerate() {
                let here = || named("caps").at(at);
                check(
                    bounded_text(&cap.attribute, MAX_NAME_BYTES)
                        && caps[..at].iter().all(|c| c.attribute != cap.attribute),
                    || here().then("attribute"),
                )?;
                check((1..=MAX_SEARCH_LIMIT).contains(&cap.max), || {
                    here().then("max")
                })?;
            }
        }
        Ok(())
    }

    fn check_output(&self, mode: SearchMode<'_>, members: &QueryMembers) -> Result<(), Refused> {
        use SearchMode::*;
        let named = Member::named;
        let max_limit = match mode {
            Listing => MAX_LISTING_WINDOW,
            Queries(_) => MULTI_QUERY_LIMIT,
            Single(_) | SubQueries(_) => MAX_SEARCH_LIMIT,
        };
        let effective_limit = self.limit_or_default(members.sub_queries.is_some());
        if let Some(fields) = &members.fields {
            fields
                .check()
                .map_err(|member| member.within(named("fields")))?;
        }
        check(
            self.limit.is_none_or(|v| (1..=max_limit).contains(&v)),
            || named("limit"),
        )?;
        check(
            self.text_hits.is_none_or(|v| {
                self.output != Some(OutputMode::Metadata)
                    && (matches!(mode, SubQueries(_)) || v <= effective_limit)
            }),
            || named("text_hits"),
        )?;
        check(
            self.excerpt_chars.is_none_or(|v| {
                (1..=EXCERPT_CODEPOINTS).contains(&v)
                    && self.output.unwrap_or(OutputMode::Excerpt) == OutputMode::Excerpt
            }),
            || named("excerpt_chars"),
        )?;
        let offset = match mode {
            Listing => {
                self.offset.unwrap_or(0).saturating_add(effective_limit) <= MAX_LISTING_WINDOW
            }
            _ => self.offset.is_none(),
        };
        check(offset, || named("offset"))?;
        check(
            self.cursor.is_none() || self.query_match == Some(TermMatch::Identifier),
            || named("cursor"),
        )
    }

    fn check_filters(&self) -> Result<(), Refused> {
        let named = Member::named;
        check_values(&self.sources, "sources", MAX_ID_BYTES)?;
        check_values(&self.source_types, "source_types", MAX_ID_BYTES)?;
        check_values(&self.projects, "projects", MAX_METADATA_VALUE_BYTES)?;
        check_values(&self.authors, "authors", MAX_METADATA_VALUE_BYTES)?;
        check(
            !matches!((self.updated_after, self.updated_before), (Some(a), Some(b)) if a >= b),
            || named("updated_before"),
        )?;
        if let Some(excluded) = &self.exclude {
            check((1..=MAX_EXCLUSIONS).contains(&excluded.len()), || {
                named("exclude")
            })?;
            for (at, key) in excluded.iter().enumerate() {
                let here = || named("exclude").at(at);
                check(bounded_text(&key.source_id, MAX_ID_BYTES), || {
                    here().then("source_id")
                })?;
                check(bounded_text(&key.root_id, MAX_ID_BYTES), || {
                    here().then("root_id")
                })?;
            }
        }
        if let Some(attributes) = &self.attributes {
            check(
                (1..=MAX_ATTRIBUTE_FILTERS).contains(&attributes.len()),
                || named("attributes"),
            )?;
            for (at, attribute) in attributes.iter().enumerate() {
                let here = || named("attributes").at(at);
                check(is_attribute_key(&attribute.key), || here().then("key"))?;
                check(
                    (1..=MAX_FILTER_VALUES).contains(&attribute.values.len()),
                    || here().then("values"),
                )?;
                for (each, value) in attribute.values.iter().enumerate() {
                    check(
                        bounded_text(value, MAX_ATTRIBUTE_FILTER_VALUE_BYTES),
                        || here().then("values").at(each),
                    )?;
                }
            }
        }
        Ok(())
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

/// Whether `vector` or `vectors` is shaped as a query: every number is finite,
/// `vectors` name a `vector_attribute`, come without `vector`, and hold 1 to
/// [`MAX_QUERY_VECTORS`] vectors of one length. Whether the attribute is
/// multi-vector, and of what length its vectors are, is the reader's to check.
/// A refusal names the member that fails.
pub(super) fn check_dense_key(
    vector: &Option<Vec<f32>>,
    vectors: &Option<Vec<Vec<f32>>>,
    attribute: &Option<String>,
    retrieval: Option<Retrieval>,
) -> Result<(), Member> {
    let named = Member::named;
    if retrieval == Some(Retrieval::Lexical) {
        for (present, field) in [
            (vector.is_some(), "vector"),
            (vectors.is_some(), "vectors"),
            (attribute.is_some(), "vector_attribute"),
        ] {
            if present {
                return Err(named(field));
            }
        }
        return Ok(());
    }
    let shaped = |vector: &Vec<f32>| {
        u64::try_from(vector.len()).is_ok_and(|n| (1..=DIMENSIONS_MAX).contains(&n))
            && vector.iter().all(|x| x.is_finite())
    };
    if !vector.as_ref().is_none_or(shaped) {
        return Err(named("vector"));
    }
    if let Some(vectors) = vectors {
        if vector.is_some() || !(1..=MAX_QUERY_VECTORS).contains(&vectors.len()) {
            return Err(named("vectors"));
        }
        if attribute.is_none() {
            return Err(named("vector_attribute"));
        }
        for (at, each) in vectors.iter().enumerate() {
            if !(shaped(each) && each.len() == vectors[0].len()) {
                return Err(named("vectors").at(at));
            }
        }
    }
    Ok(())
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
    pub fn validate(&self) -> Result<(), Refused> {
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
            // `sub_queries` or `queries` beside another search.
            _ => {
                return Err(Member::named(if members.sub_queries.is_some() {
                    "sub_queries"
                } else {
                    "queries"
                })
                .into());
            }
        };
        if members.diagnostics == Some(true) && !matches!(mode, Single(_)) {
            return Err(Member::named("diagnostics").into());
        }
        search.check_input(mode, members)?;
        search.check_ranking(mode, members)?;
        search.check_output(mode, members)?;
        if search.query_match == Some(TermMatch::Identifier) {
            let named = Member::named;
            check(
                matches!(mode, Single(Some(_))) && members.retrieval == Some(Retrieval::Lexical),
                || named("query_match"),
            )?;
            check(search.text_hits != Some(0), || named("text_hits"))?;
            check(
                search.output.unwrap_or(OutputMode::Excerpt) == OutputMode::Excerpt,
                || named("output"),
            )?;
            check(search.order != Some(SearchOrder::UpdatedAt), || {
                named("order")
            })?;
            check(members.query_attributes.is_none(), || {
                named("query_attributes")
            })?;
            check(members.query_fuzziness.is_none(), || {
                named("query_fuzziness")
            })?;
            check(members.boosts.is_none(), || named("boosts"))?;
            check(members.caps.is_none(), || named("caps"))?;
            check(!members.rerank.as_ref().is_some_and(|r| r.on()), || {
                named("rerank")
            })?;
            let query = search.query.as_deref().unwrap_or_default();
            check(
                query.starts_with(|c: char| c == '_' || c.is_alphabetic())
                    && query.chars().all(|c| c == '_' || c.is_alphanumeric())
                    && query.chars().any(char::is_alphanumeric),
                || named("query"),
            )?;
            check(
                query.chars().count()
                    <= search.excerpt_chars.unwrap_or(EXCERPT_CODEPOINTS) as usize,
                || named("excerpt_chars"),
            )?;
        }
        search.check_filters()?;
        check_deadline(search.deadline_ms)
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
