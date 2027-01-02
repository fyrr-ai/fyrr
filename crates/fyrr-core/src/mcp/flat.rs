//! A short cut for the commonest `query` bodies, one object with optional fields, which reads
//! their numbers into `f32` without a JSON value in between.

use serde::Deserialize;
use serde::de::{Deserializer, Error, Visitor};

use super::{Fuzziness, McpTime, OutputMode, Retrieval, SearchInput, SearchOrder, TermMatch};
use crate::http_api::{Consistency, QueryRequest};

/// The members of a `query` body that the short cut reads. Each name is one of
/// [`QueryRequest`]. Only `fields` can hold an object.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body<'a> {
    query: Option<String>,
    queries: Option<Vec<String>>,
    vector: Option<Vec<Number>>,
    vectors: Option<Vec<Vec<Number>>>,
    vector_attribute: Option<String>,
    text_hits: Option<u32>,
    excerpt_chars: Option<u32>,
    limit: Option<u32>,
    offset: Option<u32>,
    order: Option<SearchOrder>,
    sources: Option<Vec<String>>,
    source_types: Option<Vec<String>>,
    projects: Option<Vec<String>>,
    authors: Option<Vec<String>>,
    me: Option<super::AccountRole>,
    updated_after: Option<McpTime>,
    updated_before: Option<McpTime>,
    output: Option<OutputMode>,
    exact: Option<bool>,
    diagnostics: Option<bool>,
    retrieval: Option<Retrieval>,
    query_match: Option<TermMatch>,
    cursor: Option<String>,
    query_fuzziness: Option<Fuzziness>,
    group_documents: Option<bool>,
    consistency: Option<Consistency>,
    deadline_ms: Option<u32>,
    // QueryRequest also writes absent object and object-list fields as null.
    // Unit accepts only null in JSON. Give each field its own slot so serde
    // still detects duplicates, including two nulls.
    #[serde(default, rename = "order_by")]
    _order_by: (),
    #[serde(default, rename = "attributes")]
    _attributes: (),
    #[serde(default, rename = "exclude")]
    _exclude: (),
    #[serde(default, rename = "filter")]
    _filter: (),
    #[serde(default, rename = "phrase")]
    _phrase: (),
    #[serde(borrow)]
    fields: Option<&'a serde_json::value::RawValue>,
    #[serde(default, rename = "fusion")]
    _fusion: (),
    #[serde(default, rename = "rerank")]
    _rerank: (),
    #[serde(default, rename = "sub_queries")]
    _sub_queries: (),
    #[serde(default, rename = "query_attributes")]
    _query_attributes: (),
    #[serde(default, rename = "contains")]
    _contains: (),
    #[serde(default, rename = "boosts")]
    _boosts: (),
    #[serde(default, rename = "caps")]
    _caps: (),
}

/// An element of a vector, rounded once from the number serde_json reads, as
/// from a JSON value. serde_json's own `f32` rounds from the text with its
/// `float_roundtrip` feature.
struct Number(f32);

impl<'de> Deserialize<'de> for Number {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Any;
        #[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
        impl Visitor<'_> for Any {
            type Value = Number;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a number")
            }
            fn visit_i64<E: Error>(self, value: i64) -> Result<Number, E> {
                Ok(Number(value as f32))
            }
            fn visit_u64<E: Error>(self, value: u64) -> Result<Number, E> {
                Ok(Number(value as f32))
            }
            fn visit_f64<E: Error>(self, value: f64) -> Result<Number, E> {
                Ok(Number(value as f32))
            }
        }
        deserializer.deserialize_any(Any)
    }
}

fn floats(numbers: Vec<Number>) -> Vec<f32> {
    numbers.into_iter().map(|Number(value)| value).collect()
}

/// `bytes` as a `query` request, or `None`: the body is then read as any
/// other, which alone refuses a request.
pub(crate) fn query(bytes: &[u8]) -> Option<QueryRequest> {
    // Serde also accepts positional arrays for structs and single-key
    // maps for unit variants. Permit one inner object only at `fields`.
    let (b'{', rest) = bytes.trim_ascii_start().split_first()? else {
        return None;
    };
    let braces = rest.iter().filter(|&&b| b == b'{').take(2).count();
    if braces > 1 {
        return None;
    }
    let body: Body = serde_json::from_slice(bytes).ok()?;
    let fields = if let Some(raw) = body.fields {
        let raw = raw.get();
        if !raw.starts_with('{') || braces != 1 {
            return None;
        }
        Some(serde_json::from_str(raw).ok()?)
    } else {
        if braces != 0 {
            return None;
        }
        None
    };
    let mut request = QueryRequest::from(SearchInput {
        query: body.query,
        queries: body.queries,
        vector: body.vector.map(floats),
        vectors: body
            .vectors
            .map(|vectors| vectors.into_iter().map(floats).collect()),
        vector_attribute: body.vector_attribute,
        text_hits: body.text_hits,
        excerpt_chars: body.excerpt_chars,
        limit: body.limit,
        offset: body.offset,
        query_match: body.query_match,
        cursor: body.cursor,
        order: body.order,
        sources: body.sources,
        source_types: body.source_types,
        projects: body.projects,
        authors: body.authors,
        me: body.me,
        updated_after: body.updated_after,
        updated_before: body.updated_before,
        output: body.output,
        exact: body.exact,
        deadline_ms: body.deadline_ms,
        ..SearchInput::default()
    });
    request.members.fields = fields;
    request.consistency = body.consistency;
    request.members.diagnostics = body.diagnostics;
    request.members.retrieval = body.retrieval;
    request.members.query_fuzziness = body.query_fuzziness;
    request.members.group_documents = body.group_documents;
    Some(request)
}
