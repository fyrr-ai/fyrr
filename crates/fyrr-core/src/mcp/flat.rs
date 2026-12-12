//! A short cut for the commonest `query` bodies, one flat object, which reads
//! their numbers into `f32` without a JSON value in between.

use serde::Deserialize;
use serde::de::{Deserializer, Error, Visitor};

use super::{McpTime, OutputMode, SearchInput};
use crate::http_api::{Consistency, QueryRequest};

/// The members of a `query` body that the short cut reads. Each name is one of
/// [`QueryRequest`] and none holds an object.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Body {
    query: Option<String>,
    vector: Option<Vec<Number>>,
    vectors: Option<Vec<Vec<Number>>>,
    vector_attribute: Option<String>,
    limit: Option<u32>,
    sources: Option<Vec<String>>,
    source_types: Option<Vec<String>>,
    projects: Option<Vec<String>>,
    authors: Option<Vec<String>>,
    updated_after: Option<McpTime>,
    updated_before: Option<McpTime>,
    output: Option<OutputMode>,
    exact: Option<bool>,
    consistency: Option<Consistency>,
    deadline_ms: Option<u32>,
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
    // One `{`, the first byte: serde reads an array as a struct by position,
    // and a map as a unit variant.
    let (b'{', rest) = bytes.trim_ascii_start().split_first()? else {
        return None;
    };
    if rest.contains(&b'{') {
        return None;
    }
    let body: Body = serde_json::from_slice(bytes).ok()?;
    let mut request = QueryRequest::from(SearchInput {
        query: body.query,
        vector: body.vector.map(floats),
        vectors: body
            .vectors
            .map(|vectors| vectors.into_iter().map(floats).collect()),
        vector_attribute: body.vector_attribute,
        limit: body.limit,
        sources: body.sources,
        source_types: body.source_types,
        projects: body.projects,
        authors: body.authors,
        updated_after: body.updated_after,
        updated_before: body.updated_before,
        output: body.output,
        exact: body.exact,
        deadline_ms: body.deadline_ms,
        ..SearchInput::default()
    });
    request.consistency = body.consistency;
    Some(request)
}
