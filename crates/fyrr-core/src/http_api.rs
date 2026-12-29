//! Request and response bodies of the HTTP API that no other contract types:
//! the writer's document and namespace routes, the reader's namespace report
//! and list, and the error body. The routes' handlers use these types, and the
//! generated OpenAPI description (`schemas/openapi.json`) is built from them.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::mcp::{
    AggregateInput, Body, FetchInput, Filter, QueryMembers, RecallInput, Refused, SearchInput,
    WriteCondition, refusal_of_member, refusal_of_part,
};
use crate::publication::NamespaceSettings;

/// Decode a JSON object with named fields, including when serde also accepts
/// the positional array representation of the underlying struct.
#[derive(Debug)]
pub struct Object<T>(pub T);
impl<'de, T: Deserialize<'de>> Deserialize<'de> for Object<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor<T>(std::marker::PhantomData<T>);
        impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<T> {
            type Value = Object<T>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<Object<T>, A::Error> {
                T::deserialize(serde::de::value::MapAccessDeserializer::new(map)).map(Object)
            }
        }
        deserializer.deserialize_map(Visitor(std::marker::PhantomData))
    }
}

/// How current the version is that a `query` or `fetch` answer is read from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Consistency {
    /// The version the reader holds; a write acknowledged a moment ago may not show yet.
    Cached,
    /// After a version check that started once the request arrived.
    Strong,
}

/// The body of `POST /v1/namespaces/{namespace}/query`: the arguments of the
/// `search` tool and the HTTP-only query options.
// The reader searches with it: the `search` tool's arguments are one with no
// other member. Not a doc comment, which the OpenAPI description would carry.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryRequest {
    #[serde(flatten)]
    pub search: SearchInput,
    /// Defaults to `cached`.
    pub consistency: Option<Consistency>,
    #[serde(flatten)]
    pub members: QueryMembers,
}

impl From<SearchInput> for QueryRequest {
    fn from(search: SearchInput) -> Self {
        Self {
            search,
            consistency: None,
            members: QueryMembers::default(),
        }
    }
}

/// The body of `POST /v1/namespaces/{namespace}/fetch`: the arguments of the
/// `fetch` tool and `consistency`, which is no tool argument.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchRequest {
    #[serde(flatten)]
    pub fetch: FetchInput,
    /// Defaults to `cached`.
    pub consistency: Option<Consistency>,
}

/// The body of `POST /v1/namespaces/{namespace}/aggregate`: the aggregate
/// arguments and `consistency`.
#[derive(Debug, Clone, PartialEq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AggregateRequest {
    #[serde(flatten)]
    pub aggregate: AggregateInput,
    /// Defaults to `cached`.
    pub consistency: Option<Consistency>,
}

/// The body of `POST /v1/namespaces/{namespace}/recall`: the recall arguments
/// and `consistency`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RecallRequest {
    #[serde(flatten)]
    pub recall: RecallInput,
    /// Defaults to `cached`.
    pub consistency: Option<Consistency>,
}

/// What `GET /v1/namespaces/{namespace}` answers: what the reader holds of the
/// namespace's published version.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct NamespaceReport {
    pub namespace: String,
    pub publication_id: String,
    /// The namespace's settings, as its policy records them.
    pub settings: NamespaceSettings,
    /// Filter index status by string attribute.
    #[serde(default)]
    pub string_indexes: BTreeMap<String, crate::publication::StringIndexStatus>,
    /// Whether the namespace is frozen: writes are refused while it stays readable.
    pub read_only: bool,
    /// Approximate live rows.
    pub rows: u64,
    /// Approximate bytes of the data files of those rows, without indexes.
    pub logical_bytes: u64,
    /// When the namespace's first content publication was committed.
    pub first_published_at: DateTime<Utc>,
    /// Both counts are zero. Serving requires full coverage by the required
    /// scalar and full-text indexes. Vector indexes may omit rows.
    pub unindexed: Unindexed,
    /// When the version was published.
    pub last_write_at: DateTime<Utc>,
}

/// Rows and logical bytes outside required scalar or full-text indexes.
/// Search telemetry reports vector scans separately in `unindexed_rows_scanned`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Unindexed {
    pub rows: u64,
    pub logical_bytes: u64,
}

/// What `GET /v1/namespaces` answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct NamespaceList {
    /// Names in name order for an unpaged listing, or in storage order for a page.
    pub namespaces: Vec<String>,
    /// Repeat the prefix and page size with this cursor, even after an empty page.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Fields common to upserts and patches. Patches cannot set document metadata.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WriteRow {
    /// The row's key in the namespace.
    pub id: String,
    /// `usr:<id>` or `grp:<id>`; an open namespace refuses them (`readers_not_enforced`).
    #[serde(
        default,
        deserialize_with = "present_readers",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "Vec<String>")]
    pub readers: Option<Vec<String>>,
    /// The vector of the row's text, of the namespace's dimension.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vector: Option<Vec<f32>>,
    /// The text under the key `text_attribute`, and a value for any declared attribute.
    #[serde(flatten)]
    pub values: Map<String, Value>,
}

/// An upsert replaces the document. Omitted or null metadata resets to its defaults.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UpsertRow {
    #[serde(flatten)]
    pub row: WriteRow,
    /// Ordered passages instead of the row's text and vector. Locations must be distinct.
    #[serde(
        default,
        deserialize_with = "write_sections",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(min = 1))]
    pub sections: Option<Vec<crate::connector::Section>>,
    /// Exact URI for fetch, 1–4096 bytes. Defaults to `id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_uri: Option<String>,
    /// Kind of document, 1–512 bytes. Defaults to `api`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_type: Option<String>,
    /// Document author, 1–1024 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    /// Project the document belongs to, 1–1024 bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Source update time as an RFC 3339 timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<DateTime<Utc>>,
}

/// Read connector sections as closed HTTP objects. Serde would otherwise
/// accept positional arrays and ignore a misspelled reader restriction.
pub fn write_sections<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Vec<crate::connector::Section>>, D::Error> {
    use serde::de::Error as _;
    let Some(values) = Option::<Vec<Value>>::deserialize(d)? else {
        return Ok(None);
    };
    let only = |v: &Value, names: &[&str]| {
        v.as_object()
            .is_some_and(|m| m.keys().all(|k| names.contains(&k.as_str())))
    };
    if values.is_empty()
        || values.iter().any(|v| {
            !only(v, &["text", "location", "readers", "vector"])
                || v.get("readers").is_some_and(Value::is_null)
                || v.get("location")
                    .is_some_and(|loc| !loc.is_null() && !only(loc, &["kind", "label", "index"]))
        })
    {
        return Err(D::Error::custom("invalid sections"));
    }
    serde_json::from_value(Value::Array(values)).map_err(D::Error::custom)
}

// Omitting readers leaves them untouched on a patch. An explicit null is invalid.
fn present_readers<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<Vec<String>>, D::Error> {
    Vec::deserialize(d).map(Some)
}

/// The body of `POST /v1/namespaces/{namespace}/documents`.
// The writer enforces its row limit while streaming. Its parity test checks
// this type against the route's parser.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WriteRequest {
    /// Opaque token issued by the writer for this caller and namespace.
    #[serde(
        default,
        deserialize_with = "write_key",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(with = "String")]
    pub idempotency_key: Option<String>,
    /// Part of the settings of a namespace that does not exist yet, laid over the
    /// process defaults. For a namespace that is published, a request with
    /// `settings` alone and only `attributes` and `attribute_indexes` in them
    /// changes its schema: attributes are added and indexes set; another type
    /// or a removed attribute is `attribute_type_change_refused` or
    /// `attribute_removal_refused`, rows with it `schema_change_with_rows`, and a
    /// namespace with no publication yet `namespace_not_published`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settings: Option<Map<String, Value>>,
    /// Rows that replace the documents with their ids.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub upserts: Vec<UpsertRow>,
    /// IDs to delete.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub deletes: Vec<String>,
    /// Rows that write some attributes of a document that exists.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub patches: Vec<WriteRow>,
    /// From an id of the request to the filter that the stored document with
    /// that id must meet for the change to apply. Needs the `admin` role.
    #[serde(
        default,
        deserialize_with = "conditions",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    // Published as the filter it is, with the row references of its description.
    #[schemars(with = "BTreeMap<String, Filter>")]
    pub conditions: BTreeMap<String, WriteCondition>,
    /// Deletes every document that matches the filter, before the rest of the
    /// request is applied. Needs the `admin` role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_where: Option<Filter>,
    /// Patches every document that matches a filter, after `delete_where` and
    /// before the rest of the request. Needs the `admin` role.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_where: Option<PatchWhere>,
}

fn write_key<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    String::deserialize(d).map(Some)
}

/// A fresh idempotency key for an existing, published namespace.
#[derive(Debug, Serialize, JsonSchema)]
pub struct WriteKey {
    pub idempotency_key: String,
}

fn conditions<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<BTreeMap<String, WriteCondition>, D::Error> {
    // The whole map is read first: of a repeated id only the last is checked.
    BTreeMap::<String, Value>::deserialize(d)?
        .into_iter()
        .map(|(id, value)| {
            WriteCondition::deserialize(value)
                .map(|condition| (id, condition))
                .map_err(serde::de::Error::custom)
        })
        .collect()
}

/// The `patch_where` member of a write.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PatchWhere {
    pub filter: Filter,
    /// A patch row without its `id`: attributes and `readers`, never a text.
    pub set: Map<String, Value>,
}

/// Explicit changes and filter matches for this request.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct WriteResponse {
    pub upserted: u64,
    pub deleted: u64,
    /// Present when the request has patches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patched: Option<u64>,
    /// The patches and conditional changes that did not apply; present when the request has any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub skipped: Option<u64>,
    /// Documents matching `delete_where` before explicit changes, present when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete_where_matched: Option<u64>,
    /// Documents matching `patch_where` after filter deletes and before explicit changes, present when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub patch_where_matched: Option<u64>,
}

/// The body of `DELETE /v1/namespaces/{namespace}`: the name, repeated.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteNamespaceRequest {
    pub namespace: String,
}

/// The body of `PATCH /v1/namespaces/{namespace}`: freezes the namespace or thaws it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PatchNamespaceRequest {
    /// `true` refuses writes and connector syncs; `false` allows them again.
    pub read_only: bool,
}

/// What a namespace switch answers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PatchNamespaceResponse {
    pub namespace: String,
    pub read_only: bool,
    /// `false` when the namespace was already so.
    pub changed: bool,
}

/// What a namespace deletion answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DeleteNamespaceResponse {
    pub deleted: bool,
}

/// The body of an error answer of the reader and of the writer's namespace routes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ErrorBody {
    /// A code that [`docs/http-api.md`](../docs/http-api.md) lists.
    pub error: String,
    /// With `invalid_argument`, when it can be named: the member of the body that failed, as a path in the route's request schema such as `caps[1].max`. Never a value of the body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub member: Option<String>,
}

impl Body for QueryRequest {
    fn flat(bytes: &[u8]) -> Option<Self> {
        crate::mcp::flat_query(bytes)
    }

    fn refusal_in_parts(object: &Map<String, Value>) -> Option<Refused> {
        refusal_of_part::<SearchInput>(object)
            .or_else(|| refusal_of_part::<QueryMembers>(object))
            .or_else(|| refusal_of_member::<Option<Consistency>>(object, "consistency"))
    }
}

impl Body for FetchRequest {
    fn refusal_in_parts(object: &Map<String, Value>) -> Option<Refused> {
        refusal_of_part::<FetchInput>(object)
            .or_else(|| refusal_of_member::<Option<Consistency>>(object, "consistency"))
    }
}

impl Body for AggregateRequest {
    fn refusal_in_parts(object: &Map<String, Value>) -> Option<Refused> {
        refusal_of_part::<AggregateInput>(object)
            .or_else(|| refusal_of_member::<Option<Consistency>>(object, "consistency"))
    }
}

impl Body for RecallRequest {
    fn refusal_in_parts(object: &Map<String, Value>) -> Option<Refused> {
        refusal_of_part::<RecallInput>(object)
            .or_else(|| refusal_of_member::<Option<Consistency>>(object, "consistency"))
    }
}

impl Body for DeleteNamespaceRequest {}

impl Body for PatchNamespaceRequest {}
