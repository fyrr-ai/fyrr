//! The `search`, `fetch` and `list_filters` outputs and their response metadata.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{McpTime, is_zero};
use crate::limits::mcp::{MAX_QUERIES, MAX_TELEMETRY_STAGES};
use crate::version::SchemaVersion;

/// `search` result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SearchOutput {
    pub hits: Vec<SearchHit>,
    /// Set when the response budget trimmed text or hits (narrow or lower `limit`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub truncated: Option<Truncation>,
    /// With `query_match` `identifier`: what the `lines` of the hits cover.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identifier: Option<IdentifierMatches>,
    pub metadata: ResponseMetadata,
}

/// Whether the hits show every line with the name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct IdentifierMatches {
    /// True when this answer and the pages before it have every indexed line that the caller may read.
    pub complete: bool,
    /// Send it as `cursor` with the same arguments to go on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    pub note: String,
}

impl IdentifierMatches {
    /// `skipped` says that lines are left out which `next_cursor` does not reach.
    pub fn new(skipped: bool, next_cursor: Option<String>) -> Self {
        let mut note = "Matches by name, not confirmed by a compiler. Uses under another name, \
                        for example after a renamed import, and code that is not indexed are not listed."
            .to_owned();
        if next_cursor.is_some() {
            note.push_str(" More records can hold the name: send cursor = next_cursor.");
        }
        if skipped {
            note.push_str(
                " Some lines are left out: lower limit, narrow the filter or send no text_hits. \
                 Over HTTP, also send group_documents false.",
            );
        }
        Self {
            complete: !skipped && next_cursor.is_none(),
            next_cursor,
            note,
        }
    }
}

/// A line of the record that holds the name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct IdentifierLine {
    /// Unicode codepoints of the record before `text`.
    pub start: u32,
    /// The line, or a part of it around the name when it is longer than `excerpt_chars`.
    pub text: String,
}

/// HTTP attributes are one JSON object. Keep a requested vector packed until
/// encoding, including when a page holds thousands of numbers per hit.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum HitAttributes {
    WithVector {
        #[serde(serialize_with = "vector_numbers")]
        vector: Vec<f32>,
        #[serde(flatten)]
        fields: serde_json::Map<String, Value>,
    },
    Fields(serde_json::Map<String, Value>),
}

// The wire format uses the exact f64 representation of each stored float.
fn vector_numbers<S: serde::Serializer>(values: &[f32], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_seq(values.iter().copied().map(f64::from))
}

/// One hit, in a deterministic total order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SearchHit {
    /// Winning query's zero-based index, present only for multi-query search and sub-queries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(max = MAX_QUERIES - 1))]
    pub query_index: Option<u32>,
    pub source_id: String,
    pub root_id: String,
    pub record_id: String,
    /// Revision token of the record.
    pub revision: String,
    pub source_uri: String,
    /// Direct link to this record, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_uri: Option<String>,
    pub source_type: String,
    pub title: Option<String>,
    pub author: Option<String>,
    pub team: Option<String>,
    pub project: Option<String>,
    pub status: Option<String>,
    pub labels: Vec<String>,
    pub created_at: Option<McpTime>,
    pub updated_at: Option<McpTime>,
    /// Orders hits only.
    pub score: f64,
    pub excerpt: Option<Excerpt>,
    /// With `query_match` `identifier`: every line of the record that holds the name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lines: Option<Vec<IdentifierLine>>,
    /// A match in a returned field, with `fields.snippet` over HTTP.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub snippet: Option<Snippet>,
    pub content: Option<String>,
    /// Typed attributes and vector asked for in `fields`, over HTTP only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub attributes: Option<HitAttributes>,
    /// Raw lexical score, with `fields.scores`; absent when the lexical lane did not find the hit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub lexical_score: Option<f64>,
    /// Raw vector distance, with `fields.scores`; absent when the dense lane did not find the hit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub distance: Option<f64>,
}

/// A lexical match in its original spelling. Absent for vector-only hits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Snippet {
    /// `searchable_text` for the body, otherwise the name of a returned attribute.
    pub field: String,
    /// Zero-based element position for an array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index: Option<u32>,
    #[schemars(length(max = crate::limits::mcp::EXCERPT_CODEPOINTS))]
    pub text: String,
    /// Whole matching tokens as [start, end) in Unicode codepoints of this snippet. Never use as fetch offsets.
    #[schemars(length(min = 1, max = crate::limits::mcp::MAX_HIGHLIGHTS))]
    pub ranges: Vec<[u32; 2]>,
}

/// A literal passage of the record; offsets are Unicode codepoints in the record text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Excerpt {
    pub text: String,
    pub start: u32,
    pub end: u32,
    /// True only when the excerpt shows the beginning and the record continues. No word of the query that found this hit matched the record text after analysis.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub head_only: bool,
    /// `[start, end)` ranges of the tokens that match the query, with `fields.highlights`; offsets as `start` and `end`, at most `MAX_HIGHLIGHTS`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub highlights: Option<Vec<[u32; 2]>>,
}

/// `fetch` result.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FetchOutput {
    pub documents: Vec<FetchedDocument>,
    pub next_cursor: Option<String>,
    /// Whether the text of a window changed; for a list, of any document of this page.
    pub document_changed: bool,
    /// Codepoint range served for a window, after the content limit.
    pub window: Option<ServedWindow>,
    pub metadata: ResponseMetadata,
}

/// A document with its records in order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FetchedDocument {
    /// Per-document window status for a list request; changed records have no text.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub document_changed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window: Option<ServedWindow>,
    pub source_id: String,
    pub root_id: String,
    pub source_uri: String,
    pub source_type: String,
    pub title: Option<String>,
    pub author: Option<String>,
    pub team: Option<String>,
    pub project: Option<String>,
    pub status: Option<String>,
    pub labels: Vec<String>,
    pub created_at: Option<McpTime>,
    pub updated_at: Option<McpTime>,
    /// Untrusted connector metadata.
    pub connector_map: Option<serde_json::Map<String, Value>>,
    pub records: Vec<FetchedRecord>,
}

/// One record's text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FetchedRecord {
    pub record_id: String,
    pub revision: String,
    /// Direct link to this record, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub record_uri: Option<String>,
    pub text: String,
}

/// The span a window request returned.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ServedWindow {
    pub record_id: String,
    pub start: u32,
    pub end: u32,
}

/// `list_filters` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ListFiltersOutput {
    pub projects: FilterValues,
    pub source_types: FilterValues,
    pub authors: FilterValues,
    #[serde(default)]
    pub attributes: std::collections::BTreeMap<String, FilterValues>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub attributes_truncated: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sources: Option<SourceReads>,
    pub metadata: ResponseMetadata,
}

/// The last completed content read by visible source ID. A missing time is unknown.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SourceReads {
    pub last_read_at: std::collections::BTreeMap<String, Option<McpTime>>,
    pub note: String,
}

/// Values the caller may read, or `too_many` beyond 64.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FilterValues {
    pub status: FilterStatus,
    pub values: Vec<FilterValue>,
}

/// `values` (possibly empty: none) or `too_many` (values omitted).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum FilterStatus {
    Values,
    TooMany,
}

/// A filter value with the count of documents the caller may read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct FilterValue {
    pub value: String,
    pub count: u64,
}

/// Metadata on every response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ResponseMetadata {
    pub schema_version: SchemaVersion,
    pub publication_id: String,
    pub committed_at: McpTime,
    /// Lanes skipped by degradation (e.g. dense after a failed query embedding).
    pub degraded: Vec<Lane>,
    /// The answer comes from an older version than the serving head the
    /// reader last read.
    pub stale_version: bool,
    /// UTF-8 bytes omitted by clipping or the payload budget.
    pub omitted_bytes: u64,
    pub telemetry: Telemetry,
}

// Tail hits are dropped first; text of the lowest-ranked hits only as a last resort.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Truncation {
    #[schemars(range(min = 0, max = u64::from(u32::MAX)))]
    pub text_dropped: u32,
    #[schemars(range(min = 0, max = u64::from(u32::MAX)))]
    pub hits_dropped: u32,
}

/// A retrieval lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Lane {
    Dense,
    Lexical,
    Rerank,
}

/// Executed path of a single HTTP search. Only lanes that ran are present.
/// The publication and degraded lanes are in the enclosing response metadata.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SearchDiagnostics {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lexical: Option<LexicalExecution>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dense: Option<DenseExecution>,
    /// The reranking stage ran, including attempts that degraded.
    pub rerank: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LexicalExecution {
    pub candidate_limit: usize,
    /// Rows handed to ranking, or the final page for a direct BM25 page.
    pub retained: usize,
    pub filter: SearchFilter,
    /// The lexical lane ranked and returned the requested page directly.
    pub direct_page: bool,
    /// Another window was fetched for ties or repeated rows.
    pub widened: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DenseExecution {
    pub candidate_limit: usize,
    /// Rows handed to ranking after refinement.
    pub retained: usize,
    pub route: VectorRoute,
    pub filter: SearchFilter,
    /// A partition walk took more than nprobes in at least one segment.
    pub probes_widened: bool,
    /// The configured widening bound stopped a walk early.
    pub probes_cut_short: bool,
    /// A larger candidate pool was used for refinement or a tie retry.
    pub widened: bool,
}

/// How the answering vector search obtained its candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum VectorRoute {
    Indexed,
    ExactRequested,
    ExactFallback,
}

/// Selection applied by the reader, including authorization.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SearchFilter {
    RowMask,
    Sql,
    SqlAndRowMask,
    SelectedRows,
    PartitionRouting,
}

/// Bounded per-request telemetry.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Telemetry {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(skip)]
    pub diagnostics: Option<Box<SearchDiagnostics>>,
    /// Rerank preparation and concurrent provider wait, separate from retrieval.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerank_us: Option<u64>,
    pub cache: CacheState,
    pub queue_wait_ms: u64,
    /// Fixed stage names, microseconds; no query or identity labels.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    #[schemars(length(max = MAX_TELEMETRY_STAGES))]
    pub stage_us: std::collections::BTreeMap<String, u64>,
    /// Requests and bytes on the same bounded stages.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    #[schemars(length(max = MAX_TELEMETRY_STAGES))]
    pub stage_s3_requests: std::collections::BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    #[schemars(length(max = MAX_TELEMETRY_STAGES))]
    pub stage_s3_bytes: std::collections::BTreeMap<String, u64>,
    pub unindexed_rows_scanned: u64,
    /// Authorized rows inspected for this call's document counts, never cached.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub filter_rows_scanned: u64,
    /// Lexical candidates returned, including repeated fetches for cutoff ties.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub lexical_candidates_fetched: u64,
    /// Unresolved lexical cutoff ties at the fixed fetch bound (zero or one).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub lexical_tie_bound_hits: u64,
    /// Dense candidates read, including repeated fetches for cutoff ties.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dense_candidates_fetched: u64,
    /// Unresolved dense cutoff ties, at most one per dense search: at the
    /// fixed fetch bound, or in the last pass of a search whose partition
    /// walk `reader.probe_widening` cut short. A request that runs several
    /// dense searches, such as one with sub-queries, adds theirs.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub dense_tie_bound_hits: u64,
    pub s3_requests: u64,
    pub s3_bytes: u64,
}

/// Cache state of the request.
// `Cold`: it read from object storage; `Warm`: from the local mirror only.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CacheState {
    #[default]
    Hot,
    Warm,
    Cold,
}
