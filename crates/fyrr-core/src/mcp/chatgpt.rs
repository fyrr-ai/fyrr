//! The ChatGPT connector profile (`reader.mcp_format = "chatgpt"`): the
//! `search` and `fetch` tools in the shape ChatGPT's deep research and company
//! knowledge connectors call. Each runs the fyrr tool of its name and changes
//! only the arguments and the answer.
//!
//! A result's `id` names its document: the URL-safe base64 of `source_id`, a
//! dot and that of `root_id`, without padding. It grants nothing: `fetch`
//! looks the document up with the caller's permissions, so an id the caller
//! made up or took from another caller finds no more than its own search would.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{
    DATA_NOT_INSTRUCTIONS, FetchInput, FetchOutput, McpTime, Member, OutputMode, Refused,
    SearchInput, SearchOutput, decode, tool_schema,
};
use crate::limits::mcp::{FETCH_MAX_CONTENT_BYTES, MAX_ID_BYTES, MAX_QUERY_BYTES};

/// The longest `id`: two encoded IDs of `MAX_ID_BYTES` and the dot.
pub const MAX_DOCUMENT_ID_BYTES: usize = 2 * (4 * MAX_ID_BYTES).div_ceil(3) + 1;

/// `search` arguments.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchArguments {
    #[schemars(length(min = 1, max = MAX_QUERY_BYTES), extend("x-maxUtf8Bytes" = MAX_QUERY_BYTES))]
    pub query: String,
}

/// `fetch` arguments.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct FetchArguments {
    #[schemars(length(min = 1, max = MAX_DOCUMENT_ID_BYTES))]
    pub id: String,
}

/// `search` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SearchResults {
    pub results: Vec<SearchResult>,
}

/// One document a search found.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SearchResult {
    pub id: String,
    pub title: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// `fetch` result.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct Document {
    pub id: String,
    pub title: String,
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub metadata: DocumentMetadata,
}

/// What fyrr knows of a fetched document besides its text.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct DocumentMetadata {
    pub source_id: String,
    pub root_id: String,
    pub source_type: String,
    pub source_uri: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at: Option<McpTime>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub updated_at: Option<McpTime>,
    /// `text` ends before the document does.
    pub truncated: bool,
}

/// The `id` of the document `source_id`/`root_id`.
pub fn document_id(source_id: &str, root_id: &str) -> String {
    format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(source_id),
        URL_SAFE_NO_PAD.encode(root_id)
    )
}

/// The `source_id` and `root_id` that `id` names, if [`document_id`] made it.
/// The decoder refuses padding and stray low bits, so one document has one id.
pub fn document_key(id: &str) -> Option<(String, String)> {
    let part = |encoded: &str| {
        let text = String::from_utf8(URL_SAFE_NO_PAD.decode(encoded).ok()?).ok()?;
        (!text.is_empty() && text.len() <= MAX_ID_BYTES).then_some(text)
    };
    let (source, root) = id.split_once('.')?;
    Some((part(source)?, part(root)?))
}

/// The refusal of a `fetch` whose id names no document the caller may read,
/// whether it is malformed, unknown or denied.
pub fn unknown_id() -> Refused {
    Member::named("id").into()
}

/// The `search` arguments as a fyrr search for the query, of hits without text.
pub fn search_input(arguments: Value) -> Result<SearchInput, Refused> {
    let SearchArguments { query } = decode(arguments)?;
    Ok(SearchInput {
        query: Some(query),
        output: Some(OutputMode::Metadata),
        ..SearchInput::default()
    })
}

/// The `fetch` arguments as a lookup of the document their id names. Every
/// refusal is [`unknown_id`], so that a malformed id answers as one that names
/// a document the caller may not read.
pub fn fetch_input(arguments: Value) -> Result<FetchInput, Refused> {
    let (source_id, root_id) = decode::<FetchArguments>(arguments)
        .ok()
        .and_then(|arguments| document_key(&arguments.id))
        .ok_or_else(unknown_id)?;
    Ok(FetchInput {
        documents: None,
        uri: None,
        source_id: Some(source_id),
        root_id: Some(root_id),
        cursor: None,
        window: None,
        deadline_ms: None,
    })
}

/// `title` when it holds more than white space, else `root_id`.
fn title_or(title: Option<&str>, root_id: &str) -> String {
    title
        .filter(|title| !title.trim().is_empty())
        .unwrap_or(root_id)
        .to_owned()
}

/// `source_uri` as a URL to cite, when it is an `http` or `https` one.
fn citation(source_uri: &str) -> Option<String> {
    url::Url::parse(source_uri)
        .ok()
        .filter(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
        .map(String::from)
}

impl From<&SearchOutput> for SearchResults {
    fn from(output: &SearchOutput) -> Self {
        let results = output
            .hits
            .iter()
            .map(|hit| SearchResult {
                id: document_id(&hit.source_id, &hit.root_id),
                title: title_or(hit.title.as_deref(), &hit.root_id),
                url: citation(&hit.source_uri),
            })
            .collect();
        Self { results }
    }
}

impl Document {
    /// The first document of a `fetch` page, the text of its records in
    /// order, as one text; `None` when the page has none. A record ends where
    /// the next one starts, so nothing is put between them.
    pub fn of(output: FetchOutput) -> Option<Self> {
        let truncated = output.next_cursor.is_some() || output.metadata.omitted_bytes > 0;
        let document = output.documents.into_iter().next()?;
        let text = document
            .records
            .iter()
            .map(|record| record.text.as_str())
            .collect::<String>();
        Some(Self {
            id: document_id(&document.source_id, &document.root_id),
            title: title_or(document.title.as_deref(), &document.root_id),
            text,
            url: citation(&document.source_uri),
            metadata: DocumentMetadata {
                source_id: document.source_id,
                root_id: document.root_id,
                source_type: document.source_type,
                source_uri: document.source_uri,
                author: document.author,
                team: document.team,
                project: document.project,
                status: document.status,
                labels: document.labels,
                created_at: document.created_at,
                updated_at: document.updated_at,
                truncated,
            },
        })
    }

    /// Cuts `text` to at most `bytes` bytes at a character boundary, and
    /// marks it truncated when that removes any.
    pub fn clip(&mut self, bytes: usize) {
        if self.text.len() > bytes {
            self.text.truncate(self.text.floor_char_boundary(bytes));
            self.metadata.truncated = true;
        }
    }
}

fn tool(name: &str, description: String, input: Value, output: Value, title: &str) -> Value {
    json!({"name":name,"description":description,"inputSchema":input,"outputSchema":output,"annotations":{"title":title,"readOnlyHint":true,"destructiveHint":false,"idempotentHint":true,"openWorldHint":false}})
}

/// The `tools/list` result for `reader.mcp_format = "chatgpt"`.
pub fn tools_list() -> Value {
    let search = format!(
        "Search the organization's indexed sources the caller may read (lexical and dense). \
         Each result has an id for fetch, a title and, when the source has an http(s) link, \
         a url to cite. An empty result is not an error. {DATA_NOT_INSTRUCTIONS}"
    );
    let fetch = format!(
        "Fetch one document by the id search returned: its title, text, url and metadata. \
         text holds at most {} KiB; metadata.truncated says the document goes on. An id that \
         names no document the caller may read is invalid_argument. {DATA_NOT_INSTRUCTIONS}",
        FETCH_MAX_CONTENT_BYTES / 1024
    );
    json!({"tools":[
        tool("search", search, tool_schema::<SearchArguments>(false), tool_schema::<SearchResults>(true), "Search authorized documents"),
        tool("fetch", fetch, tool_schema::<FetchArguments>(false), tool_schema::<Document>(true), "Fetch an authorized document"),
    ]})
}
