//! The ChatGPT connector profile (`reader.mcp_format = "chatgpt"`): the
//! `search` and `fetch` tools in the shape ChatGPT's deep research and company
//! knowledge connectors call. Each runs the fyrr tool of its name and changes
//! only the arguments and the answer.
//!
//! An id names a document and, since v0.3.0, a signed match in it. The
//! reader verifies the signature and checks the caller's permissions anew.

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

/// Two base64 IDs, a hex revision and MAC, and their separators.
pub const MAX_DOCUMENT_ID_BYTES: usize = 2 * (4 * MAX_ID_BYTES).div_ceil(3) + 2 * 64 + 3;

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
    /// Only part of the document is present in `text`.
    pub truncated: bool,
    /// The search passage is no longer current. Text starts at the beginning.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub document_changed: bool,
}

/// The `id` of the document `source_id`/`root_id`.
pub fn document_id(source_id: &str, root_id: &str) -> String {
    format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(source_id),
        URL_SAFE_NO_PAD.encode(root_id)
    )
}

/// Decode a document id without a match.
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

/// A match is a digest of the winning record revision and the document
/// revision. Its signature covers the document key as well as the match.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Place {
    pub payload: String,
    pub signature: [u8; 32],
}

impl Place {
    pub fn revision(&self) -> &str {
        self.payload.rsplit('.').next().unwrap_or_default()
    }

    pub fn id(&self) -> String {
        format!("{}.{}", self.payload, hex::encode(self.signature))
    }
}

/// Parse both generations of ids. The reader must verify a place before use.
pub fn fetch_input(arguments: Value) -> Result<(FetchInput, Option<Place>), Refused> {
    let FetchArguments { id } = decode(arguments).map_err(|_| unknown_id())?;
    let (key, place) = if id.matches('.').count() == 3 {
        let (payload, signature) = id.rsplit_once('.').ok_or_else(unknown_id)?;
        let (key, revision) = payload.rsplit_once('.').ok_or_else(unknown_id)?;
        let mut bytes = [0; 32];
        if revision.len() != 64
            || !revision.bytes().all(|b| b.is_ascii_hexdigit())
            || signature.bytes().any(|b| b.is_ascii_uppercase())
            || hex::decode_to_slice(signature, &mut bytes).is_err()
        {
            return Err(unknown_id());
        }
        (
            key,
            Some(Place {
                payload: payload.into(),
                signature: bytes,
            }),
        )
    } else {
        (id.as_str(), None)
    };
    let (source_id, root_id) = document_key(key).ok_or_else(unknown_id)?;
    let input = FetchInput {
        documents: None,
        uri: None,
        source_id: Some(source_id),
        root_id: Some(root_id),
        cursor: None,
        window: None,
        deadline_ms: None,
    };
    input.validate().map_err(|_| unknown_id())?;
    Ok((input, place))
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

impl SearchResults {
    /// Sign a place for each hit without including the query or the text.
    pub fn of<E>(
        output: &SearchOutput,
        mut sign: impl FnMut(&str) -> Result<String, E>,
    ) -> Result<Self, E> {
        let results = output
            .hits
            .iter()
            .map(|hit| {
                let key = document_id(&hit.source_id, &hit.root_id);
                let payload = format!("{key}.{}", hit.revision);
                let signature = sign(&payload)?;
                Ok(SearchResult {
                    id: format!("{payload}.{signature}"),
                    title: title_or(hit.title.as_deref(), &hit.root_id),
                    url: citation(&hit.source_uri),
                })
            })
            .collect::<Result<_, E>>()?;
        Ok(Self { results })
    }
}

impl Document {
    /// The first document of a `fetch` page, the text of its records in
    /// order, as one text; `None` when the page has none. A record ends where
    /// the next one starts, so nothing is put between them.
    pub fn of(output: FetchOutput) -> Option<Self> {
        let truncated = output.window.is_some()
            || output.next_cursor.is_some()
            || output.metadata.omitted_bytes > 0;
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
                document_changed: output.document_changed,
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
         text holds at most {} KiB. When metadata.truncated is true, text is a part around the \
         match. Older ids and changed documents start at the beginning. metadata.document_changed \
         is true when the match is no longer current. An id that \
         names no document the caller may read is invalid_argument. {DATA_NOT_INSTRUCTIONS}",
        FETCH_MAX_CONTENT_BYTES / 1024
    );
    json!({"tools":[
        tool("search", search, tool_schema::<SearchArguments>(false), tool_schema::<SearchResults>(true), "Search authorized documents"),
        tool("fetch", fetch, tool_schema::<FetchArguments>(false), tool_schema::<Document>(true), "Fetch an authorized document"),
    ]})
}
