//! Read only through the trusted HTTP reader. Never open local storage.
mod read;
use super::fail;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fyrr_core::config::{is_api_key_secret, is_namespace_name, secure_url};
use fyrr_core::exit;
use fyrr_core::http_api::QueryRequest;
use fyrr_core::limits::{Json, json_len};
use fyrr_core::mcp::{
    FetchOutput, FetchedDocument, Lane, McpTime, SearchHit, SearchInput, SearchOutput,
};
use serde::{Deserialize, Serialize};
#[cfg(feature = "writer-support")]
use std::io::IsTerminal;
use std::io::Write;
use std::process::ExitCode;

const MAX_REPLY: usize = 8192;
/// The full client parses no longer file, so a lookup stops reading there.
pub const MAX_SOURCE: u64 = 256 * 1024;
// Room for two 4096-byte queries even with every ASCII byte escaped as \uXXXX.
const MAX_INPUT: u64 = 64 * 1024;

/// Search a shared reader with one JSON object on stdin.
#[derive(Debug, clap::Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct ContextArgs {
    #[command(subcommand)]
    command: Option<Command>,
    /// Ask for 10 hits and 5 excerpts of 1200 characters per query. Still at most 8 KiB.
    #[arg(long)]
    expand: bool,
}

#[derive(Debug, clap::Subcommand)]
enum Command {
    /// Read evidence from stdin JSON with evidence_ref, evidence_refs, uri, file_uri or cursor.
    #[cfg_attr(
        feature = "writer-support",
        command(
            after_help = "For a GitHub file_uri, add definition to find an exact simple or qualified name in the indexed file. \
                          A long file also needs \"read_all\":true, which can send up to 64 requests. \
                          So does every shell file, even if its name ends in .sh, and a Python or shell script \
                          without an extension, because its name does not show the language. \
                          Without \"read_all\":true, fyrr refuses these as invalid_input and sends nothing. \
                          Without a reader, a file_uri from a local Git search works the same way and sends nothing, \
                          but a shell file there gives incomplete."
        )
    )]
    Read,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Input {
    Question { question: String },
    Ticket { title: String, excerpt: String },
}

fn request(expand: bool) -> Option<QueryRequest> {
    let (query, queries) = match super::input(MAX_INPUT)? {
        Input::Question { question } => (Some(question), None),
        Input::Ticket { title, excerpt } => (None, Some(vec![title, excerpt])),
    };
    let (limit, text_hits, excerpt_chars) = if expand { (10, 5, 1200) } else { (3, 2, 320) };
    let request = QueryRequest::from(SearchInput {
        query,
        queries,
        limit: Some(limit),
        text_hits: Some(text_hits),
        excerpt_chars: Some(excerpt_chars),
        ..SearchInput::default()
    });
    request.validate().ok()?;
    Some(request)
}

/// Only the full client can prepare a syntax lookup for a single file.
pub trait Lookup {
    /// Whether the delivered start of the file still allows an answer. If not,
    /// no further page is worth a request.
    fn possible(&self, start: &FetchedDocument) -> bool;
    fn answer(&self, file: &FetchOutput) -> serde_json::Value;
}
type Definition = fn(&str, String, u8) -> Option<Box<dyn Lookup>>;

pub fn run(args: &ContextArgs) -> ExitCode {
    dispatch(args, None)
}

#[cfg(feature = "writer-support")]
pub fn run_with_definitions(args: &ContextArgs, definition: Definition) -> ExitCode {
    dispatch(args, Some(definition))
}

/// A local lookup's reply under the same limit as one from a reader.
#[cfg(feature = "writer-support")]
pub fn bounded(reply: serde_json::Value) -> serde_json::Value {
    read::bounded(reply)
}

#[cfg(feature = "writer-support")]
impl ContextArgs {
    pub fn is_read(&self) -> bool {
        self.command.is_some()
    }
}

/// The citation and name on stdin for a lookup in the caller's own Git index.
/// Anything else still fails for lack of a reader, and never waits for a terminal.
/// Call this only without a reader configuration.
#[cfg(feature = "writer-support")]
pub fn local_definition(is_name: fn(&str) -> bool) -> Result<(String, String), ExitCode> {
    let input = if std::io::stdin().is_terminal() {
        None
    } else {
        super::input(MAX_INPUT)
    };
    match input {
        Some(read::Input::Definition(input)) if input.file_uri.starts_with("fyrr-git://") => {
            if !is_name(&input.definition) {
                return Err(fail(exit::USAGE, "invalid_input"));
            }
            Ok((input.file_uri, input.definition))
        }
        _ => Err(fail(exit::CONFIG, "configuration_invalid")),
    }
}

fn dispatch(args: &ContextArgs, definition: Option<Definition>) -> ExitCode {
    match execute(args, definition) {
        Ok(bytes) if std::io::stdout().write_all(&bytes).is_ok() => ExitCode::SUCCESS,
        Ok(_) => ExitCode::from(exit::FAILURE),
        Err(Error::Invalid) => fail(exit::USAGE, "invalid_input"),
        Err(Error::Config) => fail(exit::CONFIG, "configuration_invalid"),
        Err(Error::Reader | Error::Stale) => fail(exit::FAILURE, "reader_unavailable"),
    }
}

enum Error {
    Invalid,
    Config,
    Reader,
    Stale,
}

fn execute(args: &ContextArgs, definition: Option<Definition>) -> Result<Vec<u8>, Error> {
    let search = if args.command.is_none() {
        Some(request(args.expand).ok_or(Error::Invalid)?)
    } else {
        None
    };
    let env = |name| std::env::var(name).unwrap_or_default();
    let namespace = env("FYRR_NAMESPACE");
    let key = env("FYRR_API_KEY");
    let mut url = secure_url(&env("FYRR_READER"))
        .filter(|url| url.path() == "/" && is_namespace_name(&namespace) && is_api_key_secret(&key))
        .ok_or(Error::Config)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|_| Error::Reader)?;
    let mut bytes = if let Some(request) = search {
        url.set_path(&format!("/v1/namespaces/{namespace}/query"));
        let output = runtime
            .block_on(post(url, &key, &request))
            .map_err(|_| Error::Reader)?;
        answer(&namespace, output).ok_or(Error::Reader)?
    } else {
        url.set_path(&format!("/v1/namespaces/{namespace}/fetch"));
        let reply = runtime.block_on(read::run(
            super::input(MAX_INPUT).ok_or(Error::Invalid)?,
            definition,
            &namespace,
            url,
            &key,
        ))?;
        serde_json::to_vec(&reply).map_err(|_| Error::Reader)?
    };
    bytes.push(b'\n');
    (bytes.len() <= MAX_REPLY)
        .then_some(bytes)
        .ok_or(Error::Reader)
}

async fn post<T: serde::de::DeserializeOwned>(
    url: url::Url,
    key: &str,
    request: &impl Serialize,
) -> Result<T, Error> {
    let response = super::post(url, key, request)
        .await
        .map_err(|_| Error::Reader)?;
    let status = response.status();
    let bytes = crate::bounded_body(response, 16 * 1024 * 1024)
        .await
        .map_err(|_| Error::Reader)?;
    match status {
        reqwest::StatusCode::OK => serde_json::from_slice(&bytes).map_err(|_| Error::Reader),
        reqwest::StatusCode::CONFLICT => Err(Error::Stale),
        reqwest::StatusCode::BAD_REQUEST
            if serde_json::from_slice::<fyrr_core::http_api::ErrorBody>(&bytes)
                .is_ok_and(|e| e.error == "invalid_argument") =>
        {
            Err(Error::Invalid)
        }
        _ => Err(Error::Reader),
    }
}

#[derive(Serialize)]
struct Answer {
    committed_at: McpTime,
    stale_version: bool,
    degraded: Vec<Lane>,
    truncated: bool,
    hits: Vec<Citation>,
}

#[derive(Serialize)]
struct Citation {
    #[serde(skip_serializing_if = "Option::is_none")]
    query_index: Option<u32>,
    source_id: String,
    root_id: String,
    record_id: String,
    revision: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    uri: Option<String>,
    evidence_ref: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    excerpt: Option<String>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    head_only: bool,
}

fn link<'a>(record: Option<&'a str>, source: &'a str) -> Option<&'a str> {
    record.into_iter().chain([source]).find(|value| {
        url::Url::parse(value).is_ok_and(|url| {
            matches!(url.scheme(), "http" | "https")
                && url.username().is_empty()
                && url.password().is_none()
        })
    })
}

fn citation(namespace: &str, hit: SearchHit) -> Option<Citation> {
    let start = hit.excerpt.as_ref().map_or(0, |e| e.start);
    // A location, never authority. A read must check namespace and permissions again.
    let fields = (
        namespace,
        &hit.source_id,
        &hit.root_id,
        &hit.record_id,
        &hit.revision,
        start,
    );
    let evidence_ref = format!(
        "v1.{}",
        URL_SAFE_NO_PAD.encode(serde_json::to_vec(&fields).ok()?)
    );
    let uri = link(hit.record_uri.as_deref(), &hit.source_uri).map(str::to_owned);
    Some(Citation {
        query_index: hit.query_index,
        source_id: hit.source_id,
        root_id: hit.root_id,
        record_id: hit.record_id,
        revision: hit.revision,
        uri,
        evidence_ref,
        head_only: hit.excerpt.as_ref().is_some_and(|e| e.head_only),
        excerpt: hit.excerpt.map(|e| e.text),
    })
}

fn answer(namespace: &str, output: SearchOutput) -> Option<Vec<u8>> {
    let metadata = output.metadata;
    let mut answer = Answer {
        committed_at: metadata.committed_at,
        stale_version: metadata.stale_version,
        degraded: metadata.degraded,
        truncated: output.truncated.is_some() || metadata.omitted_bytes > 0,
        hits: Vec::new(),
    };
    for hit in output.hits {
        answer.hits.push(citation(namespace, hit)?);
        if json_len(&answer, Json::Compact) < MAX_REPLY {
            continue;
        }
        // Keep the ranked prefix. Count escapes, the changed flag and the final LF.
        answer.truncated = true;
        let mut excess = (json_len(&answer, Json::Compact) + 1).saturating_sub(MAX_REPLY);
        if let Some(text) = &mut answer.hits.last_mut()?.excerpt {
            excess = trim(text, excess);
        }
        if excess > 0 {
            answer.hits.pop();
        }
        break;
    }
    serde_json::to_vec(&answer).ok()
}

// JSON escapes and multibyte characters can cost more than one byte.
fn trim(text: &mut String, mut excess: usize) -> usize {
    while excess > 0
        && let Some(ch) = text.pop()
    {
        excess = excess.saturating_sub(json_len(&ch, Json::Compact) - 2);
    }
    excess
}
