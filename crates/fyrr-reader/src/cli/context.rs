//! A single read against a trusted HTTP reader. Never open local storage.
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use fyrr_core::config::{is_api_key_secret, is_namespace_name, secure_url};
use fyrr_core::exit;
use fyrr_core::http_api::{Object, QueryRequest};
use fyrr_core::limits::{Json, json_len};
use fyrr_core::mcp::{Lane, McpTime, SearchHit, SearchInput, SearchOutput};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::process::ExitCode;
use std::time::Duration;

const MAX_REPLY: usize = 8192;
// Room for two 4096-byte queries even with every ASCII byte escaped as \uXXXX.
const MAX_INPUT: u64 = 64 * 1024;

/// Search a shared reader with one JSON object on stdin.
#[derive(Debug, clap::Args)]
pub struct ContextArgs {
    /// Ask for 10 hits and 5 excerpts of 1200 characters per query. Still at most 8 KiB.
    #[arg(long)]
    expand: bool,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Input {
    Question { question: String },
    Ticket { title: String, excerpt: String },
}

fn request(expand: bool) -> Option<QueryRequest> {
    let mut bytes = Vec::new();
    std::io::stdin()
        .take(MAX_INPUT + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > MAX_INPUT {
        return None;
    }
    let Object(input) = serde_json::from_slice(&bytes).ok()?;
    let (query, queries) = match input {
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

#[allow(clippy::print_stderr)]
pub fn run(args: &ContextArgs) -> ExitCode {
    let fail = |code, message: &str| {
        eprintln!("{{\"error\":\"{message}\"}}");
        ExitCode::from(code)
    };
    let Some(request) = request(args.expand) else {
        return fail(exit::USAGE, "invalid_input");
    };
    let env = |name| std::env::var(name).unwrap_or_default();
    let namespace = env("FYRR_NAMESPACE");
    let key = env("FYRR_API_KEY");
    let Some(mut url) = secure_url(&env("FYRR_READER")).filter(|url| {
        url.path() == "/" && is_namespace_name(&namespace) && is_api_key_secret(&key)
    }) else {
        return fail(exit::CONFIG, "configuration_invalid");
    };
    url.set_path(&format!("/v1/namespaces/{namespace}/query"));
    let reply = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .ok()
        .and_then(|runtime| runtime.block_on(query(url, &key, &request)))
        .and_then(|output| answer(&namespace, output));
    let Some(bytes) = reply else {
        return fail(exit::FAILURE, "reader_unavailable");
    };
    if std::io::stdout().write_all(&bytes).is_err() {
        return ExitCode::from(exit::FAILURE);
    }
    ExitCode::SUCCESS
}

async fn query(url: url::Url, key: &str, request: &QueryRequest) -> Option<SearchOutput> {
    let response = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(15))
        .build()
        .ok()?
        .post(url)
        .bearer_auth(key)
        .json(request)
        .send()
        .await
        .ok()?;
    if response.status() != reqwest::StatusCode::OK {
        return None;
    }
    let bytes = crate::bounded_body(response, 16 * 1024 * 1024).await.ok()?;
    serde_json::from_slice(&bytes).ok()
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
    let uri = hit
        .record_uri
        .into_iter()
        .chain([hit.source_uri])
        .find(|value| {
            url::Url::parse(value).is_ok_and(|url| {
                matches!(url.scheme(), "http" | "https")
                    && url.username().is_empty()
                    && url.password().is_none()
            })
        });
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
            while excess > 0
                && let Some(ch) = text.pop()
            {
                excess = excess.saturating_sub(json_len(&ch, Json::Compact) - 2);
            }
        }
        if excess > 0 {
            answer.hits.pop();
        }
        break;
    }
    let mut bytes = serde_json::to_vec(&answer).ok()?;
    bytes.push(b'\n');
    (bytes.len() <= MAX_REPLY).then_some(bytes)
}
