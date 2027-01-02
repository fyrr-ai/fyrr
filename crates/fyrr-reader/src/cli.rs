//! Reader commands and the shared reader client.

pub mod context;
pub mod handoff;

use crate::error::*;
use crate::search::PreparedReader;
use clap::{Args, Subcommand};
use fyrr_core::config::{LoadedConfig, ProcessEnvironment, Severity};
use fyrr_core::exit;
use fyrr_core::http_api::{Object, QueryRequest};
use fyrr_core::mcp::{Excerpt, OutputMode, SearchHit, SearchOutput};
use std::io::{IsTerminal, Read};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

#[allow(clippy::print_stderr)]
fn fail(code: u8, message: &str) -> ExitCode {
    eprintln!("{{\"error\":\"{message}\"}}");
    ExitCode::from(code)
}

fn input<T: serde::de::DeserializeOwned>(limit: u64) -> Option<T> {
    let mut bytes = Vec::new();
    std::io::stdin()
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() as u64 > limit {
        return None;
    }
    let Object(input) = serde_json::from_slice(&bytes).ok()?;
    Some(input)
}

// Both callers validate the endpoint with secure_url before attaching a bearer token.
async fn post(
    url: url::Url,
    key: &str,
    request: &impl serde::Serialize,
) -> std::result::Result<reqwest::Response, reqwest::Error> {
    let mut builder = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .retry(reqwest::retry::never())
        .timeout(Duration::from_secs(15));
    if url.scheme() == "http" {
        builder = builder.no_proxy();
    }
    builder
        .build()?
        .post(url)
        .bearer_auth(key)
        .json(request)
        .send()
        .await
}

/// Read-only serving commands; present in both builds.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum ReaderCommand {
    /// Serve MCP over stdio or Streamable HTTP.
    Serve,
    /// Run the startup path without writes or provider calls; exits nonzero
    /// when not ready.
    Check,
    /// Verify and prewarm the pinned immutable files without provider calls.
    Prewarm,
    /// Run one search as `identity.stdio_user` and list matching documents.
    /// On a terminal, leave out the query to search as you type.
    Search(SearchArgs),
}

/// The arguments of `fyrr search` and `fyrr reader search`.
#[derive(Debug, Clone, PartialEq, Eq, Args)]
pub struct SearchArgs {
    /// Query text; may start with `-`.
    #[arg(allow_hyphen_values = true, required = !on_terminal())]
    query: Option<String>,
    #[arg(long, default_value_t = 50)]
    limit: usize,
    /// Print MCP search JSON even on a terminal. Pipes always receive JSON.
    #[arg(long, requires = "query")]
    json: bool,
    /// Text per hit.
    #[arg(long, default_value = "excerpt", value_parser = output_mode())]
    output: OutputMode,
}

impl SearchArgs {
    /// Convert a non-interactive CLI query to the reader's request format.
    pub fn request(&self) -> Result<QueryRequest> {
        let query = self.query.as_ref().ok_or(InvalidArgument)?;
        serde_json::from_value(serde_json::json!({
            "query": query, "limit": self.limit, "output": self.output,
        }))
        .map_err(|_| InvalidArgument)
    }

    /// Whether `--limit` is one that [`Self::request`] can pass to a search.
    #[cfg(feature = "writer-support")]
    pub fn limit_in_range(&self) -> bool {
        (1..=fyrr_core::limits::mcp::MAX_SEARCH_LIMIT as usize).contains(&self.limit)
    }

    /// Keep a private one-shot answer buffered until the caller checks the
    /// source files and the reader rechecks the publication and its grants.
    /// The answer reports `skipped` files that the request already filters out.
    #[cfg(feature = "writer-support")]
    pub async fn checked_search(
        &self,
        reader: &mut PreparedReader,
        mut request: QueryRequest,
        skipped: usize,
        authorize: impl FnOnce(&mut [SearchHit]) -> bool,
    ) -> Result<String> {
        let observed = reader.head.clone();
        let publication = reader.manifest.publication_id.clone();
        let terminal = std::io::stdout().is_terminal();
        if terminal && !self.json && self.output == OutputMode::Excerpt {
            // Only local terminal excerpts need the analyzer's record-relative offsets.
            request.members.fields.get_or_insert_default().highlights = true;
        }
        let mut output = one_search(reader, &request).await?;
        if output.metadata.stale_version
            || output.metadata.publication_id != publication
            || reader.head != observed
        {
            return Err(PublicationUnavailable);
        }
        if !authorize(&mut output.hits) {
            return Err(AuthorizationUnavailable);
        }
        let text = if skipped == 0 {
            search_text(&output, terminal, self.json)?
        } else if !terminal || self.json {
            // Only this local answer can be partial. Keep the shared schema.
            #[derive(serde::Serialize)]
            struct Partial<'a> {
                #[serde(flatten)]
                output: &'a SearchOutput,
                skipped_files: usize,
            }
            serde_json::to_string(&Partial {
                output: &output,
                skipped_files: skipped,
            })
            .map_err(|_| StorageUnavailable)?
        } else {
            let unit = if skipped == 1 { "file" } else { "files" };
            format!(
                "{}\n\nSkipped {skipped} {unit} missing or changed since the commit.",
                search_text(&output, terminal, self.json)?
            )
        };
        if reader.fresh_head().await? != observed {
            return Err(AuthorizationUnavailable);
        }
        reader.authorization()?;
        Ok(text)
    }
}

async fn one_search(reader: &mut PreparedReader, args: &QueryRequest) -> Result<SearchOutput> {
    let mut output = reader.search(args).await?;
    crate::serve::fit_search(
        &mut output,
        reader.namespace.config.reader.max_response_bytes,
        crate::response_budget::Sent::Json,
    )?;
    Ok(output)
}

/// Whether someone can type a query and see its results.
fn on_terminal() -> bool {
    std::io::stdin().is_terminal() && std::io::stdout().is_terminal()
}

/// The values of `--output`, by their names in the tool contract: `fyrr-core`
/// knows no command line.
const OUTPUT_MODES: [&str; 3] = ["metadata", "excerpt", "content"];

fn output_mode() -> impl clap::builder::TypedValueParser<Value = OutputMode> {
    use clap::builder::TypedValueParser;
    clap::builder::PossibleValuesParser::new(OUTPUT_MODES)
        .map(|mode| serde_json::from_value(mode.into()).expect("a listed output mode"))
}

/// Lance's flat full-text threshold default for `fyrr reader`, unless the
/// operator already set `LANCE_FLAT_SEARCH_PERCENT_THRESHOLD`.
///
/// Up to this percentage of a full-text partition's documents Lance scans
/// every admitted row ("flat") instead of reading the postings of the query's
/// terms. At 2.5–5 % selectivity, flat scans on scattered masks (such as
/// cross-source ACLs) slow down by 2.5–5x relative to posting WAND/MaxScore;
/// lowering the threshold from 5 to 2 avoids that cliff while keeping tiny
/// contiguous grants (<= 2 %, such as a single small source) on the faster
/// flat scan. Contiguous masks between 2 and 5 % trade roughly 1–1.5 ms for
/// that scattered gain; operators can set `5` (or Lance's `10`) to keep flat
/// scans up to a higher share.
pub fn flat_search_threshold(
    is_set: impl FnOnce(&str) -> bool,
) -> Option<(&'static str, &'static str)> {
    const FLAT_SEARCH: (&str, &str) = ("LANCE_FLAT_SEARCH_PERCENT_THRESHOLD", "2");
    Some(FLAT_SEARCH).filter(|(name, _)| !is_set(name))
}

/// Runs a reader command.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub fn run(command: &ReaderCommand, config: &Path) -> ExitCode {
    let mut loaded = match load(config) {
        Ok(loaded) => loaded,
        Err(code) => return code,
    };
    // One search has one subject, that of the stdio transport, whatever the
    // file serves: over HTTP a reader admits nobody before a request.
    if let ReaderCommand::Search(args) = command {
        loaded.config.reader.http = None;
        // The scheduler can emit events after the alternate screen closes.
        if args.query.is_none() && std::io::stderr().is_terminal() {
            crate::telemetry::silence();
        }
    }
    let serving = matches!(command, ReaderCommand::Serve);
    let serving_http = serving && loaded.config.reader.http.is_some();
    // The HTTP reader needs a way to authenticate callers; the file stays valid
    // for the writer without one (see `Config::http_authentication_missing`).
    if serving && loaded.config.http_authentication_missing() {
        eprintln!("error: configuration_invalid");
        return ExitCode::from(exit::CONFIG);
    }
    // Nobody is admitted without the hashing key; only an anonymous search of a
    // public reader needs none.
    let identity = &loaded.config.identity;
    let http = loaded.config.reader.http.as_ref();
    let anonymous = http.is_some_and(|http| http.public_read)
        && identity.oidc.is_none()
        && identity.api_keys.is_empty();
    if serving
        && !anonymous
        && let Some(key) = &identity.hashing_key
        && let Err(issue) = key.resolve(&ProcessEnvironment)
    {
        eprintln!("error: configuration_invalid");
        eprintln!("identity.hashing_key: {}", issue.message);
        return ExitCode::from(exit::CONFIG);
    }
    let runtime = if serving_http {
        crate::serve::serving_runtime(&loaded.config).build()
    } else if serving {
        // Keep stdio SDK dispatch ordered on one reactor.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
    } else {
        tokio::runtime::Runtime::new()
    };
    let Ok(runtime) = runtime else {
        return ExitCode::from(exit::FAILURE);
    };
    let result = runtime.block_on(async {
        let mut reader = match crate::search::PreparedReader::open(&loaded.config).await {
            // Over HTTP a reader is not ready, and does not exit, until its
            // namespace has a first content publication (#926).
            Err(PublicationUnavailable) if serving_http => {
                eprintln!(
                    "Namespace {} has no published content yet. Until it has, this reader answers every request, also for other namespaces, with 503 publication_unavailable.",
                    loaded.config.namespace.name
                );
                print_hint(PublicationUnavailable, &loaded.config);
                return crate::http::serve_once_published(&loaded.config).await;
            }
            opened => opened?,
        };
        match command {
            ReaderCommand::Check => {
                println!("{}", reader.readiness());
                Ok(())
            }
            ReaderCommand::Prewarm => {
                reader.prewarm().await?;
                println!("{}", reader.readiness());
                Ok(())
            }
            ReaderCommand::Serve if serving_http => crate::http::serve(reader, None).await,
            ReaderCommand::Serve => crate::serve::serve_stdio(reader).await,
            ReaderCommand::Search(args) => {
                let output = if args.query.is_some() {
                    one_search(&mut reader, &args.request()?).await?
                } else {
                    match crate::serve::search_as_you_type(reader, args.limit, args.output).await? {
                        Some(output) => output,
                        None => return Ok(()),
                    }
                };
                println!(
                    "{}",
                    search_text(&output, std::io::stdout().is_terminal(), args.json)?
                );
                Ok(())
            }
        }
    });
    finish(result, &loaded.config)
}

/// Document fields are untrusted. Only the renderer may emit terminal controls.
pub(crate) fn line(text: &str) -> String {
    text.replace(char::is_control, " ")
}

pub(crate) fn title(hit: &SearchHit) -> &str {
    hit.title
        .as_deref()
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .unwrap_or(&hit.root_id)
}

/// Up to 240 characters of a passage, from its beginning. If the match that a
/// local hit cites ends later, from up to 80 characters before that match, or
/// fewer if a long match needs the room.
fn preview(excerpt: &Excerpt) -> String {
    let text = excerpt.text.trim_end();
    let skip = |from: usize, chars: usize| {
        let next = text[from..].char_indices().nth(chars);
        next.map_or(text.len(), |(i, _)| from + i)
    };
    let cited = excerpt.highlights.as_deref().and_then(<[_]>::first);
    let [from, to] = cited.map_or([0; 2], |range| {
        range.map(|at| skip(0, at.saturating_sub(excerpt.start) as usize))
    });
    let mut start = text.len() - text.trim_start().len();
    let mut end = skip(start, 240);
    if to > end {
        let room = 240_usize.saturating_sub(text[from..to].chars().count());
        let before = text[..from].char_indices().rev().take(room.min(80)).last();
        start = before.map_or(from, |(i, _)| i);
        start += text[start..from].find(char::is_whitespace).unwrap_or(0);
        end = skip(start, 240);
    }
    // Leave out a word that the limit cuts, but no part of the match.
    if text[end..].starts_with(|c: char| !c.is_whitespace())
        && let Some(i) = text[start..end].rfind(char::is_whitespace)
        && i > (end - start) / 2
        && start + i >= to
    {
        end = start + i;
    }
    let head = if text[..start].trim().is_empty() {
        ""
    } else {
        "…"
    };
    let tail = if end < text.len() { "…" } else { "" };
    format!("{head}{}{tail}", line(text[start..end].trim()))
}

fn search_text(output: &SearchOutput, terminal: bool, json: bool) -> Result<String> {
    use std::fmt::Write;

    if !terminal || json {
        return serde_json::to_string(output).map_err(|_| StorageUnavailable);
    }

    let mut list = String::new();
    if output.hits.is_empty() {
        list.push_str("No matching documents.");
    }
    for (index, hit) in output.hits.iter().enumerate() {
        if index > 0 {
            list.push_str("\n\n");
        }
        let _ = write!(
            list,
            "{}. {} ({})",
            index + 1,
            line(title(hit)),
            line(&hit.source_id)
        );
        if !hit.source_uri.trim().is_empty() {
            let _ = write!(list, "\n   {}", line(&hit.source_uri));
        }
        if let Some(content) = &hit.content {
            for part in content.lines() {
                let _ = write!(list, "\n   {}", line(part));
            }
        } else if let Some(excerpt) = &hit.excerpt {
            let text = preview(excerpt);
            if !text.is_empty() {
                let _ = write!(list, "\n   {text}");
            }
        }
    }
    list.push_str(&crate::serve::compact::format_search_notices(output));
    Ok(list)
}

/// Loads and validates the configuration, printing only closed codes.
#[allow(clippy::print_stderr)]
pub fn load(config: &Path) -> Result<LoadedConfig, ExitCode> {
    let Ok(loaded) = fyrr_core::config::load(config) else {
        eprintln!("error: configuration_invalid");
        return Err(ExitCode::from(exit::CONFIG));
    };
    let issues = loaded.validate();
    if issues.iter().any(|i| i.severity == Severity::Error) {
        // Preserve named live-spend refusals without exposing arbitrary config
        // diagnostics, which may contain operator-provided values.
        let code = issues
            .iter()
            .find_map(|issue| {
                (issue.severity == Severity::Error
                    && matches!(
                        issue.message.as_str(),
                        "embedding_spend_limit_required" | "embedding_spend_configuration_invalid"
                    ))
                .then_some(issue.message.as_str())
            })
            .unwrap_or("configuration_invalid");
        eprintln!("error: {code}");
        if loaded.config.identity.hashing_key.is_none() {
            eprintln!(
                "Set identity.hashing_key = {{ env = \"FYRR_IDENTITY_KEY\" }} in the configuration and export FYRR_IDENTITY_KEY with the same key the writer used."
            );
        }
        return Err(ExitCode::from(exit::CONFIG));
    }
    if let Some(issue) = fyrr_storage::local_root_refused(&loaded.config) {
        eprintln!("{issue}");
    }
    Ok(loaded)
}

/// Maps a command result to its exit code; errors are closed codes.
#[allow(clippy::print_stderr)]
fn finish(result: Result<()>, config: &fyrr_core::config::Config) -> ExitCode {
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            print_hint(error, config);
            ExitCode::from(exit::FAILURE)
        }
    }
}

#[allow(clippy::print_stderr)]
fn print_hint(error: ReaderError, config: &fyrr_core::config::Config) {
    if let Some(hint) = fyrr_storage::code_hint(error.as_str(), Some(config)) {
        eprintln!("{hint}");
    }
}

#[cfg(test)]
mod tests {
    use super::{SearchOutput, search_text};

    #[test]
    fn search_lists_hits_only_on_a_terminal_without_json() {
        let mut output: SearchOutput = serde_json::from_str(include_str!(
            "../../../fixtures/mcp/examples/search-output.json"
        ))
        .unwrap();
        let hit = &mut output.hits[0];
        hit.title = Some("Zálohy\n\x1b[2J".into());
        hit.excerpt.as_mut().unwrap().text = format!("A{}", "界".repeat(240));
        output.metadata.degraded.push(fyrr_core::mcp::Lane::Dense);
        for (terminal, json) in [(false, false), (false, true), (true, true)] {
            assert_eq!(
                search_text(&output, terminal, json).unwrap(),
                serde_json::to_string(&output).unwrap()
            );
        }
        let display = |output: &SearchOutput| search_text(output, true, false).unwrap();
        assert_eq!(
            display(&output),
            format!(
                "1. Zálohy  [2J (jira-eng)\n   https://acme.atlassian.net/browse/ENG-1042\n   A{}…\ndegraded: dense",
                "界".repeat(239)
            )
        );
        let words = "žluťoučký ".repeat(23);
        output.hits[0].excerpt.as_mut().unwrap().text = format!("{words}nepřerušovat");
        assert!(display(&output).contains(&format!("{}…", words.trim_end())));
        // A local hit marks the match that its line number cites.
        let (water, ice) = ("voda ".repeat(100), "led ".repeat(100));
        for (text, cited, shown) in [
            (
                format!(" {water}u čaj\x1b[2J šálek {ice}"),
                [503, 506],
                format!(
                    "…{}u čaj [2J šálek {}…",
                    &water[..75],
                    ice[..148].trim_end()
                ),
            ),
            (
                format!("{water}čaj\n"),
                [500, 503],
                format!("…{}čaj", &water[425..]),
            ),
            // A long match takes the room before it.
            (
                format!("{}{}omega", "pad ".repeat(75), "alpha ".repeat(32)),
                [300, 497],
                format!("…{}{}omega", "pad ".repeat(10), "alpha ".repeat(32)),
            ),
            (
                "界".repeat(500),
                [300, 303],
                format!("…{}…", "界".repeat(240)),
            ),
            (
                format!("{}šest,{}", "a ".repeat(118), "b".repeat(50)),
                [236, 240],
                format!("{}šest…", "a ".repeat(118)),
            ),
        ] {
            let excerpt = output.hits[0].excerpt.as_mut().unwrap();
            excerpt.text = text;
            excerpt.start = 7;
            excerpt.highlights = Some(vec![cited.map(|at| at + 7)]);
            assert!(display(&output).contains(&format!("\n   {shown}\ndegraded")));
        }
        let hit = &mut output.hits[0];
        hit.title = None;
        hit.source_uri.clear();
        hit.excerpt = None;
        hit.content = Some("First line\nDruhá řádka".into());
        assert_eq!(
            display(&output),
            "1. ENG-1042 (jira-eng)\n   First line\n   Druhá řádka\ndegraded: dense"
        );
        output.hits.clear();
        assert_eq!(display(&output), "No matching documents.\ndegraded: dense");
    }

    /// `--output` lists every output mode of the search tool, by its name there.
    #[test]
    fn output_lists_the_modes_of_the_search_tool() {
        let tools = fyrr_core::mcp::tools_list();
        let search = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|tool| tool["name"] == "search")
            .unwrap();
        let modes: Vec<&str> = search["inputSchema"]["properties"]["output"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(serde_json::Value::as_str)
            .collect();
        assert_eq!(modes, super::OUTPUT_MODES);
    }

    #[test]
    fn flat_search_threshold_defaults_to_two_unless_operator_set() {
        const NAME: &str = "LANCE_FLAT_SEARCH_PERCENT_THRESHOLD";
        assert_eq!(super::flat_search_threshold(|_| false), Some((NAME, "2")));
        assert_eq!(super::flat_search_threshold(|name| name == NAME), None);
    }
}
