//! The `fyrr reader` subcommands.

use crate::error::*;
use clap::Subcommand;
use fyrr_core::config::{LoadedConfig, ProcessEnvironment, Severity};
use fyrr_core::exit;
use fyrr_core::mcp::OutputMode;
use std::path::Path;
use std::process::ExitCode;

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
    /// Run one search as `identity.stdio_user` and print the same JSON as MCP.
    Search {
        /// Query text; may start with `-`.
        #[arg(allow_hyphen_values = true)]
        query: String,
        #[arg(long, default_value_t = 50)]
        limit: usize,
        /// Text per hit.
        #[arg(long, default_value = "excerpt", value_parser = output_mode())]
        output: OutputMode,
    },
}

/// The values of `--output`, by their names in the tool contract: `fyrr-core`
/// knows no command line.
const OUTPUT_MODES: [&str; 3] = ["metadata", "excerpt", "content"];

fn output_mode() -> impl clap::builder::TypedValueParser<Value = OutputMode> {
    use clap::builder::TypedValueParser;
    clap::builder::PossibleValuesParser::new(OUTPUT_MODES)
        .map(|mode| serde_json::from_value(mode.into()).expect("a listed output mode"))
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
    if matches!(command, ReaderCommand::Search { .. }) {
        loaded.config.reader.http = None;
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
            ReaderCommand::Search {
                query,
                limit,
                output,
            } => {
                let args = serde_json::from_value(
                    serde_json::json!({"query": query, "limit": limit, "output": output}),
                )
                .map_err(|_| InvalidArgument)?;
                let mut output = reader.search(&args).await?;
                crate::serve::fit_search(
                    &mut output,
                    reader.namespace.config.reader.max_response_bytes,
                    crate::response_budget::Sent::Json,
                )?;
                println!(
                    "{}",
                    serde_json::to_string(&output).map_err(|_| StorageUnavailable)?
                );
                Ok(())
            }
        }
    });
    finish(result, &loaded.config)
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
    if let Some(issue) = fyrr_storage::local_root_not_private(&loaded.config) {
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
            if let Some(hint) = fyrr_storage::code_hint(error.as_str(), Some(config)) {
                eprintln!("{hint}");
            }
            ExitCode::from(exit::FAILURE)
        }
    }
}

#[cfg(test)]
mod tests {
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
}
