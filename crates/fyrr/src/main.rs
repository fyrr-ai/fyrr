//! The `fyrr` binary provides retrieval, worker handoffs and deployment commands.
//!
//! Built twice: the full build (default feature `writer`) for the `fyrr`
//! image, and the reader-only build (`--no-default-features`) for the
//! `fyrr-reader` image, which links no writer code and answers `fyrr writer …`
//! by explaining that the writer is absent.
//!
//! Exit codes: 0 success, 1 failure, 2 usage error, 69 command unavailable in
//! this build or slice, 78 invalid configuration.
#![allow(clippy::print_stdout, clippy::print_stderr)]

use std::path::{Path, PathBuf};
use std::process::ExitCode;

use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use fyrr_core::config::{
    self, Config, Issue, LoadedConfig, PermissionsMode, ProcessEnvironment, Severity,
};
use fyrr_core::exit;
use fyrr_reader::cli::ReaderCommand;

#[cfg(all(target_os = "linux", not(target_env = "musl")))]
#[global_allocator]
static GLOBAL_ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Default jemalloc configuration for Linux glibc builds.
///
/// Four arenas avoid per-thread arena fragmentation under high request
/// concurrency while keeping lock contention low; decay settings release freed
/// pages on subsequent allocation activity without enabling background threads.
/// Operators can override other options with `_RJEM_MALLOC_CONF`; spawned writer
/// workers set `retain:false` and zero decay to stay within `RLIMIT_DATA`.
#[cfg(all(target_os = "linux", not(target_env = "musl")))]
#[allow(unsafe_code)]
#[used]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static MALLOC_CONF: Option<&'static std::ffi::c_char> = {
    const CONF: &std::ffi::CStr = c"narenas:4,dirty_decay_ms:1000,muzzy_decay_ms:0";
    // SAFETY: `CONF` is a NUL-terminated static C string whose first byte has
    // `'static` lifetime and valid `c_char` alignment, matching jemalloc's
    // `const char *_rjem_malloc_conf` symbol contract.
    Some(unsafe { &*CONF.as_ptr() })
};

/// Hard jemalloc configuration applied after `_RJEM_MALLOC_CONF`.
///
/// Forces `background_thread:false` even if `_RJEM_MALLOC_CONF` requests
/// background threads, keeping process startup single-threaded for
/// `apply_reader_environment` and `fyrr-writer`'s `threads::apply`.
#[cfg(all(target_os = "linux", not(target_env = "musl")))]
#[allow(unsafe_code)]
#[used]
#[unsafe(export_name = "_rjem_malloc_conf_2_conf_harder")]
pub static MALLOC_CONF_HARDER: Option<&'static std::ffi::c_char> = {
    const CONF: &std::ffi::CStr = c"background_thread:false";
    // SAFETY: `CONF` is a NUL-terminated static C string whose first byte has
    // `'static` lifetime and valid `c_char` alignment, matching jemalloc's
    // `const char *_rjem_malloc_conf_2_conf_harder` symbol contract.
    Some(unsafe { &*CONF.as_ptr() })
};

#[cfg(feature = "writer")]
const BUILD: &str = "full";
#[cfg(not(feature = "writer"))]
const BUILD: &str = "reader-only";

const VERSION: &str = if cfg!(feature = "writer") {
    concat!(env!("CARGO_PKG_VERSION"), " (full build)")
} else {
    concat!(env!("CARGO_PKG_VERSION"), " (reader-only build)")
};

/// Authorization-aware retrieval for agents over MCP.
#[derive(Debug, Parser)]
#[command(name = "fyrr", version = VERSION)]
struct Cli {
    /// Configuration file.
    #[arg(long, global = true, env = "FYRR_CONFIG", default_value = "fyrr.toml")]
    config: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Get cited excerpts from a shared reader.
    ///
    /// Set FYRR_READER, FYRR_NAMESPACE and FYRR_API_KEY in the trusted environment.
    /// Send {"question":"..."} or {"title":"...","excerpt":"..."} on stdin.
    Context(fyrr_reader::cli::context::ContextArgs),
    #[command(flatten)]
    Handoff(fyrr_reader::cli::handoff::Command),
    /// Search as `identity.stdio_user`, the same as `fyrr reader search`.
    /// On a terminal, leave out the query to search as you type.
    #[command(visible_alias = "s")]
    Search(fyrr_reader::cli::SearchArgs),
    /// Set up private findings for the worktrees of this Git repository and connect Claude Code and Codex. Does not index files. With `--server`, connect them to the server of your team too.
    #[cfg(feature = "writer")]
    Init {
        /// Connect or disconnect the clients without asking. The Codex entry applies to all repositories.
        #[arg(long)]
        yes: bool,
        /// Address of your team's server, such as https://fyrr.example.com. Works in any folder and applies to all folders. Each client signs in with your browser. With `--remove`, disconnects only this server.
        #[arg(long, value_name = "URL", value_parser = fyrr_writer::project::server_address)]
        server: Option<String>,
        /// Disconnect the clients, then delete the private data of this repository. Asks before each step.
        #[arg(long)]
        remove: bool,
        /// Delete the private data without asking. It cannot be restored.
        #[arg(long, requires = "remove", conflicts_with = "server")]
        delete_data: bool,
    },
    /// Run a command that you approved once by name, and keep its result for 24 hours.
    #[cfg(feature = "writer")]
    Check(fyrr_writer::confirmed::CheckArgs),
    /// Show a command and approve it under a name for `fyrr check` in this repository.
    #[cfg(feature = "writer")]
    Approve(fyrr_writer::confirmed::ApproveArgs),
    /// Give an agent this repository's findings, or search a local folder, over MCP stdio.
    ///
    /// For yourself only. Do not serve a team this way.
    #[cfg(feature = "writer")]
    Mcp {
        /// Directory to index and follow. Without it, serve the findings of the
        /// current Git repository after `fyrr init`.
        folder: Option<PathBuf>,
        /// Allow indexing your home directory or any of its parents, including /.
        #[arg(long, requires = "folder")]
        allow_broad: bool,
        /// Include build directories, .env files and private key files.
        #[arg(long, requires = "folder")]
        include_excluded: bool,
    },
    /// Read-only serving (the fyrr-reader image).
    #[command(subcommand)]
    Reader(ReaderCommand),
    /// Sync, commit, maintenance, audit lookup and administration (full build only).
    #[cfg(feature = "writer")]
    #[command(subcommand)]
    Writer(fyrr_writer::cli::WriterCommand),
    /// Not part of this reader-only build; use the full `fyrr` image.
    #[cfg(not(feature = "writer"))]
    #[command(disable_help_flag = true)]
    Writer {
        #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
        args: Vec<String>,
    },
    /// Validate or show the configuration.
    #[command(subcommand)]
    Config(ConfigCommand),
}

#[derive(Debug, Subcommand)]
enum ConfigCommand {
    /// Validate the file, its cross-field rules and the referenced secrets.
    Check {
        /// Do not require the referenced environment variables to be set.
        #[arg(long)]
        no_env: bool,
    },
    /// Print every effective value with its origin (default, file or env).
    Show,
    /// Print the configuration JSON Schema; the full build joins the
    /// installed connector providers' settings and scope schemas.
    Schema,
}

fn main() -> ExitCode {
    // Keep local-only flags out of the public runner command and its requests.
    let command = Cli::command().mut_subcommand("remember", |command| {
        let incompatible = ["id", "inspect", "replace", "withdraw"];
        command
            .arg(
                clap::arg!(--list "List up to eight current local receipts in ID order (full build only)")
                    .conflicts_with_all(incompatible),
            )
            .arg(
                clap::arg!(--after <ID> "Resume after the last returned ID")
                    .requires("list")
                    .conflicts_with_all(incompatible),
            )
    });
    let command = command.mut_subcommand("recall", |command| {
        command.arg(clap::arg!(--"same-evidence" "Show your local findings that cite the same files or declarations with the same contents, and those citations (full build only)"))
    });
    let mut matches = match command.try_get_matches() {
        Ok(matches) => matches,
        Err(error) => return usage_error(&error),
    };
    let local_only = match matches.subcommand() {
        Some(("remember", args)) if args.get_flag("list") => {
            Some((&["list"][..], args.get_one::<String>("after")))
        }
        Some(("recall", args)) if args.get_flag("same-evidence") => Some((
            &["recall", "--same-evidence"][..],
            args.get_one::<String>("id"),
        )),
        _ => None,
    };
    if local_only.is_some() {
        #[cfg(feature = "writer")]
        if std::env::var_os("FYRR_HANDOFF").is_none()
            && std::env::var_os("FYRR_HANDOFF_KEY").is_none()
            && let Some((argv, id)) = local_only
            && let Some(local) = fyrr_writer::memory::open_local()
        {
            return fyrr_reader::cli::handoff::read_local(argv, id.map(String::as_str), local);
        }
        eprintln!("{{\"error\":\"configuration_invalid\"}}");
        return ExitCode::from(exit::CONFIG);
    }
    let cli = match Cli::from_arg_matches_mut(&mut matches) {
        Ok(cli) => cli,
        Err(error) => return usage_error(&error),
    };
    match &cli.command {
        #[cfg(feature = "writer")]
        Command::Context(args) => {
            fyrr_reader::cli::context::run_with_definitions(args, fyrr_writer::code::definition)
        }
        #[cfg(not(feature = "writer"))]
        Command::Context(args) => fyrr_reader::cli::context::run(args),
        #[cfg(feature = "writer")]
        Command::Handoff(command) => command.run_with_local(fyrr_writer::memory::open_local),
        #[cfg(not(feature = "writer"))]
        Command::Handoff(command) => command.run(),
        Command::Search(args) => {
            apply_reader_environment();
            fyrr_reader::cli::run(&ReaderCommand::Search(args.clone()), &cli.config)
        }
        #[cfg(feature = "writer")]
        Command::Init {
            yes,
            remove: true,
            delete_data,
            server,
        } => fyrr_writer::project::remove(*yes, *delete_data, server.as_deref()),
        #[cfg(feature = "writer")]
        Command::Init { yes, server, .. } => fyrr_writer::project::init(*yes, server.as_deref()),
        #[cfg(feature = "writer")]
        Command::Check(args) => fyrr_writer::confirmed::run(args),
        #[cfg(feature = "writer")]
        Command::Approve(args) => fyrr_writer::confirmed::run_approve(args),
        #[cfg(feature = "writer")]
        Command::Mcp { folder: None, .. } => fyrr_writer::memory::serve(),
        #[cfg(feature = "writer")]
        Command::Mcp {
            folder: Some(folder),
            allow_broad,
            include_excluded,
        } => {
            apply_reader_environment();
            fyrr_writer::folder::run(folder, *allow_broad, *include_excluded)
        }
        Command::Reader(command) => {
            apply_reader_environment();
            fyrr_reader::cli::run(command, &cli.config)
        }
        #[cfg(feature = "writer")]
        Command::Writer(command) => {
            fyrr_writer::cli::run(command, &cli.config, |loaded| config_issues(loaded, false))
        }
        #[cfg(not(feature = "writer"))]
        Command::Writer { .. } => {
            eprintln!(
                "error: this is the reader-only fyrr build (the fyrr-reader image); it contains no writer.\n\
                 Run `fyrr writer …` with the full build (the fyrr image)."
            );
            ExitCode::from(exit::UNAVAILABLE)
        }
        Command::Config(ConfigCommand::Check { no_env }) => config_check(&cli.config, *no_env),
        Command::Config(ConfigCommand::Show) => config_show(&cli.config),
        Command::Config(ConfigCommand::Schema) => config_schema(),
    }
}

/// Sets what the reader's Lance reads from the environment, once per process,
/// unless the operator set it.
///
/// Call it before the first Tokio runtime, Lance call or other thread of the
/// process.
#[allow(unsafe_code)]
fn apply_reader_environment() {
    if let Some((name, value)) =
        fyrr_reader::cli::flat_search_threshold(|name| std::env::var_os(name).is_some())
    {
        // SAFETY: `main` calls this before any runtime or worker thread starts
        // (`MALLOC_CONF_HARDER` also disables jemalloc background threads), so
        // no other thread can read the environment concurrently.
        unsafe { std::env::set_var(name, value) };
    }
}

/// Prints a usage error without the user's arguments: clap's own messages
/// quote whatever was typed (a query, a secret), so the message is built from
/// the error kind and fyrr's definitions (argument names, possible values,
/// suggestions, usage) only.
fn usage_error(error: &clap::Error) -> ExitCode {
    use clap::error::{ContextKind, ErrorKind};
    use std::fmt::Write;
    if matches!(
        error.kind(),
        ErrorKind::DisplayHelp
            | ErrorKind::DisplayVersion
            | ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand
    ) {
        error.exit();
    }
    let mut message = format!("error: {}", error.kind());
    // These kinds name fyrr's own argument definition in InvalidArg; for
    // others (an unknown argument) it holds what the user typed.
    let names_definition = matches!(
        error.kind(),
        ErrorKind::InvalidValue
            | ErrorKind::ValueValidation
            | ErrorKind::MissingRequiredArgument
            | ErrorKind::ArgumentConflict
            | ErrorKind::TooManyValues
            | ErrorKind::TooFewValues
            | ErrorKind::WrongNumberOfValues
            | ErrorKind::NoEquals
    );
    if names_definition && let Some(argument) = error.get(ContextKind::InvalidArg) {
        let _ = write!(message, " ('{argument}')");
    }
    // Value parsers of fyrr report what they expect, never the value.
    if error.kind() == ErrorKind::ValueValidation
        && let Some(source) = std::error::Error::source(error)
    {
        let _ = write!(message, ": {source}");
    }
    if let Some(valid) = error.get(ContextKind::ValidValue) {
        let _ = write!(message, "\n  [possible values: {valid}]");
    }
    for kind in [ContextKind::SuggestedSubcommand, ContextKind::SuggestedArg] {
        if let Some(suggested) = error.get(kind) {
            let _ = write!(message, "\n  tip: a similar name exists: '{suggested}'");
        }
    }
    let usage = error.get(ContextKind::Usage).map_or_else(
        || Cli::command().render_usage().to_string(),
        ToString::to_string,
    );
    eprintln!("{message}\n\n{usage}\n\nFor more information, try '--help'.");
    ExitCode::from(exit::USAGE)
}

fn load(path: &Path) -> Result<LoadedConfig, ExitCode> {
    config::load(path).map_err(|issue| {
        eprintln!("{issue}");
        ExitCode::from(exit::CONFIG)
    })
}

/// Prints issues to stderr; returns the number of errors.
fn report(issues: &[Issue]) -> usize {
    for issue in issues {
        eprintln!("{issue}");
    }
    issues
        .iter()
        .filter(|issue| issue.severity == Severity::Error)
        .count()
}

fn config_issues(loaded: &LoadedConfig, no_env: bool) -> Vec<Issue> {
    let mut issues = loaded.validate();
    // Only the HTTP reader needs a way to authenticate callers, so this is not
    // a validation error: the writer publishes identity from the same file.
    if loaded.config.http_authentication_missing() {
        issues.push(Issue::warning(
            "reader.http",
            "no identity.oidc and no identity.api_keys: `reader serve` refuses to start",
        ));
    }
    if !loaded.config.sources.is_empty() && loaded.config.embedding.endpoint.is_empty() {
        issues.push(if loaded.config.embedding.omitted {
            Issue::warning(
                "embedding",
                "omitting [embedding] creates a keyword-only namespace that refuses vectors. If a source supplies vectors, add [embedding] before creating the namespace.",
            )
        } else {
            Issue::warning(
                "embedding.endpoint",
                "not set: a source's document without a vector of its own is refused when it is prepared",
            )
        });
    }
    issues.extend(linked_paths(&loaded.config));
    if !no_env {
        issues.extend(loaded.missing_secrets(&ProcessEnvironment));
        issues.extend(loaded.api_key_secret_issues(&ProcessEnvironment));
    }
    issues
}

fn config_check(path: &Path, no_env: bool) -> ExitCode {
    let loaded = match load(path) {
        Ok(loaded) => loaded,
        Err(code) => return code,
    };
    #[cfg_attr(not(feature = "writer"), allow(unused_mut))]
    let mut issues = config_issues(&loaded, no_env);
    // Sources against their installed connector providers.
    #[cfg(feature = "writer")]
    match fyrr_writer::check_providers(&loaded.config) {
        Ok(provider_issues) => issues.extend(provider_issues),
        Err(error) => {
            report(&issues);
            eprintln!("error: {error}");
            return ExitCode::from(exit::FAILURE);
        }
    }
    #[cfg(not(feature = "writer"))]
    if !loaded.config.sources.is_empty() {
        eprintln!(
            "note: sources are not checked against connector providers in the reader-only build"
        );
    }
    let errors = report(&issues);
    if errors > 0 {
        eprintln!(
            "config check failed: {errors} error(s) in {}",
            path.display()
        );
        return ExitCode::from(exit::CONFIG);
    }
    println!(
        "config OK: {} (namespace {}, {} source(s), {} warning(s))",
        path.display(),
        loaded.config.namespace.name,
        loaded.config.sources.len(),
        issues.len()
    );
    ExitCode::SUCCESS
}

/// Where a `local-files` source with fixed readers follows a symlink in `paths`:
/// its readers see whatever the link leads to.
fn linked_paths(config: &Config) -> Vec<Issue> {
    let mut issues = Vec::new();
    for (index, source) in config.sources.iter().enumerate() {
        if source.provider != "local-files" || source.permissions != PermissionsMode::Fixed {
            continue;
        }
        let paths = source.scope.get("paths").and_then(|paths| paths.as_array());
        for (position, path) in paths.into_iter().flatten().enumerate() {
            // Without a trailing slash, which would name the link's target.
            let path: PathBuf = Path::new(path.as_str().unwrap_or_default())
                .components()
                .collect();
            if path.is_symlink()
                && let Ok(target) = path.canonicalize()
            {
                issues.push(Issue::warning(
                    format!("sources[{index}].scope.paths[{position}]"),
                    format!("is a symlink: the source reads {target:?}"),
                ));
            }
        }
    }
    issues
}

/// Validates first, then prints every effective value with its origin. Values
/// the inline-secret check refuses are redacted, so a misplaced secret is never
/// printed even though the file is invalid.
fn config_show(path: &Path) -> ExitCode {
    let loaded = match load(path) {
        Ok(loaded) => loaded,
        Err(code) => return code,
    };
    let mut issues = loaded.validate();
    issues.extend(loaded.missing_secrets(&ProcessEnvironment));
    issues.extend(loaded.api_key_secret_issues(&ProcessEnvironment));
    let mut errors = report(&issues);
    let mut values = loaded.effective_values(&ProcessEnvironment);
    errors += redact_provider_fields(&loaded, &mut values);
    let width = values
        .iter()
        .map(|value| value.path.len() + value.value.len() + 3)
        .max()
        .unwrap_or(0);
    println!(
        "# fyrr {} ({BUILD} build), config {}",
        env!("CARGO_PKG_VERSION"),
        path.display()
    );
    for value in &values {
        let assignment = format!("{} = {}", value.path, value.value);
        println!("{assignment:<width$}  # {}", value.origin.as_str());
    }
    if errors > 0 {
        eprintln!("config show: {errors} error(s) in {}", path.display());
        return ExitCode::from(exit::CONFIG);
    }
    ExitCode::SUCCESS
}

/// Source `settings` and `scope` values beyond the key heuristic: fields the
/// provider's schema marks secret, and, failing closed, every value of a
/// source whose provider schema is unknown (always in the reader-only build).
/// Environment references stay visible.
fn redact_provider_fields(loaded: &LoadedConfig, values: &mut [config::EffectiveValue]) -> usize {
    #[cfg(feature = "writer")]
    let (rules, issues) = fyrr_writer::config_show_redactions(&loaded.config);
    #[cfg(feature = "writer")]
    let errors = report(&issues);
    #[cfg(not(feature = "writer"))]
    let errors = 0;
    #[cfg(not(feature = "writer"))]
    let rules: Vec<(String, &str)> = (0..loaded.config.sources.len())
        .flat_map(|index| {
            ["settings", "scope"].map(|part| {
                (
                    format!("sources[{index}].{part}"),
                    "<redacted: no provider schema in the reader-only build>",
                )
            })
        })
        .collect();
    for value in values {
        let covered = rules.iter().find(|(prefix, _)| {
            value
                .path
                .strip_prefix(prefix.as_str())
                .is_some_and(|rest| rest.is_empty() || rest.starts_with(['.', '[']))
                // Scalar arrays render at the aggregate path. Redact the
                // aggregate if any indexed child is marked secret.
                || prefix.strip_prefix(value.path.as_str())
                    .is_some_and(|rest| rest.starts_with(['.', '[']))
        });
        if let Some((_, redacted)) = covered
            && value.origin != config::Origin::Env
        {
            value.value = (*redacted).to_owned();
        }
    }
    errors
}

/// The configuration JSON Schema; the full build joins installed providers.
fn config_schema() -> ExitCode {
    #[cfg(feature = "writer")]
    let schema = match fyrr_writer::effective_config_schema() {
        Ok(schema) => schema,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::from(exit::FAILURE);
        }
    };
    #[cfg(not(feature = "writer"))]
    let schema = fyrr_core::schemas::config_schema();
    match serde_json::to_string_pretty(&schema) {
        Ok(text) => {
            println!("{text}");
            ExitCode::SUCCESS
        }
        Err(_) => ExitCode::from(exit::FAILURE),
    }
}
