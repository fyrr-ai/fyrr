//! The `fyrr writer` subcommands, full build only.

mod audit;
pub use audit::Audit;
mod connect;
mod note;
pub use connect::Connect;

use crate::{Result, WriterError};
use std::io::IsTerminal;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

use clap::Subcommand;
use fyrr_core::config::{self, Issue, LoadedConfig};
use fyrr_core::connector::SyncKind;
use fyrr_core::exit;
use fyrr_core::publication::NamespaceSettings;
use fyrr_core::units::ConfigDuration;
use fyrr_reader::artifact;
use fyrr_storage::{StorageError, head_in, namespace_store};

pub use crate::membership::document::DocumentAction;
pub use crate::membership::explain::Explain;
use crate::python;
use crate::sync::{self, SyncOptions};

/// Writing and administration commands.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum WriterCommand {
    /// Serve read-only operator diagnostics over MCP on stdin and stdout.
    Mcp {
        /// Send access explanations, including document existence, to the AI model provider.
        #[arg(long)]
        allow_explain: bool,
    },
    /// Save a UTF-8 file in a private slot, or remove it. Uses FYRR_NOTE_KEY.
    Note(note::Note),
    /// Sign in to OneDrive, choose a folder and print a source without indexing.
    Connect(Connect),
    /// Check one source's credentials and scope without syncing or writing.
    Check { source: String },
    /// Sync all configured sources, or the named ones, into prepared envelopes.
    Sync {
        /// Pull the configured canonical directory instead of connector sources.
        #[arg(long, conflicts_with_all = ["sources", "kinds", "full", "dry_run", "due", "jobs", "json"])]
        directory: bool,
        /// Source IDs; all configured sources when omitted.
        sources: Vec<String>,
        /// Prepare envelopes for whole sources (bulk load).
        #[arg(long, conflicts_with = "dry_run")]
        full: bool,
        /// Run each source's provider in its own worker and validate its
        /// output against the connector contract without writing.
        /// Incompatible with --due.
        #[arg(long, conflicts_with = "due")]
        dry_run: bool,
        /// Print JSON even on a terminal.
        #[arg(long, conflicts_with = "dry_run")]
        json: bool,
        /// A sync kind to run (repeatable): content, permissions, members or
        /// reconcile. Default: every kind the provider implements and the
        /// source's connection type uses.
        #[arg(long = "kind", value_parser = parse_kind)]
        kinds: Vec<SyncKind>,
        /// Time limit of each worker, which is killed when it passes.
        #[arg(long, default_value = "10m")]
        timeout: ConfigDuration,
        /// Run only sync kinds whose configured interval is due.
        #[arg(long)]
        due: bool,
        /// Sources run at the same time.
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=256))]
        jobs: u16,
    },
    /// Publish pending envelopes. One commit process at a time.
    ///
    /// Returns the latest publication, which may be recovery-only with no envelope IDs.
    /// Look up an earlier publication's receipt with --receipt ENVELOPE_ID.
    Commit {
        /// Emit bounded writer-stage timing diagnostics to stderr.
        #[arg(long)]
        stage_timings: bool,
        /// Look up the original published receipt by envelope ID, including after recovery-only publications. Writes nothing.
        #[arg(long, conflicts_with = "stage_timings")]
        receipt: Option<String>,
    },
    /// Publish the configured API keys of the deployment under the storage
    /// root, for the readers of every namespace. Replaces the published set.
    Keys,
    /// Persist a credential from an environment variable, never a CLI value.
    Credential {
        #[arg(long)]
        name: String,
        #[arg(long)]
        from_env: String,
    },
    /// Run maintenance in bounded, lease-held steps.
    Maintain,
    /// Schedule due source workers and publish on the coalescing timer (60s by default).
    Serve {
        /// Maximum simultaneously running source workers.
        #[arg(long, default_value_t = 4, value_parser = clap::value_parser!(u16).range(1..=256))]
        jobs: u16,
        /// Time limit per isolated source worker.
        #[arg(long, default_value = "10m")]
        timeout: ConfigDuration,
    },
    /// Show publications, envelopes, quarantine, backpressure and the last permission and member read per source.
    /// Counts are relative to the printed, pinned content_sequence and exact in
    /// a quiescent namespace. Concurrent commits and arrivals can overcount pending work.
    Status {
        /// Include the last failure and content, quarantine and account counts per source. Reads additional storage.
        #[arg(long)]
        sources: bool,
        /// Print JSON even on a terminal.
        #[arg(long)]
        json: bool,
    },
    /// Explain one person's access at the served publication. Requires the writer's encryption key.
    Explain(Explain),
    /// Look up documents returned to a person or people who received a document.
    Audit(Audit),
    /// List active source accounts with no matching person. Requires a terminal.
    UnlinkedAccounts,
    /// Publish a retained version of a write API namespace again.
    Restore {
        /// Retained publication ID to restore through a new fenced Lance commit.
        #[arg(required_unless_present = "missing_head")]
        publication: Option<String>,
        /// When the manifest the head names is missing, publish the newest whole
        /// publication still in storage again, in a namespace of either kind.
        #[arg(long, conflicts_with = "publication")]
        missing_head: bool,
    },
    /// Verify the full published content on demand.
    Verify,
    /// Write the sidecar of every file of the served publication that has
    /// none, and wait until each is written. Takes the namespace lease only to
    /// find them.
    RepairSidecars,
    /// Create, freeze, delete or copy the namespace, or list the namespaces.
    Namespace {
        #[command(subcommand)]
        action: NamespaceAction,
    },
    /// Hide, show or list hidden documents in this namespace.
    #[command(subcommand)]
    Document(DocumentAction),
    /// Retire or purge a source.
    Source {
        #[command(subcommand)]
        action: SourceAction,
    },
    /// List installed connector providers and check SDK compatibility; exits
    /// 1 when any installed provider is refused.
    Providers,
    /// Internal: the worker process that runs one source's Python provider host.
    #[command(name = "__worker", hide = true, subcommand)]
    Worker(WorkerJob),
}

/// Namespace administration.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum NamespaceAction {
    /// Create the namespace.
    Create,
    /// Freeze the namespace (`true`) or thaw it (`false`): API writes and
    /// connector syncs of content or listings are refused while it stays
    /// readable. Permission and member syncs, envelopes that were prepared
    /// before the switch, maintenance and the switch itself still work. Readers older than this switch refuse the
    /// policy of a frozen namespace, so upgrade them first.
    ReadOnly {
        #[arg(action = clap::ArgAction::Set)]
        enabled: bool,
    },
    /// Delete the namespace and every object of it after a dry-run plan, with
    /// a verified export or the namespace name repeated. Stop every writer of
    /// the namespace first: the command waits one minute, twice.
    /// Noncurrent versions on a versioned S3 bucket remain.
    Delete {
        /// Verified namespace export directory; checked against storage before
        /// the deletion. Without it and without `--delete-data`, the dry-run
        /// plan is printed and nothing is deleted.
        #[arg(long)]
        export: Option<std::path::PathBuf>,
        /// The namespace name, repeated: deletes without an export.
        #[arg(long)]
        delete_data: Option<String>,
    },
    /// Copy the namespace, as the version it serves now, into the `[storage]`
    /// of another configuration file, under the same name. The copy is
    /// independent and writable; the source is only read. That file's
    /// `identity.hashing_key` must be the source's. A copy that stopped is
    /// completed by running the command again.
    Copy {
        /// A configuration file of the destination deployment. Its `[storage]`,
        /// `[identity]` and `[[sources]]` are used; the namespace keeps the
        /// settings it was created with.
        #[arg(long)]
        to_config: std::path::PathBuf,
    },
    /// The recovery gate of a copy: its ways out that only an operator takes.
    Recovery {
        #[command(subcommand)]
        action: RecoveryAction,
    },
    /// List namespaces in name order or page through storage order. A name is listed
    /// while any object exists under it, so a namespace whose deletion has not
    /// finished is listed.
    List {
        /// Only the namespaces whose name starts with this prefix.
        #[arg(long, value_parser = namespace_prefix)]
        prefix: Option<String>,
        /// Return one page in storage order, with up to this many names.
        #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1000))]
        page_size: Option<u16>,
        /// Continue a page with the same prefix and page size.
        #[arg(long, requires = "page_size")]
        cursor: Option<String>,
    },
}

/// The operator's ways out of a copy's recovery gate.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum RecoveryAction {
    /// Confirm that the SCIM directory holds what the identity provider
    /// provisioned since the copy, run after its full re-provision: the gate
    /// stops waiting for it. With no SCIM change since the copy, an empty
    /// directory is published first.
    Confirm {
        /// The directory: the only read an operator confirms.
        #[arg(long, required = true)]
        directory: bool,
    },
    /// Serve the rights the copy carried, for when the reads they came from
    /// will not come: a read that followed the copy keeps what it read. The
    /// gate opens, and `writer status` keeps when the rights were read.
    AcceptBackupRights,
}

#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum SourceAction {
    /// Deny the source to every reader from its next version check on and
    /// reject its further commits; final.
    Retire {
        /// Source ID.
        source: String,
    },
    /// Retire the source and delete its rows, envelopes and cursors.
    Purge {
        /// Source ID.
        source: String,
        /// Delete; omit to print the dry-run plan.
        #[arg(long)]
        confirm: bool,
    },
}

/// What a worker process does.
#[derive(Debug, Clone, PartialEq, Eq, Subcommand)]
pub enum WorkerJob {
    Check {
        source: String,
    },
    /// Enumerate installed entry points as JSON without executing metadata.
    Discover,
    /// Internal: execute only one provider metadata callable.
    Metadata {
        #[arg(long)]
        provider: String,
    },
    /// Run sync kinds of one source and send a structured report.
    Sync {
        #[arg(long)]
        source: String,
        #[arg(long = "kind", value_parser = parse_kind)]
        kinds: Vec<SyncKind>,
        #[arg(long)]
        prepare: bool,
        #[arg(long)]
        full: bool,
        #[arg(long)]
        due: bool,
    },
}

fn namespace_prefix(text: &str) -> Result<String, String> {
    fyrr_core::config::is_namespace_prefix(text)
        .then(|| text.to_owned())
        .ok_or_else(|| "expected 1 to 63 lowercase letters, digits or `-`".to_owned())
}

fn parse_kind(text: &str) -> Result<SyncKind, String> {
    SyncKind::parse(text)
        .ok_or_else(|| "expected content, permissions, members or reconcile".to_owned())
}

mod diagnostics;

/// Runs a writer command; `config` is the configuration file path.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub fn run(
    command: &WriterCommand,
    path: &Path,
    issues: fn(&LoadedConfig) -> Vec<Issue>,
) -> ExitCode {
    match command {
        WriterCommand::Mcp { allow_explain } => {
            return diagnostics::run(path, *allow_explain, issues);
        }
        WriterCommand::Note(note) => return note.run(),
        WriterCommand::Providers => return providers(),
        WriterCommand::Worker(job) => return worker(job, path),
        _ => {}
    }
    // A publication records the digest of each new file from the bytes this
    // process writes; a worker's files are digested where it binds them.
    fyrr_storage::written::enable();
    // Creating or deleting a namespace starts from the file's own settings.
    // A connector sync only starts workers, which take the settings themselves,
    // and a commit takes them from the policy it reads at each tick. Verify
    // and explain read the policy of the head they inspect.
    let existing = !matches!(
        command,
        WriterCommand::Connect(_)
            | WriterCommand::Check { .. }
            | WriterCommand::Namespace { .. }
            | WriterCommand::Sync {
                directory: false,
                ..
            }
            | WriterCommand::Commit { receipt: None, .. }
            | WriterCommand::Serve { .. }
            | WriterCommand::Keys
            | WriterCommand::Verify
            | WriterCommand::Document(_)
            | WriterCommand::Audit(_)
            | WriterCommand::Explain(_)
    );
    with_config(path, existing, |loaded, runtime| {
        let config = &loaded.config;
        let left_out = keys_left_out(command, config);
        match command {
            WriterCommand::Note(_)
            | WriterCommand::Mcp { .. }
            | WriterCommand::Providers
            | WriterCommand::Worker(_) => {
                unreachable!("handled before config")
            }
            WriterCommand::Connect(args) => runtime.block_on(args.run(config)),
            WriterCommand::Check { source } => crate::check::run(config, path, source),
            WriterCommand::Sync {
                sources,
                full,
                dry_run,
                json,
                kinds,
                timeout,
                jobs,
                due,
                directory,
            } => {
                if *directory {
                    return runtime_command(runtime, async {
                        crate::directory_pull::pull(config, timeout.as_duration())
                            .await
                            .map(|report| with_keys_left_out(report, &left_out))
                    });
                }
                let options = SyncOptions {
                    config_path: path,
                    sources,
                    kinds,
                    timeout: timeout.as_duration(),
                    jobs: usize::from(*jobs),
                    memory: config.writer.worker_memory_max_bytes.as_u64(),
                };
                if *dry_run {
                    sync::dry_run(loaded, &options)
                } else {
                    let summary = std::io::stdout().is_terminal() && !json;
                    sync::prepared(loaded, &options, *full, *due, summary)
                }
            }
            WriterCommand::Keys => runtime_command(runtime, crate::keys::publish(config)),
            WriterCommand::Credential { name, from_env } => runtime_command(
                runtime,
                crate::secrets::credential_put(config, name, from_env),
            ),
            WriterCommand::Commit {
                stage_timings,
                receipt,
            } => runtime_command(runtime, async {
                if let Some(id) = receipt {
                    let receipt = crate::commit::receipt(config, id).await?;
                    return Ok(serde_json::json!(receipt));
                }
                let (receipt, tick) =
                    crate::commit::commit_until_stopped(config, *stage_timings, None, None).await?;
                let mut report = with_keys_left_out(serde_json::json!(receipt), &left_out);
                if let Some(settings) = &tick.settings {
                    warn_fixed_settings(loaded, settings, &mut report);
                }
                Ok(report)
            }),
            WriterCommand::Namespace {
                action: NamespaceAction::Create,
            } => runtime_command(runtime, async {
                crate::commit::create(config)
                    .await
                    .map(|()| serde_json::json!({"created":true}))
            }),
            WriterCommand::Namespace {
                action: NamespaceAction::ReadOnly { enabled },
            } => runtime_command(runtime, async {
                crate::commit::set_read_only(config, *enabled)
                    .await
                    .map(|changed| serde_json::json!({"read_only":enabled,"changed":changed}))
            }),
            WriterCommand::Namespace {
                action:
                    NamespaceAction::Delete {
                        export,
                        delete_data,
                    },
            } => runtime_command(
                runtime,
                crate::commit::delete(config, export.as_deref(), delete_data.as_deref()),
            ),
            WriterCommand::Namespace {
                action: NamespaceAction::Copy { to_config },
            } => match load_config(to_config) {
                Ok(to) => runtime_command(runtime, crate::commit::copy(config, &to.config)),
                Err(code) => code,
            },
            WriterCommand::Namespace {
                action:
                    NamespaceAction::Recovery {
                        action: RecoveryAction::Confirm { .. },
                    },
            } => runtime_command(runtime, crate::recovery::confirm_directory(config)),
            WriterCommand::Namespace {
                action:
                    NamespaceAction::Recovery {
                        action: RecoveryAction::AcceptBackupRights,
                    },
            } => runtime_command(runtime, crate::recovery::accept_backup_rights(config)),
            WriterCommand::Namespace {
                action:
                    NamespaceAction::List {
                        prefix,
                        page_size,
                        cursor,
                    },
            } => runtime_command(runtime, async {
                let opened = fyrr_storage::namespace_store_with_listing(config)?;
                let root = fyrr_storage::deployment_root(&opened.root);
                if let Some(size) = page_size {
                    let page = fyrr_storage::NamespacePageRequest {
                        size: *size,
                        cursor: cursor.as_deref(),
                        prefix: prefix.as_deref(),
                        key: None,
                        scope: None,
                    }
                    .read(config, &opened.listing, &root, || {})
                    .await?;
                    return Ok(serde_json::json!(page));
                }
                fyrr_storage::list_namespaces(
                    opened.store.as_ref(),
                    &root,
                    prefix.as_deref().unwrap_or_default(),
                    Some(&opened.listing),
                )
                .await
                .map(|namespaces| serde_json::json!({"namespaces":namespaces}))
                .map_err(Into::into)
            }),
            WriterCommand::Maintain => {
                runtime_command(runtime, crate::maintenance::maintain(config))
            }
            WriterCommand::Serve { jobs, timeout } => {
                // Source jobs need the providers' Python: say so once, up
                // front, from an inventory worker (this process runs none).
                if !config.sources.is_empty()
                    && let Err(error) =
                        sync::inventory(config.writer.worker_memory_max_bytes.as_u64())
                {
                    eprintln!("error: {error}");
                    return ExitCode::from(exit::FAILURE);
                }
                runtime_command(runtime, async {
                    // Storage can recover after startup. Every publication still
                    // checks the identity under its lease.
                    if let Ok(Ok(Some(head))) = tokio::time::timeout(
                        std::time::Duration::from_secs(5),
                        fyrr_storage::optional_head(config),
                    )
                    .await
                        && let Err(error) =
                            crate::io::check_hashing_key(config, head.hashing_key_mac.as_deref())
                        && (error == WriterError::HashingKeyMismatch
                            || config.writer.serve.committer)
                    {
                        return Err(error);
                    }
                    crate::serve::run(
                        loaded,
                        path,
                        usize::from(*jobs),
                        timeout.as_duration(),
                        None,
                    )
                    .await
                    .map(|report| with_keys_left_out(report, &left_out))
                })
            }
            WriterCommand::Status { sources, json } => runtime_command(runtime, async {
                let mut report = crate::envelopes::status(config, *sources).await?;
                warn_fixed_settings(loaded, &config.namespace_settings(), &mut report);
                Ok(if std::io::stdout().is_terminal() && !json {
                    status_table(&report)
                } else {
                    report.to_string()
                })
            }),
            WriterCommand::UnlinkedAccounts => {
                if !std::io::stdout().is_terminal() {
                    eprintln!("error: writer unlinked-accounts requires a terminal");
                    return ExitCode::from(exit::FAILURE);
                }
                runtime_command(runtime, async {
                    let head = fyrr_storage::optional_head(config)
                        .await?
                        .ok_or(WriterError::NamespaceUnavailable)?;
                    let identity = crate::io::identity(config, &head).await?;
                    let mut rows = Vec::new();
                    crate::membership::grants::unlinked_counts(
                        config,
                        &identity,
                        |source, account| {
                            rows.push(serde_json::json!({"source": source, "account": account}));
                        },
                    )
                    .await?;
                    Ok(serde_json::Value::Array(rows))
                })
            }
            WriterCommand::Document(action) => {
                runtime_command(runtime, crate::membership::document::run(config, action))
            }
            WriterCommand::Audit(args) => runtime.block_on(args.run(config)),
            WriterCommand::Explain(args) => {
                runtime_command(runtime, crate::membership::explain::run(config, args))
            }
            WriterCommand::Restore {
                publication: Some(publication),
                ..
            } => runtime_command(runtime, crate::maintenance::restore(config, publication)),
            WriterCommand::Restore {
                publication: None, ..
            } => runtime_command(runtime, crate::maintenance::restore_missing_head(config)),
            WriterCommand::Source {
                action: SourceAction::Retire { source },
            } => runtime_command(runtime, crate::source::retire(config, source)),
            WriterCommand::Source {
                action: SourceAction::Purge { source, confirm },
            } => runtime_command(runtime, crate::source::purge(config, source, *confirm)),
            WriterCommand::Verify => runtime_command(runtime, crate::maintenance::verify(config)),
            WriterCommand::RepairSidecars => {
                runtime_command(runtime, crate::sidecars::repair(config))
            }
        }
    })
}

/// The API keys that `command` cannot publish, because the secret is unset or
/// malformed, by their path in the file: no output holds the name of a key. The
/// others are published, so stderr says so of each one.
#[allow(clippy::print_stderr)]
fn keys_left_out(command: &WriterCommand, config: &config::Config) -> Vec<String> {
    let here = |key: &config::ApiKeyConfig| crate::membership::reads_here(config, key);
    let publishes = |key: &config::ApiKeyConfig| match command {
        WriterCommand::Keys => true,
        WriterCommand::Commit { receipt: None, .. }
        | WriterCommand::Sync {
            directory: true, ..
        } => here(key),
        // One without a committer or a directory publishes no identity; one with
        // the write API also does so in namespaces of other names.
        WriterCommand::Serve { .. } => {
            (config.writer.serve.committer
                || config.identity.directory.provider != config::DirectoryProvider::None)
                && (here(key)
                    || config.namespace.settings.write_api.is_some()
                        && key.roles.contains(&config::ApiKeyRole::Read))
        }
        _ => false,
    };
    let mut paths = Vec::new();
    for (index, key) in crate::membership::unusable_api_keys(config) {
        if publishes(key) {
            let path = format!("identity.api_keys[{index}].key");
            let message = format!(
                "not published: the variable {} is not set or holds no API key",
                key.key.env
            );
            eprintln!("{}", Issue::warning(&path, message));
            paths.push(path);
        }
    }
    paths
}

fn with_keys_left_out(mut report: serde_json::Value, paths: &[String]) -> serde_json::Value {
    if !paths.is_empty() {
        report["api_keys_left_out"] = serde_json::json!(paths);
    }
    report
}

/// Names in `report` and on stderr each fixed setting of the file that has no
/// effect, because the namespace was created with another value.
#[allow(clippy::print_stderr)]
fn warn_fixed_settings(
    loaded: &LoadedConfig,
    recorded: &NamespaceSettings,
    report: &mut serde_json::Value,
) {
    let paths = loaded.fixed_settings_that_differ(recorded);
    if paths.is_empty() {
        return;
    }
    for path in &paths {
        let message = "has no effect: the namespace was created with another value, which is fixed";
        eprintln!("{}", Issue::warning(path, message));
    }
    if let Some(serde_json::Value::Array(warnings)) = report.get_mut("warnings") {
        warnings.push("fixed_settings_differ".into());
    }
    report["fixed_settings_differ"] = serde_json::json!(paths);
}

/// The closed error code, and what to do about it when it needs more than its name.
#[allow(clippy::print_stderr)]
fn report_error(error: &WriterError) {
    eprintln!("error: {error}");
    if let Some(hint) = error.provider_reason().hint() {
        eprintln!("{hint}");
    } else if let Some(hint) = fyrr_storage::code_hint(error.as_str(), None) {
        eprintln!("{hint}");
    }
}

pub(crate) fn unread_parts(counts: &serde_json::Value) -> Option<String> {
    let counts = counts.as_object()?;
    let reasons = counts
        .iter()
        .map(|(code, n)| format!("{code}={n}"))
        .collect::<Vec<_>>()
        .join(", ");
    (!counts.is_empty()).then(|| format!("unread_parts {reasons}"))
}

fn status_table(report: &serde_json::Value) -> String {
    use std::fmt::Write;
    let projects = |row: &serde_json::Value| {
        serde_json::from_value::<crate::batch::SkippedProjects>(
            row.get("skipped_projects")?.clone(),
        )
        .ok()
    };
    let mut table = String::new();
    let _ = writeln!(
        table,
        "{:<13} {:<9} {:<12} WARNINGS",
        "PUBLICATION", "PENDING", "BLOCKED"
    );
    let _ = writeln!(
        table,
        "{:<13} {:<9} {:<12} {}",
        report["content_sequence"].to_string(),
        report["pending_envelopes"].to_string(),
        report["blocked_sources"].to_string(),
        report["warnings"]
    );
    if let Some(recovery) = report.get("recovery") {
        let state = if recovery["accepted_at"].is_null() {
            "closed"
        } else {
            "open"
        };
        let _ = writeln!(
            table,
            "recovery {state}  accepted_at {}  rights_as_of {}",
            recovery["accepted_at"], recovery["rights_as_of"]
        );
        for entry in recovery["pending"].as_array().into_iter().flatten() {
            let _ = writeln!(table, "  pending  {entry}");
        }
    }
    for field in [
        "kept_reader_sources",
        "unsynced_sources",
        "retired_sources_configured",
    ] {
        if report[field].as_array().is_some_and(|ids| !ids.is_empty()) {
            let _ = writeln!(table, "{field}  {}", report[field]);
        }
    }
    if report["quarantine"]
        .as_object()
        .is_some_and(|q| !q.is_empty())
    {
        let _ = writeln!(
            table,
            "Quarantine entries in all retained envelopes  {}",
            report["quarantine"]
        );
    }
    if let Some(sources) = report["sources"].as_object() {
        let width = sources
            .keys()
            .map(|s| s.chars().count())
            .max()
            .unwrap_or_default()
            .max(6);
        let _ = writeln!(
            table,
            "\n{:<width$}  {:<20}  {:>9}  {:>5}  {:>8}  QUARANTINE BY REASON",
            "SOURCE", "LAST READ (UTC)", "AGE (s)", "DOCS", "UNLINKED"
        );
        for (id, row) in sources {
            let at = row["last_read_at"]
                .as_str()
                .and_then(|s| s.get(..19))
                .unwrap_or_else(|| row["content_read"].as_str().unwrap_or("unknown"));
            let age = row["age_ms"]
                .as_u64()
                .map_or_else(|| "-".into(), |ms| (ms / 1000).to_string());
            let accounts = match row.get("unlinked_accounts") {
                None => "-".into(),
                Some(v) if v.is_null() => "?".into(),
                Some(v) => v.to_string(),
            };
            let skipped = match row["quarantine_entries"].as_object() {
                None => "unknown".into(),
                Some(counts) if counts.is_empty() => "0".into(),
                Some(counts) => counts
                    .iter()
                    .map(|(reason, n)| format!("{reason}={n}"))
                    .collect::<Vec<_>>()
                    .join(", "),
            };
            let gap = if row["quarantine_history"] == "incomplete" {
                " (incomplete)"
            } else {
                ""
            };
            let _ = writeln!(
                table,
                "{id:<width$}  {at:<20}  {age:>9}  {:>5}  {accounts:>8}  {skipped}{gap}",
                row["documents"].to_string()
            );
            let failure = &row["last_failure"];
            if let Some(code) = failure["code"].as_str() {
                let cause = failure["cause"]
                    .as_str()
                    .map_or_else(String::new, |c| format!(" ({c})"));
                let at = failure["at"].as_str().unwrap_or_default();
                let retry = failure["retry_at"].as_str().unwrap_or("not scheduled");
                let _ = writeln!(
                    table,
                    "  {id} failed at {at}: {code}{cause}, retry: {retry}"
                );
                if let Some(next) = failure["next"].as_str() {
                    let _ = writeln!(table, "    {next}");
                }
            }
            for reason in ["without_text", "too_large", "unsupported_type"] {
                if let Some(count) = row[reason].as_u64() {
                    let _ = writeln!(
                        table,
                        "  {id} content: {count} {}",
                        reason.replace('_', " ")
                    );
                }
            }
            if let Some(counts) = unread_parts(&row["unread_parts"]) {
                let _ = writeln!(table, "  {id} content: {counts}");
            }
            if let Some(counts) = unread_parts(&row["reconcile_unread_parts"]) {
                let _ = writeln!(table, "  {id} reconcile: {counts}");
            }
            if let Some(skipped) = projects(row) {
                let _ = writeln!(table, "  {id} content: {skipped}");
            }
            if let Some(unread) = row["unread_channels"].as_u64() {
                let _ = writeln!(table, "  {id}: {unread} unread channels");
            }
        }
        let _ = writeln!(
            table,
            "{}",
            report["quarantine_period"].as_str().unwrap_or_default()
        );
    } else {
        for read in report["source_reads"].as_array().into_iter().flatten() {
            let _ = writeln!(
                table,
                "{:<20} {:<12} {}",
                read["source_id"].as_str().unwrap_or_default(),
                read["kind"].as_str().unwrap_or_default(),
                read["last_read_at"].as_str().unwrap_or("unknown")
            );
        }
        table.push_str("Use --sources for document and account counts (extra storage reads).\n");
    }
    for read in report["source_reads"].as_array().into_iter().flatten() {
        let id = read["source_id"].as_str().unwrap_or_default();
        if let Some(counts) = unread_parts(&read["unread_parts"]) {
            let kind = read["kind"].as_str().unwrap_or_default();
            let _ = writeln!(table, "{id} {kind}: {counts}");
        }
        if let Some(skipped) = projects(read) {
            let kind = read["kind"].as_str().unwrap_or_default();
            let _ = writeln!(table, "{id} {kind}: {skipped}");
        }
        if let Some(count) = read["skipped_repositories"].as_u64() {
            let _ = writeln!(
                table,
                "{id}: {count} public or internal repositories skipped"
            );
        }
        if read["overdue"] == true {
            let _ = writeln!(table, "{id}: permissions read overdue");
        }
    }
    table.push_str("Use --json for all fields.");
    table.replace(|c: char| c != '\n' && c.is_control(), " ")
}

#[allow(clippy::print_stdout, clippy::print_stderr)]
fn runtime_command<T: std::fmt::Display>(
    runtime: &tokio::runtime::Runtime,
    future: impl std::future::Future<Output = Result<T>>,
) -> ExitCode {
    match runtime.block_on(future) {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            report_error(&error);
            ExitCode::from(if error == WriterError::CommitterBusy {
                exit::BUSY
            } else {
                exit::FAILURE
            })
        }
    }
}

/// Loads and validates the configuration. With `existing`, the settings the
/// namespace was created with replace the file's: the file supplies them only
/// when a namespace is created. `body` gets the process's one Tokio runtime: a
/// pooled object-store connection is driven by the runtime that opened it.
fn with_config(
    path: &Path,
    existing: bool,
    body: impl FnOnce(&LoadedConfig, &Arc<tokio::runtime::Runtime>) -> ExitCode,
) -> ExitCode {
    let loaded = match load_config(path) {
        Ok(loaded) => loaded,
        Err(code) => return code,
    };
    // No runtime, Lance call or worker thread exists yet.
    if !crate::threads::apply(&loaded.config.writer) {
        report_error(&WriterError::ConfigurationInvalid);
        return ExitCode::from(exit::CONFIG);
    }
    run_with_loaded(loaded, existing, body)
}

#[allow(clippy::print_stderr)]
fn load_config(path: &Path) -> Result<LoadedConfig, ExitCode> {
    match config::load(path) {
        Ok(loaded) => {
            let mut issues = loaded.validate();
            issues.extend(fyrr_storage::local_root_refused(&loaded.config));
            for issue in &issues {
                eprintln!("{issue}");
            }
            if issues.iter().any(|i| i.severity == config::Severity::Error) {
                Err(ExitCode::from(exit::CONFIG))
            } else {
                Ok(loaded)
            }
        }
        Err(issue) => {
            eprintln!("{issue}");
            Err(ExitCode::from(exit::CONFIG))
        }
    }
}

fn build_runtime(
    writer: &fyrr_core::config::WriterConfig,
) -> std::io::Result<tokio::runtime::Runtime> {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    if let Some(threads) = writer.threads {
        builder.worker_threads(threads.max(1));
    }
    builder.build()
}

fn run_with_loaded(
    mut loaded: LoadedConfig,
    existing: bool,
    body: impl FnOnce(&LoadedConfig, &Arc<tokio::runtime::Runtime>) -> ExitCode,
) -> ExitCode {
    let Ok(runtime) = build_runtime(&loaded.config.writer) else {
        report_error(&WriterError::RuntimeUnavailable);
        return ExitCode::from(exit::FAILURE);
    };
    let runtime = Arc::new(runtime);
    // Every request of this process runs on that one runtime.
    fyrr_storage::hold_stores(runtime.handle().id());
    if existing {
        let namespace = runtime.block_on(with_namespace_settings(Arc::new(loaded.config)));
        loaded.config = match namespace
            .map_err(WriterError::from)
            .and_then(|resolved| resolved.ok_or(WriterError::ConfigurationInvalid))
        {
            Ok(namespace) => namespace.into(),
            Err(error) => {
                report_error(&error);
                return ExitCode::from(exit::FAILURE);
            }
        };
    }
    let code = body(&loaded, &runtime);
    // Its answer is out and its lease given back: the sidecars it
    // queued get a bounded wait, and what remains is left to a scan.
    runtime.block_on(crate::sidecars::drain(crate::sidecars::DRAIN));
    code
}

/// Resolve the stored policy or use the file defaults before creation.
/// A published reranker without a configured endpoint cannot be served.
async fn with_namespace_settings(
    config: Arc<config::Config>,
) -> Result<Option<config::Namespace>, StorageError> {
    let (store, root) = namespace_store(&config)?;
    let Some(head) = head_in(store.as_ref(), &root).await? else {
        return Ok(Some(config::Namespace::configured(config)));
    };
    let policy: Arc<fyrr_core::publication::PolicyArtifact> = artifact(
        &config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await?;
    Ok(config::Namespace::new(
        config.clone(),
        &config.namespace.name,
        Arc::new(Arc::unwrap_or_clone(policy).settings),
    ))
}

#[allow(clippy::print_stdout, clippy::print_stderr)]
fn providers() -> ExitCode {
    match sync::discover(crate::worker::DEFAULT_MEMORY, sync::DISCOVERY_JOBS) {
        Ok(discovery) => {
            print!("{}", discovery.render());
            if discovery.refused() > 0 {
                ExitCode::from(exit::FAILURE)
            } else {
                ExitCode::SUCCESS
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(exit::FAILURE)
        }
    }
}

#[allow(clippy::print_stdout, clippy::print_stderr)]
fn worker(job: &WorkerJob, config: &Path) -> ExitCode {
    let Ok(_cleanup) = crate::worker::initialize_process() else {
        return ExitCode::from(exit::FAILURE);
    };
    match job {
        WorkerJob::Discover | WorkerJob::Metadata { .. } => {
            if crate::worker::follow_supervisor().is_err() {
                return ExitCode::from(exit::FAILURE);
            }
            // The host is started here, under the worker's limits; a host that
            // cannot start is reported as a closed code, which the process
            // that prints turns into one message.
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_io()
                .build()
            else {
                report_error(&WriterError::RuntimeUnavailable);
                return ExitCode::from(exit::FAILURE);
            };
            // The host ends at the end of this block, after the result is
            // sent and while the runtime that drives its socket is alive.
            runtime.block_on(async {
                let mut host = match python::start_host().await {
                    Ok(host) => host,
                    Err(error) => {
                        let _ = crate::worker::send(&python::host_error_result(&error));
                        return ExitCode::from(exit::FAILURE);
                    }
                };
                let result = match job {
                    WorkerJob::Metadata { provider } => {
                        python::discover_provider(&mut host, provider).await
                    }
                    _ => python::inventory(&mut host).await,
                };
                match result {
                    Ok(json) if crate::worker::send(json.as_bytes()).is_ok() => ExitCode::SUCCESS,
                    Err(reason) => {
                        let _ =
                            crate::worker::send(serde_json::json!(reason).to_string().as_bytes());
                        ExitCode::from(exit::FAILURE)
                    }
                    Ok(_) => ExitCode::from(exit::FAILURE),
                }
            })
        }
        WorkerJob::Check { source } | WorkerJob::Sync { source, .. } => {
            let loaded = match load_config(config) {
                Ok(loaded) => loaded,
                Err(code) => return code,
            };
            // Apply thread bounds while the worker is still single-threaded,
            // before `follow_supervisor` starts the signal-watcher thread.
            if !crate::threads::apply(&loaded.config.writer) {
                report_error(&WriterError::ConfigurationInvalid);
                return ExitCode::from(exit::CONFIG);
            }
            if crate::worker::follow_supervisor().is_err() {
                return ExitCode::from(exit::FAILURE);
            }
            run_with_loaded(loaded, false, |loaded, runtime| {
                let WorkerJob::Sync {
                    kinds,
                    prepare,
                    full,
                    due,
                    ..
                } = job
                else {
                    return runtime.block_on(crate::check::worker(&loaded.config, source));
                };
                let Ok(credentials) =
                    crate::secrets::worker_credentials(&loaded.config, source, runtime)
                else {
                    return ExitCode::from(exit::FAILURE);
                };
                if *prepare {
                    crate::python::prepared_sync(
                        loaded,
                        source,
                        kinds,
                        *full,
                        *due,
                        &credentials,
                        runtime,
                    )
                } else {
                    sync::worker_sync(loaded, source, kinds, &credentials, runtime)
                }
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use super::build_runtime;

    #[test]
    fn status_table_shows_recovery_and_the_sources_behind_warnings() {
        let mut report = serde_json::json!({
            "recovery":{"accepted_at":null,"pending":[{"entry":"team:members","reason":"awaiting_read"}]},
            "sources":{"chat":{"unread_channels":44,"unread_parts":{"document_limit":1},
                "reconcile_unread_parts":{"not_found":3}}},
            "source_reads":[{"source_id":"team","kind":"permissions","unread_parts":{"forbidden":2}}],
            "kept_reader_sources":["notes"],
            "unsynced_sources":["archive"],
            "retired_sources_configured":["old"],
        });
        let table = super::status_table(&report);
        assert!(table.contains("chat: 44 unread channels"));
        assert!(table.contains("chat content: unread_parts document_limit=1"));
        assert!(table.contains("chat reconcile: unread_parts not_found=3"));
        report["sources"]["chat"]
            .as_object_mut()
            .unwrap()
            .remove("reconcile_unread_parts");
        let later = super::status_table(&report);
        assert!(!later.contains("chat reconcile"));
        assert!(later.contains("chat content: unread_parts document_limit=1"));
        assert!(table.contains("team permissions: unread_parts forbidden=2"));
        assert!(table.contains("recovery closed"));
        assert!(table.contains("team:members") && table.contains("awaiting_read"));
        for field in [
            "kept_reader_sources",
            "unsynced_sources",
            "retired_sources_configured",
        ] {
            assert!(
                table.lines().any(
                    |line| line.starts_with(field) && line.contains(&report[field].to_string())
                ),
                "{table}"
            );
        }
        report["recovery"] = serde_json::json!({"accepted_at":"2026-12-24T12:00:00Z","pending":[]});
        let accepted = super::status_table(&report);
        assert!(accepted.contains("recovery open") && accepted.contains("2026-12-24T12:00:00Z"));
    }

    #[test]
    fn build_runtime_applies_configured_worker_threads_without_env_mutation() {
        let writer = fyrr_core::config::WriterConfig {
            threads: Some(3),
            ..Default::default()
        };
        let runtime = build_runtime(&writer).unwrap();
        assert_eq!(runtime.metrics().num_workers(), 3);
    }
}
