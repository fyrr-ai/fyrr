//! `fyrr writer sync` and the worker side of a source sync. Each
//! source's provider runs in the Python host process of its own worker; its
//! batches arrive over the host's socket and are validated at the boundary.
//! `--dry-run` writes nothing. The output holds counts, never values.

use crate::{ProviderReason, Result, WriterError};
use std::collections::VecDeque;
use std::io::IsTerminal;
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

use std::sync::LazyLock;

use fyrr_core::config::{
    Config, LoadedConfig, PermissionsMode, SOURCE_ID_PATTERN, Severity, SourceConfig,
};
use fyrr_core::connector::SyncKind;
use fyrr_core::exit;
use serde::{Deserialize, Serialize};

use crate::batch::{BatchChecker, KindStats, Limits};
use crate::failures::{Failure, Recorder};
use crate::providers::{self, Discovery};
use crate::python;
use crate::secrets::Credentials;
use crate::worker::{self, Diagnostic, Job, Outcome, Running};

static SOURCE_ID: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(SOURCE_ID_PATTERN).unwrap_or_else(|error| unreachable!("{error}"))
});

/// The worker's JSON result for one source.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SourceReport {
    pub kinds: Vec<KindReport>,
    /// A failure before any kind ran (configuration, provider loading).
    pub error: Option<Diagnostic>,
}

/// One sync kind of a source.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct KindReport {
    pub kind: SyncKind,
    pub stats: KindStats,
    pub error: Option<Diagnostic>,
    /// Upper bound on embedding requests for content batches (without retries).
    #[serde(default)]
    pub embedding_calls: u64,
}

pub(crate) fn source_json(
    config: &Config,
    source: &SourceConfig,
    limits: Limits,
    full: bool,
) -> serde_json::Value {
    serde_json::json!({
        "source_id": source.id,
        "provider": source.provider,
        "permissions": providers::permissions_str(source.permissions),
        "readers": source.readers,
        "settings": source.settings,
        "scope": source.scope,
        "limits": limits,
        // Older SDKs unpack every key of "limits" into a closed constructor.
        "preparation": {
            "record_bytes": crate::prepare::record_estimate(config),
            "change_max_bytes": config.writer.commit.group_max_bytes.as_u64()
                .saturating_sub(crate::prepare::BASE_BYTES),
        },
        "full": full,
    })
}

pub(crate) fn interval(source: &SourceConfig, kind: SyncKind) -> Option<Duration> {
    match kind {
        SyncKind::Content => Some(source.intervals.content),
        SyncKind::Permissions => source.intervals.permissions,
        SyncKind::Members => source.intervals.members,
        SyncKind::Reconcile => Some(source.intervals.reconcile),
    }
    .map(|i| i.as_duration())
}

/// A prepared sync's report of one source: what its worker sends and the
/// parent reads ([`prepared_report`]) and prints ([`PreparedReport::printed`]).
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct PreparedReport {
    #[serde(default)]
    pub source_id: String,
    /// `None` when the source failed before any kind ran, with `error`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<KindOutcome>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<WriterError>,
    /// The earliest time a kind of the source is due again (`serve` reads it).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_due: Option<chrono::DateTime<chrono::Utc>>,
    /// Why the provider host did not start, when that is the `error`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<ProviderCause>,
}

/// A closed code: the listed one of a connector's own error, or why the
/// provider host did not start.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub(crate) struct ProviderCause(&'static str);

impl ProviderCause {
    pub(crate) fn of(error: WriterError) -> Option<Self> {
        error.provider_cause().map(Self)
    }

    /// Any other text is `python_failure`.
    fn parse(text: &str) -> Self {
        Self(python::FailureCode::parse(text).map_or_else(
            || python::StartError::parse(text, None).code(),
            python::FailureCode::as_str,
        ))
    }

    /// A damaged local record is no evidence that Python failed.
    pub(crate) fn stored<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Self>, D::Error> {
        Ok(Option::<String>::deserialize(d)?.and_then(|text| {
            let cause = Self::parse(&text);
            (cause.as_str() == text).then_some(cause)
        }))
    }

    pub(crate) const fn as_str(self) -> &'static str {
        self.0
    }
}

impl<'de> Deserialize<'de> for ProviderCause {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Ok(Self::parse(&String::deserialize(deserializer)?))
    }
}

/// What one kind of a prepared sync did: its error, or its statistics and the
/// embedding cache's; the calls it paid for either way.
#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct KindOutcome {
    pub kind: SyncKind,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<WriterError>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<KindStats>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_hits: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_misses: Option<u64>,
    pub paid_calls: u64,
    pub provider_calls: u64,
    pub reserved_microusd: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped: Option<Skipped>,
    /// The persisted completion stamp the worker observed, even on an
    /// interval skip. Only the supervisor consumes it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_read_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Why the provider failed, for stderr, the service log and source status.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cause: Option<ProviderCause>,
    /// The host's classification is independent of the connector's own code.
    #[serde(default, skip_serializing_if = "ProviderReason::is_other")]
    pub reason: ProviderReason,
    /// When the kind is due again; the report carries the earliest.
    #[serde(skip)]
    pub next_due: Option<chrono::DateTime<chrono::Utc>>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Skipped {
    IntervalNotDue,
}

impl KindOutcome {
    /// A read that made no embedding calls.
    pub(crate) fn read(kind: SyncKind, stats: KindStats) -> Self {
        Self {
            kind,
            error: None,
            stats: Some(stats),
            cache_hits: Some(0),
            cache_misses: Some(0),
            paid_calls: 0,
            provider_calls: 0,
            reserved_microusd: 0,
            skipped: None,
            last_read_at: None,
            cause: None,
            reason: ProviderReason::Other,
            next_due: None,
        }
    }

    pub(crate) fn failed(kind: SyncKind, error: WriterError) -> Self {
        Self {
            error: Some(error),
            cause: ProviderCause::of(error),
            reason: error.provider_reason(),
            stats: None,
            cache_hits: None,
            cache_misses: None,
            ..Self::read(kind, KindStats::default())
        }
    }
}

impl PreparedReport {
    /// The failure of the source and its cause: the first failed kind's, else
    /// the one before any kind ran.
    pub(crate) fn failure(&self) -> Option<(WriterError, Option<ProviderCause>)> {
        (self.kinds.iter().flatten())
            .find_map(|kind| Some((kind.error?, kind.cause)))
            .or_else(|| Some((self.error?, self.cause)))
    }

    /// The listed codes of the connector's errors, as `writer sync` prints them.
    fn connector_errors(&self) -> Vec<String> {
        (self.kinds.iter().flatten())
            .filter_map(|kind| {
                let code = python::FailureCode::parse(kind.cause?.as_str())?;
                Some(format!(
                    "error: source {}: {}: provider_failure: {}",
                    self.source_id,
                    kind.kind.as_str(),
                    code.as_str()
                ))
            })
            .collect()
    }

    pub(crate) fn failed(&self) -> bool {
        self.kinds
            .as_ref()
            .is_none_or(|kinds| kinds.iter().any(|kind| kind.error.is_some()))
    }

    fn summary(&self, worker_failed: bool) -> String {
        let mut parts = Vec::new();
        if worker_failed {
            parts.push("worker failed".to_owned());
        }
        if let Some(error) = self.error {
            parts.push(format!("failed ({error})"));
        }
        let kinds = self.kinds.as_deref().unwrap_or_default();
        for kind in kinds.iter().filter(|kind| kind.skipped.is_none()) {
            if let Some(error) = kind.error {
                parts.push(format!("{} failed ({error})", kind.kind.as_str()));
            } else if let Some(stats) = &kind.stats {
                if let Some(counts) =
                    crate::cli::unread_parts(&serde_json::json!(stats.unread_parts))
                {
                    parts.push(format!("{} {counts}", kind.kind.as_str()));
                }
                match kind.kind {
                    SyncKind::Reconcile if stats.listing_complete && !worker_failed => {
                        if let Some(total) = stats.listing_from_start {
                            parts.insert(0, format!("{total} found"));
                        } else {
                            parts.push("listing resumed".to_owned());
                        }
                    }
                    SyncKind::Reconcile => parts.push("listing incomplete".to_owned()),
                    SyncKind::Content => {
                        parts.push(format!("{} new or updated", stats.upserts));
                        if stats.deletes > 0 {
                            parts.push(format!("{} marked for deletion", stats.deletes));
                        }
                        if let Some(count) = stats.without_text {
                            parts.push(format!("{count} without text"));
                        }
                        if let Some(count) = stats.too_large {
                            parts.push(format!("{count} too large"));
                        }
                        if let Some(count) = stats.unsupported_type {
                            parts.push(format!("{count} unsupported type"));
                        }
                        if stats.quarantined == 0 {
                            parts.push("0 quarantined".to_owned());
                        } else {
                            let reasons = stats
                                .quarantine_entries
                                .iter()
                                .map(|(code, n)| format!("{code}={n}"))
                                .collect::<Vec<_>>()
                                .join(", ");
                            parts.push(format!("{} quarantined ({reasons})", stats.quarantined));
                        }
                    }
                    SyncKind::Permissions | SyncKind::Members => {
                        parts.push(format!("{} read", kind.kind.as_str()));
                    }
                }
                if let Some(skipped) = &stats.skipped_projects {
                    parts.push(format!("{} {skipped}", kind.kind.as_str()));
                }
            }
        }
        if parts.is_empty() {
            parts.push(
                if kinds.is_empty() {
                    "nothing to read"
                } else {
                    "nothing due"
                }
                .to_owned(),
            );
        }
        format!("{}: {}.", self.source_id, parts.join(", "))
    }

    /// What `writer sync` prints as JSON: the content kind's fields first (zeros
    /// without one), the source, whether a kind or the worker failed and each kind.
    #[cfg(test)]
    fn printed(self) -> String {
        self.printed_with(false)
    }

    fn printed_with(mut self, worker_failed: bool) -> String {
        #[derive(Serialize)]
        #[serde(untagged)]
        enum Head<'a> {
            Content(&'a KindOutcome),
            Zeros {
                stats: &'a KindStats,
                cache_hits: u64,
                cache_misses: u64,
                paid_calls: u64,
            },
        }
        #[derive(Serialize)]
        struct Printed<'a> {
            #[serde(flatten)]
            head: Head<'a>,
            source_id: &'a str,
            failed: bool,
            kinds: &'a [KindOutcome],
            #[serde(skip_serializing_if = "Option::is_none")]
            cause: Option<&'static str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            next: Option<String>,
        }
        #[derive(Serialize)]
        struct Refused<'a> {
            source_id: &'a str,
            error: Option<WriterError>,
            failed: bool,
            paid_calls: u64,
        }
        let limit = self.kinds.iter().flatten().find_map(|kind| {
            let code = kind.cause?.as_str();
            limit_hint(&self.source_id, code).map(|hint| (code, hint))
        });
        for kind in self.kinds.iter_mut().flatten() {
            if let Some(stats) = &mut kind.stats {
                stats.listing_from_start = None;
            }
            kind.last_read_at = None;
            kind.cause = None;
            kind.reason = ProviderReason::Other;
        }
        let printed = match &self.kinds {
            Some(kinds) => serde_json::to_string(&Printed {
                head: kinds
                    .iter()
                    .find(|kind| kind.kind == SyncKind::Content)
                    .map_or(
                        Head::Zeros {
                            stats: &KindStats::default(),
                            cache_hits: 0,
                            cache_misses: 0,
                            paid_calls: 0,
                        },
                        Head::Content,
                    ),
                source_id: &self.source_id,
                failed: self.failed() || worker_failed,
                kinds,
                cause: limit.as_ref().map(|(code, _)| *code),
                next: limit.map(|(_, hint)| hint),
            }),
            None => serde_json::to_string(&Refused {
                source_id: &self.source_id,
                error: self.error,
                failed: true,
                paid_calls: 0,
            }),
        };
        printed.unwrap_or_else(|error| unreachable!("{error}"))
    }
}

impl SourceReport {
    fn failed(&self) -> bool {
        self.error.is_some() || self.kinds.iter().any(|kind| kind.error.is_some())
    }
}

/// Lists the installed providers' entry points in a worker process, which
/// starts a Python host and so verifies the installation.
pub(crate) fn inventory(memory: u64) -> Result<serde_json::Value, String> {
    let outcome = Running::spawn_with_memory(&Job::Discover, worker::DISCOVERY_TIMEOUT, memory)
        .and_then(Running::wait)
        .map_err(|_| "cannot start the Python worker")?;
    // A host that could not start is reported by its worker as a closed code;
    // this process, which runs no Python, prints the one message that names the fix.
    if let Some(error) = outcome
        .result_line()
        .and_then(python::host_error_from_result)
    {
        return Err(error.to_string());
    }
    if let Some(failure) = outcome.failure() {
        if let Some(hint) = metadata_hint(&outcome) {
            return Err(format!("{failure}: {hint}"));
        }
        return Err(failure.to_string());
    }
    serde_json::from_slice(outcome.result_line().unwrap_or_default())
        .map_err(|_| "the provider inventory is unreadable".to_owned())
}

/// How many metadata workers run at once where no `--jobs` is given: the
/// default of `--jobs`.
pub(crate) const DISCOVERY_JOBS: usize = 4;

/// Discovers every installed provider in worker processes, at most `jobs` at once.
pub(crate) fn discover(memory: u64, jobs: usize) -> Result<Discovery, String> {
    discover_matching(memory, jobs, |_| true)
}

/// Discovers only the installed providers that `config`'s sources name, selected
/// or not; every registration of such a name is kept, so duplicates still fail.
pub(crate) fn discover_configured(config: &Config, jobs: usize) -> Result<Discovery, String> {
    discover_matching(
        config.writer.worker_memory_max_bytes.as_u64(),
        jobs,
        |name| config.sources.iter().any(|source| source.provider == name),
    )
}

fn metadata_hint(outcome: &Outcome) -> Option<&'static str> {
    serde_json::from_slice::<ProviderReason>(outcome.result_line()?)
        .ok()?
        .hint()
}

#[allow(clippy::print_stderr)]
fn discover_matching(
    memory: u64,
    jobs: usize,
    wanted: impl Fn(&str) -> bool,
) -> Result<Discovery, String> {
    let mut inventory = inventory(memory)?;
    let entries = inventory
        .get_mut("providers")
        .and_then(serde_json::Value::as_array_mut)
        .ok_or("the provider inventory is unreadable")?;
    // Each metadata worker starts a Python host; skip the ones nothing will use.
    entries.retain(|entry| {
        entry
            .get("entry_point")
            .and_then(serde_json::Value::as_str)
            .is_none_or(&wanted)
    });
    // One worker per provider: a provider crash/hang affects only its
    // metadata record.
    let named: Vec<(usize, String)> = entries
        .iter()
        .enumerate()
        .filter_map(|(index, entry)| {
            let name = entry.get("entry_point")?.as_str()?;
            Some((index, name.to_owned()))
        })
        .collect();
    let workers = named
        .iter()
        .map(|(_, name)| Job::Metadata {
            provider: name.clone(),
        })
        .collect();
    worker_pool(
        jobs,
        worker::DISCOVERY_TIMEOUT,
        memory,
        workers,
        |worker, outcome| {
            let entry = &mut entries[named[worker].0];
            if let Ok(outcome) = &outcome
                && outcome.failure().is_some()
                && let Some(hint) = metadata_hint(outcome)
            {
                eprintln!("{hint}");
            }
            let info = outcome
                .ok()
                .filter(|outcome| outcome.failure().is_none())
                .and_then(|outcome| {
                    serde_json::from_slice::<serde_json::Value>(outcome.result_line()?).ok()
                })
                .and_then(|value| value.get("providers")?.as_array()?.first().cloned());
            if let Some(info) = info {
                if let Some(object) = entry.as_object_mut() {
                    for key in ["info", "error"] {
                        if let Some(value) = info.get(key) {
                            object.insert(key.into(), value.clone());
                        }
                    }
                }
            } else {
                entry["error"] = serde_json::json!({"type": "metadata_worker_failure"});
            }
            None
        },
    );
    providers::parse_discovery(
        &serde_json::to_vec(&inventory).map_err(|_| "invalid provider inventory")?,
    )
}

/// Source selection and worker limits shared by both sync modes.
#[derive(Debug, Clone)]
pub(crate) struct SyncOptions<'a> {
    pub config_path: &'a Path,
    pub sources: &'a [String],
    pub kinds: &'a [SyncKind],
    pub timeout: Duration,
    pub jobs: usize,
    pub memory: u64,
}

struct Plan<'a> {
    source: &'a SourceConfig,
    provider: String,
    version: String,
    kinds: Vec<SyncKind>,
    skipped: Vec<SyncKind>,
}

/// Keep configured source order and unknown argument order without extra collections.
fn resolve_sources<'a>(
    config: &'a Config,
    selected: &'a [String],
) -> Result<impl Iterator<Item = &'a SourceConfig> + 'a, impl Iterator<Item = &'a str> + 'a> {
    let mut unknown = selected
        .iter()
        .filter(|id| !config.sources.iter().any(|source| &source.id == *id))
        .map(String::as_str);
    if let Some(first) = unknown.next() {
        Err(std::iter::once(first).chain(unknown))
    } else {
        Ok(config
            .sources
            .iter()
            .filter(move |source| selected.is_empty() || selected.contains(&source.id)))
    }
}

enum JobMode {
    Validate,
    Prepare {
        full: bool,
        due: bool,
        embedding_cap: Option<u64>,
    },
}

fn sync_job(
    options: &SyncOptions<'_>,
    source: &SourceConfig,
    kinds: &[SyncKind],
    mode: JobMode,
) -> Job {
    let (prepare, embedding_cap, full, due) = match mode {
        JobMode::Validate => (false, None, false, false),
        JobMode::Prepare {
            full,
            due,
            embedding_cap,
        } => (true, embedding_cap, full, due),
    };
    Job::Sync {
        config: options.config_path.to_owned(),
        source: source.id.clone(),
        kinds: kinds.to_vec(),
        prepare,
        embedding_cap,
        full,
        due,
    }
}

/// Validates the configuration with its providers, then runs every selected
/// source in its own worker (at most `jobs` at once) and reports per source.
/// Exit: 0 all sources passed, 1 any failed, 2 unknown source, 78 invalid
/// configuration.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub(crate) fn dry_run(loaded: &LoadedConfig, options: &SyncOptions<'_>) -> ExitCode {
    let config = &loaded.config;
    let sources = match resolve_sources(config, options.sources) {
        Ok(sources) => sources,
        Err(unknown) => {
            // Arguments are echoed only when shaped like a source ID; anything
            // else may be text the operator did not mean to log.
            let shown: Vec<&str> = unknown
                .map(|id| {
                    if SOURCE_ID.is_match(id) {
                        id
                    } else {
                        "<not a source ID>"
                    }
                })
                .collect();
            eprintln!(
                "error: no configured source has the ID(s): {}",
                shown.join(", ")
            );
            return ExitCode::from(exit::USAGE);
        }
    };
    let discovery = match checked_discovery(config, options.jobs) {
        Ok(discovery) => discovery,
        Err(code) => return code,
    };
    let plans: Vec<Plan<'_>> = sources
        .map(|source| plan(source, &discovery, options.kinds))
        .collect();
    println!(
        "dry run: {} source(s), each in its own worker; nothing is written",
        plans.len()
    );
    let reports = run_workers(&plans, options);
    let mut failed = 0;
    for (plan, report) in plans.iter().zip(&reports) {
        failed += usize::from(report.failed());
        print_report(plan, report);
    }
    println!(
        "dry run: {} source(s) passed, {failed} failed",
        plans.len() - failed
    );
    if std::io::stdout().is_terminal()
        && let Some(summary) = dry_run_summary(config, &reports)
    {
        println!("{summary}");
    }
    if failed > 0 {
        ExitCode::from(exit::FAILURE)
    } else {
        ExitCode::SUCCESS
    }
}

/// Validate all configured sources before dispatch, in both sync modes.
#[allow(clippy::print_stderr)]
fn checked_discovery(
    config: &fyrr_core::config::Config,
    jobs: usize,
) -> Result<Discovery, ExitCode> {
    // No sources, no providers, no Python.
    if config.sources.is_empty() {
        return Ok(Discovery {
            sdk_version: providers::NO_VALUE.to_owned(),
            providers: Vec::new(),
        });
    }
    let discovery = match discover_configured(config, jobs) {
        Ok(discovery) => discovery,
        Err(error) => {
            eprintln!("error: {error}");
            return Err(ExitCode::from(exit::FAILURE));
        }
    };
    let issues = providers::check_sources(config, &discovery);
    let errors: Vec<_> = issues
        .iter()
        .filter(|issue| issue.severity == Severity::Error)
        .collect();
    if !errors.is_empty() {
        for issue in &errors {
            eprintln!("{issue}");
        }
        eprintln!("sync: {} configuration error(s); nothing ran", errors.len());
        return Err(ExitCode::from(exit::CONFIG));
    }
    Ok(discovery)
}

fn plan<'a>(source: &'a SourceConfig, discovery: &Discovery, requested: &[SyncKind]) -> Plan<'a> {
    let provider = discovery
        .find(&source.provider)
        .unwrap_or_else(|| unreachable!("sources were checked against the providers"));
    let info = provider
        .info
        .as_ref()
        .unwrap_or_else(|| unreachable!("an accepted provider has metadata"));
    let defaults = providers::default_kinds(info, source);
    let (kinds, skipped) = providers::select_kinds(defaults, requested);
    Plan {
        source,
        provider: provider.display_name().to_owned(),
        version: provider
            .version
            .clone()
            .unwrap_or_else(|| providers::NO_VALUE.to_owned()),
        kinds,
        skipped,
    }
}

/// The kinds that the worker after the one of a source, which read `kinds`
/// (every kind if empty), reads alone if that one ended without a report:
/// permissions and members. They come after content, so a content read stopped
/// at the timeout each time would keep them, and every loss of access, from
/// being read. None if that worker had nothing else to read.
pub(crate) fn unread_rights(source: &SourceConfig, kinds: &[SyncKind]) -> Vec<SyncKind> {
    let kinds: &[_] = if kinds.is_empty() {
        &SyncKind::ALL
    } else {
        kinds
    };
    let rights = kinds.iter().copied().filter(|kind| kind.is_authorization());
    let rights: Vec<_> = rights.collect();
    if source.permissions != PermissionsMode::Sync || rights.len() == kinds.len() {
        return Vec::new();
    }
    rights
}

/// Runs `jobs`, at most `limit` at once. A job that `finish` returns for a
/// worker that ended is the next to start, under the same index.
fn worker_pool(
    limit: usize,
    timeout: Duration,
    memory: u64,
    jobs: Vec<Job>,
    mut finish: impl FnMut(usize, Result<Outcome, String>) -> Option<Job>,
) {
    let mut pending: VecDeque<_> = jobs.into_iter().enumerate().collect();
    let mut running = Vec::new();
    while !pending.is_empty() || !running.is_empty() {
        while running.len() < limit.max(1) {
            let Some((index, job)) = pending.pop_front() else {
                break;
            };
            match Running::spawn_with_memory(&job, timeout, memory) {
                Ok(worker) => running.push((index, worker)),
                Err(_) => {
                    finish(index, Err(WriterError::WorkerFailure.into()));
                }
            }
        }
        let mut still = Vec::with_capacity(running.len());
        for (index, mut worker) in running {
            let ended = match worker.poll() {
                Ok(None) => {
                    still.push((index, worker));
                    continue;
                }
                Ok(Some(outcome)) => Ok(outcome),
                Err(error) if error.kind() == std::io::ErrorKind::TimedOut => {
                    Ok(Outcome::TimedOut(timeout))
                }
                Err(_) => Err(WriterError::WorkerFailure.into()),
            };
            if let Some(job) = finish(index, ended) {
                pending.push_front((index, job));
            }
        }
        running = still;
        if !running.is_empty() {
            std::thread::sleep(worker::POLL);
        }
    }
}
fn run_workers(plans: &[Plan<'_>], options: &SyncOptions<'_>) -> Vec<SourceReport> {
    let mut reports = vec![SourceReport::default(); plans.len()];
    let jobs = plans
        .iter()
        .map(|plan| sync_job(options, plan.source, &plan.kinds, JobMode::Validate))
        .collect();
    worker_pool(
        options.jobs,
        options.timeout,
        options.memory,
        jobs,
        |index, outcome| {
            reports[index] = match outcome {
                Ok(outcome) => report_from(&outcome, &plans[index].kinds),
                Err(_) => SourceReport {
                    kinds: Vec::new(),
                    error: Some(Diagnostic::WorkerFailure),
                },
            };
            None
        },
    );
    reports
}

/// The worker's own report, or the reason it has none (crash, timeout).
fn report_from(outcome: &Outcome, expected: &[SyncKind]) -> SourceReport {
    let parsed = outcome
        .result_line()
        .and_then(|line| serde_json::from_slice::<SourceReport>(line).ok());
    if let Some(report) = parsed {
        let kinds: Vec<_> = report.kinds.iter().map(|report| report.kind).collect();
        let shape_valid = (report.error.is_some() && report.kinds.is_empty())
            || (report.error.is_none() && kinds == expected);
        let exit_valid = match outcome {
            Outcome::Exited { status, .. } => {
                status.code() == Some(if report.failed() { 1 } else { 0 })
            }
            Outcome::TimedOut(_) => false,
        };
        if shape_valid
            && exit_valid
            && report
                .kinds
                .iter()
                .all(|kind| kind.stats.valid_quarantine())
        {
            return report;
        }
    }
    SourceReport {
        kinds: Vec::new(),
        error: Some(outcome.failure().unwrap_or(Diagnostic::InvalidReport)),
    }
}

fn limit_hint(id: &str, code: &str) -> Option<String> {
    let limit = match code {
        "document_limit" => "100,000 documents",
        "request_limit" => "10,000 requests",
        _ => return None,
    };
    Some(format!(
        "Source {id}: The scan exceeded the limit of {limit}. Split the source into smaller, non-overlapping scopes."
    ))
}

// Both sync modes report once per source. Only a successful, complete
// reconciliation says anything about how many files matched.
pub(crate) fn provider_hint(
    source: &SourceConfig,
    failures: impl Iterator<Item = (Option<&'static str>, ProviderReason)>,
    listing: Option<&KindStats>,
) -> Option<String> {
    let id = &source.id;
    let local = source.provider == "local-files";
    let mut unavailable = false;
    for (code, reason) in failures {
        if let Some(hint) = code.and_then(|code| limit_hint(id, code)) {
            return Some(hint);
        }
        unavailable |= matches!(code, None | Some("source_unavailable"));
        let hint = match (local, reason) {
            (_, ProviderReason::JsonlLine(line)) if source.provider == "jsonl" => {
                return Some(format!(
                    "Source {id}: check line {line} of the JSON Lines export."
                ));
            }
            (_, _) if source.provider == "jsonl" && code == Some("file_source_empty") => Some(
                "The JSON Lines file is missing or empty. Check scope.path and replace the file with a complete export.",
            ),
            (true, ProviderReason::NotFound) if code == Some("source_unavailable") => Some(
                "A folder was not found, so check that each entry in scope.paths points to an existing folder.",
            ),
            (true, ProviderReason::NotReadable) => Some(
                "Access was denied, so grant the writer read access to the folders in scope.paths and their files.",
            ),
            (true, _) if code == Some("local_files_root_empty") => Some(
                "A folder in scope.paths is empty, so its documents stay in the index. Check that its disk is mounted and the path is right. If you emptied it on purpose, create any file in it and sync again.",
            ),
            (false, _) if code == Some("file_source_empty") => Some(
                "The service lists nothing at all in the folder or prefix of the scope, so its documents stay in the index. Check the scope, and that the server has its disk mounted. If you emptied it on purpose, put any file in it and sync again.",
            ),
            (false, _) if code == Some("azure_blob_token_refused") => Some(
                "Azure Blob Storage refused authentication. Check the tenant ID, client ID, client secret and Storage Blob Data Reader role or replace the pasted access token.",
            ),
            (false, _) if code == Some("azure_devops_token_refused") => Some(
                "Azure DevOps refused authentication. Check the Entra tenant ID, client ID and client secret. Add the service principal to the Azure DevOps organization and grant read access to the project, or replace the personal access token.",
            ),
            (false, _) if code == Some("azure_devops_token_invalid") => Some(
                "Check the Entra token response or supply settings.personal_access_token without whitespace.",
            ),
            (false, _) if code == Some("box_token_refused") => Some(
                "Box refused authentication. Check the app credentials, authorization and subject or replace the pasted access token.",
            ),
            (false, _) if code == Some("dropbox_token_refused") => Some(
                "Dropbox refused authentication. Check the app key, secret and refresh token or replace the pasted access token.",
            ),
            (false, _) if code == Some("miro_token_refused") => Some(
                "Miro refused authentication. Replace the content access token with one that has boards:read. For a stored token, run fyrr writer credential again.",
            ),
            (false, _) if code == Some("miro_token_invalid") => Some(
                "Supply only the Miro OAuth access token in settings.access_token, without whitespace or the Bearer prefix.",
            ),
            (false, _) if code == Some("s3_credentials_refused") => Some(
                "S3 or STS refused authentication. Check the caller keys, AssumeRole trust policy and external ID, or replace the direct keys and session token with fyrr writer credential.",
            ),
            (false, _) if code == Some("s3_credentials_invalid") => Some(
                "Check the writer clock and that STS AssumeRole returns a key pair, session token and future UTC expiration.",
            ),
            (false, _) if code == Some("salesforce_token_refused") => Some(
                "Salesforce refused authentication. Check My Domain, the consumer key, consumer secret and Run As user or replace the pasted access token.",
            ),
            (false, _) if code == Some("servicenow_token_refused") => Some(
                "ServiceNow refused authentication. Check the instance, client ID, client secret and OAuth Application User or replace the pasted access token.",
            ),
            (false, _) if code == Some("servicenow_token_invalid") => Some(
                "Check that /oauth_token.do on the ServiceNow instance returns a bearer token and a positive integer expires_in in seconds.",
            ),
            (false, _) if code == Some("zoom_token_refused") => Some(
                "Zoom refused authentication. Check the account ID, client ID, secret and required app scopes or replace the pasted access token.",
            ),
            (false, _) if code == Some("google_chat_token_invalid") => Some(
                "Check settings.access_token and supply the Google Chat access token without whitespace.",
            ),
            _ => reason.hint(),
        };
        if let Some(hint) = hint {
            return Some(format!("Source {id}: {hint}"));
        }
    }
    if !local {
        return None;
    }
    if unavailable {
        Some(format!(
            "For source {id}, check that each folder in scope.paths exists and the writer can read it and its files."
        ))
    } else if listing
        .is_some_and(|stats| stats.listing_complete && stats.listing_from_start == Some(0))
    {
        Some(format!(
            "Source {id} matched no files, so check scope.paths, scope.include and scope.exclude."
        ))
    } else {
        None
    }
}

#[allow(clippy::print_stdout, clippy::print_stderr)]
fn print_report(plan: &Plan<'_>, report: &SourceReport) {
    let failed = report.failed();
    let failures = report.kinds.iter().filter_map(|kind| match kind.error? {
        Diagnostic::ProviderFailure => Some((None, ProviderReason::Other)),
        Diagnostic::ProviderDetail(code, reason) => {
            Some((code.map(python::FailureCode::as_str), reason))
        }
        _ => None,
    });
    let listing = report
        .kinds
        .iter()
        .find(|kind| kind.kind == SyncKind::Reconcile && !failed)
        .map(|kind| &kind.stats);
    if let Some(hint) = provider_hint(plan.source, failures, listing) {
        eprintln!("{hint}");
    }
    let status = if failed { "FAILED" } else { "ok" };
    println!(
        "source {} (provider {} {}): {status}",
        plan.source.id, plan.provider, plan.version
    );
    if let Some(error) = &report.error {
        println!("  error: {error}");
    }
    for kind in &report.kinds {
        let stats = &kind.stats;
        let counts = match kind.kind {
            SyncKind::Content => format!(
                "batches={} upserts={} deletes={} sections={} text_bytes={} oversized={}",
                stats.batches,
                stats.upserts,
                stats.deletes,
                stats.sections,
                stats.text_bytes,
                stats.oversized
            ),
            SyncKind::Permissions => format!(
                "batches={} documents={} container_grants={}",
                stats.batches, stats.permission_documents, stats.container_grants
            ),
            SyncKind::Members => format!(
                "batches={} users={} groups={}",
                stats.batches, stats.users, stats.groups
            ),
            SyncKind::Reconcile => format!(
                "batches={} root_ids={} complete={}",
                stats.batches, stats.listed_root_ids, stats.listing_complete
            ),
        };
        println!(
            "  {:<12} {counts} cursor_advanced={}",
            kind.kind.as_str(),
            stats.cursor_advanced
        );
        if let Some(count) = stats.without_text {
            println!("  without_text={count}");
        }
        if let Some(count) = stats.too_large {
            println!("  too_large={count}");
        }
        if let Some(count) = stats.unsupported_type {
            println!("  unsupported_type={count}");
        }
        if let Some(counts) = crate::cli::unread_parts(&serde_json::json!(stats.unread_parts)) {
            println!("  {counts}");
        }
        if let Some(skipped) = &stats.skipped_projects {
            println!("  {skipped}");
        }
        if let Some(error) = &kind.error {
            println!("  {:<12} error: {error}", kind.kind.as_str());
        }
    }
    for kind in &plan.skipped {
        println!(
            "  {:<12} skipped: not implemented by the provider or not used by this connection type",
            kind.as_str()
        );
    }
}

fn format_thousands(value: u64) -> String {
    let digits = value.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, ch) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

fn format_bytes(bytes: u64) -> String {
    if bytes < 1_000 {
        return format!("{bytes} B");
    }
    let kb = bytes.div_ceil(1_000);
    if kb < 1_000 {
        return format!("{kb} KB");
    }
    format!("{} MB", format_thousands(kb.div_ceil(1_000)))
}

fn format_usd_upper(microusd: u64) -> String {
    let cents = microusd.div_ceil(10_000);
    format!("${}.{:02}", format_thousands(cents / 100), cents % 100)
}

fn format_usd_limit(microusd: u64) -> String {
    let dollars = microusd / 1_000_000;
    let frac = microusd % 1_000_000;
    if frac.is_multiple_of(10_000) {
        return format!("${}.{:02}", format_thousands(dollars), frac / 10_000);
    }
    let trimmed = format!("{frac:06}");
    let trimmed = trimmed.trim_end_matches('0');
    format!("${}.{trimmed}", format_thousands(dollars))
}

/// Upper bound on model-check requests per source before embedding text:
/// `embeddings/models`, then `models`, then a probe embedding.
const MODEL_CHECK_CALLS: u64 = 3;

fn dry_run_summary(config: &Config, reports: &[SourceReport]) -> Option<String> {
    let mut has_content = false;
    let mut documents = 0u64;
    let mut text_bytes = 0u64;
    let mut total_calls = Some(0u64);
    let mut per_source_calls = Vec::with_capacity(reports.len());
    for report in reports {
        if report.error.is_some() {
            return None;
        }
        let mut source_has_content = false;
        let mut source_calls = Some(0u64);
        for kind in &report.kinds {
            if kind.kind != SyncKind::Content {
                continue;
            }
            if kind.error.is_some() {
                return None;
            }
            source_has_content = true;
            has_content = true;
            documents = documents.saturating_add(kind.stats.upserts);
            text_bytes = text_bytes.saturating_add(kind.stats.text_bytes);
            source_calls = source_calls.and_then(|calls| calls.checked_add(kind.embedding_calls));
        }
        if source_has_content {
            let calls = source_calls.and_then(|calls| calls.checked_add(MODEL_CHECK_CALLS));
            per_source_calls.push(calls);
            total_calls = total_calls.and_then(|total| total.checked_add(calls?));
        }
    }
    if !has_content {
        return None;
    }
    let noun = if documents == 1 {
        "document"
    } else {
        "documents"
    };
    let base = format!(
        "{} {noun}, {} of text",
        format_thousands(documents),
        format_bytes(text_bytes)
    );
    let spend = if config.embedding.omitted || config.embedding.endpoint.is_empty() {
        None
    } else {
        config
            .embedding
            .spend
            .as_ref()
            .filter(|spend| spend.max_call_microusd > 1)
    };
    let Some(spend) = spend else {
        return Some(base);
    };
    let per_source_limit = spend.limit_microusd / reports.len() as u64;
    let source_over = per_source_calls.iter().any(|calls| {
        calls
            .and_then(|calls| calls.checked_mul(spend.max_call_microusd))
            .is_none_or(|cost| cost > per_source_limit)
    });
    match total_calls.and_then(|calls| calls.checked_mul(spend.max_call_microusd)) {
        Some(cost) if cost <= spend.limit_microusd && !source_over => Some(format!(
            "{base}, at most {} for embeddings (without retries)",
            format_usd_upper(cost)
        )),
        Some(cost) if cost > spend.limit_microusd => Some(format!(
            "{base}, at most {} for embeddings (without retries)\nwarning: this is above embedding.spend.limit_microusd ({})",
            format_usd_upper(cost),
            format_usd_limit(spend.limit_microusd)
        )),
        Some(cost) => Some(format!(
            "{base}, at most {} for embeddings (without retries)\nwarning: a source is above its share ({}) of embedding.spend.limit_microusd ({})",
            format_usd_upper(cost),
            format_usd_limit(per_source_limit),
            format_usd_limit(spend.limit_microusd)
        )),
        None => Some(format!(
            "{base}, above embedding.spend.limit_microusd for embeddings (without retries)\nwarning: this is above embedding.spend.limit_microusd ({})",
            format_usd_limit(spend.limit_microusd)
        )),
    }
}

/// The worker side: runs the given kinds of one source in Python hosts of
/// this process and sends one structured report on its result channel.
pub(crate) fn worker_sync(
    loaded: &LoadedConfig,
    source_id: &str,
    kinds: &[SyncKind],
    credentials: &Credentials,
    runtime: &tokio::runtime::Runtime,
) -> ExitCode {
    let report = runtime.block_on(sync_source(loaded, source_id, kinds, credentials));
    let sent = serde_json::to_vec(&report)
        .ok()
        .is_some_and(|bytes| worker::send(&bytes).is_ok());
    if report.failed() || !sent {
        ExitCode::from(exit::FAILURE)
    } else {
        ExitCode::SUCCESS
    }
}

async fn sync_source(
    loaded: &LoadedConfig,
    source_id: &str,
    kinds: &[SyncKind],
    credentials: &Credentials,
) -> SourceReport {
    let config = &loaded.config;
    let Some((index, source)) = config
        .sources
        .iter()
        .enumerate()
        .find(|(_, source)| source.id == source_id)
    else {
        return SourceReport {
            kinds: Vec::new(),
            error: Some(Diagnostic::InvalidSource),
        };
    };
    let limits = Limits::for_source(config, source);
    // The discovery host runs the first kind: at most one Python process per
    // worker runs at a time.
    let Ok((host, _)) = python::checked_host(credentials, index, source).await else {
        return SourceReport {
            kinds: Vec::new(),
            error: Some(Diagnostic::InvalidSource),
        };
    };
    let mut spare = Some(host);
    let source_json = source_json(config, source, limits, false).to_string();
    let mut reports = Vec::with_capacity(kinds.len());
    for &kind in kinds {
        let mut checker = BatchChecker::new(&source.id, kind, limits, None);
        let mut embedding_calls = 0u64;
        let error = python::run_kind(
            &mut spare,
            credentials,
            &source_json,
            kind,
            &mut checker,
            |batch| {
                if kind == SyncKind::Content
                    && let fyrr_core::connector::BatchBody::DocumentChanges { changes } = batch.body
                {
                    embedding_calls = embedding_calls
                        .saturating_add(crate::prepare::embedding_calls(config, source, changes));
                }
            },
        )
        .await
        .err();
        reports.push(KindReport {
            kind,
            stats: checker.finish(&source.provider),
            error,
            embedding_calls,
        });
    }
    SourceReport {
        kinds: reports,
        error: None,
    }
}

/// Real preparation shares the existing source-isolated worker supervisor.
#[allow(clippy::print_stdout, clippy::print_stderr)]
pub(crate) fn prepared(
    loaded: &LoadedConfig,
    options: &SyncOptions<'_>,
    full: bool,
    due: bool,
    summary: bool,
) -> ExitCode {
    let Ok(selected) = resolve_sources(&loaded.config, options.sources) else {
        eprintln!("error: source_invalid");
        return ExitCode::from(exit::USAGE);
    };
    if let Err(code) = checked_discovery(&loaded.config, options.jobs) {
        return code;
    }
    let sources: Vec<_> = selected.collect();
    let prepare = |source: &SourceConfig, kinds: &[SyncKind]| {
        sync_job(
            options,
            source,
            kinds,
            JobMode::Prepare {
                embedding_cap: loaded
                    .config
                    .embedding
                    .spend
                    .as_ref()
                    .map(|spend| spend.limit_microusd / sources.len() as u64),
                full,
                due,
            },
        )
    };
    // What each source's current worker reads.
    let mut kinds = vec![options.kinds.to_vec(); sources.len()];
    let jobs = sources
        .iter()
        .map(|source| prepare(source, options.kinds))
        .collect();
    let records = Recorder::new(&loaded.config);
    let mut failed = false;
    worker_pool(
        options.jobs,
        options.timeout,
        options.memory,
        jobs,
        |index, outcome| {
            let source = sources[index];
            if let Ok(outcome) = &outcome
                && let Some((report, report_failed, errors)) =
                    prepared_outcome(source, &loaded.config, outcome)
            {
                failed |= report_failed;
                if report_failed {
                    records.failed(
                        source,
                        Failure::new(
                            Some(&report),
                            Diagnostic::WorkerFailure,
                            fyrr_core::clock::now(),
                            None,
                        ),
                    );
                } else if kinds[index] == options.kinds {
                    records.completed(source, &report);
                }
                let line = if summary {
                    // A rights-only retry must not hide the first worker's failure.
                    let retry = kinds[index] != options.kinds;
                    report.summary(retry || (report_failed && !report.failed()))
                } else {
                    report.printed_with(report_failed)
                };
                for error in errors {
                    eprintln!("{error}");
                }
                println!("{line}");
                return None;
            }
            failed = true;
            let diagnostic = outcome
                .as_ref()
                .ok()
                .and_then(Outcome::failure)
                .unwrap_or(Diagnostic::WorkerFailure);
            let mut failure = Failure::new(None, diagnostic, fyrr_core::clock::now(), None);
            if let [kind] = kinds[index].as_slice() {
                failure.kind = Some(*kind);
            }
            records.failed(source, failure);
            if let Ok(Outcome::TimedOut(timeout)) = &outcome {
                eprintln!(
                    "error: worker_failure: timeout after {}ms; increase --timeout",
                    timeout.as_millis()
                );
            } else {
                eprintln!("error: worker_failure");
            }
            kinds[index] = unread_rights(source, &kinds[index]);
            if summary && kinds[index].is_empty() {
                println!("{}: worker failed.", source.id);
            }
            (!kinds[index].is_empty()).then(|| prepare(source, &kinds[index]))
        },
    );
    records.finish();
    if failed {
        ExitCode::from(exit::FAILURE)
    } else {
        ExitCode::SUCCESS
    }
}

/// The report `writer sync` prints for `outcome`, whether the worker or any
/// kind in its report failed, and the lines about it for stderr.
fn prepared_outcome(
    source: &SourceConfig,
    config: &Config,
    outcome: &Outcome,
) -> Option<(PreparedReport, bool, Vec<String>)> {
    let worker_failed = outcome.failure().is_some();
    let report = prepared_report(&source.id, outcome.result_line()?)?;
    let failed = worker_failed || report.failed();
    let mut messages = report.connector_errors();
    let kinds = report.kinds.as_deref().unwrap_or_default();
    let failures = kinds.iter().filter_map(|kind| {
        (kind.error == Some(WriterError::ProviderFailure))
            .then_some((kind.cause.map(ProviderCause::as_str), kind.reason))
    });
    let listing = kinds
        .iter()
        .find(|kind| kind.kind == SyncKind::Reconcile && kind.skipped.is_none() && !failed)
        .and_then(|kind| kind.stats.as_ref());
    messages.extend(provider_hint(source, failures, listing));
    if kinds.iter().any(|kind| {
        kind.stats
            .as_ref()
            .and_then(|stats| stats.skipped_projects.as_ref())
            .is_some_and(|skipped| skipped.configuration_error)
    }) {
        messages.push(format!(
            "Source {} has no supported Jira project. Check the source scope or use fixed readers.",
            source.id
        ));
    }
    if let Some(hint) = kinds
        .iter()
        .filter_map(|kind| kind.error)
        .find_map(|error| fyrr_storage::code_hint(error.as_str(), Some(config)))
    {
        messages.push(format!("Source {}: {hint}", source.id));
    }
    Some((report, failed, messages))
}

// The provider shares its worker process. Treat the result channel as untrusted:
// keep only the configured source, closed codes and parsed numeric statistics.
pub(crate) fn prepared_report(source: &str, line: &[u8]) -> Option<PreparedReport> {
    let mut report: PreparedReport = serde_json::from_slice(line).ok()?;
    source.clone_into(&mut report.source_id);
    let Some(kinds) = &mut report.kinds else {
        if report.error? != WriterError::ProviderInvalid {
            report.cause = None;
        }
        return Some(report);
    };
    (report.error, report.cause) = (None, None);
    let mut seen = std::collections::BTreeSet::new();
    for kind in kinds {
        if !seen.insert(kind.kind.as_str()) {
            return None;
        }
        if kind.error != Some(WriterError::ProviderFailure) {
            kind.cause = None;
            kind.reason = ProviderReason::Other;
        }
        if kind.error.is_some() {
            (kind.stats, kind.cache_hits, kind.cache_misses, kind.skipped) =
                (None, None, None, None);
        } else if !kind.stats.as_ref()?.valid_quarantine()
            || kind.cache_hits.is_none()
            || kind.cache_misses.is_none()
        {
            return None;
        }
    }
    Some(report)
}

#[cfg(test)]
mod report_tests {
    use super::*;
    use serde_json::json;

    /// What `writer sync` prints of a worker's report.
    fn report(input: serde_json::Value) -> Option<String> {
        prepared_report("fixture", &serde_json::to_vec(&input).unwrap()).map(|r| r.printed())
    }

    fn value(printed: String) -> serde_json::Value {
        serde_json::from_str(&printed).unwrap()
    }

    /// The rights another worker reads, by the kinds of the one that ended.
    #[test]
    fn unread_rights_are_the_requested_ones_of_a_synced_source() {
        use SyncKind::{Content, Members, Permissions, Reconcile};
        let source = |permissions: &str| -> SourceConfig {
            let source = json!({"id":"s","type":"t","permissions":permissions});
            serde_json::from_value(source).unwrap()
        };
        let cases: [(&[SyncKind], &[SyncKind]); 6] = [
            (&[], &[Permissions, Members]),
            (&[Content, Members, Permissions], &[Members, Permissions]),
            (&[Reconcile, Members], &[Members]),
            (&[Content], &[]),
            // That worker had only them to read: no third one follows.
            (&[Permissions, Members], &[]),
            (&[Permissions], &[]),
        ];
        for (ended, unread) in cases {
            assert_eq!(unread_rights(&source("sync"), ended), unread);
            assert_eq!(unread_rights(&source("fixed"), ended), []);
        }
    }

    /// What `writer sync` prints of a worker's report, byte for byte: the
    /// content kind's fields first (or zeros without one), the configured
    /// source, whether a kind failed and each kind, without `next_due`.
    #[test]
    fn a_prepared_report_prints_its_fields_in_order() {
        let stats = KindStats {
            upserts: 7,
            ..Default::default()
        };
        let s = serde_json::to_string(&stats).unwrap();
        let zero = serde_json::to_string(&KindStats::default()).unwrap();
        let printed = |input: serde_json::Value| report(input).unwrap();
        let content = format!(
            r#"{{"kind":"content","stats":{s},"cache_hits":1,"cache_misses":2,"paid_calls":3,"provider_calls":4,"reserved_microusd":5}}"#
        );
        assert_eq!(
            printed(
                json!({"source_id":"other","failed":true,"next_due":"2026-01-01T00:00:00Z",
                "kinds":[
                    {"kind":"content","stats":stats,"cache_hits":1,"cache_misses":2,"paid_calls":3,
                        "provider_calls":4,"reserved_microusd":5,"next_due":"2026-01-01T00:00:00Z"},
                    {"stats":KindStats::default(),"cache_hits":0,"cache_misses":0,"paid_calls":0,
                        "provider_calls":0,"reserved_microusd":0,"kind":"permissions"}
                ]})
            ),
            format!(
                r#"{},"source_id":"fixture","failed":false,"kinds":[{content},{{"kind":"permissions","stats":{zero},"cache_hits":0,"cache_misses":0,"paid_calls":0,"provider_calls":0,"reserved_microusd":0}}]}}"#,
                content.trim_end_matches('}')
            )
        );
        assert_eq!(
            printed(
                json!({"kinds":[{"stats":KindStats::default(),"cache_hits":0,"cache_misses":0,
                "paid_calls":0,"provider_calls":0,"reserved_microusd":0,"kind":"reconcile",
                "skipped":"interval_not_due"}]})
            ),
            format!(
                r#"{{"stats":{zero},"cache_hits":0,"cache_misses":0,"paid_calls":0,"source_id":"fixture","failed":false,"kinds":[{{"kind":"reconcile","stats":{zero},"cache_hits":0,"cache_misses":0,"paid_calls":0,"provider_calls":0,"reserved_microusd":0,"skipped":"interval_not_due"}}]}}"#
            )
        );
        let failed = r#"{"kind":"content","error":"storage_unavailable","paid_calls":0,"provider_calls":0,"reserved_microusd":0}"#;
        assert_eq!(
            printed(
                json!({"kinds":[{"kind":"content","error":"storage_unavailable","paid_calls":0,
                "provider_calls":0,"reserved_microusd":0,"stats":stats,"cache_hits":1,
                "cache_misses":2,"skipped":"interval_not_due"}]})
            ),
            format!(
                r#"{},"source_id":"fixture","failed":true,"kinds":[{failed}]}}"#,
                failed.trim_end_matches('}')
            )
        );
        let not_due = format!(
            r#"{{"kind":"content","stats":{zero},"cache_hits":0,"cache_misses":0,"paid_calls":0,"provider_calls":0,"reserved_microusd":0,"skipped":"interval_not_due"}}"#
        );
        assert_eq!(
            printed(
                json!({"next_due":"2026-01-01T00:00:00Z","kinds":[{"kind":"content",
                "stats":KindStats::default(),"cache_hits":0,"cache_misses":0,"paid_calls":0,
                "provider_calls":0,"reserved_microusd":0,"skipped":"interval_not_due",
                "next_due":"2026-01-01T00:00:00Z"}]})
            ),
            format!(
                r#"{},"source_id":"fixture","failed":false,"kinds":[{not_due}]}}"#,
                not_due.trim_end_matches('}')
            )
        );
        // The cause of a host that did not start is `serve`'s, never printed.
        assert_eq!(
            printed(json!({"error":"provider_invalid","cause":"sdk_unavailable","paid_calls":0})),
            r#"{"source_id":"fixture","error":"provider_invalid","failed":true,"paid_calls":0}"#
        );
    }

    #[test]
    fn every_closed_code_survives_reports_with_other_kind_statistics() {
        let codes: Vec<_> = worker::codes().collect();
        assert_eq!(
            codes.len(),
            codes
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
        );
        let mut wire = json!(KindStats {
            permission_documents: 17,
            ..Default::default()
        });
        wire["unread_parts"] = json!({"private name": 1});
        assert!(serde_json::from_value::<KindStats>(wire.clone()).is_err());
        wire["unread_parts"] = json!({"transient_failure": 2});
        let stats: KindStats = serde_json::from_value(wire).unwrap();
        for code in codes {
            assert!(WriterError::parse(code).is_some(), "{code}");
            let top = value(report(json!({"error":code})).unwrap());
            assert_eq!(top["error"], code);
            let read = value(report(json!({"kinds":[
                {"kind":"content","error":code,"paid_calls":2,"provider_calls":3,"reserved_microusd":4},
                {"kind":"permissions","stats":stats,"cache_hits":0,"cache_misses":0,"paid_calls":0,
                    "provider_calls":0,"reserved_microusd":0}
            ]})).unwrap());
            assert_eq!(read["failed"], true);
            assert_eq!(read["error"], code);
            assert_eq!(read["kinds"][0]["error"], code);
            assert_eq!(read["kinds"][0]["paid_calls"], 2);
            assert_eq!(read["kinds"][0]["provider_calls"], 3);
            assert_eq!(read["kinds"][0]["reserved_microusd"], 4);
            assert_eq!(read["kinds"][1]["stats"]["permission_documents"], 17);
            assert_eq!(
                read["kinds"][1]["stats"]["unread_parts"]["transient_failure"],
                2
            );
        }
        // Why the provider failed survives the worker's report.
        for cause in [
            "python_unavailable",
            "sdk_unavailable",
            "protocol_mismatch",
            "github_rate_wait_budget",
        ] {
            for (error, kinds) in [
                (Some(WriterError::ProviderInvalidStart(cause)), None),
                (
                    None,
                    Some(vec![KindOutcome::failed(
                        SyncKind::Content,
                        WriterError::ProviderFailureCause(Some(cause), ProviderReason::Other),
                    )]),
                ),
            ] {
                let sent = PreparedReport {
                    source_id: "fixture".into(),
                    kinds,
                    error,
                    next_due: None,
                    cause: error.and_then(ProviderCause::of),
                };
                let read = prepared_report("fixture", &serde_json::to_vec(&sent).unwrap()).unwrap();
                let named = |report: &PreparedReport| {
                    let (error, cause) = report.failure().unwrap();
                    (error.as_str(), cause.map(ProviderCause::as_str))
                };
                assert_eq!(named(&read), named(&sent));
                assert_eq!(named(&read).1, Some(cause));
                assert!(!read.printed().contains(cause), "stdout keeps its fields");
            }
        }
        let read = json!({"kind":"content","stats":KindStats::default(),"cache_hits":0,
            "cache_misses":0,"paid_calls":0,"provider_calls":0,"reserved_microusd":0});
        let without = |field: &str| {
            let mut kind = read.clone();
            kind.as_object_mut().unwrap().remove(field);
            json!({"kinds":[kind]})
        };
        assert!(report(json!({"kinds":[read]})).is_some());
        let mut quarantined = read.clone();
        quarantined["stats"]["quarantined"] = json!(3);
        quarantined["stats"]["quarantine_entries"] =
            json!({"document_oversized": 1, "document_invalid": 2});
        let payload = serde_json::to_vec(&json!({"kinds":[quarantined]})).unwrap();
        let parsed = prepared_report("fixture", &payload).unwrap();
        assert_eq!(
            parsed.summary(false),
            "fixture: 0 new or updated, 3 quarantined (document_invalid=2, document_oversized=1)."
        );
        for entries in [
            json!({"private-sentinel-text": 3}),
            json!({"document_invalid": 1}),
            json!({"document_invalid": u64::MAX, "document_oversized": 4}),
        ] {
            quarantined["stats"]["quarantine_entries"] = entries;
            assert!(report(json!({"kinds":[quarantined]})).is_none());
        }
        let mut skipped = read.clone();
        skipped["skipped"] = json!("other");
        for value in [
            json!({}),
            json!({"error":"private_exception"}),
            json!({"error":4}),
            json!({"kinds":[{"kind":"content","error":"private_exception"}]}),
            without("paid_calls"),
            without("provider_calls"),
            without("reserved_microusd"),
            without("stats"),
            without("cache_hits"),
            without("cache_misses"),
            json!({"kinds":[read, read]}),
            json!({"kinds":[skipped]}),
        ] {
            assert!(report(value.clone()).is_none(), "{value}");
        }
    }

    #[test]
    fn report_from_rejects_empty_wrong_kind_and_free_text_worker_reports() {
        use std::os::unix::process::ExitStatusExt;
        let ok_status = std::process::ExitStatus::from_raw(0);
        for payload in [
            b"".as_slice(),
            br#"{"kinds":[{"kind":"reconcile","stats":{"batches":0,"upserts":0,"deletes":0,"sections":0,"text_bytes":0,"oversized":0,"permission_documents":0,"container_grants":0,"users":0,"groups":0,"listed_root_ids":0,"listing_complete":false,"cursor_advanced":false},"error":null}],"error":null}"#.as_slice(),
        ] {
            let outcome = Outcome::Exited {
                status: ok_status,
                result: payload.to_vec(),
            };
            let report = report_from(&outcome, &[SyncKind::Content]);
            assert_eq!(report.error, Some(Diagnostic::InvalidReport));
            assert!(report.kinds.is_empty());
        }
        // On a failing worker (exit status 1), a valid closed diagnostic is
        // accepted while free-text error strings are refused and mapped to
        // `WorkerFailure` with no provider text preserved.
        let fail_status = std::process::ExitStatus::from_raw(1 << 8);
        let valid_fail = report_from(
            &Outcome::Exited {
                status: fail_status,
                result: br#"{"kinds":[],"error":"provider_failure"}"#.to_vec(),
            },
            &[SyncKind::Content],
        );
        assert_eq!(valid_fail.error, Some(Diagnostic::ProviderFailure));
        let free_text = report_from(
            &Outcome::Exited {
                status: fail_status,
                result: br#"{"kinds":[],"error":"private-sentinel-text"}"#.to_vec(),
            },
            &[SyncKind::Content],
        );
        assert_eq!(free_text.error, Some(Diagnostic::WorkerFailure));
        assert!(free_text.kinds.is_empty());
        assert!(
            !free_text
                .error
                .unwrap()
                .to_string()
                .contains("private-sentinel-text")
        );
    }

    #[test]
    fn prepared_outcome_reports_listing_totals_and_worker_failures() {
        use std::os::unix::process::ExitStatusExt;
        let config = fyrr_core::config::parse(
            "[namespace]\nname='test'\n[storage]\nuri='file:///unused'\n\
             [[sources]]\nid='fixture'\ntype='local-files'\npermissions='fixed'\n",
        )
        .unwrap()
        .config;
        let limits = Limits::for_source(&config, &config.sources[0]);
        let check = |parts: &[(u32, bool, &[&str])], listed: u64, expected: &str| {
            let mut checker =
                BatchChecker::new("fixture", SyncKind::Reconcile, limits, Some("0".into()));
            for (i, (part, last, roots)) in parts.iter().enumerate() {
                let header = json!({
                    "schema_version":"1.0", "source_id":"fixture", "kind":"reconcile",
                    "cursor":{"start":i.to_string(), "end":(i+1).to_string()},
                    "body":{"type":"listing", "listing_id":"l", "part":part,
                            "last":last, "complete":last, "root_ids":roots}
                });
                checker.check_prepared(&header.to_string(), None).unwrap();
            }
            let kind = KindOutcome::read(SyncKind::Reconcile, checker.stats);
            let payload = serde_json::to_vec(&json!({"kinds":[kind]})).unwrap();
            let report = prepared_report("fixture", &payload).unwrap();
            assert_eq!(report.summary(false), expected);
            assert_eq!(
                value(report.printed())["kinds"][0]["stats"],
                json!(KindStats {
                    batches: parts.len() as u64,
                    listed_root_ids: listed,
                    listing_complete: true,
                    cursor_advanced: true,
                    ..KindStats::default()
                })
            );
            payload
        };
        check(&[(1, true, &["c"])], 1, "fixture: listing resumed.");
        check(
            &[
                (0, true, &["a", "b", "c"]),
                (0, false, &["a", "b"]),
                (1, true, &["c"]),
            ],
            6,
            "fixture: 3 found.",
        );
        let payload = check(&[(0, true, &[])], 0, "fixture: 0 found.");
        let ok = Outcome::Exited {
            status: std::process::ExitStatus::from_raw(0),
            result: payload.clone(),
        };
        let (ok_report, ok_failed, messages) =
            prepared_outcome(&config.sources[0], &config, &ok).unwrap();
        assert!(!ok_failed);
        assert!(
            messages
                .iter()
                .any(|message| message.contains("matched no files"))
        );
        assert_eq!(value(ok_report.printed_with(ok_failed))["failed"], false);

        let nonzero = Outcome::Exited {
            status: std::process::ExitStatus::from_raw(1 << 8),
            result: payload,
        };
        let (fail_report, fail_flag, messages) =
            prepared_outcome(&config.sources[0], &config, &nonzero).unwrap();
        assert!(fail_flag);
        assert!(messages.is_empty());
        assert_eq!(value(fail_report.printed_with(fail_flag))["failed"], true);

        for (cause, limit) in [
            ("document_limit", "100,000 documents"),
            ("request_limit", "10,000 requests"),
        ] {
            let kind = KindOutcome::failed(
                SyncKind::Reconcile,
                WriterError::ProviderFailureCause(Some(cause), ProviderReason::Other),
            );
            let outcome = Outcome::Exited {
                status: std::process::ExitStatus::from_raw(1 << 8),
                result: serde_json::to_vec(&json!({"kinds":[kind]})).unwrap(),
            };
            let (report, failed, messages) =
                prepared_outcome(&config.sources[0], &config, &outcome).unwrap();
            assert!(failed);
            let printed = value(report.printed());
            assert_eq!(printed["cause"], cause);
            assert_eq!(printed["next"], messages[1]);
            assert!(messages[0].ends_with(cause));
            assert!(messages[1].contains(limit) && messages[1].contains("Split the source"));
        }
    }

    #[test]
    fn dry_run_summary_reports_words_price_limit_and_incomplete_runs() {
        let config_for = |extra: &str| {
            fyrr_core::config::parse(&format!(
                "[namespace]\nname='test'\n[storage]\nuri='file:///unused'\n{extra}\n"
            ))
            .unwrap()
            .config
        };
        let content = |upserts: u64, text_bytes: u64, embedding_calls: u64, error| SourceReport {
            kinds: vec![KindReport {
                kind: SyncKind::Content,
                stats: KindStats {
                    upserts,
                    text_bytes,
                    ..KindStats::default()
                },
                error,
                embedding_calls,
            }],
            error: None,
        };
        let paid = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             spend={limit_microusd=150000,max_call_microusd=10000}",
        );
        // Includes up to 3 model-check requests per source.
        assert_eq!(
            dry_run_summary(&paid, &[content(1_180, 4_000_000, 8, None)]).as_deref(),
            Some("1,180 documents, 4 MB of text, at most $0.11 for embeddings (without retries)")
        );
        assert_eq!(
            dry_run_summary(&paid, &[content(1, 99, 10, None)]).as_deref(),
            Some("1 document, 99 B of text, at most $0.13 for embeddings (without retries)")
        );
        // Warns when one source exceeds its even share even if the total fits.
        let split_limit = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             spend={limit_microusd=120000,max_call_microusd=10000}",
        );
        assert_eq!(
            dry_run_summary(
                &split_limit,
                &[content(4, 200, 4, None), content(1, 50, 1, None)]
            )
            .as_deref(),
            Some(
                "5 documents, 250 B of text, at most $0.11 for embeddings (without retries)\n\
                 warning: a source is above its share ($0.06) of embedding.spend.limit_microusd ($0.12)"
            )
        );
        // Local examples set max_call_microusd = 1 and omit the price.
        let local_model = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             spend={limit_microusd=100000,max_call_microusd=1}",
        );
        assert_eq!(
            dry_run_summary(&local_model, &[content(2, 1_500, 8, None)]).as_deref(),
            Some("2 documents, 2 KB of text")
        );
        let unpaid = config_for("[embedding]\nendpoint='http://127.0.0.1:9/v1'");
        assert_eq!(
            dry_run_summary(&unpaid, &[content(1_180, 4_000_000, 8, None)]).as_deref(),
            Some("1,180 documents, 4 MB of text")
        );
        let keyword_only = config_for("");
        assert_eq!(
            dry_run_summary(&keyword_only, &[content(2, 1_500, 0, None)]).as_deref(),
            Some("2 documents, 2 KB of text")
        );
        // Sub-cent excess rounds the price up and keeps the exact limit in the warning.
        let low_limit = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             spend={limit_microusd=5000,max_call_microusd=3000}",
        );
        assert_eq!(
            dry_run_summary(&low_limit, &[content(2, 99, 2, None)]).as_deref(),
            Some(
                "2 documents, 99 B of text, at most $0.02 for embeddings (without retries)\n\
                 warning: this is above embedding.spend.limit_microusd ($0.005)"
            )
        );
        // Cost overflow warns without panicking.
        let huge = config_for(
            "[embedding]\nendpoint='http://127.0.0.1:9/v1'\n\
             spend={limit_microusd=50000,max_call_microusd=50000}",
        );
        assert_eq!(
            dry_run_summary(&huge, &[content(1, 99, u64::MAX, None)]).as_deref(),
            Some(
                "1 document, 99 B of text, above embedding.spend.limit_microusd for embeddings (without retries)\n\
                 warning: this is above embedding.spend.limit_microusd ($0.05)"
            )
        );
        // A timed-out worker, a failed content kind, or a non-content run gives no total.
        let timed_out = SourceReport {
            kinds: Vec::new(),
            error: Some(Diagnostic::TimedOut),
        };
        assert_eq!(
            dry_run_summary(&paid, &[content(1, 99, 1, None), timed_out]),
            None
        );
        assert_eq!(
            dry_run_summary(
                &paid,
                &[content(1, 99, 1, Some(Diagnostic::ProviderFailure))]
            ),
            None
        );
        let reconcile_only = SourceReport {
            kinds: vec![KindReport {
                kind: SyncKind::Reconcile,
                stats: KindStats::default(),
                error: None,
                embedding_calls: 0,
            }],
            error: None,
        };
        assert_eq!(dry_run_summary(&paid, &[reconcile_only]), None);
    }
}
