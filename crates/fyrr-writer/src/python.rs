//! The connector providers, run by the Python provider host: a child process
//! of a worker (see [`crate::worker`]), never of the process that reads the
//! configuration or orchestrates sources, and never the `fyrr` executable
//! itself, which contains no Python.
//!
//! [`interpreter`] finds the Python to run: `$VIRTUAL_ENV/bin/python`, a
//! `python3` next to the `fyrr` executable, then `python3` on `PATH`. The
//! SDK and the providers come from that interpreter's environment. Only
//! workers run it: the process that prints the diagnostics never does.
//!
//! The worker and the host talk over a socket ([`wire`] frames, [`host`]
//! client). Content rows cross as Arrow IPC streams, which the worker bounds
//! before it allocates, inspects before it decodes ([`ipc`]) and validates
//! when it decodes them; everything printed is value-free: provider failures
//! are closed diagnostics, and a host that cannot start is one closed
//! [`StartError`].

use crate::{Result, WriterError};
use fyrr_core::connector::SyncKind;

use crate::batch::BatchChecker;
use crate::secrets::Credentials;
use crate::sync::{ReportDefaults, default_report};
use crate::worker::Diagnostic;
use host::Host;

pub(crate) use host::StartError;
pub(crate) use prepared::served_identity;

/// Starts a provider host and runs `body` with it; the host ends with it.
pub(crate) fn with_host<R>(
    credentials: &Credentials,
    body: impl FnOnce(&mut Host) -> Result<R, String>,
) -> Result<R, String> {
    body(&mut Host::start(credentials).map_err(|error| error.to_string())?)
}

/// Starts a provider host for a discovery worker, which reports why it could
/// not as a closed code.
pub(crate) fn start_host() -> Result<Host, StartError> {
    Host::start(&[])
}

/// Runs one sync kind of one source in a host of its own and checks every
/// batch at the boundary.
pub(crate) fn run_kind(
    credentials: &Credentials,
    source_json: &str,
    kind: SyncKind,
    checker: &mut BatchChecker,
) -> Result<(), Diagnostic> {
    let mut host = Host::start(credentials).map_err(|_| Diagnostic::ProviderFailure)?;
    let request = driver::Request {
        source_json,
        kind,
        cursor: None,
    };
    driver::drive_provider(
        &mut host,
        &request,
        None,
        checker,
        driver::RowPolicy::Optional,
        driver::ErrMap::DRY_RUN,
        |_, _| Ok(()),
    )
}

/// The result a discovery worker sends when its host cannot start: the closed
/// code, and the SDK's version when a mismatch has one.
pub(crate) fn host_error_result(error: &StartError) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "host_error": error.code(),
        "sdk_version": error.sdk_version(),
    }))
    .unwrap_or_default()
}

/// The start error a discovery worker's result reports, if it reports one.
pub(crate) fn host_error_from_result(result: &[u8]) -> Option<StartError> {
    let value: serde_json::Value = serde_json::from_slice(result).ok()?;
    let code = value.get("host_error")?.as_str()?;
    Some(StartError::parse(
        code,
        value.get("sdk_version").and_then(serde_json::Value::as_str),
    ))
}

/// Enumerates entry points without importing or executing providers.
pub(crate) fn inventory(host: &mut Host) -> Result<String, String> {
    host.document(&serde_json::json!({"t": "inventory"}))
}

/// Loads metadata for exactly one entry point.
pub(crate) fn discover_provider(host: &mut Host, name: &str) -> Result<String, String> {
    host.document(&serde_json::json!({"t": "discover", "name": name}))
}

mod driver;
mod host;
mod interpreter;
mod ipc;
mod prepared;
mod wire;
use prepared::prepared_kind;

/// The checks of a provider host's bytes, for the fuzz targets in `fuzz/`.
#[cfg(fuzzing)]
pub(crate) mod fuzz {
    pub use super::ipc::fuzz::decode;
    pub use super::wire::fuzz::{CLOSED, MALFORMED, OVERSIZE, kinds, read, write};
}

/// One process loads only its own provider and runs independent leased kinds.
pub(crate) fn prepared_sync(
    loaded: &fyrr_core::config::LoadedConfig,
    source_id: &str,
    requested: &[fyrr_core::connector::SyncKind],
    full: bool,
    due: bool,
    credentials: &Credentials,
    runtime: &std::sync::Arc<tokio::runtime::Runtime>,
) -> std::process::ExitCode {
    use fyrr_core::connector::SyncKind;
    let result = (|| -> Result<serde_json::Value> {
        let (index, source) = loaded
            .config
            .sources
            .iter()
            .enumerate()
            .find(|(_, s)| s.id == source_id)
            .ok_or(WriterError::SourceInvalid)?;
        // Whether the provider delivers permissions through its own stream, and
        // whether it may state a revision order.
        let (kinds, permission_stream, revision_orders) = with_host(credentials, |host| {
            let discovery = crate::providers::parse_discovery(
                discover_provider(host, &source.provider)?.as_bytes(),
            )?;
            // Parsed metadata may belong to a refused provider. Apply the same
            // checks as dry run before dispatching any kind, including serve jobs.
            if crate::providers::check_source(index, source, &discovery)
                .iter()
                .any(|issue| issue.severity == fyrr_core::config::Severity::Error)
            {
                return Err(
                    "the source does not match its provider; run `fyrr config check`".into(),
                );
            }
            let info = discovery
                .find(&source.provider)
                .and_then(|p| p.info.as_ref())
                .ok_or(WriterError::ProviderInvalid)?;
            let defaults = crate::providers::default_kinds(info, source);
            Ok((
                crate::providers::select_kinds(defaults, requested).0,
                info.sync_kinds.contains(&SyncKind::Permissions),
                info.revision_orders,
            ))
        })
        .map_err(|_| WriterError::ProviderInvalid)?;
        let mut reports = Vec::new();
        let mut cache = prepared::CommandCache::default();
        let mut failed = false;
        for kind in kinds {
            let run = prepared::KindRun {
                kind,
                full,
                due: due || (requested.is_empty() && kind == SyncKind::Reconcile),
                permission_stream,
                revision_orders,
            };
            match prepared_kind(loaded, source_id, run, &mut cache, credentials, runtime) {
                Ok(value) => {
                    failed |= value.get("error").is_some();
                    reports.push(value);
                }
                Err(error) => {
                    failed = true;
                    reports.push(serde_json::json!({"kind":kind,"error":error}));
                }
            }
        }
        let content = reports
            .iter()
            .find(|r| r["kind"] == serde_json::json!(SyncKind::Content))
            .cloned()
            .unwrap_or_else(|| default_report(ReportDefaults::Source));
        let mut report = content;
        // The earliest time a kind of the source is due again.
        let next_due = reports
            .iter()
            .filter_map(|r| {
                serde_json::from_value::<chrono::DateTime<chrono::Utc>>(r["next_due"].clone()).ok()
            })
            .min();
        if let Some(next_due) = next_due {
            report["next_due"] = serde_json::json!(next_due);
        }
        report["source_id"] = serde_json::json!(source_id);
        report["kinds"] = serde_json::json!(reports);
        report["failed"] = serde_json::json!(failed);
        Ok(report)
    })();
    let (report, success) = match result {
        Ok(report) => {
            let success = report["failed"] == false;
            (report, success)
        }
        Err(error) => (serde_json::json!({"error":error,"paid_calls":0}), false),
    };
    let sent = serde_json::to_vec(&report)
        .ok()
        .is_some_and(|bytes| crate::worker::send(&bytes).is_ok());
    if success && sent {
        std::process::ExitCode::SUCCESS
    } else {
        std::process::ExitCode::from(fyrr_core::exit::FAILURE)
    }
}

#[cfg(test)]
#[path = "python/tests.rs"]
mod diagnostics_tests;
