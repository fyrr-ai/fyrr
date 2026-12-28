//! Best-effort diagnostics on the writer host. Never part of a cursor,
//! a publication, the retry schedule or the health check.
use crate::sync::{PreparedReport, ProviderCause};
use crate::worker::Diagnostic;
use crate::{ProviderReason, WriterError};
use chrono::{DateTime, Utc};
use fyrr_core::config::{Config, DirectoryProvider, SourceConfig};
use fyrr_core::connector::SyncKind;
use fyrr_core::limits::{Json, digest_json};
use serde::{Deserialize, Serialize};
use std::fs;
use std::io::{self, Read};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{SyncSender, sync_channel};

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum Code {
    Writer(WriterError),
    Worker(Diagnostic),
}

#[derive(Serialize, Deserialize)]
pub(crate) struct Failure {
    code: Code,
    #[serde(default, deserialize_with = "ProviderCause::stored")]
    cause: Option<ProviderCause>,
    at: DateTime<Utc>,
    retry_at: Option<DateTime<Utc>>,
    pub(crate) kind: Option<SyncKind>,
}

impl Failure {
    pub(crate) fn new(
        report: Option<&PreparedReport>,
        fallback: Diagnostic,
        at: DateTime<Utc>,
        retry_at: Option<DateTime<Utc>>,
    ) -> Self {
        let (mut code, cause) = report
            .and_then(PreparedReport::failure)
            .map_or((Code::Worker(fallback), None), |(code, cause)| {
                (Code::Writer(code), cause)
            });
        let failed = report
            .and_then(|report| report.kinds.as_deref())
            .unwrap_or_default()
            .iter()
            .find(|k| k.error.is_some());
        // WriterError serializes as just its code. Use the existing worker
        // diagnostic to retain the host's independent, closed classification.
        if let Some(kind) = failed
            && matches!(code, Code::Writer(WriterError::ProviderFailure))
            && !kind.reason.is_other()
        {
            code = Code::Worker(Diagnostic::ProviderDetail(None, kind.reason));
        }
        let micros = |time: DateTime<Utc>| {
            DateTime::from_timestamp_micros(time.timestamp_micros()).unwrap_or(time)
        };
        Self {
            code,
            cause,
            at: micros(at),
            retry_at: retry_at.map(micros),
            kind: failed.map(|k| k.kind),
        }
    }

    pub(crate) fn codes(&self) -> (&'static str, Option<&'static str>) {
        (self.code(), self.cause.map(ProviderCause::as_str))
    }

    fn code(&self) -> &'static str {
        match self.code {
            Code::Writer(code) => code.as_str(),
            Code::Worker(code) => code.code(),
        }
    }
}

fn path(config: &Config, source: &SourceConfig) -> Option<PathBuf> {
    let key = digest_json(
        &(
            &config.storage.uri,
            &config.storage.endpoint,
            &config.namespace.name,
            &source.id,
            &source.provider,
        ),
        Json::Compact,
    );
    Some(
        crate::scratch::base_path(config)
            .ok()?
            .join(format!("failure-{key}.json")),
    )
}

// Read back only typed fields, even if a local file has been replaced.
fn read<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    if !fyrr_storage::is_private_directory(&fs::symlink_metadata(path.parent()?).ok()?) {
        return None;
    }
    let file = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
        .ok()?;
    let meta = file.metadata().ok()?;
    if !meta.is_file() || meta.len() > 4096 {
        return None;
    }
    serde_json::from_reader(file.take(4096)).ok()
}

pub(crate) fn status(config: &Config, source: &SourceConfig) -> Option<serde_json::Value> {
    let failure: Failure = read(&path(config, source)?)?;
    let (code, mut cause) = failure.codes();
    // A data API can reject a token just as the token endpoint can reject a grant.
    if cause == Some("http_failure")
        && matches!(
            failure.code,
            Code::Worker(Diagnostic::ProviderDetail(
                _,
                ProviderReason::CredentialRefused
            ))
        )
    {
        cause = match source.provider.as_str() {
            "azure-blob" => Some("azure_blob_token_refused"),
            "azure-devops" => Some("azure_devops_token_refused"),
            "box" => Some("box_token_refused"),
            "dropbox" => Some("dropbox_token_refused"),
            "miro" => Some("miro_token_refused"),
            "s3" => Some("s3_credentials_refused"),
            "salesforce" => Some("salesforce_token_refused"),
            "servicenow" => Some("servicenow_token_refused"),
            "zoom" => Some("zoom_token_refused"),
            provider if crate::providers::google_endpoint(provider).is_some() => {
                Some("google_token_refused")
            }
            _ => cause,
        };
    }
    let mut result = serde_json::json!({
        "code":code, "cause":cause, "at":failure.at, "retry_at":failure.retry_at,
    });
    let next = match failure.code {
        Code::Worker(d @ (Diagnostic::TimedOut | Diagnostic::InvalidSource)) => Some(d.to_string()),
        _ if code == "provider_failure" => {
            let reason = match failure.code {
                Code::Worker(Diagnostic::ProviderDetail(_, reason)) => reason,
                _ => ProviderReason::Other,
            };
            crate::sync::provider_hint(source, std::iter::once((cause, reason)), None)
        }
        _ => fyrr_storage::code_hint(code, None),
    };
    if let Some(next) = next {
        result["next"] = next.into();
    }
    Some(result)
}

fn pull_path(config: &Config) -> Option<PathBuf> {
    let directory = &config.identity.directory;
    if !matches!(
        directory.provider,
        DirectoryProvider::Keycloak | DirectoryProvider::Snapshot
    ) {
        return None;
    }
    let key = digest_json(
        &(
            &config.storage.uri,
            &config.storage.endpoint,
            &config.namespace.name,
            directory.provider,
            &directory.endpoint,
            &directory.realm,
            &directory.snapshot_file,
        ),
        Json::Compact,
    );
    Some(
        crate::scratch::base_path(config)
            .ok()?
            .join(format!("pull-{key}.json")),
    )
}

pub(crate) fn last_pull(config: &Config) -> Option<DateTime<Utc>> {
    read(&pull_path(config)?)
}

/// Record only successful pulls, after releasing the namespace lease. The
/// service can resume commits without waiting for local disk I/O.
pub(crate) async fn pulled(config: &Config, wait: bool) {
    if let Some(path) = pull_path(config) {
        let at = fyrr_core::clock::now();
        let task = tokio::task::spawn_blocking(move || update(&path, Update::Pulled(at)));
        if wait {
            let _ = task.await;
        }
    }
}

enum Update {
    Failed(Failure),
    Completed(Vec<SyncKind>),
    Pulled(DateTime<Utc>),
}

fn update(path: &Path, event: Update) -> io::Result<()> {
    let Some(base) = path.parent() else {
        return Ok(());
    };
    if !matches!(event, Update::Completed(_)) {
        fyrr_storage::private_directory(base)?;
    } else if !path.try_exists()? {
        return Ok(());
    }
    // A one-shot sync can finish alongside the service. Never remove a
    // different failure between checking the failed kind and clearing it.
    let directory = fs::File::open(base)?;
    directory.lock()?;
    match event {
        Update::Completed(kinds) => {
            if let Some(failure) = read::<Failure>(path)
                // A worker lost without a report may have died in content
                // before it could read the rights. Reading those alone cannot clear it.
                && kinds.contains(&failure.kind.unwrap_or(SyncKind::Content))
            {
                fs::remove_file(path)?;
            }
        }
        Update::Failed(failure) => write(path, &failure)?,
        Update::Pulled(at) => {
            if read::<DateTime<Utc>>(path).is_none_or(|prior| prior < at) {
                write(path, &at)?;
            }
        }
    }
    Ok(())
}

fn write(path: &Path, record: &impl Serialize) -> io::Result<()> {
    let temporary = path.with_extension("tmp");
    let _ = fs::remove_file(&temporary);
    let file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&temporary)?;
    serde_json::to_writer(file, record)?;
    fs::rename(temporary, path)
}

/// Keep local I/O off the worker scheduler, including its rights-only retries.
pub(crate) struct Recorder<'a> {
    config: &'a Config,
    send: SyncSender<(PathBuf, Update)>,
    task: Option<std::thread::JoinHandle<()>>,
}

impl<'a> Recorder<'a> {
    pub(crate) fn new(config: &'a Config) -> Self {
        let (send, receive) = sync_channel::<(PathBuf, Update)>(config.sources.len() * 2);
        let task = std::thread::Builder::new()
            .spawn(move || {
                for (path, event) in receive {
                    let _ = update(&path, event);
                }
            })
            .ok();
        Self { config, send, task }
    }

    pub(crate) fn failed(&self, source: &SourceConfig, failure: Failure) {
        if let Some(path) = path(self.config, source) {
            let _ = self.send.try_send((path, Update::Failed(failure)));
        }
    }

    pub(crate) fn completed(&self, source: &SourceConfig, report: &PreparedReport) {
        let kinds: Vec<_> = report
            .kinds
            .iter()
            .flatten()
            .filter(|kind| kind.skipped.is_none() && kind.last_read_at.is_some())
            .map(|kind| kind.kind)
            .collect();
        if !kinds.is_empty()
            && let Some(path) = path(self.config, source)
        {
            let _ = self.send.try_send((path, Update::Completed(kinds)));
        }
    }

    pub(crate) fn finish(self) {
        drop(self.send);
        if let Some(task) = self.task {
            let _ = task.join();
        }
    }
}
