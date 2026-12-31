//! A bounded, metadata-only check in the same isolated worker as a sync.
use crate::batch::Limits;
use crate::secrets::Credentials;
use crate::worker::{self, Job, Running};
use crate::{ProviderReason, python, sync};
use fyrr_core::config::{Config, ProcessEnvironment, SecretRef};
use fyrr_core::exit;
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::process::ExitCode;
use std::time::Duration;

#[derive(Serialize, Deserialize)]
#[serde(tag = "t", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Report {
    Unsupported,
    MissingEnvironment,
    StoredCredentialUnavailable,
    Progress {
        count: u32,
    },
    Done {
        count: u32,
    },
    Limited {
        count: u32,
    },
    Failed {
        cause: ProviderReason,
        code: Option<python::FailureCode>,
        permission: Option<Permission>,
    },
}

// A permission is a fixed label, never text copied from an API response.
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Permission {
    Contents,
    Issues,
    PullRequests,
    Metadata,
    #[serde(rename = "channels:read")]
    ChannelsRead,
    #[serde(rename = "groups:read")]
    GroupsRead,
    #[serde(rename = "channels:history")]
    ChannelsHistory,
    #[serde(rename = "groups:history")]
    GroupsHistory,
    #[serde(rename = "users:read")]
    UsersRead,
    #[serde(rename = "users:read.email")]
    UsersEmail,
}

#[allow(clippy::print_stdout, clippy::print_stderr)]
pub(crate) fn run(config: &Config, path: &Path, id: &str) -> ExitCode {
    let (code, message) = answer(config, path, id);
    if code == ExitCode::SUCCESS {
        println!("{message}");
    } else {
        eprintln!("{message}");
    }
    code
}

pub(super) fn answer(config: &Config, path: &Path, id: &str) -> (ExitCode, String) {
    let Some(source) = config.sources.iter().find(|source| source.id == id) else {
        return (
            ExitCode::from(exit::USAGE),
            "error: no configured source has that ID".into(),
        );
    };
    let (one, many) = match source.provider.as_str() {
        "slack" => ("channel", "channels"),
        "github" => ("repository", "repositories"),
        "notion" => ("root page", "root pages"),
        "linear" => ("team", "teams"),
        "sharepoint" if source.scope.contains_key("sites") => ("skipped site", "skipped sites"),
        _ => {
            return (
                ExitCode::FAILURE,
                format!(
                    "Source check unavailable for this provider. Try fyrr writer sync --dry-run {id}."
                ),
            );
        }
    };
    let job = Job::Check {
        config: path.to_owned(),
        source: id.to_owned(),
    };
    let memory = config.writer.worker_memory_max_bytes.as_u64();
    let result = Running::spawn_with_memory(&job, Duration::from_secs(15), memory)
        .and_then(Running::wait)
        .ok();
    let report = result
        .as_ref()
        .filter(|outcome| outcome.failure().is_none())
        .and_then(worker::Outcome::result_line)
        .and_then(|bytes| serde_json::from_slice(bytes).ok());
    let message = match report {
        Some(Report::Limited { count: 0 }) if source.provider == "sharepoint" => {
            return (ExitCode::SUCCESS, "Credential accepted. Check limit reached. Skipped site count unknown.".into());
        }
        Some(Report::Done { count } | Report::Limited { count }) => {
            let unit = if count == 1 { one } else { many };
            let bound = if matches!(report, Some(Report::Limited { .. })) {
                "at least "
            } else {
                ""
            };
            return (ExitCode::SUCCESS, format!("Credential accepted. Scope: {bound}{count} {unit}."));
        }
        Some(Report::Unsupported) => "Source checks need the matching fyrr-connectors wheel.".into(),
        Some(Report::MissingEnvironment) => "Source check failed. Set the environment variable for the main credential.".into(),
        Some(Report::StoredCredentialUnavailable) => "Source check failed. Cannot read the stored credential. Check writer.credentials and the encryption key.".into(),
        Some(Report::Failed {
            cause,
            code,
            permission,
        }) => {
            let mut lines = Vec::new();
            if let Some(hint) = cause.hint() {
                let reason = serde_json::json!(cause);
                lines.push(format!("Source check failed ({}). {hint}", reason.as_str().unwrap_or("unknown")));
            } else if code.is_none() {
                lines.push(format!("Source check failed (unknown). {ADVICE}"));
            }
            if let Some(code) = code {
                lines.push(format!("Connector error: {}", code.as_str()));
            }
            if let Some(permission) = permission {
                lines.push(format!("Missing permission: {}", serde_json::json!(permission)));
            }
            lines.join("\n")
        }
        _ => format!("Source check failed (unknown). {ADVICE}"),
    };
    (ExitCode::FAILURE, message)
}

const ADVICE: &str =
    "Run `fyrr config check`, then check the source settings and that the service is reachable.";

pub(crate) async fn worker(config: &Config, id: &str) -> ExitCode {
    let Some((index, source)) = config.sources.iter().enumerate().find(|(_, s)| s.id == id) else {
        return ExitCode::FAILURE;
    };
    // Reader profiles are used only during sync.
    let settings = &source.settings;
    let credential = match source.provider.as_str() {
        "github" => settings.get("private_key"),
        "linear" => settings.get("api_key"),
        "notion" | "slack" => settings.get("token"),
        "sharepoint" if source.scope.contains_key("sites") => settings
            .get("access_token")
            .or_else(|| settings.get("app")?.get("client_secret")),
        _ => return ExitCode::FAILURE,
    };
    let Some(reference) = credential.and_then(|v| SecretRef::deserialize(v).ok()) else {
        return ExitCode::FAILURE;
    };
    let mut credentials = Credentials::default();
    if let Some(name) = config.writer.credentials.get(&reference.env) {
        let Ok(store) = fyrr_storage::existing_namespace_store(config) else {
            return send(Report::StoredCredentialUnavailable);
        };
        let Ok(value) =
            crate::secrets::stored_credential(config, store.store.as_ref(), &store.root, name)
                .await
        else {
            return send(Report::StoredCredentialUnavailable);
        };
        credentials.stored.push((reference.env, value));
    } else {
        if reference.resolve(&ProcessEnvironment).is_err() {
            return send(Report::MissingEnvironment);
        }
        credentials.inherited.push(reference.env);
    }
    let Ok((mut host, _)) = python::checked_host(&credentials, index, source).await else {
        return ExitCode::FAILURE;
    };
    let json = sync::source_json(config, source, Limits::for_source(config, source), false);
    host.check(&json.to_string())
        .await
        .map_or(ExitCode::FAILURE, send)
}

fn send(report: Report) -> ExitCode {
    if let Ok(bytes) = serde_json::to_vec(&report)
        && worker::send(&bytes).is_ok()
    {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}
