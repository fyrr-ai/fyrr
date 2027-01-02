//! Operator commands only. No shell, configurable path, or reader routes.
use super::{Explain, build_runtime, warn_fixed_settings, with_namespace_settings};
use crate::{WriterError, check};
use clap::Parser;
use fyrr_core::config::{self, Config, DirectoryProvider, Issue, LoadedConfig, Severity};
use serde_json::{Value, json};
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

type Answer = Result<Value, Value>;

pub(super) fn run(path: &Path, explain: bool, issues: fn(&LoadedConfig) -> Vec<Issue>) -> ExitCode {
    // Invalid configurations must still be diagnosable. Reload for each call
    // so the operator can fix the file without restarting the client.
    let writer = config::load(path).map_or_default(|c| c.config.writer);
    if !crate::threads::apply(&writer) {
        return ExitCode::FAILURE;
    }
    let Ok(runtime) = build_runtime(&writer) else {
        return ExitCode::FAILURE;
    };
    let path = path.to_owned();
    let service = fyrr_reader::serve_tools(
        "fyrr-writer",
        None,
        false,
        fyrr_core::mcp::writer_tools(explain),
        move |name, args, _| call(&path, explain, issues, &name, &args),
    );
    if runtime.block_on(service).is_ok() {
        ExitCode::SUCCESS
    } else {
        ExitCode::FAILURE
    }
}

fn call(
    path: &Path,
    explain: bool,
    issues: fn(&LoadedConfig) -> Vec<Issue>,
    name: &str,
    args: &Value,
) -> Answer {
    let invalid = || json!({"code":"invalid_argument","next":"Check tools/list for the available tools and arguments."});
    let fields = args.as_object().ok_or_else(invalid)?;
    let selector = match name {
        "config_check" | "writer_status" if fields.is_empty() => None,
        "writer_check" if fields.len() == 1 && args["source"].is_string() => None,
        "writer_explain" if explain => {
            let mut argv = vec!["explain".to_owned()];
            for (key, value) in fields {
                if !matches!(key.as_str(), "person" | "source" | "root_id" | "url") {
                    return Err(invalid());
                }
                argv.push(format!(
                    "--{}={}",
                    key.replace('_', "-"),
                    value.as_str().ok_or_else(invalid)?
                ));
            }
            Some(Explain::try_parse_from(argv).map_err(|_| invalid())?)
        }
        _ => return Err(invalid()),
    };
    let config_error = || json!({"code":"configuration_invalid","next":"Run `fyrr config check` on the writer host."});
    let loaded = config::load(path).map_err(|_| config_error())?;
    if name == "config_check" {
        let mut problems = issues(&loaded);
        problems.extend(crate::check_providers(&loaded.config).map_err(|_| json!({"code":"provider_invalid","next":"Run `fyrr config check` on the writer host."}))?);
        let errors = problems
            .iter()
            .filter(|i| i.severity == Severity::Error)
            .count();
        // Paths and messages can contain arbitrary keys, file names and identifiers.
        let mut report = json!({"sources":loaded.config.sources.len(),"errors":errors,"warnings":problems.len()-errors});
        if errors > 0 {
            report["next"] = config_error()["next"].take();
            return Err(report);
        }
        return Ok(report);
    }
    if loaded
        .validate()
        .iter()
        .any(|i| i.severity == Severity::Error)
    {
        return Err(config_error());
    }
    if let Some(id) = args["source"].as_str().filter(|_| name == "writer_check") {
        let (code, message) = check::answer(&loaded.config, path, id);
        let result = json!({"message":message});
        return if code == ExitCode::SUCCESS {
            Ok(result)
        } else if code == ExitCode::from(fyrr_core::exit::USAGE) {
            Err(
                json!({"message":message,"next":"Check the configured source IDs with `writer_status`."}),
            )
        } else {
            Err(result)
        };
    }
    tokio::runtime::Handle::current()
        .block_on(read(loaded, selector))
        .map_err(|error| {
            let code = error.as_str();
            match fyrr_storage::code_hint(code, None) {
                Some(next) => json!({"code":code, "next":next}),
                None => json!({"code":code}),
            }
        })
}

async fn read(mut loaded: LoadedConfig, selector: Option<Explain>) -> crate::Result<Value> {
    // A normal writer can create the local root on first use.
    if matches!(
        loaded.config.storage.backend(),
        Some(config::StorageBackend::Local { .. })
    ) {
        fyrr_storage::existing_namespace_store(&loaded.config)?;
    }
    if let Some(args) = selector {
        return crate::membership::explain::run(&loaded.config, &args).await;
    }
    loaded.config = with_namespace_settings(Arc::new(loaded.config))
        .await?
        .ok_or(WriterError::ConfigurationInvalid)?
        .into();
    let config = &loaded.config;
    let mut status = crate::envelopes::status(config, true).await?;
    warn_fixed_settings(&loaded, &config.namespace_settings(), &mut status);
    // Keep diagnostic counts and source IDs, never storage paths,
    // free-form index names, or details of historical identity inputs.
    if let Some(fields) = status.as_object_mut() {
        fields.retain(|key, _| {
            matches!(
                key.as_str(),
                "sources"
                    | "source_reads"
                    | "directory"
                    | "warnings"
                    | "pending_envelopes"
                    | "envelopes"
                    | "content_sequence"
                    | "lance_version"
                    | "quarantine"
                    | "quarantine_period"
                    | "blocked_sources"
                    | "unsynced_sources"
                    | "kept_reader_sources"
                    | "recovery"
                    | "retired_sources_configured"
                    | "fragments"
                    | "fixed_settings_differ"
            )
        });
    }
    hints(config, &mut status);
    Ok(status)
}

fn hints(config: &Config, status: &mut Value) {
    if let Some(gate) = status.get("recovery")
        && gate["accepted_at"].is_null()
    {
        let confirm = gate["pending"].as_array().is_some_and(|pending| {
            pending.iter().any(|item| {
                item["entry"] == "directory" && item["reason"] == "awaiting_confirmation"
            })
        });
        status["next"] = if confirm {
            "Recovery gate closed. Verify that SCIM has provisioned all users and groups again on the copy. Only then run `fyrr writer namespace recovery confirm --directory`. Check `fyrr writer status` for other pending reads."
        } else {
            "Recovery gate closed. Resolve each pending reason and read the listed rights again on the copy. Run `fyrr writer commit`, then check `fyrr writer status`."
        }.into();
    }
    for source in &config.sources {
        let row = &mut status["sources"][&source.id];
        if row["last_failure"].is_null()
            && row["age_ms"]
                .as_u64()
                .is_some_and(|age| age > source.intervals.content.as_millis().saturating_mul(3))
        {
            row["next"] = json!(
                "No recent completed read. Check whether the writer stopped. If stopped, restart `fyrr writer serve`."
            );
        }
    }
    if !matches!(
        config.identity.directory.provider,
        DirectoryProvider::Keycloak | DirectoryProvider::Snapshot
    ) {
        return;
    }
    let directory = &mut status["directory"];
    if let Some(at) = ["last_read_at", "last_pull_at"]
        .into_iter()
        .filter_map(|field| {
            directory[field]
                .as_str()?
                .parse::<chrono::DateTime<chrono::Utc>>()
                .ok()
        })
        .max()
        && (fyrr_core::clock::now() - at)
            .num_milliseconds()
            .max(0)
            .unsigned_abs()
            > config.identity.directory.sync_interval.as_millis()
    {
        directory["next"] = json!(
            "No recent directory pull recorded on this host. Check the directory input, then run `fyrr writer sync --directory`."
        );
    }
}
