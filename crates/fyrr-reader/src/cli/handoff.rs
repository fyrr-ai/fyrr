//! Private findings in a local project or through a trusted runner.
use super::fail;
use fyrr_core::{config::secure_url, exit};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::io::Write;
use std::process::ExitCode;

const MAX_INPUT: u64 = 16 * 1024;

#[derive(Debug, clap::Subcommand)]
pub enum Command {
    /// Save a private task note from stdin JSON, or manage an existing finding.
    ///
    /// Use the full binary after init or set FYRR_HANDOFF and FYRR_HANDOFF_KEY.
    Remember {
        /// Stable reference for retries or an existing finding.
        #[arg(long)]
        id: Option<String>,
        /// Read the owner's copy and delivery status.
        #[arg(long, requires = "id", conflicts_with_all = ["replace", "withdraw"])]
        inspect: bool,
        /// Replace text and reason from stdin JSON at this version.
        #[arg(
            long,
            requires = "id",
            conflicts_with = "withdraw",
            value_name = "VERSION"
        )]
        replace: Option<i64>,
        /// Stop further pickup at this version.
        #[arg(long, requires = "id", value_name = "VERSION")]
        withdraw: Option<i64>,
    },
    /// Send a finding from stdin JSON to one assigned worker or reviewer.
    Send {
        recipient: String,
        /// Require an independent pass before pickup.
        #[arg(long)]
        conclusion: bool,
        /// Stable reference for retries.
        #[arg(long)]
        id: Option<String>,
    },
    /// Read a finding under current access rules.
    ///
    /// Use the full binary after init or set FYRR_HANDOFF and FYRR_HANDOFF_KEY.
    Recall { id: String },
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Finding {
    pub text: String,
    pub reason: String,
    pub evidence_refs: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Edit {
    pub text: String,
    pub reason: String,
}

pub fn valid_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Read findings only through an already opened local project.
#[cfg(feature = "writer-support")]
pub fn read_local(argv: &[&str], id: Option<&str>, local: impl FnOnce(Value) -> Value) -> ExitCode {
    if id.is_some_and(|id| !valid_id(id)) {
        return fail(exit::USAGE, "invalid_input");
    }
    Command::show_local(local(json!({"id":id, "argv":argv, "body":null})))
}

impl Command {
    fn request(&self) -> Option<Value> {
        let id = match self {
            Self::Remember { id, .. } | Self::Send { id, .. } => id.as_deref(),
            Self::Recall { id } => Some(id.as_str()),
        };
        if id.is_some_and(|id| !valid_id(id)) {
            return None;
        }
        let mut body = Value::Null;
        let argv = match self {
            Self::Remember { inspect: true, .. } => json!(["inspect"]),
            Self::Remember {
                withdraw: Some(version),
                ..
            } if *version > 0 => json!(["withdraw", version.to_string()]),
            Self::Remember {
                replace: Some(version),
                ..
            } if *version > 0 => {
                body = json!(super::input::<Edit>(MAX_INPUT)?);
                json!(["replace", version.to_string()])
            }
            Self::Remember {
                withdraw: None,
                replace: None,
                ..
            } => {
                body = json!(super::input::<Finding>(MAX_INPUT)?);
                json!(["remember"])
            }
            Self::Remember { .. } => return None,
            Self::Send {
                recipient,
                conclusion,
                ..
            } => {
                if recipient.is_empty()
                    || recipient.len() > 128
                    || recipient
                        .chars()
                        .any(|c| c.is_whitespace() || c.is_control())
                {
                    return None;
                }
                body = json!(super::input::<Finding>(MAX_INPUT)?);
                if *conclusion {
                    json!(["send", recipient, "--conclusion"])
                } else {
                    json!(["send", recipient])
                }
            }
            Self::Recall { .. } => json!(["recall"]),
        };
        Some(json!({"id": id, "argv": argv, "body": body}))
    }

    #[cfg(feature = "writer-support")]
    pub fn run_with_local<F: FnOnce(Value) -> Value>(
        &self,
        open: impl FnOnce() -> Option<F>,
    ) -> ExitCode {
        // Even a partial, empty or non-UTF-8 remote configuration is explicit.
        if std::env::var_os("FYRR_HANDOFF").is_some()
            || std::env::var_os("FYRR_HANDOFF_KEY").is_some()
            || matches!(self, Self::Send { .. })
        {
            return self.run();
        }
        // Match the remote path: reject missing setup before checking an ID
        // or waiting for the caller to finish writing to stdin.
        let Some(local) = open() else {
            return fail(exit::CONFIG, "configuration_invalid");
        };
        let Some(request) = self.request() else {
            return fail(exit::USAGE, "invalid_input");
        };
        Self::show_local(local(request))
    }

    pub fn run(&self) -> ExitCode {
        let key = std::env::var("FYRR_HANDOFF_KEY").unwrap_or_default();
        let Some(url) = secure_url(&std::env::var("FYRR_HANDOFF").unwrap_or_default())
            .filter(|_| !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic()))
        else {
            return fail(exit::CONFIG, "configuration_invalid");
        };
        let Some(request) = self.request() else {
            return fail(exit::USAGE, "invalid_input");
        };
        let reply = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .ok()
            .and_then(|runtime| runtime.block_on(submit(url, &key, &request)));
        let Some(reply) = reply else {
            return fail(exit::FAILURE, "runner_unavailable");
        };
        Self::show(reply)
    }

    /// Only a local reply can say why a cited declaration is refused.
    #[cfg(feature = "writer-support")]
    fn show_local(reply: Value) -> ExitCode {
        if reply.get("declaration").is_none() {
            return Self::show(reply);
        }
        _ = writeln!(std::io::stderr(), "{reply}");
        ExitCode::from(exit::FAILURE)
    }

    fn show(reply: Value) -> ExitCode {
        // Never echo arbitrary runner diagnostics or error details.
        if let Some(error) = reply.get("error") {
            return match error.as_str() {
                Some(code @ ("invalid_input" | "invalid_request")) => fail(exit::USAGE, code),
                Some(code @ ("withheld" | "stale_edit" | "unavailable")) => {
                    fail(exit::FAILURE, code)
                }
                _ => fail(exit::FAILURE, "runner_unavailable"),
            };
        }
        if writeln!(std::io::stdout(), "{reply}").is_err() {
            return ExitCode::from(exit::FAILURE);
        }
        ExitCode::SUCCESS
    }
}

async fn submit(url: url::Url, key: &str, request: &Value) -> Option<Value> {
    let response = super::post(url, key, request).await.ok()?;
    let status = response.status();
    let bytes = crate::bounded_body(response, 32 * 1024).await.ok()?;
    let reply: Value = serde_json::from_slice(&bytes).ok()?;
    let object = reply.as_object()?;
    (status == reqwest::StatusCode::OK
        || ((status.is_client_error() || status.is_server_error()) && object.contains_key("error")))
    .then_some(reply)
}
