//! One text-only decision per document, inside the content worker and its deadline.
use super::*;
use fyrr_core::config::{PreIndex, ProcessEnvironment, Secret};
use fyrr_core::connector::ChangeOp;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::time::Instant;

const MAX_BYTES: usize = 1024 * 1024;

#[derive(Serialize)]
struct RequestBody<'a> {
    sections: Vec<&'a str>,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Reply {
    Replace { sections: Vec<String> },
    Skip { skip: bool },
}

pub(super) struct Step<'a> {
    config: &'a PreIndex,
    window: Option<(Instant, Instant)>,
    client: reqwest::Client,
    key: Option<Secret>,
    pub(super) fingerprint: String,
    pub(super) seen: BTreeMap<String, Option<String>>,
}

impl<'a> Step<'a> {
    pub(super) fn new(config: &'a PreIndex, started: Instant) -> Result<Self> {
        let client = reqwest::Client::builder()
            .https_only(true)
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
            .timeout(config.timeout.as_duration())
            .build()
            .map_err(|_| WriterError::ConfigurationInvalid)?;
        let key = config
            .api_key
            .as_ref()
            .map(|key| key.resolve(&ProcessEnvironment))
            .transpose()
            .map_err(|_| WriterError::CredentialUnavailable)?;
        // Leave a fifth of the worker budget for embeddings and staging.
        // Stop starting requests early enough to let the last one finish,
        // but allow at least three fifths even with a long HTTP timeout.
        let window = std::env::var("FYRR_WORKER_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(Duration::from_millis)
            .map(|budget| {
                let end = started + (budget - budget / 5);
                (end - config.timeout.as_duration().min(budget / 5), end)
            });
        Ok(Self {
            config,
            window,
            client,
            key,
            seen: BTreeMap::new(),
            fingerprint: config.fingerprint(),
        })
    }

    pub(super) fn should_flush(&self) -> bool {
        self.window.is_some_and(|(stop, _)| Instant::now() >= stop)
    }

    async fn request(&self, change: &DocumentChange) -> Option<Reply> {
        let body = RequestBody {
            sections: change.sections.iter().map(|s| s.text.as_str()).collect(),
        };
        if fyrr_core::limits::try_json_len(&body).ok()? > MAX_BYTES {
            return None;
        }
        let mut request = self.client.post(&self.config.endpoint).json(&body);
        if let Some(key) = &self.key {
            request = request.bearer_auth(key.expose());
        }
        let response = request.send().await.ok()?;
        if !response.status().is_success() {
            return None;
        }
        let bytes = fyrr_reader::bounded_body(response, MAX_BYTES).await.ok()?;
        serde_json::from_slice(&bytes).ok()
    }

    // Await inline: one request at a time under this source's content lease.
    pub(super) async fn apply(
        &self,
        change: &mut DocumentChange,
        multiple: bool,
    ) -> Option<&'static str> {
        if change.op == ChangeOp::Delete {
            return None;
        }
        let reason = if change.validate().is_err()
            || change
                .sections
                .iter()
                .any(|s| s.text.is_empty() || s.text.contains('\0'))
        {
            "document_invalid"
        } else {
            let request = self.request(change);
            // Bound even a single hung request when siblings need staging.
            let reply = match self.window {
                Some((_, end)) if multiple => {
                    tokio::time::timeout_at(end, request).await.ok().flatten()
                }
                _ => request.await,
            };
            match reply {
                Some(Reply::Replace { sections })
                    if sections.len() == change.sections.len()
                        && sections
                            .iter()
                            .all(|text| !text.is_empty() && !text.contains('\0')) =>
                {
                    for (section, text) in change.sections.iter_mut().zip(sections) {
                        section.text = text;
                        section.vector = None;
                    }
                    return None;
                }
                Some(Reply::Skip { skip: true }) => "pre_index_skipped",
                _ => "pre_index_failed",
            }
        };
        // Even the page size estimate splits text. Discard it before judging.
        change.sections.clear();
        Some(reason)
    }
}
