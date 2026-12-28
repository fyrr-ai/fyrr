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

pub(super) enum Decision {
    Index,
    Quarantine(&'static str),
    Defer,
}

pub(super) struct Step<'a> {
    config: &'a PreIndex,
    started: Instant,
    window: Option<Duration>,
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
        let window = std::env::var("FYRR_WORKER_TIMEOUT_MS")
            .ok()
            .and_then(|v| v.parse().ok())
            .map(Duration::from_millis)
            .map(|budget| budget - budget / 5);
        Ok(Self {
            config,
            started,
            window,
            client,
            key,
            seen: BTreeMap::new(),
            fingerprint: config.fingerprint(),
        })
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
    pub(super) async fn apply(&self, change: &mut DocumentChange, can_flush: bool) -> Decision {
        if change.op == ChangeOp::Delete {
            return Decision::Index;
        }
        let timeout = self.config.timeout.as_duration();
        let limit = if let Some(window) = self.window {
            let elapsed = self.started.elapsed();
            let remaining = window.saturating_sub(elapsed);
            // Once there is work to save, avoid starting another request
            // near the end. Never start even the first one after the cutoff.
            if remaining.is_zero() || (can_flush && remaining < timeout.min(window / 4)) {
                return Decision::Defer;
            }
            // A shortened attempt is inconclusive unless even a fresh worker
            // cannot offer the requested timeout and it got nearly all the window.
            let conclusive = remaining >= timeout || (timeout > window && elapsed < window / 4);
            Some((self.started + window, conclusive))
        } else {
            None
        };
        let reason = if change.validate().is_err()
            || change
                .sections
                .iter()
                .any(|s| s.text.is_empty() || s.text.contains('\0'))
        {
            "document_invalid"
        } else {
            let request = self.request(change);
            let reply = match limit {
                Some((end, conclusive)) => match tokio::time::timeout_at(end, request).await {
                    Ok(reply) => reply,
                    Err(_) if !conclusive => return Decision::Defer,
                    Err(_) => None,
                },
                None => request.await,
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
                    return Decision::Index;
                }
                Some(Reply::Skip { skip: true }) => "pre_index_skipped",
                _ => "pre_index_failed",
            }
        };
        // Even the page size estimate splits text. Discard it before judging.
        change.sections.clear();
        Decision::Quarantine(reason)
    }
}
