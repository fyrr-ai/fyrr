//! Hosted reranking. Payloads and HTTP errors never reach logs.
use super::{BodyError, RuntimeHttp, bounded_body, reserve_spend};
use crate::error::*;
use futures::stream;
use fyrr_core::config::{Environment, ProcessEnvironment, RerankConfig};
use serde::Deserialize;
use std::sync::{Arc, atomic::AtomicU64};
use tokio::time::Instant;

pub(crate) const MAX_TEXT_BYTES: usize = 1024 * 1024;
const MAX_RESPONSE_BYTES: usize = 64 * 1024;

#[derive(Debug)]
pub(crate) struct Reranker {
    client: RuntimeHttp,
    spent: Arc<AtomicU64>,
}
impl Reranker {
    #[cfg(test)]
    pub(crate) fn new() -> Result<Self> {
        Self::charging(Arc::default())
    }
    /// A client whose calls are charged to `spent`, shared with other clients.
    pub(super) fn charging(spent: Arc<AtomicU64>) -> Result<Self> {
        Ok(Self {
            client: RuntimeHttp::new_rerank().ok_or(RerankProviderFailed)?,
            spent,
        })
    }

    fn reserve(&self, config: &RerankConfig) -> Result<()> {
        reserve_spend(
            &self.spent,
            config.max_call_cost_microusd,
            config.spend_limit_microusd,
        )
        .then_some(())
        .ok_or(RerankSpendExhausted)
    }

    pub(crate) fn scores<A>(
        &self,
        config: &RerankConfig,
        query: &str,
        documents: Vec<String>,
        deadline: Instant,
        authorization: A,
    ) -> impl std::future::Future<Output = Result<Vec<f64>>> + Send + 'static
    where
        A: std::future::Future<Output = Result<()>> + Send + 'static,
    {
        let count = documents.len();
        // Prepare and reserve synchronously as the stream admits each query,
        // so a limited budget always selects the same prefix, not the fastest future.
        let request = (|| {
            if count == 0 {
                return Ok(None);
            }
            if query.len() + documents.iter().map(String::len).sum::<usize>() > MAX_TEXT_BYTES {
                return Err(RerankPayloadLimit);
            }
            let payload = serde_json::to_vec(
                &serde_json::json!({"model":config.settings.model,"query":query,"documents":documents}),
            )
            .map_err(|_| RerankPayloadLimit)?;
            // HTTP/1 polls the stream only after connecting (including TLS).
            // Emit one frame: the live authorization read is the last await
            // before any payload bytes become available to the transport.
            let body = reqwest::Body::wrap_stream(stream::once(async move {
                authorization.await.map_err(std::io::Error::other)?;
                if Instant::now() >= deadline {
                    return Err(std::io::Error::other("rerank_deadline"));
                }
                Ok(payload)
            }));
            let mut request = self
                .client
                .client()
                .ok_or(RerankProviderFailed)?
                .post(&config.endpoint)
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body);
            if let Some(secret) = &config.api_key {
                let key = ProcessEnvironment
                    .var(&secret.env)
                    .filter(|key| !key.is_empty())
                    .ok_or(RerankProviderFailed)?;
                request = request.bearer_auth(key);
            }
            if Instant::now() >= deadline {
                return Err(RerankDeadline);
            }
            self.reserve(config)?;
            Ok(Some(request))
        })();
        async move {
            tokio::time::timeout_at(deadline, async {
                let Some(request) = request? else {
                    return Ok(Vec::new());
                };
                if Instant::now() >= deadline {
                    return Err(RerankDeadline);
                }
                let response = request.send().await.map_err(|_| RerankProviderFailed)?;
                if !response.status().is_success() {
                    return Err(RerankProviderFailed);
                }
                let bytes = bounded_body(response, MAX_RESPONSE_BYTES)
                    .await
                    .map_err(|error| match error {
                        BodyError::Transport => RerankProviderFailed,
                        BodyError::Timeout => RerankDeadline,
                        BodyError::TooLarge => RerankResponseInvalid,
                    })?;
                parse_scores(&bytes, count)
            })
            .await
            .map_err(|_| RerankDeadline)?
        }
    }
}

#[derive(Deserialize)]
struct ScoredDocument {
    index: usize,
    relevance_score: f64,
}

fn parse_scores(bytes: &[u8], count: usize) -> Result<Vec<f64>> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| RerankResponseInvalid)?;
    // Accept exactly one envelope: Voyage's data or Cohere's results, never both.
    let ((Some(rows), None) | (None, Some(rows))) = (value.get("data"), value.get("results"))
    else {
        return Err(RerankResponseInvalid);
    };
    let rows: Vec<ScoredDocument> =
        serde_json::from_value(rows.clone()).map_err(|_| RerankResponseInvalid)?;
    if rows.len() != count {
        return Err(RerankResponseInvalid);
    }
    let mut scores = vec![None; count];
    for row in rows {
        if !row.relevance_score.is_finite() || row.index >= count || scores[row.index].is_some() {
            return Err(RerankResponseInvalid);
        }
        scores[row.index] = Some(row.relevance_score);
    }
    scores
        .into_iter()
        .map(|score| score.ok_or(RerankResponseInvalid))
        .collect()
}

#[cfg(test)]
mod tests;
