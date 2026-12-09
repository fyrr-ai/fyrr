//! Outbound provider calls (OIDC keys, embeddings, reranking): bounded
//! response bodies and fail-closed spend reservations.
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// The paid calls a reader process has reserved, whichever namespace makes them:
/// the spend limits are per process. So are the HTTP clients that make them: the
/// namespaces of a process share their connections to the embedding provider and
/// one reranker (#922). Each namespace caches its queries itself; no query
/// checks the model (see `EmbeddingClient::embed`).
#[derive(Debug, Clone, Default)]
pub(crate) struct Spent {
    pub(crate) embedding: Arc<AtomicU64>,
    pub(crate) rerank: Arc<AtomicU64>,
    clients: Arc<Clients>,
}

#[derive(Debug, Default)]
struct Clients {
    /// The embedding provider's HTTP clients, by the one setting they are built
    /// with: the timeout of an attempt.
    embedding: std::sync::Mutex<Vec<(std::time::Duration, reqwest::Client)>>,
    /// The live reranker; one that no publication holds any more is built again.
    reranker: std::sync::Mutex<std::sync::Weak<crate::rerank::Reranker>>,
}

impl Spent {
    /// A namespace's query embeddings, charged to `memory` and this process's
    /// spend, over the process's HTTP client of their timeout.
    pub(crate) fn query_embeddings(
        &self,
        config: &fyrr_core::config::EmbeddingConfig,
        memory: Arc<tokio::sync::Semaphore>,
    ) -> crate::error::Result<Arc<crate::embedding::QueryEmbeddings>> {
        crate::embedding::QueryEmbeddings::charging_with(
            config,
            memory,
            self.embedding.clone(),
            |timeout| {
                let mut clients = crate::sync::lock(&self.clients.embedding);
                if let Some((_, client)) = clients.iter().find(|(each, _)| *each == timeout) {
                    return Some(client.clone());
                }
                let client = crate::embedding::EmbeddingClient::http(timeout)?;
                clients.push((timeout, client.clone()));
                Some(client)
            },
        )
    }
    /// The reranker that charges this process's spend: the live one, or a new one.
    pub(crate) fn reranker(&self) -> crate::error::Result<Arc<crate::rerank::Reranker>> {
        let mut live = crate::sync::lock(&self.clients.reranker);
        if let Some(reranker) = live.upgrade() {
            return Ok(reranker);
        }
        let reranker = Arc::new(crate::rerank::Reranker::charging(self.rerank.clone())?);
        *live = Arc::downgrade(&reranker);
        Ok(reranker)
    }
}

/// Why an outbound client could not read a bounded response body.
pub(crate) enum BodyError {
    Transport,
    TooLarge,
}

/// Reads at most `maximum` bytes of a provider response; a larger declared or
/// streamed body fails before more is buffered.
pub(crate) async fn bounded_body(
    mut response: reqwest::Response,
    maximum: usize,
) -> Result<Vec<u8>, BodyError> {
    if response
        .content_length()
        .is_some_and(|length| length > maximum as u64)
    {
        return Err(BodyError::TooLarge);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| BodyError::Transport)? {
        if bytes.len().saturating_add(chunk.len()) > maximum {
            return Err(BodyError::TooLarge);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Reserves `cost` against a shared `limit` before a paid call; refuses when the
/// total would exceed it. Reservations are never refunded.
pub(crate) fn reserve_spend(spent: &AtomicU64, cost: u64, limit: u64) -> bool {
    spent
        .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |spent| {
            spent.checked_add(cost).filter(|next| *next <= limit)
        })
        .is_ok()
}
