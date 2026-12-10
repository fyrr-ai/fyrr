//! Outbound provider calls (OIDC keys, embeddings, reranking): bounded
//! response bodies and fail-closed spend reservations.
use std::collections::VecDeque;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

/// Maximum per-runtime HTTP clients held for one provider configuration.
/// Exceeds the configured namespace plus dynamic open namespaces so active
/// runtimes do not evict each other while closed runtimes age out.
const MAX_RUNTIME_CLIENTS: usize = 16;

fn current_runtime() -> Option<tokio::runtime::Id> {
    tokio::runtime::Handle::try_current()
        .ok()
        .map(|handle| handle.id())
}

#[derive(Debug, Clone, Copy)]
enum ClientKind {
    Embedding(std::time::Duration),
    Rerank,
}
impl ClientKind {
    fn build(self) -> Option<reqwest::Client> {
        match self {
            Self::Embedding(timeout) => crate::embedding::EmbeddingClient::http(timeout),
            Self::Rerank => crate::rerank::Reranker::http(),
        }
    }
}

/// Outbound `reqwest::Client` pool scoped by Tokio runtime.
///
/// Hyper drives each pooled keep-alive connection on the runtime that opened
/// it; sharing one `reqwest::Client` across namespace scheduler runtimes lets
/// an evicted namespace's runtime shutdown break another namespace's pooled
/// connection. Keeping one client per runtime preserves connection reuse
/// within a runtime while isolating independent scheduler runtimes.
#[derive(Debug)]
pub(crate) struct RuntimeHttp {
    kind: ClientKind,
    clients: std::sync::Mutex<VecDeque<(Option<tokio::runtime::Id>, reqwest::Client)>>,
}
impl RuntimeHttp {
    pub(crate) fn new_embedding(timeout: std::time::Duration) -> Option<Self> {
        Self::new(ClientKind::Embedding(timeout))
    }
    pub(crate) fn new_rerank() -> Option<Self> {
        Self::new(ClientKind::Rerank)
    }
    fn new(kind: ClientKind) -> Option<Self> {
        let initial = kind.build()?;
        let mut clients = VecDeque::with_capacity(1);
        clients.push_back((current_runtime(), initial));
        Some(Self {
            kind,
            clients: std::sync::Mutex::new(clients),
        })
    }
    pub(crate) fn client(&self) -> Option<reqwest::Client> {
        let runtime = current_runtime();
        let mut clients = crate::sync::lock(&self.clients);
        if let Some(index) = clients.iter().position(|(id, _)| *id == runtime) {
            let entry = clients.remove(index)?;
            let client = entry.1.clone();
            clients.push_back(entry);
            return Some(client);
        }
        drop(clients);
        let built = self.kind.build()?;
        let mut clients = crate::sync::lock(&self.clients);
        if let Some(index) = clients.iter().position(|(id, _)| *id == runtime) {
            let entry = clients.remove(index)?;
            let client = entry.1.clone();
            clients.push_back(entry);
            return Some(client);
        }
        let evicted = (clients.len() >= MAX_RUNTIME_CLIENTS)
            .then(|| clients.pop_front())
            .flatten();
        clients.push_back((runtime, built.clone()));
        drop(clients);
        drop(evicted);
        Some(built)
    }
}

/// The paid calls a reader process has reserved, whichever namespace makes them:
/// the spend limits and reranker handle are per process, while outbound HTTP
/// connection pools are scoped per Tokio runtime (`RuntimeHttp`) so shutting
/// down one namespace's scheduler runtime cannot break another runtime's pooled
/// keep-alive connections (#922, #1197). Each namespace caches its queries
/// itself; no query checks the model (see `EmbeddingClient::embed`).
#[derive(Debug, Clone, Default)]
pub(crate) struct Spent {
    pub(crate) embedding: Arc<AtomicU64>,
    pub(crate) rerank: Arc<AtomicU64>,
    clients: Arc<Clients>,
}

#[derive(Debug, Default)]
struct Clients {
    /// The embedding provider's per-runtime HTTP client pools, by the one
    /// setting they are built with: the timeout of an attempt.
    embedding: std::sync::Mutex<Vec<(std::time::Duration, Arc<RuntimeHttp>)>>,
    /// The live reranker; one that no publication holds any more is built again.
    reranker: std::sync::Mutex<std::sync::Weak<crate::rerank::Reranker>>,
}

impl Spent {
    /// A namespace's query embeddings, charged to `memory` and this process's
    /// spend, over the process's per-runtime HTTP client pool of their timeout.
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
                {
                    let clients = crate::sync::lock(&self.clients.embedding);
                    if let Some((_, client)) = clients.iter().find(|(each, _)| *each == timeout) {
                        return Some(client.clone());
                    }
                }
                let built = Arc::new(RuntimeHttp::new_embedding(timeout)?);
                let mut clients = crate::sync::lock(&self.clients.embedding);
                if let Some((_, client)) = clients.iter().find(|(each, _)| *each == timeout) {
                    return Some(client.clone());
                }
                clients.push((timeout, built.clone()));
                Some(built)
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
    Timeout,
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
    let initial = response
        .content_length()
        .and_then(|length| usize::try_from(length).ok())
        .map_or(0, |length| length.min(maximum));
    let mut bytes = Vec::with_capacity(initial);
    while let Some(chunk) = response.chunk().await.map_err(|error| {
        if error.is_timeout() {
            BodyError::Timeout
        } else {
            BodyError::Transport
        }
    })? {
        let need = bytes.len().saturating_add(chunk.len());
        if need > maximum {
            return Err(BodyError::TooLarge);
        }
        if need > bytes.capacity() {
            let target = bytes
                .capacity()
                .max(4096)
                .saturating_mul(2)
                .min(maximum)
                .max(need);
            bytes.reserve_exact(target - bytes.len());
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

/// Drains up to `maximum` bytes of an unused response body before `deadline` so
/// HTTP/1.1 keep-alive connections can return to the pool without buffering
/// unbounded error bodies or stalling past the operation deadline.
pub(crate) async fn drain_body(
    mut response: reqwest::Response,
    maximum: usize,
    deadline: tokio::time::Instant,
) {
    if response
        .content_length()
        .is_some_and(|length| length > maximum as u64)
    {
        return;
    }
    if tokio::time::Instant::now() >= deadline {
        return;
    }
    let _ = tokio::time::timeout_at(deadline, async {
        let mut drained = 0usize;
        while let Ok(Some(chunk)) = response.chunk().await {
            drained = drained.saturating_add(chunk.len());
            if drained > maximum {
                break;
            }
        }
    })
    .await;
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
