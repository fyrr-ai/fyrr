//! One OpenAI-compatible protocol, with conservative per-attempt spending.
use super::validate;
use super::{EmbeddingError::*, Result};
use crate::provider::BodyError;
use fyrr_core::config::{DenseElement, EmbeddingConfig, EmbeddingRole, ProcessEnvironment};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::hash::BuildHasher;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;

/// Retries after the first attempt of a provider call.
const MAX_RETRIES: u32 = 3;

/// Largest non-200 response body drained so HTTP/1.1 keep-alive connections
/// return to the pool without buffering unbounded error bodies.
const MAX_ERROR_BODY_DRAIN: usize = 64 * 1024;

/// Longest time spent draining a non-200 response body so a slow or stalled
/// error stream cannot consume the remaining budget needed for backoff/retry.
const MAX_ERROR_BODY_DRAIN_WAIT: Duration = Duration::from_millis(100);

/// Largest model catalog response accepted during verification.
const CATALOG_MAX_BYTES: usize = 4 * 1024 * 1024;

/// What a final answer other than `200` is: a refusal that asking again does not
/// change (the request, the key, the model or the endpoint is wrong), or the
/// provider failing.
fn unanswered(status: u16) -> super::EmbeddingError {
    match status {
        400 | 401 | 403 | 404 | 422 => EmbeddingProviderRefused,
        _ => EmbeddingProviderUnavailable,
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Document,
    Query,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ProviderStats {
    pub calls: u64,
    pub embedding_calls: u64,
    pub reserved_microusd: u64,
}

/// Shared across all workers and serving generations of one reader process.
/// Writers use one instance per source worker with an invocation-assigned cap.
pub struct EmbeddingClient {
    config: EmbeddingConfig,
    http: Arc<crate::provider::RuntimeHttp>,
    verified: tokio::sync::Mutex<bool>,
    reserved: Arc<AtomicU64>,
    /// Retry attempts started after a 429, 5xx, transport failure or timeout.
    retried: AtomicU64,
    pool: Option<Arc<Semaphore>>,
}

impl std::fmt::Debug for EmbeddingClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EmbeddingClient")
            .field("reserved_microusd", &self.reserved_microusd())
            .finish_non_exhaustive()
    }
}

#[derive(Serialize)]
struct EmbeddingRequest<'a> {
    model: &'a str,
    input: Vec<Cow<'a, str>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    input_type: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    dimensions: Option<u32>,
}

#[derive(Deserialize)]
struct Model {
    id: String,
}
struct Item {
    index: usize,
    embedding: Vec<f32>,
}
struct Response {
    model: Option<String>,
    data: Vec<Item>,
}

/// Scans a catalog JSON body for `expected` without buffering `Vec<Model>`.
fn catalog_has_model(bytes: &[u8], expected: &str) -> std::result::Result<bool, serde_json::Error> {
    struct CatalogData<'a>(&'a str);
    impl<'de> DeserializeSeed<'de> for CatalogData<'_> {
        type Value = bool;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<bool, D::Error> {
            struct SeqVisitor<'a>(&'a str);
            impl<'de> Visitor<'de> for SeqVisitor<'_> {
                type Value = bool;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a sequence of catalog models")
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<bool, A::Error> {
                    let mut found = false;
                    while let Some(model) = seq.next_element::<Model>()? {
                        found |= model.id == self.0;
                    }
                    Ok(found)
                }
            }
            deserializer.deserialize_seq(SeqVisitor(self.0))
        }
    }
    struct CatalogSeed<'a>(&'a str);
    impl<'de> DeserializeSeed<'de> for CatalogSeed<'_> {
        type Value = bool;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<bool, D::Error> {
            struct MapVisitor<'a>(&'a str);
            impl<'de> Visitor<'de> for MapVisitor<'_> {
                type Value = bool;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a model catalog object")
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<bool, A::Error> {
                    let mut found = None;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        if key == "data" {
                            if found.is_some() {
                                return Err(de::Error::duplicate_field("data"));
                            }
                            found = Some(map.next_value_seed(CatalogData(self.0))?);
                        } else {
                            let _ = map.next_value::<de::IgnoredAny>()?;
                        }
                    }
                    found.ok_or_else(|| de::Error::missing_field("data"))
                }
            }
            deserializer.deserialize_map(MapVisitor(self.0))
        }
    }
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let found = CatalogSeed(expected).deserialize(&mut de)?;
    de.end()?;
    Ok(found)
}

/// Decodes an embedding response while bounding `data` and each `embedding`
/// vector during deserialization so malformed responses cannot allocate beyond
/// the reserved batch shape.
fn deserialize_response(bytes: &[u8], max_items: usize, max_dims: usize) -> Result<Response> {
    struct EmbeddingSeed<'a> {
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for EmbeddingSeed<'_> {
        type Value = Vec<f32>;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Vec<f32>, D::Error> {
            struct VecVisitor<'a> {
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for VecVisitor<'_> {
                type Value = Vec<f32>;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a float embedding vector")
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<Vec<f32>, A::Error> {
                    let mut values = Vec::with_capacity(self.max_dims);
                    while let Some(value) = seq.next_element::<f32>()? {
                        if values.len() == self.max_dims {
                            *self.too_long = true;
                            return Err(de::Error::custom("embedding exceeds dimensions"));
                        }
                        values.push(value);
                    }
                    Ok(values)
                }
            }
            deserializer.deserialize_seq(VecVisitor {
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    struct ItemSeed<'a> {
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for ItemSeed<'_> {
        type Value = Item;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Item, D::Error> {
            struct ItemVisitor<'a> {
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for ItemVisitor<'_> {
                type Value = Item;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an embedding response item")
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<Item, A::Error> {
                    let mut index = None;
                    let mut embedding = None;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        match key.as_ref() {
                            "index" => {
                                if index.is_some() {
                                    return Err(de::Error::duplicate_field("index"));
                                }
                                index = Some(map.next_value()?);
                            }
                            "embedding" => {
                                if embedding.is_some() {
                                    return Err(de::Error::duplicate_field("embedding"));
                                }
                                embedding = Some(map.next_value_seed(EmbeddingSeed {
                                    max_dims: self.max_dims,
                                    too_long: self.too_long,
                                })?);
                            }
                            _ => {
                                let _ = map.next_value::<de::IgnoredAny>()?;
                            }
                        }
                    }
                    Ok(Item {
                        index: index.ok_or_else(|| de::Error::missing_field("index"))?,
                        embedding: embedding
                            .ok_or_else(|| de::Error::missing_field("embedding"))?,
                    })
                }
            }
            deserializer.deserialize_map(ItemVisitor {
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    struct ItemsSeed<'a> {
        max_items: usize,
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for ItemsSeed<'_> {
        type Value = Vec<Item>;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Vec<Item>, D::Error> {
            struct ItemsVisitor<'a> {
                max_items: usize,
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for ItemsVisitor<'_> {
                type Value = Vec<Item>;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("a sequence of embedding items")
                }
                fn visit_seq<A: SeqAccess<'de>>(
                    self,
                    mut seq: A,
                ) -> std::result::Result<Vec<Item>, A::Error> {
                    let mut items = Vec::with_capacity(self.max_items);
                    while let Some(item) = seq.next_element_seed(ItemSeed {
                        max_dims: self.max_dims,
                        too_long: self.too_long,
                    })? {
                        if items.len() == self.max_items {
                            return Err(de::Error::custom("too many embedding items"));
                        }
                        items.push(item);
                    }
                    Ok(items)
                }
            }
            deserializer.deserialize_seq(ItemsVisitor {
                max_items: self.max_items,
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    struct ResponseSeed<'a> {
        max_items: usize,
        max_dims: usize,
        too_long: &'a mut bool,
    }
    impl<'de> DeserializeSeed<'de> for ResponseSeed<'_> {
        type Value = Response;
        fn deserialize<D: de::Deserializer<'de>>(
            self,
            deserializer: D,
        ) -> std::result::Result<Response, D::Error> {
            struct ResponseVisitor<'a> {
                max_items: usize,
                max_dims: usize,
                too_long: &'a mut bool,
            }
            impl<'de> Visitor<'de> for ResponseVisitor<'_> {
                type Value = Response;
                fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                    formatter.write_str("an embedding response object")
                }
                fn visit_map<A: MapAccess<'de>>(
                    self,
                    mut map: A,
                ) -> std::result::Result<Response, A::Error> {
                    let mut model = None;
                    let mut data = None;
                    while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                        match key.as_ref() {
                            "model" => {
                                if model.is_some() {
                                    return Err(de::Error::duplicate_field("model"));
                                }
                                model = Some(map.next_value::<Option<String>>()?);
                            }
                            "data" => {
                                if data.is_some() {
                                    return Err(de::Error::duplicate_field("data"));
                                }
                                data = Some(map.next_value_seed(ItemsSeed {
                                    max_items: self.max_items,
                                    max_dims: self.max_dims,
                                    too_long: self.too_long,
                                })?);
                            }
                            _ => {
                                let _ = map.next_value::<de::IgnoredAny>()?;
                            }
                        }
                    }
                    Ok(Response {
                        model: model.flatten(),
                        data: data.ok_or_else(|| de::Error::missing_field("data"))?,
                    })
                }
            }
            deserializer.deserialize_map(ResponseVisitor {
                max_items: self.max_items,
                max_dims: self.max_dims,
                too_long: self.too_long,
            })
        }
    }
    let mut too_long = false;
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let response = ResponseSeed {
        max_items,
        max_dims,
        too_long: &mut too_long,
    }
    .deserialize(&mut de)
    .and_then(|response| {
        de.end()?;
        Ok(response)
    });
    match response {
        Ok(response) => Ok(response),
        Err(_) if too_long => Err(EmbeddingInvalid),
        Err(_) => Err(EmbeddingResponseInvalid),
    }
}

fn retry_after_delay(value: &str) -> Option<Duration> {
    let value = value.trim();
    if !value.is_empty() && value.bytes().all(|byte| byte.is_ascii_digit()) {
        // An overflowing delay is still a request to wait beyond any operation
        // budget, never permission to fall back to an early retry.
        return Some(Duration::from_secs(value.parse().unwrap_or(u64::MAX)));
    }
    let at = httpdate::parse_http_date(value).ok()?;
    Some(
        at.duration_since(fyrr_core::clock::now().into())
            .unwrap_or(Duration::ZERO),
    )
}

impl EmbeddingClient {
    pub fn new(config: &EmbeddingConfig, pool: Option<Arc<Semaphore>>) -> Result<Self> {
        Self::with_http(config, pool, |timeout| {
            crate::provider::RuntimeHttp::new_embedding(timeout).map(Arc::new)
        })
    }
    /// The HTTP client of a provider whose attempts time out after `timeout`.
    pub(crate) fn http(timeout: Duration) -> Option<reqwest::Client> {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(timeout.min(Duration::from_secs(5)))
            .timeout(timeout)
            .build()
            .ok()
    }
    /// [`new`](Self::new) over the per-runtime HTTP client pool `http` gives
    /// for the timeout of `config`, which other clients may share.
    pub(crate) fn with_http(
        config: &EmbeddingConfig,
        pool: Option<Arc<Semaphore>>,
        http: impl FnOnce(Duration) -> Option<Arc<crate::provider::RuntimeHttp>>,
    ) -> Result<Self> {
        if config.batch_size == 0
            || u64::from(config.batch_size) > fyrr_core::config::BATCH_SIZE_MAX
            || config.timeout.as_duration().is_zero()
        {
            return Err(EmbeddingConfigurationInvalid);
        }
        if config.spend.as_ref().is_some_and(|spend| {
            spend.limit_microusd == 0
                || spend.max_call_microusd == 0
                || spend.max_call_microusd > spend.limit_microusd
        }) {
            return Err(EmbeddingSpendConfigurationInvalid);
        }
        super::check_profile(config)?;
        let http = http(config.timeout.as_duration()).ok_or(EmbeddingConfigurationInvalid)?;
        Ok(Self {
            config: config.clone(),
            http,
            verified: false.into(),
            reserved: Arc::default(),
            retried: AtomicU64::new(0),
            pool,
        })
    }
    /// This client charges its calls to `spent`, which other clients share.
    #[must_use]
    pub fn charging(mut self, spent: Arc<AtomicU64>) -> Self {
        self.reserved = spent;
        self
    }
    /// Retry attempts this client has started after a 429, 5xx, transport
    /// failure or timeout.
    pub fn retried(&self) -> u64 {
        self.retried.load(Ordering::Relaxed)
    }
    /// What every client sharing this one's spend has reserved.
    pub(crate) fn reserved_microusd(&self) -> u64 {
        self.reserved.load(Ordering::Relaxed)
    }
    fn role(&self, role: Role) -> &EmbeddingRole {
        match role {
            Role::Document => &self.config.roles.document,
            Role::Query => &self.config.roles.query,
        }
    }
    fn reserve(&self, stats: &mut ProviderStats) -> Result<()> {
        let spend = self
            .config
            .spend
            .as_ref()
            .ok_or(EmbeddingSpendLimitRequired)?;
        if spend.max_call_microusd == 0 {
            return Err(EmbeddingSpendConfigurationInvalid);
        }
        if !crate::provider::reserve_spend(
            &self.reserved,
            spend.max_call_microusd,
            spend.limit_microusd,
        ) {
            return Err(EmbeddingSpendLimitExceeded);
        }
        stats.reserved_microusd += spend.max_call_microusd;
        Ok(())
    }
    fn reserve_memory(&self, bytes: usize) -> Result<Option<OwnedSemaphorePermit>> {
        self.pool
            .as_ref()
            .map(|pool| {
                pool.clone()
                    .try_acquire_many_owned(crate::generation::pages(bytes))
                    .map_err(|_| EmbeddingMemoryBudgetExhausted)
            })
            .transpose()
    }
    async fn request(
        &self,
        url: &reqwest::Url,
        body: Option<&hyper::body::Bytes>,
        maximum: usize,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<(u16, Vec<u8>, Option<Duration>)> {
        let http = self.http.client().ok_or(EmbeddingProviderUnavailable)?;
        let mut request = if let Some(body) = body {
            http.post(url.clone())
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.clone())
        } else {
            http.get(url.clone())
        };
        if let Some(key) = &self.config.api_key {
            let secret = key
                .resolve(&ProcessEnvironment)
                .map_err(|_| EmbeddingCredentialsUnavailable)?;
            request = request.bearer_auth(secret.expose());
        }
        if Instant::now() >= deadline {
            return Err(EmbeddingTimeout);
        }
        self.reserve(stats)?;
        stats.calls += 1;
        if body.is_some() {
            stats.embedding_calls += 1;
        }
        let response = request.send().await.map_err(|error| {
            if error.is_timeout() {
                EmbeddingTimeout
            } else {
                EmbeddingProviderUnavailable
            }
        })?;
        let status = response.status().as_u16();
        if status != 200 {
            let retry_after = response
                .headers()
                .get(reqwest::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(retry_after_delay);
            let drain_deadline = Instant::now()
                .checked_add(MAX_ERROR_BODY_DRAIN_WAIT)
                .map_or(deadline, |limit| limit.min(deadline));
            crate::provider::drain_body(response, MAX_ERROR_BODY_DRAIN, drain_deadline).await;
            return Ok((status, Vec::new(), retry_after));
        }
        let bytes = crate::provider::bounded_body(response, maximum)
            .await
            .map_err(|error| match error {
                BodyError::Transport => EmbeddingProviderUnavailable,
                BodyError::Timeout => EmbeddingTimeout,
                BodyError::TooLarge => EmbeddingResponseInvalid,
            })?;
        Ok((status, bytes, None))
    }
    async fn send(
        &self,
        path: &str,
        body: Option<&hyper::body::Bytes>,
        maximum: usize,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<(u16, Vec<u8>)> {
        let url = fyrr_core::config::embedding_url(&self.config.endpoint, path)
            .ok_or(EmbeddingConfigurationInvalid)?;
        let mut last = EmbeddingProviderUnavailable;
        for attempt in 0..=MAX_RETRIES {
            if Instant::now() >= deadline {
                return Err(EmbeddingTimeout);
            }
            let retry_after = match self.request(&url, body, maximum, stats, deadline).await {
                Ok((status, _, retry_after)) if status == 429 || status >= 500 => {
                    last = EmbeddingProviderUnavailable;
                    retry_after
                }
                Ok((status, bytes, _)) => return Ok((status, bytes)),
                Err(code @ (EmbeddingProviderUnavailable | EmbeddingTimeout)) => {
                    last = code;
                    None
                }
                Err(code) => return Err(code),
            };
            if attempt < MAX_RETRIES {
                let backoff_ms = 50 * (1u64 << attempt.min(5));
                let jitter_ms = std::collections::hash_map::RandomState::new().hash_one(attempt)
                    % (backoff_ms / 2 + 1);
                let delay = retry_after
                    .unwrap_or_default()
                    .max(Duration::from_millis(backoff_ms))
                    .checked_add(Duration::from_millis(jitter_ms))
                    .ok_or(EmbeddingTimeout)?;
                let wake = Instant::now()
                    .checked_add(delay)
                    .filter(|wake| *wake < deadline)
                    .ok_or(EmbeddingTimeout)?;
                // Record before sleeping so callers throttling on `retried()`
                // (e.g. writer batch concurrency) react immediately during backoff.
                self.retried.fetch_add(1, Ordering::Relaxed);
                tokio::time::sleep_until(wake).await;
                if Instant::now() >= deadline {
                    return Err(EmbeddingTimeout);
                }
            }
        }
        Err(last)
    }
    /// Check the configured model against the provider's catalog, or with one
    /// probe embedding where it has none. The writer does this at startup and
    /// before its first document embedding; a query never does (see
    /// [`Self::embed`]).
    pub async fn verify_model(&self, stats: &mut ProviderStats) -> Result<()> {
        self.verify_model_until(stats, Instant::now() + self.config.timeout.as_duration())
            .await
    }
    async fn verify_model_until(&self, stats: &mut ProviderStats, deadline: Instant) -> Result<()> {
        if self.config.spend.is_none() {
            return Err(EmbeddingSpendLimitRequired);
        }
        match tokio::time::timeout_at(deadline, self.verify_model_inner(stats, deadline)).await {
            Ok(result) => result,
            Err(_) => Err(EmbeddingTimeout),
        }
    }
    async fn verify_model_inner(&self, stats: &mut ProviderStats, deadline: Instant) -> Result<()> {
        let mut verified = self.verified.lock().await;
        if *verified {
            return Ok(());
        }
        // Buffered catalog JSON (up to 2x when chunked without Content-Length);
        // `catalog_has_model` scans model IDs in O(1) memory without Vec<Model>.
        let _memory = self.reserve_memory(CATALOG_MAX_BYTES * 2)?;
        let (status, bytes) = self
            .send(
                "embeddings/models",
                None,
                CATALOG_MAX_BYTES,
                stats,
                deadline,
            )
            .await?;
        let (status, bytes) = if status == 404 {
            self.send("models", None, CATALOG_MAX_BYTES, stats, deadline)
                .await?
        } else {
            (status, bytes)
        };
        if status == 404 {
            // No model catalog (Voyage's own API): verify with one reserved probe
            // embedding; the response's model, dimension and vector are checked.
            // The fixed input contains no document or query text.
            drop(_memory);
            self.post_embeddings(
                &["fyrr model verification"],
                Role::Document,
                stats,
                deadline,
            )
            .await?;
            *verified = true;
            return Ok(());
        }
        if status != 200 {
            return Err(unanswered(status));
        }

        if !catalog_has_model(&bytes, &self.config.model).map_err(|_| EmbeddingResponseInvalid)? {
            return Err(EmbeddingModelMismatch);
        }
        *verified = true;
        Ok(())
    }
    /// Validate the complete response before returning any vector to a cache.
    /// One absolute timeout includes verification, retries and response decoding.
    /// A document embedding first verifies the model. A query does not: it runs
    /// on a reader request, under its deadline, and the checks of its response
    /// (the model it names, the count, the dimensions and every vector) are
    /// what it relies on.
    pub async fn embed(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
    ) -> Result<Vec<Vec<f32>>> {
        let deadline = Instant::now() + self.config.timeout.as_duration();
        match tokio::time::timeout_at(deadline, self.embed_inner(texts, role, stats, deadline))
            .await
        {
            Ok(result) => result,
            Err(_) => Err(EmbeddingTimeout),
        }
    }
    async fn embed_inner(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<Vec<Vec<f32>>> {
        if texts.is_empty() {
            return Ok(Vec::new());
        }
        let maximum_batch = match role {
            Role::Document => self.config.batch_size as usize,
            Role::Query => 16,
        };
        if texts.len() > maximum_batch {
            return Err(EmbeddingBatchInvalid);
        }
        let input_bytes = texts
            .iter()
            .map(|text| text.len() + self.role(role).prefix.as_ref().map_or(0, String::len))
            .sum::<usize>();
        if input_bytes > 64 * 1024 * 1024 {
            return Err(EmbeddingBatchInvalid);
        }
        if role == Role::Document {
            self.verify_model_until(stats, deadline).await?;
        }
        self.post_embeddings(texts, role, stats, deadline).await
    }
    async fn post_embeddings(
        &self,
        texts: &[&str],
        role: Role,
        stats: &mut ProviderStats,
        deadline: Instant,
    ) -> Result<Vec<Vec<f32>>> {
        let prefix_len = self.role(role).prefix.as_ref().map_or(0, String::len);
        let input_bytes = texts
            .iter()
            .map(|text| text.len().saturating_add(prefix_len))
            .fold(0usize, usize::saturating_add);
        // Reserve before allocating the serialized request or response buffers.
        // `bounded_body` holds at most 2x `maximum` (chunked `Vec` growth),
        // `deserialize_response` caps `data` and each pre-sized `Vec<f32>` at
        // the exact batch shape, and `request_bound` covers prefixed copies
        // plus worst-case JSON escaping (`\u00xx`, 6x) and framing.
        let maximum = texts.len() * self.config.dimensions as usize * 32 + 65536;
        let decoded = texts.len() * self.config.dimensions as usize * std::mem::size_of::<f32>();
        let prefix_copy = if prefix_len > 0 { input_bytes } else { 0 };
        let request_bound = input_bytes
            .saturating_mul(6)
            .saturating_add(prefix_copy)
            .saturating_add(texts.len().saturating_mul(4))
            .saturating_add(1024);
        let _memory = self.reserve_memory(
            maximum
                .saturating_mul(2)
                .saturating_add(decoded)
                .saturating_add(request_bound),
        )?;
        let mut payload = Vec::with_capacity(input_bytes.saturating_add(256));
        {
            let request = EmbeddingRequest {
                model: &self.config.model,
                input: texts
                    .iter()
                    .map(|text| super::transform(&self.config, text, role))
                    .collect(),
                input_type: self.role(role).input_type.as_deref(),
                dimensions: self
                    .config
                    .send_dimensions
                    .then_some(self.config.dimensions),
            };
            serde_json::to_writer(&mut payload, &request)
                .map_err(|_| EmbeddingConfigurationInvalid)?;
        }
        payload.shrink_to_fit();
        let body = hyper::body::Bytes::from(payload);
        let (status, bytes) = self
            .send("embeddings", Some(&body), maximum, stats, deadline)
            .await?;
        drop(body);
        // Another query may be waiting for only part of this shared batch.
        // Its subset can fit the provider's limit even though this POST did not.
        if status == 413 && role == Role::Query {
            return Err(EmbeddingBatchInvalid);
        }
        if status != 200 {
            return Err(unanswered(status));
        }

        let response = deserialize_response(&bytes, texts.len(), self.config.dimensions as usize)?;
        if response
            .model
            .as_ref()
            .is_some_and(|model| model != &self.config.model)
        {
            return Err(EmbeddingModelMismatch);
        }
        if response.data.len() != texts.len() {
            return Err(EmbeddingResponseInvalid);
        }
        let mut vectors = vec![None; texts.len()];
        for item in response.data {
            // The element type is the namespace's: a reader process serves
            // several. Its check follows, on the search path in `dense_traced`.
            validate(&item.embedding, self.config.dimensions, DenseElement::F32)?;
            let entry = vectors
                .get_mut(item.index)
                .ok_or(EmbeddingResponseInvalid)?;
            if entry.replace(item.embedding).is_some() {
                return Err(EmbeddingResponseInvalid);
            }
        }
        vectors
            .into_iter()
            .map(|vector| vector.ok_or(EmbeddingResponseInvalid))
            .collect()
    }
}

#[cfg(test)]
#[path = "live/tests.rs"]
mod tests;
