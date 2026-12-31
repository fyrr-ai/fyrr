//! `POST /v1/namespaces/{namespace}/documents`: upserts, patches and deletes of one
//! request become one write, which the committer of the process publishes at
//! once; the answer is sent when the served head holds it or has refused it.
use crate::commit::Write;
use crate::embedding::{SharedEmbedding, WriterEmbedding};
use crate::prepare::{ContentChange, Judged, Staged};
use crate::{Result, WriterError};
use arrow_array::ArrayRef;
use axum::{
    Json,
    body::Body,
    extract::Request,
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::StreamExt;
use fyrr_core::attributes::AttributeSchema;
use fyrr_core::config::{
    ApiKeyRole, Config, PermissionsMode, SourceConfig, SourceIntervals, is_namespace_name,
};
use fyrr_core::connector::{API_SOURCE_ID, ChangeOp, DocumentChange, DocumentMetadata, Section};
use fyrr_core::envelope::{
    DocumentIntent, DocumentPatch, EnvelopeDocument, FilterPatch, FilterWrites,
};
use fyrr_core::http_api::WriteResponse;
#[cfg(test)]
use fyrr_core::identity::ApiKeysArtifact;
use fyrr_core::limits::write::MAX_ROWS;
use fyrr_core::mcp::Filter;
use fyrr_core::publication::{NamespaceSettings, PolicyArtifact, ServingHead};
use fyrr_reader::PublishedKeys;
use fyrr_storage::StorageError;
use serde::Deserialize;
use serde::de::DeserializeSeed as _;
#[cfg(test)]
use serde_json::json;
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::{RwLock, Semaphore};
use tokio::task::JoinSet;

mod body;
mod execute;
pub(crate) mod notes;
mod order;
mod parse;
mod retry;
pub(crate) use retry::{Retry, generation};
mod schema;

use execute::execute;
use fyrr_core::http_api::Object;
use parse::{
    Patches, Payload, PayloadSeed, RowBudget, Upsert, checked, checked_filter_writes,
    inferred_attributes,
};
use schema::SchemaAccess;
use schema::{
    add_inferred, attribute_order, change_schema_waiting, changed_schema, columns_unchanged,
    resolve_namespace, same_namespace, writable_policy,
};

/// How long the body may stay silent while it is received.
const BODY_IDLE: Duration = Duration::from_secs(30);
/// How long receiving the entire body may take, even if chunks keep trickling in.
const BODY_TIMEOUT: Duration = Duration::from_secs(300);
/// The most a row may take of the body apart from section text strings.
/// Only those strings can grow with the document, never a vector or attribute.
pub(crate) const ROW_MAX_BYTES: usize = 1 << 20;
const SETTINGS_MAX_BYTES: usize = 64 << 10;
/// Uploads in progress, independent of requests being prepared or committed.
const UPLOADS: usize = 16;
/// Complete requests waiting for their turn or their answer.
const IN_FLIGHT: u32 = 8;

/// How long a writer that stops waits for the files of refused requests to be
/// removed.
const REMOVAL_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Debug)]
pub(crate) struct WriteApi {
    /// To the committer. It holds a write of each request in flight at most.
    queue: UnboundedSender<Write>,
    schema: SchemaAccess,
    uploads: Semaphore,
    next: tokio::sync::Mutex<()>,
    upload_bytes: Arc<body::Budget>,
    /// All bodies in preparation together fit within the limit of one body.
    bytes: Arc<body::Budget>,
    /// The writer's bounded LRU of opened embedding caches and provider
    /// clients. Requests take turns in their cache scope only when
    /// they embed texts.
    embedding: SharedEmbedding,
    /// What the embedding calls of every request of the process reserved,
    /// against `[embedding.spend] limit_microusd`: one limit for the process.
    spent: Arc<std::sync::atomic::AtomicU64>,
    /// The order in which requests prepared at once are published.
    order: Arc<order::Order>,
    /// Its own capacity: a request that waits for its answer for minutes does
    /// not take the listener's, which SCIM and administration share.
    capacity: Arc<Semaphore>,
    batches: Arc<Semaphore>,
    removals: Arc<Removals>,
    /// The published keys, which the administration routes read as well.
    keys: PublishedKeys,
}

/// What removes the data files of refused requests, beside their answers.
#[derive(Debug, Default)]
struct Removals(std::sync::Mutex<JoinSet<()>>);
impl Removals {
    fn lock(&self) -> std::sync::MutexGuard<'_, JoinSet<()>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn spawn(&self, config: Config, staged: Arc<Staged>) {
        let mut running = self.lock();
        while running.try_join_next().is_some() {}
        running.spawn(async move { staged.remove(&config).await });
    }

    async fn finish(&self) {
        let running = std::mem::take(&mut *self.lock());
        running.join_all().await;
    }
}
impl WriteApi {
    pub(crate) fn new(
        queue: UnboundedSender<Write>,
        config: &Config,
        scheduler: Arc<crate::scheduler::Scheduler>,
        stop: tokio_util::sync::CancellationToken,
    ) -> Self {
        let max_body = config.writer.envelope_max_bytes().as_u64();
        // Keep room for preparation and for the rest of a group (patches,
        // deletes and metadata). The test clock can force the spill path.
        let budget = if fyrr_core::clock::park_asked("api-memory") {
            0
        } else {
            (512 << 20)
                .min(config.writer.worker_memory_max_bytes.as_u64() / 4)
                .min(config.writer.commit.group_max_bytes.as_u64() / 2)
        };
        Self {
            queue,
            schema: SchemaAccess { scheduler, stop },
            uploads: Semaphore::new(UPLOADS),
            next: tokio::sync::Mutex::new(()),
            upload_bytes: body::Budget::new(max_body),
            bytes: body::Budget::new(max_body),
            embedding: Arc::default(),
            spent: Arc::default(),
            order: Arc::default(),
            capacity: Arc::new(Semaphore::new(IN_FLIGHT as usize)),
            batches: Arc::new(Semaphore::new(crate::narrow_usize(budget))),
            removals: Arc::default(),
            keys: PublishedKeys::default(),
        }
    }

    /// The published keys it reads, to share with the administration routes.
    pub(crate) fn keys(&self) -> PublishedKeys {
        self.keys.clone()
    }

    /// Waits, for a while, for the requests whose callers went away and for the
    /// removals.
    pub(crate) async fn finish(&self) {
        let finished = async {
            let _requests = self.capacity.acquire_many(IN_FLIGHT).await;
            self.removals.finish().await;
        };
        let _ = tokio::time::timeout(REMOVAL_DEADLINE, finished).await;
    }
}

/// A refused request of the write API or the writer's namespace routes: its
/// status and its code.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ApiError(pub(crate) u16, pub(crate) &'static str);

macro_rules! api_errors {
    ($($name:ident => ($status:literal, $code:literal)),* $(,)?) => {
        impl ApiError {
            $(pub(crate) const $name: Self = Self($status, $code);)*
        }
    };
}
// The answers of the API's own, each code with one status; a writer code
// it answers is spelled by `WriterError::as_str`.
api_errors! {
    ATTRIBUTE_TYPE_MISMATCH => (400, "attribute_type_mismatch"),
    ATTRIBUTE_UNDECLARED => (400, "attribute_undeclared"),
    BODY_INVALID => (400, "body_invalid"),
    CONDITION_INVALID => (400, "condition_invalid"),
    DOCUMENT_INVALID => (400, "document_invalid"),
    DUPLICATE_ID => (400, "duplicate_id"),
    EMBEDDING_NOT_CONFIGURED => (400, "embedding_not_configured"),
    EMPTY_REQUEST => (400, "empty_request"),
    FILTER_INVALID => (400, "filter_invalid"),
    ID_MISSING => (400, "id_missing"),
    READERS_INVALID => (400, "readers_invalid"),
    READERS_NOT_ENFORCED => (400, "readers_not_enforced"),
    SCHEMA_CHANGE_WITH_ROWS => (400, "schema_change_with_rows"),
    SETTINGS_INVALID => (400, "settings_invalid"),
    TEXT_MISSING => (400, "text_missing"),
    TEXT_NOT_PATCHABLE => (400, "text_not_patchable"),
    VECTOR_INVALID => (400, "vector_invalid"),
    VECTOR_NOT_PATCHABLE => (400, "vector_not_patchable"),
    UNAUTHORIZED => (401, "unauthorized"),
    FORBIDDEN => (403, "forbidden"),
    NOT_FOUND => (404, "not_found"),
    METHOD_NOT_ALLOWED => (405, "method_not_allowed"),
    REQUEST_TIMEOUT => (408, "request_timeout"),
    NAMESPACE_LAYOUT_OLD => (409, "namespace_layout_old"),
    NAMESPACE_NOT_EMPTY => (409, "namespace_not_empty"),
    NAMESPACE_NOT_WRITABLE => (409, "namespace_not_writable"),
    NAMESPACE_SETTINGS_FIXED => (409, "namespace_settings_fixed"),
    KEY_INVALID => (409, "idempotency_key_invalid"),
    KEY_CONFLICT => (409, "idempotency_key_conflict"),
    KEY_SCHEMA => (409, "idempotency_schema_change"),
    REJECTED => (409, "rejected"),
    STORAGE_ROOT_OLD => (409, "storage_root_old"),
    BODY_TOO_LARGE => (413, "body_too_large"),
    DOCUMENT_TOO_LARGE => (413, "document_too_large"),
    REQUEST_TOO_LARGE => (413, "request_too_large"),
    ROW_TOO_LARGE => (413, "row_too_large"),
    SETTINGS_TOO_LARGE => (413, "settings_too_large"),
    TEXT_TOO_LARGE => (413, "text_too_large"),
    TOO_MANY_ROWS => (413, "too_many_rows"),
    UNSUPPORTED_MEDIA_TYPE => (415, "unsupported_media_type"),
    BUSY => (503, "busy"),
    EMBEDDING_SPEND_LIMIT_EXCEEDED => (503, "embedding_spend_limit_exceeded"),
    HASHING_KEY_MISMATCH => (503, "hashing_key_mismatch"),
    NEWER_RELEASE_REQUIRED => (503, "newer_release_required"),
    OUTCOME_UNKNOWN => (503, "outcome_unknown"),
    UNAVAILABLE => (503, "unavailable"),
}

impl ApiError {
    /// The answer to a request that may change something. An HTTP library
    /// repeats one with `Retry-After` on its own, so only `busy` carries it:
    /// after any other `503` the change may have been applied.
    pub(crate) fn response(self) -> Response {
        self.reply(self == Self::BUSY)
    }

    /// The answer to a request that only reads, which is safe to repeat.
    pub(crate) fn read_response(self) -> Response {
        self.reply(self.retryable())
    }

    fn reply(self, retry_after: bool) -> Response {
        let mut reply = (
            StatusCode::from_u16(self.0).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            Json(fyrr_core::http_api::ErrorBody {
                error: self.1.to_owned(),
                member: None,
            }),
        )
            .into_response();
        if retry_after {
            reply
                .headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
        }
        if self.0 == 401 {
            reply.headers_mut().insert(
                header::WWW_AUTHENTICATE,
                header::HeaderValue::from_static("Bearer"),
            );
        }
        reply
    }

    /// Whether a later try may pass. A retry of `newer_release_required` meets
    /// the same writer.
    pub(crate) fn retryable(self) -> bool {
        self.0 == 503
            && !matches!(
                self,
                Self::HASHING_KEY_MISMATCH
                    | Self::NEWER_RELEASE_REQUIRED
                    | Self::EMBEDDING_SPEND_LIMIT_EXCEEDED
            )
    }
}
impl From<WriterError> for ApiError {
    /// A writer code the write API answers spells as the writer does; five
    /// have a code of the API's own, and any other is `unavailable`.
    fn from(error: WriterError) -> Self {
        use WriterError as W;
        let status = match error {
            W::SettingsInvalid | W::DocumentInvalid | W::NamespaceHasNoVectors => 400,
            W::NamespaceSettingsFixed
            | W::NamespaceReadOnly
            | W::AttributeTypeChange
            | W::AttributeRemoval
            | W::NamespaceChanged
            | W::ConditionalDeleteUnsupported
            | W::ConditionalPutUnsupported
            | W::NamespaceNotPublished
            | W::NamespaceLayoutOld
            | W::StorageRootOld => 409,
            W::EmbeddingProviderRefused | W::EmbeddingTextRefused => 424,
            // Until the limit is raised or the process starts again.
            W::HashingKeyMismatch | W::NewerReleaseRequired | W::EmbeddingSpendLimitExceeded => 503,
            W::EnvelopeBoundsInvalid => return Self::REQUEST_TOO_LARGE,
            W::NamespaceDeleting => return Self::NAMESPACE_NOT_EMPTY,
            W::ApiNamespaceHasSources => return Self::NAMESPACE_NOT_WRITABLE,
            W::CommitterBusy | W::SyncBusy => return Self::BUSY,
            _ => return Self::UNAVAILABLE,
        };
        Self(status, error.as_str())
    }
}
/// Check the same role invariant in the parser cases and the fuzz target.
#[cfg(any(test, fuzzing))]
fn parsed_with_role_check(bytes: &[u8]) -> Result<Payload, ApiError> {
    let unprivileged = parsed(bytes, false).map(|body| body.needs_admin);
    let body = parsed(bytes, true)?;
    if body.needs_admin {
        // Without admin, a condition or patch set shares the enclosing
        // body's nesting limit. It can fail before the role check.
        assert!(
            unprivileged == Err(ApiError::FORBIDDEN)
                || (unprivileged == Err(ApiError::BODY_INVALID)
                    && serde_json::from_slice::<fyrr_core::mcp::Distinct>(bytes).is_err()),
            "{unprivileged:?}"
        );
    } else {
        assert_ne!(unprivileged, Ok(true));
    }
    Ok(body)
}

/// The checks of a write request's body that read no storage, as the handler
/// and `checked_request` run them, for the fuzz targets in `fuzz/`. A refusal
/// is its status and code.
#[cfg(fuzzing)]
pub(crate) mod fuzz {
    use super::*;

    pub fn check_body(bytes: &[u8], config: &Config) -> Result<(), (u16, &'static str)> {
        let refused = |ApiError(status, code)| (status, code);
        let mut body = parsed_with_role_check(bytes).map_err(refused)?;
        let text_key = config
            .namespace
            .settings
            .write_api
            .as_ref()
            .map_or("text", |api| api.text_attribute.as_str());
        let order = config
            .namespace
            .settings
            .attributes
            .keys()
            .cloned()
            .collect();
        checked(&mut body, config, text_key, order).map_err(refused)?;
        checked_filter_writes(&mut body, config, text_key, "fuzz").map_err(refused)?;
        Ok(())
    }
}

#[cfg(test)]
mod api_error_tests {
    use super::{ApiError, Response, WriterError, header};

    /// Each mapped writer code has one status and code. All others answer `503 unavailable`.
    #[test]
    fn every_writer_code_has_a_stable_answer() {
        use WriterError as W;
        let mapped = [
            (W::EnvelopeBoundsInvalid, 413, "request_too_large"),
            (W::NamespaceSettingsFixed, 409, "namespace_settings_fixed"),
            (W::NamespaceReadOnly, 409, "namespace_read_only"),
            (W::AttributeTypeChange, 409, "attribute_type_change_refused"),
            (W::AttributeRemoval, 409, "attribute_removal_refused"),
            (W::NamespaceChanged, 409, "namespace_changed"),
            (W::NamespaceDeleting, 409, "namespace_not_empty"),
            (
                W::ConditionalDeleteUnsupported,
                409,
                "conditional_delete_unsupported",
            ),
            (
                W::ConditionalPutUnsupported,
                409,
                "conditional_put_unsupported",
            ),
            (W::NamespaceNotPublished, 409, "namespace_not_published"),
            (W::ApiNamespaceHasSources, 409, "namespace_not_writable"),
            (W::CommitterBusy, 503, "busy"),
            (W::SettingsInvalid, 400, "settings_invalid"),
            (W::DocumentInvalid, 400, "document_invalid"),
            (W::NamespaceHasNoVectors, 400, "namespace_has_no_vectors"),
            (W::SyncBusy, 503, "busy"),
            (W::NamespaceLayoutOld, 409, "namespace_layout_old"),
            (W::StorageRootOld, 409, "storage_root_old"),
            (W::HashingKeyMismatch, 503, "hashing_key_mismatch"),
            (W::NewerReleaseRequired, 503, "newer_release_required"),
            (W::EmbeddingTextRefused, 424, "embedding_text_refused"),
            (
                W::EmbeddingProviderRefused,
                424,
                "embedding_provider_refused",
            ),
            (
                W::EmbeddingSpendLimitExceeded,
                503,
                "embedding_spend_limit_exceeded",
            ),
        ];
        for &code in WriterError::ALL {
            let want = mapped
                .iter()
                .find(|(writer, ..)| *writer == code)
                .map_or(ApiError(503, "unavailable"), |&(_, status, answer)| {
                    ApiError(status, answer)
                });
            assert_eq!(ApiError::from(code), want, "{code:?}");
        }
    }

    /// Only transient failures allow a retry. Only `busy` asks for one of a change.
    #[test]
    fn retryable_is_a_503_but_a_newer_release() {
        let asks = |reply: Response| reply.headers().contains_key(header::RETRY_AFTER);
        for error in [ApiError::UNAVAILABLE, ApiError::OUTCOME_UNKNOWN] {
            assert!(!asks(error.response()) && asks(error.read_response()));
        }
        assert!(asks(ApiError::BUSY.response()));
        assert!(ApiError::UNAVAILABLE.retryable());
        assert!(ApiError::BUSY.retryable());
        assert!(ApiError::OUTCOME_UNKNOWN.retryable());
        assert!(!ApiError::HASHING_KEY_MISMATCH.retryable());
        assert!(!ApiError::NEWER_RELEASE_REQUIRED.retryable());
        assert!(!ApiError::EMBEDDING_SPEND_LIMIT_EXCEEDED.retryable());
        assert!(!ApiError::from(WriterError::NamespaceChanged).retryable());
        // SCIM answers each with `503`, and `Retry-After` when a later try may pass.
        let scim = |code| crate::scim::ScimError::from(code);
        assert!(scim(WriterError::CommitterBusy).retryable);
        assert!(scim(WriterError::HeadCasFailed).retryable);
        assert!(!scim(WriterError::NewerReleaseRequired).retryable);
        assert!(!scim(WriterError::NamespaceReadOnly).retryable);
    }
}

impl From<StorageError> for ApiError {
    fn from(error: StorageError) -> Self {
        Self::from(fyrr_reader::ReaderError::from(error))
    }
}

impl From<fyrr_reader::ReaderError> for ApiError {
    fn from(error: fyrr_reader::ReaderError) -> Self {
        use fyrr_reader::ReaderError as R;
        match error {
            R::Busy => Self::BUSY,
            R::Unauthorized => Self::UNAUTHORIZED,
            R::Forbidden => Self::FORBIDDEN,
            R::NamespaceLayoutOld => Self::NAMESPACE_LAYOUT_OLD,
            R::StorageRootOld => Self::STORAGE_ROOT_OLD,
            _ => Self::UNAVAILABLE,
        }
    }
}

/// Serves the route.
pub(crate) async fn handle(api: &WriteApi, config: &Config, request: Request) -> Response {
    match accept(api, config, request).await {
        Ok(reply) => reply,
        Err(error) => error.response(),
    }
}

fn json_headers(headers: &axum::http::HeaderMap) -> Result<(), ApiError> {
    if !headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| {
            v.split(';')
                .next()
                .is_some_and(|t| t.trim() == "application/json")
        })
        || headers.contains_key(header::CONTENT_ENCODING)
    {
        return Err(ApiError::UNSUPPORTED_MEDIA_TYPE);
    }
    Ok(())
}

async fn accept(api: &WriteApi, config: &Config, request: Request) -> Result<Response, ApiError> {
    let issue = request.uri().path().ends_with("/write-key");
    let namespace = request
        .uri()
        .path()
        .strip_prefix("/v1/namespaces/")
        .and_then(|rest| rest.strip_suffix(if issue { "/write-key" } else { "/documents" }))
        .filter(|name| is_namespace_name(name));
    let Some(namespace) = namespace.filter(|_| config.namespace.settings.write_api.is_some())
    else {
        return Err(ApiError::NOT_FOUND);
    };
    if request.method() != axum::http::Method::POST {
        return Err(ApiError::METHOD_NOT_ALLOWED);
    }
    // The key is checked as the request arrives; a key revoked afterwards does
    // not cancel a write that was already accepted.
    let (grant, namespace_admin) = api
        .keys
        .check_with_scope(
            config,
            request.headers(),
            &[ApiKeyRole::Write],
            Some(namespace),
        )
        .await?;
    if config.writer.serve.notes.is_some() && namespace == config.namespace.name {
        return Err(ApiError::FORBIDDEN);
    }
    let config = &config.named(namespace);
    if issue {
        let _permit = api.capacity.try_acquire().map_err(|_| ApiError::BUSY)?;
        return retry::issue(config, &grant.subject, namespace_admin).await;
    }
    let headers = request.headers();
    json_headers(headers)?;
    let max = config.writer.envelope_max_bytes().as_u64();
    let length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if length.is_some_and(|length| length > max) {
        return Err(ApiError::BODY_TOO_LARGE);
    }
    let done = submit(api, config, request.into_body(), grant, namespace_admin).await?;
    Ok(Json(done).into_response())
}

async fn submit(
    api: &WriteApi,
    config: &Config,
    body: Body,
    grant: fyrr_core::identity::ApiKeyGrant,
    namespace_admin: bool,
) -> Result<WriteResponse, ApiError> {
    let admin = grant.roles.contains(&ApiKeyRole::Admin);
    let upload = api.uploads.try_acquire().map_err(|_| ApiError::BUSY)?;
    let turn = api.order.upload(&config.namespace.name);
    let (bytes, received) = api.upload_bytes.empty().read(body).await?;
    let permit = api
        .capacity
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError::BUSY)?;
    drop(upload);
    // Take a turn and preparation space in the same order. Keep the upload
    // charged until preparation takes over, even while waiting for space.
    let next = api.next.lock().await;
    let turn = turn.complete()?;
    let room = api.bytes.reserve(Some(bytes.len() as u64)).await;
    drop((next, received));
    // Parsed off the runtime; the body's bytes are gone once its rows exist.
    // The units go with the parse and come back with it: a caller that goes
    // away does not let other bodies in while this one is still in memory.
    let (body, room) = tokio::task::spawn_blocking(move || {
        let body = parsed(&bytes, admin).map(|mut body| {
            let key = body
                .idempotency_key
                .take()
                .map(|key| (grant.subject, key, fyrr_core::limits::digest(&bytes)));
            (body, key)
        });
        (body, room)
    })
    .await
    .map_err(|_| ApiError::UNAVAILABLE)?;
    let (body, key) = body?;
    // The work outlives a caller that goes away: a write that was begun is
    // finished, and the capacity is held until then.
    let (config, queue) = (config.clone(), api.queue.clone());
    // Its turn to read the namespace comes here, before the work is detached:
    // as when it waited for the slot, a caller that goes away meanwhile takes
    // its write with it.
    turn.after_earlier_decisions().await;
    let removals = api.removals.clone();
    let held = Admitted {
        key,
        namespace_admin,
        schema: api.schema.clone(),
        batches: api.batches.clone(),
        room,
        gate: turn.gate(),
        cache: api.embedding.clone(),
        spent: api.spent.clone(),
        turn,
    };
    tokio::spawn(async move {
        let _permit = permit;
        execute(&config, &queue, &removals, body, held).await
    })
    .await
    .map_err(|_| ApiError::UNAVAILABLE)?
}

/// The body as the route reads it, of at most [`MAX_ROWS`] rows: upserts,
/// patches and deletes together. No object of it may name a member twice:
/// its rows and settings are kept as JSON text, and the maps they are read
/// into later keep the last of repeated members, so the whole body is
/// checked once more, after the rows are counted. Only a repeat is refused
/// there; any other fault is left to the reading of its part, and its code.
/// That check stops at the first part it cannot read and sees no repeat after
/// it, which the reading of that part refuses later: whatever stops the check
/// refuses the body.
///
/// Whether a condition holds, and how many documents a filter matches, tells
/// about documents the key may not read: `conditions`, `delete_where` and
/// `patch_where` need `admin`. Without it they are only read through, and the
/// body is refused once it is read; with it, each filter is read within its
/// bounds and stops being read at the first it exceeds.
fn parsed(bytes: &[u8], admin: bool) -> Result<Payload, ApiError> {
    let mut budget = RowBudget::new(MAX_ROWS);
    let mut json = serde_json::Deserializer::from_slice(bytes);
    let body = PayloadSeed(&mut budget, admin)
        .deserialize(&mut json)
        .and_then(|body| json.end().map(|()| body))
        .map_err(|_| {
            if budget.exceeded {
                ApiError::TOO_MANY_ROWS
            } else {
                ApiError::BODY_INVALID
            }
        })?;
    if fyrr_core::mcp::repeats_a_member(bytes) {
        return Err(ApiError::BODY_INVALID);
    }
    if body.needs_admin && !admin {
        return Err(ApiError::FORBIDDEN);
    }
    // Conditions for more ids than a request holds name one it does not.
    if body.too_many_conditions {
        return Err(ApiError::CONDITION_INVALID);
    }
    Ok(body)
}

/// What an admitted request holds, or may take, while it is prepared.
struct Admitted {
    namespace_admin: bool,
    key: Option<(String, String, String)>,
    schema: SchemaAccess,
    batches: Arc<Semaphore>,
    /// The units of its body.
    room: body::Room,
    gate: Arc<RwLock<()>>,
    /// The turn on the embedding cache and client.
    cache: SharedEmbedding,
    spent: Arc<std::sync::atomic::AtomicU64>,
    /// Its place among the requests that arrived.
    turn: order::Turn,
}

#[cfg(test)]
mod tests {
    use super::schema::columns_unchanged;
    use super::*;
    use fyrr_core::http_api::{PatchWhere, UpsertRow, WriteRequest, WriteRow};

    /// A waiting request reserves nothing until it fits. A stream can
    /// grow to the limit ahead of it, but never into another body's space.
    #[tokio::test]
    async fn a_request_takes_the_units_of_its_length() {
        use futures::FutureExt;
        let budget = body::Budget::new(4096);
        for (len, charge) in [
            (None, 1024),
            (Some(0), 1024),
            (Some(1024), 1024),
            (Some(1025), 2048),
            (Some(4096), 4096),
        ] {
            let _room = budget.reserve(len).await;
            assert_eq!(budget.available(), 4096 - charge);
        }

        let first = budget.reserve(None).await;
        let second = budget.reserve(None).await;
        let waiting = budget.reserve(Some(4096));
        tokio::pin!(waiting);
        assert!(waiting.as_mut().now_or_never().is_none());
        let error = second.read(Body::from(vec![0; 3073])).await.unwrap_err();
        assert_eq!(error, ApiError::BUSY);
        assert_eq!(budget.available(), 3072);
        let (bytes, room) = first.read(Body::from(vec![0; 4096])).await.unwrap();
        assert_eq!(bytes.len(), 4096);
        assert_eq!(budget.available(), 0);
        drop((bytes, room));
        let _whole = waiting.await;
        assert_eq!(budget.available(), 0);
    }

    /// A body without a length is counted as it arrives.
    #[tokio::test]
    async fn a_body_over_its_limit_is_refused() {
        for (max, taken) in [(5, true), (4, false)] {
            let body = body::Budget::new(max)
                .reserve(None)
                .await
                .read(Body::from("12345"))
                .await;
            match body {
                Ok((bytes, _)) => assert!(taken && bytes == b"12345"),
                Err(ApiError(status, code)) => {
                    assert!(!taken && (status, code) == (413, "body_too_large"));
                }
            }
        }
    }

    /// A trickle sender that keeps resetting `BODY_IDLE` is still cut off at
    /// `BODY_TIMEOUT`, while a silent sender still times out at `BODY_IDLE`.
    #[tokio::test(start_paused = true)]
    async fn a_trickle_body_hits_the_total_body_timeout() {
        let trickle = futures::stream::unfold((), |()| async {
            tokio::time::sleep(BODY_IDLE - Duration::from_secs(1)).await;
            Some((
                Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"a")),
                (),
            ))
        });
        let started = tokio::time::Instant::now();
        let budget = body::Budget::new(2048);
        let error = budget
            .reserve(None)
            .await
            .read(Body::from_stream(trickle))
            .await
            .expect_err("trickle sender must time out");
        assert_eq!(error, ApiError::REQUEST_TIMEOUT);
        assert_eq!(started.elapsed(), BODY_TIMEOUT);

        let silent = futures::stream::pending::<std::io::Result<axum::body::Bytes>>();
        let started = tokio::time::Instant::now();
        let error = budget
            .reserve(None)
            .await
            .read(Body::from_stream(silent))
            .await
            .expect_err("silent sender must time out");
        assert_eq!(error, ApiError::REQUEST_TIMEOUT);
        assert_eq!(started.elapsed(), BODY_IDLE);
        assert_eq!(budget.available(), 2048);
        let (bytes, _room) = budget
            .reserve(Some(2048))
            .await
            .read(Body::from(vec![0; 2048]))
            .await
            .unwrap();
        assert_eq!(bytes.len(), 2048);
    }

    /// The writer's check of published API keys: over-bound and malformed
    /// bearers fail before storage is read, a missing `api-keys.json` reports
    /// `StorageUnavailable`, and a published grant bounds roles and namespaces.
    #[tokio::test]
    async fn published_keys_check_the_bearer_and_the_published_grant() {
        use fyrr_core::identity::ApiKeyGrant;
        use fyrr_reader::MAX_BEARER_BYTES;
        use fyrr_reader::ReaderError::{Forbidden, StorageUnavailable, Unauthorized};
        use object_store::ObjectStoreExt;
        let header = |value: &str| {
            let mut map = axum::http::HeaderMap::new();
            map.insert(
                header::AUTHORIZATION,
                header::HeaderValue::from_str(value).unwrap(),
            );
            map
        };
        let dir = std::env::temp_dir().join(format!(
            "fyrr-api-key-check-{}-{}",
            std::process::id(),
            fyrr_core::clock::now().timestamp_nanos_opt().unwrap()
        ));
        let config = fyrr_core::config::parse(&format!(
            "[namespace]\nname='team-a'\n[storage]\nuri='file://{}'\n\
             [embedding]\nendpoint='https://embed.invalid'\n\
             [identity]\nhashing_key={{env='PATH'}}\n",
            dir.display()
        ))
        .unwrap()
        .config;
        let keys = PublishedKeys::default();
        let secret = format!("fyrr_key_{}", "a".repeat(64));
        let over = format!(
            "fyrr_key_{}",
            "a".repeat(MAX_BEARER_BYTES - "fyrr_key_".len() + 1)
        );
        // Over-bound and malformed bearers fail before reading storage.
        assert_eq!(
            keys.check(
                &config,
                &header(&format!("Bearer {over}")),
                &[ApiKeyRole::Write],
                Some("team-a"),
            )
            .await,
            Err(Unauthorized)
        );
        assert_eq!(
            keys.check(
                &config,
                &header("Bearer fyrr_key_short"),
                &[ApiKeyRole::Write],
                Some("team-a"),
            )
            .await,
            Err(Unauthorized)
        );
        // Valid shape with missing api-keys.json reports StorageUnavailable.
        assert_eq!(
            keys.check(
                &config,
                &header(&format!("Bearer {secret}")),
                &[ApiKeyRole::Write],
                Some("team-a"),
            )
            .await,
            Err(StorageUnavailable)
        );
        let published = ApiKeysArtifact {
            limited_keys: Vec::new(),
            schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
            keys: vec![ApiKeyGrant {
                subject: fyrr_storage::api_key_deployment_hash(&config, &secret).unwrap(),
                roles: vec![ApiKeyRole::Write, ApiKeyRole::Admin],
                namespace_prefix: Some("team-".into()),
            }],
        };
        let (store, root) = fyrr_storage::namespace_store(&config).unwrap();
        let path = fyrr_storage::deployment_root(&root).join(fyrr_storage::API_KEYS_FILE);
        store
            .put(&path, fyrr_core::write_contract(&published).into())
            .await
            .unwrap();
        let grant = keys
            .check(
                &config,
                &header(&format!("Bearer {secret}")),
                &[ApiKeyRole::Write],
                Some("team-a"),
            )
            .await
            .unwrap();
        assert!(grant.roles.contains(&ApiKeyRole::Admin));
        assert_eq!(
            keys.check(
                &config,
                &header(&format!("Bearer {secret}")),
                &[ApiKeyRole::Admin],
                Some("other"),
            )
            .await,
            Err(Forbidden)
        );
        let unknown = format!("fyrr_key_{}", "b".repeat(64));
        assert_eq!(
            keys.check(
                &config,
                &header(&format!("Bearer {unknown}")),
                &[ApiKeyRole::Write],
                Some("team-a"),
            )
            .await,
            Err(Unauthorized)
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Test fixture with a published write API key on local storage.
    async fn write_api_fixture(name: &str) -> (Config, std::path::PathBuf, Arc<WriteApi>, String) {
        use object_store::ObjectStoreExt;
        let (mut config, root) = crate::lease::tests::local_config(name);
        config.namespace.settings.write_api =
            Some(serde_json::from_value(json!({"open": true})).unwrap());
        config.identity.hashing_key = Some(fyrr_core::config::SecretRef { env: "PATH".into() });
        let secret = format!("fyrr_key_{}", "1".repeat(64));
        let subject = fyrr_storage::api_key_deployment_hash(&config, &secret).unwrap();
        let artifact = ApiKeysArtifact {
            limited_keys: Vec::new(),
            schema_version: fyrr_core::identity::API_KEYS_CONTRACT_VERSION,
            keys: vec![fyrr_core::identity::ApiKeyGrant {
                subject,
                roles: vec![ApiKeyRole::Write],
                namespace_prefix: None,
            }],
        };
        let (store, store_root) = fyrr_storage::namespace_store(&config).unwrap();
        let path = fyrr_storage::deployment_root(&store_root).join(fyrr_storage::API_KEYS_FILE);
        store
            .put(&path, fyrr_core::write_contract(&artifact).into())
            .await
            .unwrap();
        let (tx, _rx) = tokio::sync::mpsc::unbounded_channel();
        let api = Arc::new(WriteApi::new(
            tx,
            &config,
            crate::scheduler::Scheduler::new(&config.namespace.name),
            tokio_util::sync::CancellationToken::new(),
        ));
        (config, root, api, secret)
    }

    fn write_request(
        namespace: &str,
        secret: &str,
        content_length: Option<usize>,
        body: Body,
    ) -> Request {
        let mut builder = axum::http::Request::builder()
            .method(axum::http::Method::POST)
            .uri(format!("/v1/namespaces/{namespace}/documents"))
            .header(header::AUTHORIZATION, format!("Bearer {secret}"))
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(len) = content_length {
            builder = builder.header(header::CONTENT_LENGTH, len.to_string());
        }
        builder.body(body).unwrap()
    }

    /// A chunked request keeps the units of its accumulated length through
    /// preparation, including chunks that cross a unit boundary.
    #[tokio::test]
    async fn a_chunked_body_keeps_its_byte_units_through_preparation() {
        let (config, root, api, secret) = write_api_fixture("chunked-shrink").await;
        // Hold the namespace gate exclusively so `execute` pauses before dropping `room`.
        let earlier = api.order.arrive(&config.namespace.name);
        let gate = earlier.gate().write_owned().await;
        earlier.decided();
        let available = api.bytes.available();
        let chunk_a = axum::body::Bytes::from_static(b"{\"upserts\":[{\"id\":\"a\",\"text\":\"");
        let chunk_b = axum::body::Bytes::from(vec![b'x'; 2500]);
        let chunk_c = axum::body::Bytes::from_static(b"\",\"vector\":[1.0]}]}");

        let chunks =
            futures::stream::iter([Ok::<_, std::io::Error>(chunk_a), Ok(chunk_b), Ok(chunk_c)]);
        let request = write_request("chunked-shrink", &secret, None, Body::from_stream(chunks));
        let task = tokio::spawn({
            let (api, config) = (api.clone(), config.clone());
            async move { accept(&api, &config, request).await }
        });
        let expected_available = available - 3072;
        tokio::time::timeout(Duration::from_secs(10), async {
            while api.bytes.available() != expected_available {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("chunked request did not hold the body's unit count");
        assert_eq!(api.bytes.available(), expected_available);
        task.abort();
        drop(gate);
        drop(earlier);
        api.finish().await;
        let _ = std::fs::remove_dir_all(root);
    }

    /// A stalled upload holds only its bytes and releases them on disconnect.
    #[tokio::test]
    async fn a_stalled_upload_does_not_hold_a_turn_and_releases_bytes_on_disconnect() {
        let (config, root, api, secret) = write_api_fixture("slow-upload").await;
        let available = api.upload_bytes.available();
        let (fail_tx, fail_rx) = tokio::sync::oneshot::channel::<()>();
        let (sent_first, first_received) = tokio::sync::oneshot::channel::<()>();
        let slow_stream = futures::stream::unfold(
            (Some(sent_first), Some(fail_rx)),
            |(first, fail)| async move {
                if let Some(tx) = first {
                    let _ = tx.send(());
                    Some((
                        Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"{\"upserts\":")),
                        (None, fail),
                    ))
                } else if let Some(rx) = fail {
                    let _ = rx.await;
                    Some((
                        Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "disconnect",
                        )),
                        (None, None),
                    ))
                } else {
                    None
                }
            },
        );
        let slow = write_request("slow-upload", &secret, None, Body::from_stream(slow_stream));
        let slow_task = tokio::spawn({
            let (api, config) = (api.clone(), config.clone());
            async move { accept(&api, &config, slow).await }
        });
        first_received.await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while api.upload_bytes.available() == available {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("slow request did not start reading the body");

        let sibling = write_request("slow-upload", &secret, Some(2), Body::from("{}"));
        let result = tokio::time::timeout(Duration::from_secs(5), accept(&api, &config, sibling))
            .await
            .expect("sibling blocked behind an incomplete upload");
        assert_eq!(result.err(), Some(ApiError::EMPTY_REQUEST));
        let _ = fail_tx.send(());
        let slow_err = tokio::time::timeout(Duration::from_secs(10), slow_task)
            .await
            .expect("disconnected upload did not finish")
            .unwrap();
        assert_eq!(slow_err.err(), Some(ApiError::BODY_INVALID));
        assert_eq!(api.upload_bytes.available(), available);

        let _ = std::fs::remove_dir_all(root);
    }

    /// A namespace or root of an earlier fyrr is a permanent refusal: a client
    /// that retried a 503 would retry for ever.
    #[test]
    fn a_namespace_of_an_earlier_fyrr_is_refused_without_a_retry() {
        use fyrr_storage::StorageError as S;
        for (error, code) in [
            (
                ApiError::from(WriterError::NamespaceLayoutOld),
                "namespace_layout_old",
            ),
            (
                ApiError::from(WriterError::StorageRootOld),
                "storage_root_old",
            ),
            (
                ApiError::from(S::NamespaceLayoutOld),
                "namespace_layout_old",
            ),
            (ApiError::from(S::StorageRootOld), "storage_root_old"),
        ] {
            assert_eq!((error.0, error.1), (409, code));
            assert!(
                error
                    .response()
                    .headers()
                    .get(header::RETRY_AFTER)
                    .is_none()
            );
        }
    }

    #[test]
    fn rows_laid_out_in_another_column_order_than_the_tables_are_refused() {
        let order = |names: &[&str]| names.iter().map(|n| (*n).to_owned()).collect::<Vec<_>>();
        assert!(columns_unchanged(&order(&["a", "z"]), &order(&["a", "z"])).is_ok());
        // Another writer added `z` first: the table holds z, a.
        assert!(matches!(
            columns_unchanged(&order(&["a", "z"]), &order(&["z", "a"])),
            Err(ApiError::BUSY)
        ));
    }

    /// A body, and its `patch_where`, is an object: a list of the fields in
    /// their order, which a derived struct reads too, is refused.
    #[test]
    fn a_body_that_is_a_list_of_its_fields_is_refused() {
        let code = |body: &str| {
            parsed(body.as_bytes(), true)
                .map(drop)
                .map_err(|ApiError(status, code)| (status, code))
        };
        let invalid = Err((400, "body_invalid"));
        assert_eq!(code(r#"{"deletes":["a"]}"#), Ok(()));
        assert_eq!(code(r#"[null,[],["a"]]"#), invalid);
        assert_eq!(code("[]"), invalid);
        let filter = r#"{"field":"price","op":"eq","value":1}"#;
        let set = r#"{"price":2}"#;
        assert_eq!(
            code(&format!(
                r#"{{"patch_where":{{"filter":{filter},"set":{set}}}}}"#
            )),
            Ok(())
        );
        assert_eq!(
            code(&format!(r#"{{"patch_where":[{filter},{set}]}}"#)),
            invalid
        );
    }

    /// A body that names a member twice, in any object of it, is refused as
    /// the reader's JSON routes refuse one: `serde_json::Value` and the maps of
    /// a row keep the last of them. So is a member named as `serde_json`'s raw
    /// value, which a later read takes as the JSON of its text.
    #[test]
    fn a_body_that_names_a_member_twice_is_refused() {
        let code = |body: &str| {
            parsed(body.as_bytes(), true)
                .map(drop)
                .map_err(|ApiError(status, code)| (status, code))
        };
        let filter = r#"{"field":"price","op":"eq","value":1}"#;
        let raw = "$serde_json::private::RawValue";
        for (once, twice) in [
            (
                r#"{"upserts":[{"id":"a","text":"t"}]}"#.to_owned(),
                r#"{"upserts":[{"id":"a","text":"t","text":"u"}]}"#.to_owned(),
            ),
            (
                r#"{"upserts":[{"id":"a","text":"t"}]}"#.to_owned(),
                r#"{"upserts":[{"id":"a","text":"t","\u0074ext":"u"}]}"#.to_owned(),
            ),
            (
                r#"{"upserts":[{"id":"a","text":"t","vector":[1,2]}]}"#.to_owned(),
                r#"{"upserts":[{"id":"a","text":"t","vector":[1,2],"vector":[3,4]}]}"#.to_owned(),
            ),
            (
                r#"{"upserts":[{"id":"a","text":"t","meta":{"k":1}}]}"#.to_owned(),
                r#"{"upserts":[{"id":"a","text":"t","meta":{"k":1,"k":2}}]}"#.to_owned(),
            ),
            (
                r#"{"upserts":[{"id":"a","text":"t","vector":[1,2]}]}"#.to_owned(),
                format!(r#"{{"upserts":[{{"id":"a","text":"t","vector":{{"{raw}":"[1,2]"}}}}]}}"#),
            ),
            (
                r#"{"patches":[{"id":"a","price":1}]}"#.to_owned(),
                r#"{"patches":[{"id":"a","price":1,"price":2}]}"#.to_owned(),
            ),
            (
                r#"{"settings":{"attributes":{"price":"float"}}}"#.to_owned(),
                r#"{"settings":{"attributes":{"price":"float","price":"int"}}}"#.to_owned(),
            ),
            (
                format!(r#"{{"deletes":["a"],"conditions":{{"a":{filter}}}}}"#),
                format!(r#"{{"deletes":["a"],"conditions":{{"a":{filter},"a":{filter}}}}}"#),
            ),
            // The first value fits its own depth budget but stops the
            // whole-body duplicate check before it reaches the second id.
            (
                format!(r#"{{"deletes":["a"],"conditions":{{"a":{filter}}}}}"#),
                format!(
                    r#"{{"deletes":["a"],"conditions":{{"a":{}1{},"a":{filter}}}}}"#,
                    "[".repeat(126),
                    "]".repeat(126)
                ),
            ),
            (
                format!(r#"{{"delete_where":{filter}}}"#),
                r#"{"delete_where":{"field":"price","field":"stock","op":"eq","value":1}}"#
                    .to_owned(),
            ),
            (
                format!(r#"{{"patch_where":{{"filter":{filter},"set":{{"price":2}}}}}}"#),
                format!(r#"{{"patch_where":{{"filter":{filter},"set":{{"price":2,"price":3}}}}}}"#),
            ),
            // A filter read as the body streams by does not read these two
            // itself, so the whole body is refused before it is read.
            (
                format!(r#"{{"patch_where":{{"filter":{filter},"set":{{}}}}}}"#),
                r#"{"patch_where":{"filter":{"field":"price","field":"stock","op":"eq","value":1},"set":{}}}"#
                    .to_owned(),
            ),
            (
                format!(r#"{{"delete_where":{filter}}}"#),
                format!(r#"{{"delete_where":{{"{raw}":{}}}}}"#, Value::from(filter)),
            ),
            (
                format!(r#"{{"patch_where":{{"filter":{filter},"set":{{}}}}}}"#),
                format!(
                    r#"{{"patch_where":{{"filter":{{"{raw}":{}}},"set":{{}}}}}}"#,
                    Value::from(filter)
                ),
            ),
            (
                format!(r#"{{"deletes":["a"],"conditions":{{"a":{filter}}}}}"#),
                format!(
                    r#"{{"deletes":["a"],"conditions":{{"a":{{"{raw}":{}}}}}}}"#,
                    Value::from(filter)
                ),
            ),
            (
                r#"{"deletes":["a"]}"#.to_owned(),
                r#"{"deletes":["a"],"deletes":["b"]}"#.to_owned(),
            ),
        ] {
            assert_eq!(code(&once), Ok(()), "{once}");
            assert_eq!(code(&twice), Err((400, "body_invalid")), "{twice}");
        }
        // A condition is read as the body streams by: a repeat in it stops the
        // reading before the rows that follow are counted, and in rows that
        // come first it does not.
        let deletes = vec![r#""a""#; usize::try_from(MAX_ROWS).unwrap() + 1].join(",");
        let condition =
            r#""conditions":{"a":{"field":"price","field":"stock","op":"eq","value":1}}"#;
        for (body, refused) in [
            (
                format!(r#"{{{condition},"deletes":[{deletes}]}}"#),
                (400, "body_invalid"),
            ),
            (
                format!(r#"{{"deletes":[{deletes}],{condition}}}"#),
                (413, "too_many_rows"),
            ),
        ] {
            assert_eq!(code(&body), Err(refused));
        }
        // A body with no repeat is left to the reading of its parts, even when
        // the walk for repeats cannot read through it: these settings are
        // refused when they are read, with their own code.
        let deep = format!("{}1{}", "[".repeat(130), "]".repeat(130));
        for body in [
            r#"{"settings":{"attributes":{"price":1e400}}}"#.to_owned(),
            format!(r#"{{"settings":{{"attributes":{deep}}}}}"#),
        ] {
            assert_eq!(code(&body), Ok(()), "{body}");
        }
    }

    /// `conditions`, `delete_where` and `patch_where` need the `admin` role.
    /// Without it the body is refused once it is read, whatever they hold,
    /// and none of them is kept; with it each filter is read within its
    /// bounds, and the conditions for at most as many ids as a request holds.
    #[test]
    fn the_members_that_need_admin_are_kept_only_for_it_and_within_bounds() {
        use fyrr_core::limits::mcp::MAX_FILTER_NODES;
        let code = |body: &str, admin: bool| {
            if admin {
                parsed_with_role_check(body.as_bytes())
            } else {
                parsed(body.as_bytes(), false)
            }
            .map(drop)
            .map_err(|ApiError(status, code)| (status, code))
        };
        let (forbidden, invalid) = (Err((403, "forbidden")), Err((400, "body_invalid")));
        let leaf = r#"{"field":"price","op":"eq","value":1}"#;
        let wide = format!(r#"{{"and":[{}]}}"#, vec![leaf; MAX_FILTER_NODES].join(","));
        let deep = format!(
            "{}{leaf}{}",
            r#"{"not":"#.repeat(100_000),
            "}".repeat(100_000)
        );
        let conditions = (0..=MAX_ROWS)
            .map(|id| format!(r#""{id}":{leaf}"#))
            .collect::<Vec<_>>();
        let conditions =
            |count: usize| format!(r#"{{"conditions":{{{}}}}}"#, conditions[..count].join(","));
        let max = usize::try_from(MAX_ROWS).unwrap();
        // The body, and its answer without and with `admin`.
        for (body, without, with) in [
            (conditions(1), forbidden, Ok(())),
            (format!(r#"{{"delete_where":{leaf}}}"#), forbidden, Ok(())),
            (
                format!(r#"{{"patch_where":{{"filter":{leaf},"set":{{"price":2}}}}}}"#),
                forbidden,
                Ok(()),
            ),
            (
                r#"{"conditions":{},"delete_where":null,"patch_where":null}"#.to_owned(),
                Ok(()),
                Ok(()),
            ),
            // `conditions` is an object, whoever sends it.
            (r#"{"conditions":[]}"#.to_owned(), invalid, invalid),
            (r#"{"conditions":5}"#.to_owned(), invalid, invalid),
            (r#"{"conditions":null}"#.to_owned(), invalid, invalid),
            // Past a bound, or not a filter or an object.
            (format!(r#"{{"delete_where":{wide}}}"#), forbidden, invalid),
            (
                format!(r#"{{"patch_where":{{"filter":{wide},"set":{{}}}}}}"#),
                forbidden,
                invalid,
            ),
            (
                r#"{"delete_where":{"and":[]}}"#.to_owned(),
                forbidden,
                invalid,
            ),
            (
                format!(r#"{{"patch_where":{{"filter":{leaf},"set":[]}}}}"#),
                forbidden,
                invalid,
            ),
            (r#"{"patch_where":5}"#.to_owned(), forbidden, invalid),
            (conditions(max), forbidden, Ok(())),
            (
                conditions(max + 1),
                forbidden,
                Err((400, "condition_invalid")),
            ),
            // JSON that `serde_json::Value` does not read, nesting deeper than
            // it reads included, is refused either way, and overflows no stack.
            (format!(r#"{{"delete_where":{deep}}}"#), invalid, invalid),
            (
                format!(r#"{{"conditions":{{"a":{deep}}}}}"#),
                invalid,
                invalid,
            ),
            (r#"{"conditions":{"a":1e400}}"#.to_owned(), invalid, invalid),
            // A condition and `set` get a nesting budget of their own: 126
            // levels in a condition are within it, and refused as a condition
            // once it is bound; without `admin` they are read in the body's.
            (
                format!(
                    r#"{{"deletes":["a"],"conditions":{{"a":{}1{}}}}}"#,
                    "[".repeat(126),
                    "]".repeat(126)
                ),
                invalid,
                Ok(()),
            ),
            (
                format!(r#"{{"patch_where":{{"filter":{leaf},"set":{{"price":1e400}}}}}}"#),
                invalid,
                invalid,
            ),
        ] {
            let shown = &body[..body.len().min(80)];
            assert_eq!(code(&body, false), without, "{shown}");
            assert_eq!(code(&body, true), with, "{shown}");
        }
        // What is kept: nothing without `admin`, and no more conditions than a
        // request holds ids with it.
        let kept = |body: &str, admin: bool| {
            let mut budget = RowBudget::new(MAX_ROWS);
            let mut json = serde_json::Deserializer::from_str(body);
            let body = PayloadSeed(&mut budget, admin)
                .deserialize(&mut json)
                .unwrap();
            (
                body.conditions.len(),
                body.delete_where.is_some(),
                body.patch_where.is_some(),
                body.needs_admin,
            )
        };
        let all = format!(
            r#"{{"conditions":{{"a":{leaf}}},"delete_where":{leaf},"patch_where":{{"filter":{leaf},"set":{{}}}}}}"#
        );
        assert_eq!(kept(&all, false), (0, false, false, true));
        assert_eq!(kept(&all, true), (1, true, true, true));
        assert_eq!(kept(&conditions(max + 1), true), (max, false, false, true));
        // A filter is read no further than its bounds: the reading stops
        // inside the first nodes, not after the whole member.
        let many = format!(r#"{{"and":[{}]}}"#, vec![leaf; 100_000].join(","));
        for body in [
            format!(r#"{{"delete_where":{many}}}"#),
            format!(r#"{{"patch_where":{{"filter":{many},"set":{{}}}}}}"#),
        ] {
            let mut budget = RowBudget::new(MAX_ROWS);
            let mut json = serde_json::Deserializer::from_str(&body);
            let Err(error) = PayloadSeed(&mut budget, true).deserialize(&mut json) else {
                panic!("a filter past its node bound was read");
            };
            assert!(
                (1..40 + (MAX_FILTER_NODES + 1) * (leaf.len() + 1)).contains(&error.column()),
                "{error}"
            );
        }
        // A member that needs `admin` is read as the body is, not as a tree
        // that keeps the last of a repeated member, with the role or without.
        let repeated = r#"{"field":"price","field":"stock","op":"eq","value":1}"#;
        for body in [
            format!(r#"{{"conditions":{{"a":{repeated}}}}}"#),
            format!(r#"{{"delete_where":{repeated}}}"#),
            format!(r#"{{"patch_where":{{"filter":{repeated},"set":{{}}}}}}"#),
            format!(r#"{{"patch_where":{{"filter":{leaf},"set":{{"a":1,"a":2}}}}}}"#),
        ] {
            for admin in [false, true] {
                let mut budget = RowBudget::new(MAX_ROWS);
                let mut json = serde_json::Deserializer::from_str(&body);
                assert!(
                    PayloadSeed(&mut budget, admin)
                        .deserialize(&mut json)
                        .is_err(),
                    "{body} {admin}"
                );
            }
        }
    }

    /// The body that `schemas/openapi.json` describes is the body the route
    /// parses: `Payload` refuses a member that `WriteRequest` has and it lacks.
    #[test]
    fn the_documented_request_is_the_parsed_one() {
        let row = |id: &str| WriteRow {
            id: id.into(),
            readers: Some(vec!["usr:ann".into()]),
            vector: Some(vec![1.0]),
            values: Map::from_iter([("text".into(), json!("Blue shirt"))]),
        };
        let filter: Filter =
            serde_json::from_value(json!({"field": "price", "op": "eq", "value": 1}))
                .expect("filter");
        let request = WriteRequest {
            idempotency_key: Some("example".into()),
            settings: Some(Map::from_iter([("attributes".into(), json!({}))])),
            upserts: vec![UpsertRow {
                row: row("a"),
                sections: None,
                source_uri: Some("https://example.test/guide".into()),
                source_type: Some("guide".into()),
                author: Some("A".into()),
                project: Some("P".into()),
                updated_at: Some(chrono::DateTime::UNIX_EPOCH),
            }],
            deletes: vec!["b".into()],
            patches: vec![row("c")],
            conditions: BTreeMap::from([("a".into(), filter.clone().into())]),
            delete_where: Some(filter.clone()),
            patch_where: Some(PatchWhere {
                filter,
                set: Map::from_iter([("price".into(), json!(2))]),
            }),
        };
        let mut body = serde_json::to_value(&request).unwrap();
        let condition = json!({"not": {"and": [
            {"field":"price","op":"lt","value":{"row":"price"}},
            {"field":"price","op":"gt","value":0}
        ]}});
        body["conditions"]["a"] = condition.clone();
        let bytes = serde_json::to_vec(&body).unwrap();
        let payload = parsed(&bytes, true).unwrap();
        assert_eq!(payload.idempotency_key, request.idempotency_key);
        let documented: WriteRequest = serde_json::from_slice(&bytes).unwrap();
        let documented_filters = (
            documented.delete_where.clone(),
            documented
                .patch_where
                .as_ref()
                .map(|patch| patch.filter.clone()),
        );
        assert_eq!(serde_json::to_value(documented).unwrap(), body);
        assert_eq!(
            serde_json::from_str::<Value>(payload.conditions["a"].0.get()).unwrap(),
            condition
        );
        assert_eq!(payload.delete_where, documented_filters.0);
        assert_eq!(
            payload
                .patch_where
                .as_ref()
                .map(|Object(patch)| &patch.filter),
            documented_filters.1.as_ref()
        );
        assert_eq!(
            (
                payload.upserts.0.len(),
                payload.deletes.0.len(),
                payload.patches.0.len(),
                payload.conditions.len(),
                payload.settings.is_some(),
                payload.delete_where.is_some(),
                payload.patch_where.is_some(),
            ),
            (1, 1, 1, 1, true, true, true)
        );
    }
}
