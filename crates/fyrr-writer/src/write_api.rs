//! `POST /v1/namespaces/{namespace}/documents`: upserts, patches and deletes of one
//! request become one prepared envelope, which the committer publishes at once;
//! the answer is sent when the served head holds it or has refused it.
use crate::embedding::WriterEmbedding;
use crate::prepare::ContentChange;
use crate::sync_lease::CursorLease;
use crate::{Result, WriterError};
use arrow_array::ArrayRef;
use axum::{
    Json,
    body::Body,
    extract::Request,
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures::StreamExt;
use fyrr_core::attributes::AttributeSchema;
use fyrr_core::config::{
    ApiKeyRole, Config, PermissionsMode, SourceConfig, SourceIntervals, is_api_key_secret,
    is_namespace_name, prefix_allows,
};
use fyrr_core::connector::{
    API_SOURCE_ID, BatchBody, CONNECTOR_CONTRACT_VERSION, ChangeOp, ConnectorBatch, CursorStep,
    DocumentChange, DocumentMetadata, Section, SyncKind,
};
use fyrr_core::envelope::{
    BaseHead, DocumentIntent, DocumentPatch, EnvelopeDocument, FilterPatch, FilterWrites,
};
use fyrr_core::http_api::WriteResponse;
use fyrr_core::identity::ApiKeysArtifact;
use fyrr_core::mcp::Filter;
use fyrr_core::publication::{NamespaceSettings, PolicyArtifact, ServingHead};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, Semaphore, watch};

mod execute;
mod parse;
mod schema;

use execute::execute;
use parse::{
    Patches, Payload, ROWS_EXCEEDED, ROWS_LEFT, Upsert, checked, checked_filter_writes,
    inferred_attributes,
};
use schema::{
    add_inferred, attribute_order, change_schema_waiting, changed_schema, columns_unchanged,
    resolve_namespace, same_namespace, writable_policy,
};

/// How long the body may stay silent while it is received.
const BODY_IDLE: Duration = Duration::from_secs(30);
/// The most a row, or the settings of a request, may take of the body before it
/// is read as a tree: a row holds a text of 16 KiB and attributes of 4 KiB each.
pub(crate) const ROW_MAX_BYTES: usize = 1 << 20;
const SETTINGS_MAX_BYTES: usize = 64 << 10;
/// Requests the write API holds at once, waiting for their turn or their answer.
const IN_FLIGHT: usize = 8;

/// The committer's side of the API: a request wakes a round, and each round's
/// end is counted. The namespaces whose requests wait for their publication
/// are the ones a round commits besides the configured one; each has a request
/// in flight, so they are never more than `IN_FLIGHT`, and a namespace with
/// nothing to publish is not looked at.
// shortcut: a restart forgets which namespaces had an envelope waiting, and an
// envelope whose request gave up waits for the next request of its namespace;
// list the envelopes of the namespaces at startup if that must not be.
#[derive(Debug)]
pub(crate) struct Commits {
    pub(crate) requested: Notify,
    pub(crate) done: watch::Sender<u64>,
    waiting: std::sync::Mutex<BTreeMap<String, usize>>,
}
impl Commits {
    pub(crate) fn new() -> Self {
        Self {
            requested: Notify::new(),
            done: watch::channel(0).0,
            waiting: std::sync::Mutex::default(),
        }
    }
    /// The namespaces with a request that waits for its publication.
    pub(crate) fn waiting(&self) -> Vec<String> {
        self.waiting
            .lock()
            .map(|waiting| waiting.keys().cloned().collect())
            .unwrap_or_default()
    }
    fn wait(&self, name: &str) -> Waiting<'_> {
        if let Ok(mut waiting) = self.waiting.lock() {
            *waiting.entry(name.to_owned()).or_default() += 1;
        }
        Waiting(self, name.to_owned())
    }
}
/// A request that waits for its publication, until it is answered or gives up.
struct Waiting<'a>(&'a Commits, String);
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Ok(mut waiting) = self.0.waiting.lock()
            && let Some(count) = waiting.get_mut(&self.1)
        {
            *count -= 1;
            if *count == 0 {
                waiting.remove(&self.1);
            }
        }
    }
}

/// The configuration of the namespace `name`: the process's, which holds the
/// defaults of a namespace that is created.
pub(crate) fn named(config: &Config, name: &str) -> Config {
    let mut config = config.clone();
    name.clone_into(&mut config.namespace.name);
    config
}

#[derive(Debug)]
pub(crate) struct WriteApi {
    pub(crate) commits: Arc<Commits>,
    /// One request receives its body and prepares its envelope at a time, so
    /// that one body is in memory and the source's sequence is single.
    slot: Arc<Mutex<()>>,
    /// Its own capacity: a request that waits for its answer for minutes does
    /// not take the listener's, which SCIM and administration share.
    capacity: Arc<Semaphore>,
}
impl WriteApi {
    pub(crate) fn new(commits: Arc<Commits>) -> Self {
        Self {
            commits,
            slot: Arc::new(Mutex::new(())),
            capacity: Arc::new(Semaphore::new(IN_FLIGHT)),
        }
    }
}

pub(crate) struct ApiError(pub(crate) u16, pub(crate) &'static str);
impl ApiError {
    pub(crate) fn response(self) -> Response {
        let mut reply = (
            StatusCode::from_u16(self.0).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            Json(json!({ "error": self.1 })),
        )
            .into_response();
        if self.0 == 503 {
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
}
impl From<WriterError> for ApiError {
    fn from(error: WriterError) -> Self {
        match error {
            WriterError::EnvelopeBoundsInvalid => Self(413, "request_too_large"),
            WriterError::NamespaceSettingsFixed => Self(409, "namespace_settings_fixed"),
            WriterError::NamespaceReadOnly => Self(409, "namespace_read_only"),
            WriterError::AttributeTypeChange => Self(409, "attribute_type_change_refused"),
            WriterError::AttributeRemoval => Self(409, "attribute_removal_refused"),
            WriterError::NamespaceChanged => Self(409, "namespace_changed"),
            WriterError::NamespaceNotPublished => Self(409, "namespace_not_published"),
            WriterError::CommitterBusy => Self(503, "busy"),
            WriterError::PublicationInvalid => Self(400, "settings_invalid"),
            WriterError::DocumentInvalid => Self(400, "document_invalid"),
            WriterError::SyncBusy => Self(503, "busy"),
            WriterError::NamespaceLayoutOld => Self(409, "namespace_layout_old"),
            WriterError::StorageRootOld => Self(409, "storage_root_old"),
            _ => Self(503, "unavailable"),
        }
    }
}
impl From<fyrr_reader::storage::StorageError> for ApiError {
    fn from(error: fyrr_reader::storage::StorageError) -> Self {
        use fyrr_reader::storage::StorageError as S;
        match error {
            S::NamespaceLayoutOld => Self(409, "namespace_layout_old"),
            S::StorageRootOld => Self(409, "storage_root_old"),
            _ => Self(503, "unavailable"),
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

async fn accept(api: &WriteApi, config: &Config, request: Request) -> Result<Response, ApiError> {
    let namespace = request
        .uri()
        .path()
        .strip_prefix("/v1/namespaces/")
        .and_then(|rest| rest.strip_suffix("/documents"))
        .filter(|name| is_namespace_name(name));
    let Some(namespace) = namespace.filter(|_| config.namespace.settings.write_api.is_some())
    else {
        return Err(ApiError(404, "not_found"));
    };
    if request.method() != axum::http::Method::POST {
        return Err(ApiError(405, "method_not_allowed"));
    }
    // The key is checked as the request arrives; a key revoked afterwards does
    // not cancel an envelope that was already accepted.
    let admin = authorize(config, namespace, request.headers()).await?;
    let permit = api
        .capacity
        .clone()
        .try_acquire_owned()
        .map_err(|_| ApiError(503, "busy"))?;
    let config = &named(config, namespace);
    let headers = request.headers();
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
        return Err(ApiError(415, "unsupported_media_type"));
    }
    let max = config.writer.envelope_max_bytes.as_u64();
    let length = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if length.is_some_and(|length| length > max) {
        return Err(ApiError(413, "body_too_large"));
    }
    let slot = api.slot.clone().lock_owned().await;
    let bytes = read_body(request.into_body(), length, max).await?;
    let rows = config.writer.envelope_max_rows;
    // Parsed off the runtime; the body's bytes are gone once its rows exist.
    // The slot goes with the parse and comes back with it: a caller that goes
    // away does not let the next body in while this one is still in memory.
    let (parsed, exceeded, slot) = tokio::task::spawn_blocking(move || {
        ROWS_LEFT.set(rows);
        ROWS_EXCEEDED.set(false);
        let parsed = serde_json::from_slice::<Payload>(&bytes);
        (parsed, ROWS_EXCEEDED.get(), slot)
    })
    .await
    .map_err(|_| ApiError(503, "unavailable"))?;
    let body = match parsed {
        Ok(body) => body,
        Err(_) if exceeded => return Err(ApiError(413, "too_many_rows")),
        Err(_) => return Err(ApiError(400, "body_invalid")),
    };
    // Whether a condition holds, and how many documents a filter matches,
    // tells about documents the key may not read.
    if !admin
        && (!body.conditions.is_empty()
            || body.delete_where.is_some()
            || body.patch_where.is_some())
    {
        return Err(ApiError(403, "forbidden"));
    }
    // The work outlives a caller that goes away: an envelope that was begun is
    // finished, and the capacity is held until then.
    let (config, commits) = (config.clone(), api.commits.clone());
    let done = tokio::spawn(async move {
        let _permit = permit;
        execute(&config, &commits, body, slot).await
    })
    .await
    .map_err(|_| ApiError(503, "unavailable"))??;
    Ok(Json(done).into_response())
}

/// Checks the key for writing in `namespace`; whether it also holds `admin`.
async fn authorize(
    config: &Config,
    namespace: &str,
    headers: &HeaderMap,
) -> Result<bool, ApiError> {
    let token = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .filter(|token| is_api_key_secret(token))
        .ok_or(ApiError(401, "unauthorized"))?;
    let hash = fyrr_reader::storage::api_key_deployment_hash(config, token)?;
    let (store, root) = fyrr_reader::storage::namespace_store(config)?;
    // Read at each request: a revoked key stops at the next one. Without the
    // published keys no key is known.
    let keys: ApiKeysArtifact = fyrr_reader::storage::read_contract(
        store.as_ref(),
        &fyrr_reader::storage::deployment_root(&root).join(fyrr_reader::storage::API_KEYS_FILE),
    )
    .await?;
    let grant = keys.grant(&hash).ok_or(ApiError(401, "unauthorized"))?;
    if grant.roles.contains(&ApiKeyRole::Write)
        && prefix_allows(grant.namespace_prefix.as_deref(), namespace)
    {
        Ok(grant.roles.contains(&ApiKeyRole::Admin))
    } else {
        Err(ApiError(403, "forbidden"))
    }
}

/// The body, counted as it is received: past `max` it is refused at once.
async fn read_body(body: Body, length: Option<u64>, max: u64) -> Result<Vec<u8>, ApiError> {
    let mut bytes = Vec::with_capacity(crate::narrow_usize(length.unwrap_or(0).min(max)));
    let mut stream = body.into_data_stream();
    while let Some(chunk) = tokio::time::timeout(BODY_IDLE, stream.next())
        .await
        .map_err(|_| ApiError(408, "request_timeout"))?
    {
        let chunk = chunk.map_err(|_| ApiError(400, "body_invalid"))?;
        if bytes.len() as u64 + chunk.len() as u64 > max {
            return Err(ApiError(413, "body_too_large"));
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::schema::columns_unchanged;
    use super::*;
    use fyrr_core::http_api::{PatchWhere, WriteRequest, WriteRow};

    /// A namespace or root of an earlier fyrr is a permanent refusal: a client
    /// that retried a 503 would retry for ever.
    #[test]
    fn a_namespace_of_an_earlier_fyrr_is_refused_without_a_retry() {
        use fyrr_reader::storage::StorageError as S;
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
            Err(ApiError(503, "busy"))
        ));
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
            settings: Some(Map::from_iter([("attributes".into(), json!({}))])),
            upserts: vec![row("a")],
            deletes: vec!["b".into()],
            patches: vec![row("c")],
            conditions: BTreeMap::from([("a".into(), filter.clone())]),
            delete_where: Some(filter.clone()),
            patch_where: Some(PatchWhere {
                filter,
                set: Map::from_iter([("price".into(), json!(2))]),
            }),
        };
        ROWS_LEFT.set(10);
        let payload: Payload =
            serde_json::from_value(serde_json::to_value(&request).expect("request JSON"))
                .expect("the route parses the documented request");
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
