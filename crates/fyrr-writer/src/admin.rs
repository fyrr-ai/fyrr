//! Authenticated bounded writer administration; HTTP diagnostics contain no request values.
use crate::scim::{Mutation, ScimError};
use crate::write_api::{ApiError, WriteApi};
use crate::{Result, WriterError};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::any,
};
use fyrr_core::config::{ApiKeyRole, Config, DirectoryProvider, is_namespace_name};
use fyrr_reader::PublishedKeys;
use object_store::path::Path;
use ring::hmac;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Semaphore;

struct AdminState {
    config: Config,
    operator: hmac::Tag,
    scim: Option<hmac::Tag>,
    capacity: Arc<Semaphore>,
    scim_changes: Arc<Semaphore>,
    /// Present when the namespace is written through the API.
    write: Option<crate::write_api::WriteApi>,
    /// The published keys: the write API's when there is one.
    keys: PublishedKeys,
}
impl std::fmt::Debug for AdminState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AdminState(<redacted>)")
    }
}
/// Separate limits for SCIM changes and the rest of the administration listener
/// so waiting for a lease cannot block reads or administration.
const ADMIN_CAPACITY: u32 = 8;
fn token_key() -> hmac::Key {
    hmac::Key::new(hmac::HMAC_SHA256, b"fyrr-writer-admin-token-comparison-v1")
}
fn token_tag(value: &str) -> Result<hmac::Tag> {
    if value.len() < 16 || value.len() > 8192 {
        return Err(WriterError::AdminCredentialInvalid);
    }
    Ok(hmac::sign(&token_key(), value.as_bytes()))
}
fn bearer_matches(expected: Option<&hmac::Tag>, headers: &axum::http::HeaderMap) -> bool {
    matches!(
        (expected, fyrr_reader::bearer(headers)),
        (Some(tag), Some(value)) if hmac::verify(&token_key(), value.as_bytes(), tag.as_ref()).is_ok()
    )
}
pub(crate) async fn read_body<E>(
    request: Request,
    limit: usize,
    too_large: E,
    timeout: E,
) -> std::result::Result<axum::body::Bytes, E> {
    let read = axum::body::to_bytes(request.into_body(), limit);
    match tokio::time::timeout(std::time::Duration::from_secs(5), read).await {
        Ok(Ok(bytes)) => Ok(bytes),
        Ok(Err(_)) => Err(too_large),
        Err(_) => Err(timeout),
    }
}
/// The answer to a failed SCIM request, and one log line with its closed code
/// and, once the route names it, the kind of resource: never an identity, an
/// address, a token or a body.
#[allow(clippy::print_stderr)]
fn failed(resource: Option<&str>, error: ScimError) -> Response {
    eprintln!(
        "writer_service event=scim_failed status={} code={}{}{}",
        error.status,
        error.code.unwrap_or(error.kind),
        crate::StorageCause::field(error.cause),
        resource.map_or(String::new(), |r| format!(" resource={r}"))
    );
    self::error(error)
}
/// The answer to a failed SCIM request.
fn error(error: ScimError) -> Response {
    let detail = if error.code == Some(crate::WriterError::DirectoryOfAnotherProvider.as_str()) {
        "The namespace holds the directory of another provider. SCIM needs a new namespace"
    } else {
        "Request could not be applied"
    };
    let mut body = json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:Error"],"status":error.status.to_string(),"detail":detail});
    if matches!(
        error.kind,
        "invalidFilter"
            | "tooMany"
            | "uniqueness"
            | "mutability"
            | "invalidSyntax"
            | "invalidPath"
            | "noTarget"
            | "invalidValue"
            | "invalidVers"
            | "sensitive"
    ) {
        body["scimType"] = json!(error.kind);
    }
    let mut reply = (
        StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        Json(body),
    )
        .into_response();
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/scim+json"),
    );
    if error.status == 401 {
        reply.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static("Bearer"),
        );
    }
    if error.retryable {
        reply
            .headers_mut()
            .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
    }
    reply
}
fn reply(status: u16, value: Value) -> Response {
    if status == 204 {
        return StatusCode::NO_CONTENT.into_response();
    }
    let version = value["meta"]["version"].as_str().map(str::to_owned);
    let location = value["meta"]["location"].as_str().map(str::to_owned);
    let mut reply = (
        StatusCode::from_u16(status).unwrap_or(StatusCode::OK),
        Json(value),
    )
        .into_response();
    reply.headers_mut().insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static("application/scim+json"),
    );
    for (header, value) in [(header::ETAG, version), (header::LOCATION, location)] {
        if let Some(value) = value.and_then(|s| s.parse().ok()) {
            reply.headers_mut().insert(header, value);
        }
    }
    reply
}
/// Reads an ASCII header value as `&str`.
fn header_str(headers: &axum::http::HeaderMap, name: impl header::AsHeaderName) -> Option<&str> {
    headers.get(name).and_then(|v| v.to_str().ok())
}

/// Admits a namespace route: resolves the namespace config, verifies an API key
/// with the `admin` role, takes capacity, reads and decodes the bounded body,
/// and checks that the path matches the resolved namespace.
async fn admitted<T: fyrr_core::mcp::Body>(
    state: &AdminState,
    request: Request,
) -> std::result::Result<(String, Config, tokio::sync::OwnedSemaphorePermit, T), ApiError> {
    let name = raw_segment(request.uri()).to_owned();
    let config = if state.write.is_none() {
        state.config.clone()
    } else if is_namespace_name(&name) {
        state.config.named(&name)
    } else {
        return Err(ApiError::NOT_FOUND);
    };
    let ns = Some(config.namespace.name.as_str());
    state
        .keys
        .check(&config, request.headers(), &[ApiKeyRole::Admin], ns)
        .await?;
    let Ok(permit) = state.capacity.clone().try_acquire_owned() else {
        return Err(ApiError::BUSY);
    };
    let bytes = read_body(
        request,
        4096,
        ApiError::BODY_TOO_LARGE,
        ApiError::REQUEST_TIMEOUT,
    )
    .await?;
    let body = fyrr_core::mcp::decode_bytes::<T>(&bytes).map_err(|_| ApiError::BODY_INVALID)?;
    if name != config.namespace.name {
        return Err(ApiError::NOT_FOUND);
    }
    Ok((name, config, permit, body))
}

/// `DELETE /v1/namespaces/{namespace}`: deletes the namespace and its data. It
/// needs an API key with the `admin` role and the name repeated in the body.
async fn delete_namespace(
    state: Arc<AdminState>,
    request: Request,
) -> std::result::Result<Response, ApiError> {
    let (name, config, permit, body): (_, _, _, fyrr_core::http_api::DeleteNamespaceRequest) =
        admitted(&state, request).await?;
    if body.namespace != name {
        return Err(ApiError::BODY_INVALID);
    }
    // Keep the lease lifecycle, and the request's capacity, alive even if the
    // client closes its connection.
    let result = tokio::spawn(async move {
        let _permit = permit;
        crate::commit::delete(&config, None, Some(&name)).await
    })
    .await
    .map_err(|_| ApiError::UNAVAILABLE)?;
    let _ = result?;
    Ok(Json(fyrr_core::http_api::DeleteNamespaceResponse { deleted: true }).into_response())
}

/// `PATCH /v1/namespaces/{namespace}` with `read_only`: freezes the namespace
/// or thaws it. It needs an API key with the `admin` role. It answers `503`
/// while the committer holds the namespace lease; the request is then repeated.
async fn patch_namespace(
    state: Arc<AdminState>,
    request: Request,
) -> std::result::Result<Response, ApiError> {
    let (name, config, permit, body): (_, _, _, fyrr_core::http_api::PatchNamespaceRequest) =
        admitted(&state, request).await?;
    let result = tokio::spawn(async move {
        let _permit = permit;
        crate::commit::set_read_only(&config, body.read_only).await
    })
    .await
    .map_err(|_| ApiError::UNAVAILABLE)?;
    let changed = match result {
        Ok(changed) => changed,
        Err(WriterError::NamespaceUnavailable) => return Err(ApiError::NOT_FOUND),
        Err(e) => return Err(e.into()),
    };
    Ok(Json(fyrr_core::http_api::PatchNamespaceResponse {
        namespace: name,
        read_only: body.read_only,
        changed,
    })
    .into_response())
}

/// Request-URI path length recorded before nested routers strip their prefix.
#[derive(Clone, Copy)]
struct PathLen(usize);

/// Capacity permit shared between `scim_guard` and a detached SCIM mutation.
#[derive(Clone)]
struct ScimPermit(Arc<std::sync::Mutex<Option<tokio::sync::OwnedSemaphorePermit>>>);

fn raw_segment(uri: &axum::http::Uri) -> &str {
    uri.path().rsplit('/').next().unwrap_or("")
}

async fn not_found() -> Response {
    ApiError::NOT_FOUND.response()
}

async fn listener_layer(mut request: Request, next: Next) -> Response {
    let path_len = request.uri().path().len();
    request.extensions_mut().insert(PathLen(path_len));
    let mut response = next.run(request).await;
    // `listener::serve` enforces a 5 s HTTP/1 header read timeout that also
    // fires on idle keep-alive sockets; close after each response so pooled
    // clients never send a later non-idempotent POST onto a closed socket.
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

/// Whether `request` exceeds the path (4096 B) or `If-Match`/`Idempotency-Key`
/// (256 B) bounds enforced before routing `/admin/*` and `/scim/v2/*`.
fn bounds_exceeded(request: &Request) -> bool {
    let path_len = request
        .extensions()
        .get::<PathLen>()
        .map_or_else(|| request.uri().path().len(), |p| p.0);
    path_len > 4096
        || header_str(request.headers(), header::IF_MATCH).is_some_and(|v| v.len() > 256)
        || header_str(request.headers(), "idempotency-key").is_some_and(|v| v.len() > 256)
}

fn v1_router() -> Router<Arc<AdminState>> {
    let write = any(|State(s): State<Arc<AdminState>>, req| async move {
        // Its own authentication and capacity.
        match &s.write {
            Some(api) => crate::write_api::handle(api, &s.config, req).await,
            None => ApiError::NOT_FOUND.response(),
        }
    });
    Router::new()
        .route(
            "/v1/namespaces/{namespace}",
            any(|State(s), req: Request| async move {
                match *req.method() {
                    axum::http::Method::PATCH => patch_namespace(s, req).await,
                    axum::http::Method::DELETE => delete_namespace(s, req).await,
                    _ => Err(ApiError::METHOD_NOT_ALLOWED),
                }
                .unwrap_or_else(ApiError::response)
            }),
        )
        .route("/v1/namespaces/{namespace}/documents", write.clone())
        .route("/v1/namespaces/{namespace}/write-key", write)
}

async fn admin_guard(
    State(state): State<Arc<AdminState>>,
    request: Request,
    next: Next,
) -> Response {
    if !bearer_matches(Some(&state.operator), request.headers()) {
        return ApiError::UNAUTHORIZED.response();
    }
    let Ok(_permit) = state.capacity.clone().try_acquire_owned() else {
        return ApiError::BUSY.response();
    };
    if bounds_exceeded(&request) {
        return ApiError(400, "invalid_argument").response();
    }
    next.run(request).await
}

fn admin_router(state: Arc<AdminState>) -> Router<Arc<AdminState>> {
    Router::new()
        .route(
            "/status",
            any(
                |State(s): State<Arc<AdminState>>, req: Request| async move {
                    if req.method() != axum::http::Method::GET {
                        let mut res = ApiError::METHOD_NOT_ALLOWED.response();
                        res.headers_mut()
                            .insert(header::ALLOW, header::HeaderValue::from_static("GET"));
                        return res;
                    }
                    match crate::envelopes::status(&s.config, false).await {
                        Ok(v) => Json(v).into_response(),
                        Err(e) => ApiError::from(e).read_response(),
                    }
                },
            ),
        )
        .fallback(not_found)
        .layer(middleware::from_fn_with_state(state, admin_guard))
}

async fn scim_guard(
    State(state): State<Arc<AdminState>>,
    mut request: Request,
    next: Next,
) -> Response {
    if !bearer_matches(state.scim.as_ref(), request.headers()) {
        // Unauthenticated, it is no SCIM request: nothing is logged, so that
        // a caller without a token cannot fill the log.
        return error(ScimError::new(401, "unauthorized"));
    }
    let capacity = if request.method() == axum::http::Method::GET {
        &state.capacity
    } else {
        &state.scim_changes
    };
    let Ok(permit) = capacity.clone().try_acquire_owned() else {
        return failed(None, ScimError::new(503, "temporarilyUnavailable"));
    };
    if bounds_exceeded(&request) {
        return failed(None, ScimError::new(400, "invalidSyntax"));
    }
    let slot = Arc::new(std::sync::Mutex::new(Some(permit)));
    request.extensions_mut().insert(ScimPermit(slot.clone()));
    let response = next.run(request).await;
    drop(slot);
    response
}

async fn scim_not_found(uri: axum::http::Uri) -> Response {
    let resource = match uri.path().split('/').nth(1) {
        Some("Users") => Some("users"),
        Some("Groups") => Some("groups"),
        _ => None,
    };
    failed(resource, ScimError::new(404, "notFound"))
}

async fn scim_resource(
    state: Arc<AdminState>,
    request: Request,
    users: bool,
    with_id: bool,
) -> std::result::Result<Response, ScimError> {
    let id = with_id.then(|| raw_segment(request.uri()).to_owned());
    if id.as_ref().is_some_and(|s| s.len() > 256) {
        return Err(ScimError::new(404, "notFound"));
    }
    if request.method() == axum::http::Method::GET {
        return read_resources(&state.config, users, id, request.uri().clone()).await;
    }
    if !state.config.writer.serve.committer {
        // A retry meets the same process.
        return Err(ScimError::new(503, "temporarilyUnavailable").lasting());
    }
    let method = request.method().as_str().to_owned();
    if method == "POST" && id.is_some() || method != "POST" && id.is_none() {
        return Err(ScimError::new(405, "invalidSyntax"));
    }
    // A non-ASCII precondition is invalid, never an unconditional write.
    let version = request
        .headers()
        .get(header::IF_MATCH)
        .map(|v| {
            v.to_str()
                .map(str::to_owned)
                .map_err(|_| ScimError::new(412, "invalidVers"))
        })
        .transpose()?;
    if !matches!(method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE") {
        return Err(ScimError::new(405, "invalidSyntax"));
    }
    if method != "DELETE"
        && !header_str(request.headers(), header::CONTENT_TYPE).is_some_and(|s| {
            s.split(';')
                .next()
                .is_some_and(|v| matches!(v.trim(), "application/json" | "application/scim+json"))
        })
    {
        return Err(ScimError::new(415, "invalidSyntax"));
    }
    let idempotency = header_str(request.headers(), "idempotency-key").map(str::to_owned);
    let permit = request
        .extensions()
        .get::<ScimPermit>()
        .and_then(|s| {
            s.0.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        })
        .ok_or(ScimError::new(503, "temporarilyUnavailable"))?;
    let bytes = read_body(
        request,
        1024 * 1024,
        ScimError::new(413, "tooLarge"),
        ScimError::new(408, "invalidSyntax"),
    )
    .await?;
    let body = if method == "DELETE" {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).map_err(|_| ScimError::new(400, "invalidSyntax"))?
    };
    // Keep the lease lifecycle, and the request's capacity, alive even if the
    // client closes its connection.
    let config = state.config.clone();
    let mutation = Mutation {
        users,
        method,
        id,
        version,
        idempotency,
        body,
    };
    let (status, body) = tokio::spawn(async move {
        let _permit = permit;
        crate::scim::mutate(&config, mutation).await
    })
    .await
    // A failed task may already have published. Do not recommend a retry.
    .map_err(|_| ScimError::new(503, "temporarilyUnavailable").lasting())??;
    Ok(reply(status, body))
}

fn scim_get(
    handler: impl Fn(&axum::http::Uri) -> Option<Value> + Clone + Send + Sync + 'static,
) -> axum::routing::MethodRouter<Arc<AdminState>> {
    any(move |req: Request| {
        let response = (req.method() == axum::http::Method::GET)
            .then(|| handler(req.uri()))
            .flatten()
            .map_or_else(
                || failed(None, ScimError::new(404, "notFound")),
                |v| reply(200, v),
            );
        async move { response }
    })
}

fn scim_router(state: Arc<AdminState>) -> Router<Arc<AdminState>> {
    let resource = |users: bool, with_id: bool| {
        let name = Some(if users { "users" } else { "groups" });
        any(move |State(s), req| async move {
            scim_resource(s, req, users, with_id)
                .await
                .unwrap_or_else(|e| failed(name, e))
        })
    };
    Router::new()
        .route(
            "/ServiceProviderConfig",
            scim_get(|_| {
                Some(json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"],"patch":{"supported":true},"bulk":{"supported":false,"maxOperations":0,"maxPayloadSize":0},"filter":{"supported":true,"maxResults":1000},"changePassword":{"supported":false},"sort":{"supported":false},"etag":{"supported":true},"authenticationSchemes":[{"type":"oauthbearertoken","name":"Provider bearer token","description":"Bearer secret over TLS","primary":true}]}))
            }),
        )
        .route(
            "/ResourceTypes",
            scim_get(|_| {
                Some(json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:ListResponse"],"totalResults":2,"startIndex":1,"itemsPerPage":2,"Resources":[{"id":"User","name":"User","endpoint":"/Users","schema":crate::scim::USER_SCHEMA,"schemaExtensions":[{"schema":crate::scim::IDENTITY_EXTENSION,"required":false}]},{"id":"Group","name":"Group","endpoint":"/Groups","schema":crate::scim::GROUP_SCHEMA}]}))
            }),
        )
        .route(
            "/Schemas",
            scim_get(|_| {
                let schemas = crate::scim::schemas();
                Some(json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:ListResponse"],"totalResults":schemas.len(),"startIndex":1,"itemsPerPage":schemas.len(),"Resources":schemas}))
            }),
        )
        .route(
            "/Schemas/{id}",
            scim_get(|uri| {
                let id = raw_segment(uri);
                crate::scim::schemas()
                    .into_iter()
                    .find(|s| s["id"].as_str() == Some(id))
            }),
        )
        .route("/Users", resource(true, false))
        .route("/Users/{id}", resource(true, true))
        .route("/Groups", resource(false, false))
        .route("/Groups/{id}", resource(false, true))
        .fallback(scim_not_found)
        .layer(middleware::from_fn_with_state(state, scim_guard))
}

fn router(state: Arc<AdminState>) -> Router {
    let mut routes = v1_router();
    if state.config.writer.serve.notes.is_some() {
        routes = routes.route(
            "/mcp",
            axum::routing::post(|State(s): State<Arc<AdminState>>, req| async move {
                match &s.write {
                    Some(api) => crate::write_api::notes::handle(api, &s.config, req)
                        .await
                        .unwrap_or_else(ApiError::response),
                    None => not_found().await,
                }
            }),
        );
    }
    routes
        .nest("/admin/", admin_router(state.clone()))
        .nest("/scim/v2/", scim_router(state.clone()))
        .fallback(not_found)
        .layer(middleware::from_fn(listener_layer))
        .with_state(state)
}

pub(crate) async fn start(
    config: &Config,
    stop: tokio_util::sync::CancellationToken,
    writes: tokio::sync::mpsc::UnboundedSender<crate::commit::Write>,
    scheduler: Arc<crate::scheduler::Scheduler>,
) -> Result<Option<tokio::task::JoinHandle<()>>> {
    if config.namespace.settings.write_api.is_some() && !config.writer.serve.committer {
        return Err(WriterError::WriteApiNeedsCommitter);
    }
    let Some(admin) = &config.writer.serve.admin else {
        return Ok(None);
    };
    let address: std::net::SocketAddr = admin
        .listen
        .parse()
        .map_err(|_| WriterError::AdminListenInvalid)?;
    if !address.ip().is_loopback() && !admin.tls_terminated {
        return Err(WriterError::AdminTlsRequired);
    }
    let _ = crate::secrets::seal(
        config,
        &Path::from("startup-validation"),
        b"",
        crate::secrets::SEAL_MAX,
    )?;
    let operator = token_tag(&crate::secrets::resolve(config, &admin.operator_token).await?)?;
    let scim = if config.identity.directory.provider == DirectoryProvider::Scim {
        Some(token_tag(
            &crate::secrets::resolve(
                config,
                config
                    .identity
                    .directory
                    .credentials
                    .as_ref()
                    .ok_or(WriterError::CredentialUnavailable)?,
            )
            .await?,
        )?)
    } else {
        None
    };
    if scim
        .as_ref()
        .is_some_and(|tag| tag.as_ref() == operator.as_ref())
    {
        return Err(WriterError::AdminCredentialsMustDiffer);
    }
    let write = config
        .namespace
        .settings
        .write_api
        .is_some()
        .then(|| WriteApi::new(writes, config, scheduler, stop.clone()));
    let state = Arc::new(AdminState {
        config: config.clone(),
        operator,
        scim,
        capacity: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
        scim_changes: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
        keys: write
            .as_ref()
            .map_or_else(PublishedKeys::default, WriteApi::keys),
        write,
    });
    let listener = tokio::net::TcpListener::bind(address)
        .await
        .map_err(|_| WriterError::AdminListenUnavailable)?;
    let task = tokio::spawn(serve_admin(
        listener,
        state,
        stop,
        fyrr_reader::listener::DRAIN_TIMEOUT,
    ));
    Ok(Some(task))
}

async fn serve_admin(
    listener: tokio::net::TcpListener,
    state: Arc<AdminState>,
    stop: tokio_util::sync::CancellationToken,
    drain_timeout: std::time::Duration,
) {
    let router = router(state.clone());
    // Share a single drain deadline from the moment `stop` fires across both
    // the listener's connection drain and detached mutation permits so worst-case
    // shutdown does not stack two `DRAIN_TIMEOUT` windows back to back.
    let ((), stopped_at) = tokio::join!(
        fyrr_reader::listener::serve("admin", listener, router, stop.clone()),
        async {
            stop.cancelled().await;
            tokio::time::Instant::now()
        }
    );
    // Detached namespace and SCIM mutations keep their permits after a
    // disconnect. Give both the remaining time to release their leases.
    let _ = tokio::time::timeout_at(stopped_at + drain_timeout, async {
        tokio::try_join!(
            state.capacity.acquire_many(ADMIN_CAPACITY),
            state.scim_changes.acquire_many(ADMIN_CAPACITY)
        )
    })
    .await;
    if let Some(api) = &state.write {
        api.finish().await;
    }
}
async fn read_resources(
    config: &Config,
    users: bool,
    id: Option<String>,
    uri: axum::http::Uri,
) -> std::result::Result<Response, ScimError> {
    let query = reqwest::Url::parse(&format!("http://localhost{uri}"))
        .map_err(|_| ScimError::new(400, "invalidSyntax"))?;
    let mut exclude_members = false;
    for (key, value) in query.query_pairs() {
        if key == "excludedAttributes" {
            if !value.eq_ignore_ascii_case("members") {
                return Err(ScimError::new(400, "invalidValue"));
            }
            exclude_members = true;
        }
    }
    let project = |resource: &Value| {
        // Compute the version from the full resource, even for a projection.
        let mut value = crate::scim::response(resource, users);
        if exclude_members && let Some(fields) = value.as_object_mut() {
            fields.remove("members");
        }
        value
    };
    if let Some(id) = id {
        let v = crate::scim::resource(config, users, &id)
            .await?
            .ok_or(ScimError::new(404, "notFound"))?;
        return Ok(reply(200, project(&v)));
    }
    let mut resources = crate::scim::resources(config, users).await?;
    let mut start = 1usize;
    let mut count = 100usize;
    for (key, value) in query.query_pairs() {
        match key.as_ref() {
            "excludedAttributes" => {}
            "startIndex" => match value.parse::<usize>() {
                Ok(v) if v > 0 => start = v,
                _ => return Err(ScimError::new(400, "invalidValue")),
            },
            "count" => match value.parse::<usize>() {
                Ok(v) if v <= 1000 => count = v,
                _ => return Err(ScimError::new(400, "tooMany")),
            },
            "filter" => {
                let (field, expected) =
                    crate::scim::eq_filter(&value).ok_or(ScimError::new(400, "invalidFilter"))?;
                let field = match field.to_ascii_lowercase().as_str() {
                    "emails.value" | crate::scim::WORK_EMAIL if users => {
                        crate::scim::filter_emails(
                            &mut resources,
                            expected,
                            field.eq_ignore_ascii_case(crate::scim::WORK_EMAIL),
                        );
                        continue;
                    }
                    "username" if users => "userName",
                    "displayname" => "displayName",
                    "id" => "id",
                    "externalid" => "externalId",
                    _ => return Err(ScimError::new(400, "invalidFilter")),
                };
                crate::scim::filter_field(&mut resources, field, expected);
            }
            _ => return Err(ScimError::new(400, "invalidValue")),
        }
    }
    // Filters read stored attributes, which `response` keeps; it adds `meta`.
    let total = resources.len();
    let page: Vec<_> = resources
        .iter()
        .skip(start - 1)
        .take(count)
        .map(project)
        .collect();
    Ok(reply(
        200,
        json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:ListResponse"],"totalResults":total,"startIndex":start,"itemsPerPage":page.len(),"Resources":page}),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use fyrr_core::config::{SecretRef, WriteApiSettings, WriterAdminConfig};

    /// Operator tokens stored in the namespace: one long enough, one not.
    const LONG: &str = "FYRR_ADMIN_LONG";
    const SHORT: &str = "FYRR_ADMIN_SHORT";

    fn reference(env: &str) -> SecretRef {
        SecretRef { env: env.into() }
    }

    /// A namespace on local storage with an encryption key and the two stored tokens.
    async fn stored_tokens() -> Config {
        crate::secrets::tests::THREAD_KEYS.with_borrow_mut(|keys| {
            keys.insert("FYRR_THREAD_ENCRYPTION_KEY".into(), "ab".repeat(32))
        });
        let (mut config, _) = crate::lease::tests::local_config("admin-codes");
        config.identity.encryption_key = Some(reference("FYRR_THREAD_ENCRYPTION_KEY"));
        let long = "a-token-of-sixteen-or-more";
        crate::secrets::tests::store_credential(&mut config, LONG, long).await;
        crate::secrets::tests::store_credential(&mut config, SHORT, "short").await;
        config
    }

    /// `base` with an admin listener on `listen`, whose operator token is `token`.
    fn listening(base: &Config, listen: &str, token: &str, tls_terminated: bool) -> Config {
        let mut config = base.clone();
        config.writer.serve.admin = Some(WriterAdminConfig {
            listen: listen.into(),
            operator_token: reference(token),
            tls_terminated,
        });
        config
    }

    async fn refused(config: &Config) -> WriterError {
        let (writes, _held) = tokio::sync::mpsc::unbounded_channel();
        start(
            config,
            tokio_util::sync::CancellationToken::new(),
            writes,
            crate::scheduler::Scheduler::new(&config.namespace.name),
        )
        .await
        .expect_err("the service does not start")
    }

    /// What `fyrr writer serve` checks before it listens: each refusal has
    /// its own closed code. Configuration validation refuses most of these
    /// first, so only the function that listens reaches them all.
    #[tokio::test]
    async fn the_admin_listener_refuses_what_it_cannot_serve_with_a_code_each() {
        let base = stored_tokens().await;
        let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let taken = held.local_addr().unwrap().to_string();
        let local = |token| listening(&base, "127.0.0.1:0", token, false);
        let mut scim = local(LONG);
        scim.identity.directory.provider = DirectoryProvider::Scim;
        let mut unset = scim.clone();
        unset.identity.directory.credentials = None;
        scim.identity.directory.credentials = Some(reference(LONG));
        let mut uncommitted = local(LONG);
        uncommitted.namespace.settings.write_api =
            Some(serde_json::from_value::<WriteApiSettings>(json!({})).unwrap());
        uncommitted.writer.serve.committer = false;
        for (config, code) in [
            (uncommitted, WriterError::WriteApiNeedsCommitter),
            (
                listening(&base, "not an address", LONG, false),
                WriterError::AdminListenInvalid,
            ),
            (
                listening(&base, "0.0.0.0:0", LONG, false),
                WriterError::AdminTlsRequired,
            ),
            (local(SHORT), WriterError::AdminCredentialInvalid),
            (unset, WriterError::CredentialUnavailable),
            (scim, WriterError::AdminCredentialsMustDiffer),
            (
                listening(&base, &taken, LONG, false),
                WriterError::AdminListenUnavailable,
            ),
        ] {
            assert_eq!(refused(&config).await, code);
        }
    }

    /// Shutdown waits for both kinds of detached mutations,
    /// and still completes once `drain_timeout` elapses if one is stuck.
    #[tokio::test]
    async fn admin_shutdown_drains_detached_capacity_permits_until_timeout() {
        let (config, _root) = crate::lease::tests::local_config("admin-drain");
        let make_state = || {
            Arc::new(AdminState {
                config: config.clone(),
                operator: token_tag("a-token-of-sixteen-or-more").unwrap(),
                scim: None,
                capacity: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
                scim_changes: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
                write: None,
                keys: PublishedKeys::default(),
            })
        };

        // Detached mutation finishes before the drain timeout: shutdown waits for it.
        // Also verify admin responses carry `Connection: close`.
        let state = make_state();
        let permit = state.capacity.clone().try_acquire_owned().unwrap();
        let scim = state.scim_changes.clone().try_acquire_owned().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(serve_admin(
            listener,
            state,
            stop.clone(),
            std::time::Duration::from_secs(5),
        ));
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let response = client
            .get(format!("http://{addr}/scim/v2/ServiceProviderConfig"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 401);
        assert_eq!(
            response
                .headers()
                .get(header::CONNECTION)
                .and_then(|v| v.to_str().ok()),
            Some("close")
        );
        stop.cancel();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !task.is_finished(),
            "shutdown returned before detached mutation released its permit"
        );
        drop(permit);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!task.is_finished(), "shutdown left a SCIM change running");
        drop(scim);
        tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .expect("shutdown did not finish after detached permit was released")
            .unwrap();

        // Stuck detached mutation: shutdown terminates once `drain_timeout` elapses.
        let state = make_state();
        let _stuck = state.capacity.clone().try_acquire_owned().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let task = tokio::spawn(serve_admin(
            listener,
            state,
            stop.clone(),
            std::time::Duration::from_millis(100),
        ));
        stop.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(10), task)
            .await
            .expect("shutdown hung past drain timeout on stuck permit")
            .unwrap();
    }

    #[tokio::test]
    async fn non_scim_routes_answer_error_body_and_scim_routes_answer_scim_error() {
        let (mut config, _root) = crate::lease::tests::local_config("admin-error-bodies");
        config.writer.serve.committer = true;
        let op = "operator-token-of-sixteen-bytes";
        let scim = "scim-token-of-sixteen-bytes-ok";
        let state = Arc::new(AdminState {
            config,
            operator: token_tag(op).unwrap(),
            scim: Some(token_tag(scim).unwrap()),
            capacity: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
            scim_changes: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
            write: None,
            keys: PublishedKeys::default(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = tokio_util::sync::CancellationToken::new();
        let (state_for_server, stop_for_server) = (state.clone(), stop.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router(state_for_server))
                .with_graceful_shutdown(stop_for_server.cancelled_owned())
                .await
        });
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let send = |method: &str, path: &str, token: Option<&str>, extra: Option<(&str, &str)>| {
            let client = client.clone();
            let method = reqwest::Method::from_bytes(method.as_bytes()).unwrap();
            let url = format!("http://{addr}{path}");
            let token = token.map(str::to_owned);
            let extra = extra.map(|(k, v)| (k.to_owned(), v.to_owned()));
            async move {
                let mut req = client.request(method, url);
                if let Some(token) = token {
                    req = req.header(header::AUTHORIZATION, format!("Bearer {token}"));
                }
                if let Some((name, val)) = extra {
                    req = req.header(name, val);
                }
                let res = req.send().await.unwrap();
                let status = res.status().as_u16();
                let hdr = |name| header_str(res.headers(), name).map(str::to_owned);
                assert_eq!(hdr(header::CONNECTION).as_deref(), Some("close"));
                let content_type = hdr(header::CONTENT_TYPE);
                let www_auth = hdr(header::WWW_AUTHENTICATE);
                let retry_after = hdr(header::RETRY_AFTER);
                let allow = hdr(header::ALLOW);
                let bytes = res.bytes().await.unwrap();
                let body = if bytes.is_empty() {
                    Value::Null
                } else {
                    serde_json::from_slice(&bytes).unwrap()
                };
                (status, content_type, www_auth, retry_after, allow, body)
            }
        };
        let api = |status: u16,
                   code: &str,
                   www: Option<&str>,
                   retry: Option<&str>,
                   allow: Option<&str>| {
            (
                status,
                Some("application/json".into()),
                www.map(str::to_owned),
                retry.map(str::to_owned),
                allow.map(str::to_owned),
                json!({"error": code}),
            )
        };
        let scim_err = |status: u16, scim_type: Option<&str>, www: Option<&str>| {
            let mut body = json!({
                "schemas": ["urn:ietf:params:scim:api:messages:2.0:Error"],
                "status": status.to_string(),
                "detail": "Request could not be applied"
            });
            if let Some(t) = scim_type {
                body["scimType"] = json!(t);
            }
            (
                status,
                Some("application/scim+json".into()),
                www.map(str::to_owned),
                None,
                None,
                body,
            )
        };
        for (method, path, token, want) in [
            (
                "GET",
                "/unknown",
                None,
                api(404, "not_found", None, None, None),
            ),
            (
                "GET",
                "/admin",
                None,
                api(404, "not_found", None, None, None),
            ),
            (
                "GET",
                "/scim/v2",
                None,
                api(404, "not_found", None, None, None),
            ),
            (
                "GET",
                "/v1/unknown",
                None,
                api(404, "not_found", None, None, None),
            ),
            (
                "GET",
                "/v1/namespaces/acme",
                None,
                api(405, "method_not_allowed", None, None, None),
            ),
            (
                "POST",
                "/v1/namespaces/acme/documents",
                None,
                api(404, "not_found", None, None, None),
            ),
            (
                "GET",
                "/admin/status",
                None,
                api(401, "unauthorized", Some("Bearer"), None, None),
            ),
            (
                "GET",
                "/admin/unknown",
                None,
                api(401, "unauthorized", Some("Bearer"), None, None),
            ),
            (
                "POST",
                "/admin/status",
                None,
                api(401, "unauthorized", Some("Bearer"), None, None),
            ),
            (
                "GET",
                "/admin/status",
                Some(scim),
                api(401, "unauthorized", Some("Bearer"), None, None),
            ),
            (
                "GET",
                "/admin/unknown",
                Some(op),
                api(404, "not_found", None, None, None),
            ),
            (
                "GET",
                "/admin/status/",
                Some(op),
                api(404, "not_found", None, None, None),
            ),
            (
                "POST",
                "/admin/status",
                Some(op),
                api(405, "method_not_allowed", None, None, Some("GET")),
            ),
            (
                "GET",
                "/admin/status",
                Some(op),
                api(503, "unavailable", None, Some("1"), None),
            ),
            (
                "GET",
                "/scim/v2/Users",
                None,
                scim_err(401, None, Some("Bearer")),
            ),
            (
                "GET",
                "/scim/v2/Unknown",
                None,
                scim_err(401, None, Some("Bearer")),
            ),
            (
                "GET",
                "/scim/v2/",
                None,
                scim_err(401, None, Some("Bearer")),
            ),
            (
                "GET",
                "/scim/v2/Unknown",
                Some(scim),
                scim_err(404, None, None),
            ),
            (
                "POST",
                "/scim/v2/Bulk",
                Some(scim),
                scim_err(404, None, None),
            ),
            (
                "POST",
                "/scim/v2/ServiceProviderConfig",
                Some(scim),
                scim_err(404, None, None),
            ),
            (
                "GET",
                "/scim/v2/Users/",
                Some(scim),
                scim_err(404, None, None),
            ),
            (
                "GET",
                "/scim/v2/Users/a/b",
                Some(scim),
                scim_err(404, None, None),
            ),
            // No namespace: a retry finds none either, so no `Retry-After`.
            (
                "GET",
                "/scim/v2/Users/a%2Fb",
                Some(scim),
                scim_err(503, None, None),
            ),
            (
                "GET",
                "/scim/v2/Users/%FF",
                Some(scim),
                scim_err(503, None, None),
            ),
            (
                "GET",
                "/scim/v2/Schemas/urn%3Aietf%3Aparams%3Ascim%3Aschemas%3Acore%3A2.0%3AUser",
                Some(scim),
                scim_err(404, None, None),
            ),
            (
                "PUT",
                "/scim/v2/Users",
                Some(scim),
                scim_err(405, Some("invalidSyntax"), None),
            ),
            (
                "POST",
                "/scim/v2/Users/u1",
                Some(scim),
                scim_err(405, Some("invalidSyntax"), None),
            ),
            (
                "PUT",
                "/scim/v2/Users/u1",
                Some(scim),
                scim_err(415, Some("invalidSyntax"), None),
            ),
        ] {
            assert_eq!(
                send(method, path, token, None).await,
                want,
                "{method} {path}"
            );
        }

        assert_eq!(
            send(
                "DELETE",
                "/scim/v2/Users/u1",
                Some(scim),
                Some(("if-match", "ž"))
            )
            .await,
            scim_err(412, Some("invalidVers"), None)
        );
        // `HEAD` must not match `GET`-only routes.
        assert_eq!(
            send("HEAD", "/admin/status", Some(op), None).await,
            (
                405,
                Some("application/json".into()),
                None,
                None,
                Some("GET".into()),
                Value::Null,
            )
        );
        assert_eq!(
            send("HEAD", "/scim/v2/ServiceProviderConfig", Some(scim), None).await,
            (
                404,
                Some("application/scim+json".into()),
                None,
                None,
                None,
                Value::Null,
            )
        );

        // Discovery `GET` routes succeed with `application/scim+json`.
        let (status, ct, ..) = send(
            "GET",
            "/scim/v2/Schemas/urn:ietf:params:scim:schemas:core:2.0:User",
            Some(scim),
            None,
        )
        .await;
        assert_eq!(
            (status, ct.as_deref()),
            (200, Some("application/scim+json"))
        );

        // Bounds check measures full request path (before nest prefix stripping) and headers.
        let long_header = "x".repeat(257);
        assert_eq!(
            send(
                "GET",
                "/admin/status",
                Some(op),
                Some(("if-match", long_header.as_str())),
            )
            .await,
            api(400, "invalid_argument", None, None, None)
        );
        assert_eq!(
            send(
                "GET",
                &format!("/admin/{}", "a".repeat(4089)),
                Some(op),
                None
            )
            .await,
            api(404, "not_found", None, None, None)
        );
        assert_eq!(
            send(
                "GET",
                &format!("/admin/{}", "a".repeat(4090)),
                Some(op),
                None
            )
            .await,
            api(400, "invalid_argument", None, None, None)
        );
        assert_eq!(
            send(
                "GET",
                &format!("/scim/v2/{}", "a".repeat(4088)),
                Some(scim),
                None,
            )
            .await,
            scim_err(400, Some("invalidSyntax"), None)
        );

        // A process that is not the committer refuses a change without
        // `Retry-After`: a retry meets it again.
        let mut config = state.config.clone();
        config.writer.serve.committer = false;
        let other = Arc::new(AdminState {
            config,
            operator: token_tag(op).unwrap(),
            scim: Some(token_tag(scim).unwrap()),
            capacity: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
            scim_changes: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
            write: None,
            keys: PublishedKeys::default(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other_addr = listener.local_addr().unwrap();
        let other_stop = stop.clone();
        let other_server = tokio::spawn(async move {
            axum::serve(listener, router(other))
                .with_graceful_shutdown(other_stop.cancelled_owned())
                .await
        });
        let refused = client
            .delete(format!("http://{other_addr}/scim/v2/Users/u1"))
            .bearer_auth(scim)
            .header(header::IF_MATCH, "1")
            .send()
            .await
            .unwrap();
        assert_eq!(
            (
                refused.status().as_u16(),
                refused.headers().get(header::RETRY_AFTER)
            ),
            (503, None)
        );

        // Exhausted admin capacity: `/admin/*` answers `503 busy` and SCIM reads a
        // SCIM 503 error, both with `Retry-After: 1`.
        let _full = state
            .capacity
            .clone()
            .acquire_many_owned(ADMIN_CAPACITY)
            .await
            .unwrap();
        assert_eq!(
            send("GET", "/admin/status", Some(op), None).await,
            api(503, "busy", None, Some("1"), None)
        );
        let mut busy = scim_err(503, None, None);
        busy.3 = Some("1".into());
        assert_eq!(send("GET", "/scim/v2/Users", Some(scim), None).await, busy);

        stop.cancel();
        server.await.unwrap().unwrap();
        other_server.await.unwrap().unwrap();
    }
}
