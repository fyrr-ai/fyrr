//! Authenticated bounded writer administration; HTTP diagnostics contain no request values.
use crate::scim::{Mutation, ScimError};
use crate::write_api::{ApiError, PublishedKeys, WriteApi};
use crate::{Result, WriterError};
use axum::{
    Json, Router,
    extract::{Request, State},
    http::{StatusCode, header},
    response::{IntoResponse, Response},
};
use fyrr_core::config::{
    ApiKeyRole, Config, DirectoryProvider, is_api_key_secret, is_namespace_name,
};
use fyrr_reader::storage::api_key_deployment_hash;
use ring::hmac;
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::sync::Semaphore;

struct AdminState {
    config: Config,
    operator: hmac::Tag,
    scim: Option<hmac::Tag>,
    capacity: Arc<Semaphore>,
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
/// The longest bearer token the writer's routes take, as the reader's: a longer
/// one is refused before it takes capacity or reads the published keys.
pub(crate) const MAX_BEARER_BYTES: usize = 16 * 1024;
/// Concurrent non-write administration and SCIM requests the listener holds at once.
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
/// [`failed`] on a SCIM route, the answer alone on any other. Only an
/// authenticated request gets here.
fn failed_on(path: &str, error: ScimError) -> Response {
    if path.starts_with("/scim/v2/") {
        failed(None, error)
    } else {
        self::error(error)
    }
}
/// The answer to a failed request.
fn error(error: ScimError) -> Response {
    let mut body = json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:Error"],"status":error.status.to_string(),"detail":"Request could not be applied"});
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
/// Admits an API key of the deployment with the `admin` role in this namespace.
/// The keys are read after each request arrived, as for the write API, so a key
/// withdrawn by `writer keys` is refused at the next request; an unreadable
/// set refuses every key.
async fn admin_key(
    keys: &PublishedKeys,
    config: &Config,
    secret: &str,
) -> std::result::Result<(), ApiError> {
    if !is_api_key_secret(secret) {
        return Err(ApiError::UNAUTHORIZED);
    }
    let keys = keys.read(config).await?;
    let grant = keys
        .grant(&api_key_deployment_hash(config, secret)?)
        .ok_or(ApiError::UNAUTHORIZED)?;
    if grant.allows(&[ApiKeyRole::Admin], Some(&config.namespace.name)) {
        Ok(())
    } else {
        Err(ApiError::FORBIDDEN)
    }
}

/// The configuration of the namespace a route names. A namespace written
/// through the API is named by its path, as for its documents; any other is
/// the one this process is configured for.
fn namespace_config(state: &AdminState, name: &str) -> std::result::Result<Config, ApiError> {
    if state.write.is_none() {
        return Ok(state.config.clone());
    }
    if !is_namespace_name(name) {
        return Err(ApiError::NOT_FOUND);
    }
    Ok(crate::write_api::named(&state.config, name))
}

/// Admits the request of a namespace route: an API key with the `admin` role
/// in `config`'s namespace, and the body, bounded. The permit is the request's
/// capacity, held until its work is done, and taken only for an admitted key.
async fn admitted(
    state: &AdminState,
    request: Request,
    config: &Config,
) -> std::result::Result<(tokio::sync::OwnedSemaphorePermit, axum::body::Bytes), ApiError> {
    let Some(secret) = fyrr_reader::bearer(request.headers(), MAX_BEARER_BYTES).map(str::to_owned)
    else {
        return Err(ApiError::UNAUTHORIZED);
    };
    admin_key(&state.keys, config, &secret).await?;
    let Ok(permit) = state.capacity.clone().try_acquire_owned() else {
        return Err(ApiError::BUSY);
    };
    match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        axum::body::to_bytes(request.into_body(), 4096),
    )
    .await
    {
        Ok(Ok(bytes)) => Ok((permit, bytes)),
        Ok(Err(_)) => Err(ApiError::BODY_TOO_LARGE),
        Err(_) => Err(ApiError::REQUEST_TIMEOUT),
    }
}

/// `DELETE /v1/namespaces/{namespace}`: deletes the namespace and its data. It
/// needs an API key with the `admin` role and the name repeated in the body.
async fn delete_namespace(
    state: Arc<AdminState>,
    request: Request,
    name: String,
) -> std::result::Result<Response, ApiError> {
    let config = namespace_config(&state, &name)?;
    let (permit, bytes) = admitted(&state, request, &config).await?;
    let body = fyrr_core::mcp::decode_bytes::<fyrr_core::http_api::DeleteNamespaceRequest>(&bytes)
        .map_err(|_| ApiError::BODY_INVALID)?;
    if name != config.namespace.name {
        return Err(ApiError::NOT_FOUND);
    }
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
    Ok((
        StatusCode::OK,
        Json(fyrr_core::http_api::DeleteNamespaceResponse { deleted: true }),
    )
        .into_response())
}

/// `PATCH /v1/namespaces/{namespace}` with `read_only`: freezes the namespace
/// or thaws it. It needs an API key with the `admin` role. It answers `503`
/// while the committer holds the namespace lease; the request is then repeated.
async fn patch_namespace(
    state: Arc<AdminState>,
    request: Request,
    name: String,
) -> std::result::Result<Response, ApiError> {
    let config = namespace_config(&state, &name)?;
    let (permit, bytes) = admitted(&state, request, &config).await?;
    let body = fyrr_core::mcp::decode_bytes::<fyrr_core::http_api::PatchNamespaceRequest>(&bytes)
        .map_err(|_| ApiError::BODY_INVALID)?;
    if name != config.namespace.name {
        return Err(ApiError::NOT_FOUND);
    }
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
    Ok((
        StatusCode::OK,
        Json(fyrr_core::http_api::PatchNamespaceResponse {
            namespace: name,
            read_only: body.read_only,
            changed,
        }),
    )
        .into_response())
}

async fn handle(State(state): State<Arc<AdminState>>, request: Request) -> Response {
    let mut response = handle_inner(state, request).await;
    // `listener::serve` enforces a 5 s HTTP/1 header read timeout that also
    // fires on idle keep-alive sockets; close after each response so pooled
    // clients never send a later non-idempotent POST onto a closed socket.
    response.headers_mut().insert(
        header::CONNECTION,
        header::HeaderValue::from_static("close"),
    );
    response
}

async fn handle_inner(state: Arc<AdminState>, request: Request) -> Response {
    let path = request.uri().path().to_owned();
    // `/v1/namespaces/{namespace}` only: `/documents` below it is the write API.
    if let Some(name) = path
        .strip_prefix("/v1/namespaces/")
        .filter(|name| !name.contains('/'))
    {
        let answer = match *request.method() {
            axum::http::Method::PATCH => patch_namespace(state, request, name.to_owned()).await,
            axum::http::Method::DELETE => delete_namespace(state, request, name.to_owned()).await,
            _ => Err(ApiError::METHOD_NOT_ALLOWED),
        };
        return answer.unwrap_or_else(ApiError::response);
    }
    if path.starts_with("/v1/") {
        // Its own authentication (an API key with the `write` role) and its own capacity.
        return match &state.write {
            Some(api) => crate::write_api::handle(api, &state.config, request).await,
            None => ApiError::NOT_FOUND.response(),
        };
    }
    let expected = if path.starts_with("/scim/v2/") {
        state.scim.as_ref()
    } else if path.starts_with("/admin/") {
        Some(&state.operator)
    } else {
        return error(ScimError::new(404, "notFound"));
    };
    let supplied = fyrr_reader::bearer(request.headers(), MAX_BEARER_BYTES);
    if !matches!((expected,supplied),(Some(tag),Some(value)) if hmac::verify(&token_key(),value.as_bytes(),tag.as_ref()).is_ok())
    {
        // Unauthenticated, it is no SCIM request: nothing is logged, so that
        // a caller without a token cannot fill the log.
        return error(ScimError::new(401, "unauthorized"));
    }
    let Ok(permit) = state.capacity.clone().try_acquire_owned() else {
        return failed_on(&path, ScimError::new(503, "temporarilyUnavailable"));
    };
    process_request(State(state), request, permit).await
}
async fn process_request(
    State(state): State<Arc<AdminState>>,
    request: Request,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Response {
    let path = request.uri().path().to_owned();
    let method = request.method().as_str().to_owned();
    let uri = request.uri().clone();
    let version = request
        .headers()
        .get(header::IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let idempotency = request
        .headers()
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    if path.len() > 4096
        || version.as_ref().is_some_and(|v| v.len() > 256)
        || idempotency.as_ref().is_some_and(|v| v.len() > 256)
    {
        return failed_on(&path, ScimError::new(400, "invalidSyntax"));
    }
    if method == "GET" && path == "/admin/status" {
        return match crate::envelopes::status(&state.config).await {
            Ok(v) => reply(200, v),
            Err(e) => error(e.into()),
        };
    }
    if method == "GET"
        && let Some(response) = discovery(&path)
    {
        return response;
    }
    let Some(tail) = path.strip_prefix("/scim/v2/") else {
        return error(ScimError::new(404, "notFound"));
    };
    let mut parts = tail.split('/');
    let users = match parts.next() {
        Some("Users") => true,
        Some("Groups") => false,
        _ => return failed(None, ScimError::new(404, "notFound")),
    };
    let resource = Some(if users { "users" } else { "groups" });
    let id = parts.next().map(str::to_owned);
    if parts.next().is_some() || id.as_ref().is_some_and(|s| s.is_empty() || s.len() > 256) {
        return failed(resource, ScimError::new(404, "notFound"));
    }
    if method == "GET" {
        return read_resources(&state.config, users, id, uri).await;
    }
    if !state.config.writer.serve.committer {
        return failed(resource, ScimError::new(503, "temporarilyUnavailable"));
    }
    if method == "POST" && id.is_some() || method != "POST" && id.is_none() {
        return failed(resource, ScimError::new(405, "invalidSyntax"));
    }
    if method != "POST" && version.is_none() {
        return failed(resource, ScimError::new(428, "preconditionRequired"));
    }
    if !matches!(method.as_str(), "POST" | "PUT" | "PATCH" | "DELETE") {
        return failed(resource, ScimError::new(405, "invalidSyntax"));
    }
    if method != "DELETE"
        && !request
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| {
                s.split(';').next().is_some_and(|v| {
                    matches!(v.trim(), "application/json" | "application/scim+json")
                })
            })
    {
        return failed(resource, ScimError::new(415, "invalidSyntax"));
    }
    let bytes = match tokio::time::timeout(
        std::time::Duration::from_secs(5),
        axum::body::to_bytes(request.into_body(), 1024 * 1024),
    )
    .await
    {
        Ok(Ok(b)) => b,
        Ok(Err(_)) => return failed(resource, ScimError::new(413, "tooLarge")),
        Err(_) => return failed(resource, ScimError::new(408, "invalidSyntax")),
    };
    let body = if method == "DELETE" {
        Value::Null
    } else {
        match serde_json::from_slice(&bytes) {
            Ok(v) => v,
            Err(_) => return failed(resource, ScimError::new(400, "invalidSyntax")),
        }
    };
    // Keep the lease lifecycle, and the request's capacity, alive even if the
    // client closes its connection.
    let config = state.config.clone();
    let result = tokio::spawn(async move {
        let _permit = permit;
        crate::scim::mutate(
            &config,
            Mutation {
                users,
                method,
                id,
                version,
                idempotency,
                body,
            },
        )
        .await
    })
    .await;
    match result {
        Ok(Ok((status, body))) => reply(status, body),
        Ok(Err(e)) => failed(resource, e),
        Err(_) => failed(resource, ScimError::new(503, "temporarilyUnavailable")),
    }
}

pub(crate) async fn start(
    config: &Config,
    stop: tokio_util::sync::CancellationToken,
    writes: tokio::sync::mpsc::UnboundedSender<crate::commit::Write>,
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
        .then(|| WriteApi::new(writes, config.writer.envelope_max_bytes().as_u64()));
    let state = Arc::new(AdminState {
        config: config.clone(),
        operator,
        scim,
        capacity: Arc::new(Semaphore::new(ADMIN_CAPACITY as usize)),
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
    let router = Router::new().fallback(handle).with_state(state.clone());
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
    // Detached mutations (`delete_namespace`, `patch_namespace`, `scim::mutate`)
    // hold `state.capacity` permits after their client disconnects; wait for them
    // to finish and release their namespace leases, within the same deadline.
    let _ = tokio::time::timeout_at(
        stopped_at + drain_timeout,
        state.capacity.acquire_many(ADMIN_CAPACITY),
    )
    .await;
    if let Some(api) = &state.write {
        api.finish().await;
    }
}
use object_store::path::Path;

fn discovery(path: &str) -> Option<Response> {
    if path == "/scim/v2/ServiceProviderConfig" {
        return Some(reply(
            200,
            json!({"schemas":["urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"],"patch":{"supported":true},"bulk":{"supported":false,"maxOperations":0,"maxPayloadSize":0},"filter":{"supported":true,"maxResults":1000},"changePassword":{"supported":false},"sort":{"supported":false},"etag":{"supported":true},"authenticationSchemes":[{"type":"oauthbearertoken","name":"Provider bearer token","description":"Bearer secret over TLS","primary":true}]}),
        ));
    }
    if path == "/scim/v2/ResourceTypes" {
        return Some(reply(
            200,
            json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:ListResponse"],"totalResults":2,"startIndex":1,"itemsPerPage":2,"Resources":[{"id":"User","name":"User","endpoint":"/Users","schema":crate::scim::USER_SCHEMA,"schemaExtensions":[{"schema":crate::scim::IDENTITY_EXTENSION,"required":false}]},{"id":"Group","name":"Group","endpoint":"/Groups","schema":crate::scim::GROUP_SCHEMA}]}),
        ));
    }
    if path.starts_with("/scim/v2/Schemas") {
        let schemas = crate::scim::schemas();
        if path == "/scim/v2/Schemas" {
            return Some(reply(
                200,
                json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:ListResponse"],"totalResults":schemas.len(),"startIndex":1,"itemsPerPage":schemas.len(),"Resources":schemas}),
            ));
        }
        if let Some(id) = path.strip_prefix("/scim/v2/Schemas/") {
            return Some(
                schemas
                    .into_iter()
                    .find(|s| s["id"].as_str() == Some(id))
                    .map_or_else(
                        || failed(None, ScimError::new(404, "notFound")),
                        |s| reply(200, s),
                    ),
            );
        }
    }
    None
}
async fn read_resources(
    config: &Config,
    users: bool,
    id: Option<String>,
    uri: axum::http::Uri,
) -> Response {
    let resource = Some(if users { "users" } else { "groups" });
    if let Some(id) = id {
        return match crate::scim::resource(config, users, &id).await {
            Ok(Some(v)) => reply(200, crate::scim::response(&v, users)),
            Ok(None) => failed(resource, ScimError::new(404, "notFound")),
            Err(e) => failed(resource, e),
        };
    }
    let mut resources = match crate::scim::resources(config, users).await {
        Ok(v) => v,
        Err(e) => return failed(resource, e),
    };
    let mut start = 1usize;
    let mut count = 100usize;
    let Ok(query) = reqwest::Url::parse(&format!("http://localhost{uri}")) else {
        return failed(resource, ScimError::new(400, "invalidSyntax"));
    };
    for (key, value) in query.query_pairs() {
        match key.as_ref() {
            "startIndex" => match value.parse::<usize>() {
                Ok(v) if v > 0 => start = v,
                _ => return failed(resource, ScimError::new(400, "invalidValue")),
            },
            "count" => match value.parse::<usize>() {
                Ok(v) if v <= 1000 => count = v,
                _ => return failed(resource, ScimError::new(400, "tooMany")),
            },
            "filter" => {
                let Some((field, expected)) = value
                    .split_once(" eq \"")
                    .and_then(|(f, v)| v.strip_suffix('"').map(|v| (f, v)))
                else {
                    return failed(resource, ScimError::new(400, "invalidFilter"));
                };
                let field = match field.to_ascii_lowercase().as_str() {
                    "username" if users => "userName",
                    "displayname" => "displayName",
                    "id" => "id",
                    "externalid" => "externalId",
                    _ => return failed(resource, ScimError::new(400, "invalidFilter")),
                };
                resources.retain(|v| {
                    v[field]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case(expected))
                });
            }
            _ => return failed(resource, ScimError::new(400, "invalidValue")),
        }
    }
    // Filters read stored attributes, which `response` keeps; it adds `meta`.
    let total = resources.len();
    let page: Vec<_> = resources
        .iter()
        .skip(start - 1)
        .take(count)
        .map(|v| crate::scim::response(v, users))
        .collect();
    reply(
        200,
        json!({"schemas":["urn:ietf:params:scim:api:messages:2.0:ListResponse"],"totalResults":total,"startIndex":start,"itemsPerPage":page.len(),"Resources":page}),
    )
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
        start(config, tokio_util::sync::CancellationToken::new(), writes)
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

    /// Shutdown waits for detached mutations holding `state.capacity` permits,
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
                write: None,
                keys: PublishedKeys::default(),
            })
        };

        // Detached mutation finishes before the drain timeout: shutdown waits for it.
        // Also verify admin responses carry `Connection: close`.
        let state = make_state();
        let permit = state.capacity.clone().try_acquire_owned().unwrap();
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
}
