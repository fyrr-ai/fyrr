//! Bounded HTTP resource boundary; MCP messages and sessions belong to rmcp.
use crate::auth::bearer;
use crate::error::*;
use crate::listener::{IO_TIMEOUT, MAX_HEADER_BYTES, MAX_HEADERS};
use crate::metrics::ToolOutcome;
use crate::serve::RequestAccess;
use axum::{
    Router,
    extract::{Request, State},
    http::{Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use fyrr_core::config::{
    ApiKeyRole, Config, McpFormat, ProcessEnvironment, is_namespace_name, is_namespace_prefix,
};
use fyrr_core::mcp::{ErrorCode, Refused};
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::never::NeverSessionManager,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::{Mutex, Semaphore};

/// Largest accepted HTTP request body, checked before and while reading it.
const MAX_REQUEST_BYTES: usize = 1024 * 1024;
const MAX_CONTROLS_IN_FLIGHT: usize = 8;
const RATE_WINDOW: Duration = Duration::from_secs(60);
const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(301);
/// The caller went away before its answer; no standard status says so.
const CLIENT_CLOSED_REQUEST: StatusCode = match StatusCode::from_u16(499) {
    Ok(status) => status,
    Err(_) => unreachable!(),
};

const CHATGPT_PATH: &str = "/mcp/chatgpt";
const METADATA: &str = "/.well-known/oauth-protected-resource";

/// One handle per resource. Cloning it shares admission, the scheduler,
/// caches and limits. Only the public URL, audience and wire format differ.
#[derive(Clone)]
struct HttpState {
    audit: Option<audit::Sender>,
    admission: Arc<admission::Admission>,
    service: crate::serve::McpService,
    namespaces: Arc<Namespaces>,
    config: Arc<Config>,
    public: reqwest::Url,
    /// Absent when only API keys authenticate callers.
    auth: Option<crate::auth::Authenticator>,
    controls: Arc<Semaphore>,
    control_limits: Arc<Mutex<ControlLimits>>,
    limits: Arc<Mutex<Windows<String, u32>>>,
    refresh: Arc<Mutex<Option<Instant>>>,
}
impl HttpState {
    fn http(&self) -> &fyrr_core::config::HttpConfig {
        let Some(http) = &self.config.reader.http else {
            unreachable!("HTTP state is created only with HTTP configuration");
        };
        http
    }
    fn oidc(&self) -> Option<&fyrr_core::config::OidcConfig> {
        self.config.identity.oidc.as_ref()
    }
}

/// The body of every error answer: `{"error": code}`.
fn error_body(code: &str) -> axum::Json<fyrr_core::http_api::ErrorBody> {
    axum::Json(fyrr_core::http_api::ErrorBody {
        error: code.to_owned(),
        member: None,
    })
}
/// The answer to refused arguments: `400 invalid_argument`, and the member
/// that failed when it is named.
fn refused(refused: &Refused) -> Response {
    let body = fyrr_core::http_api::ErrorBody {
        error: InvalidArgument.as_str().to_owned(),
        member: refused
            .member
            .as_ref()
            .map(|member| member.as_str().to_owned()),
    };
    (StatusCode::BAD_REQUEST, axum::Json(body)).into_response()
}
fn error(status: StatusCode, code: ReaderError) -> Response {
    let outcome = match code {
        Unauthorized | Forbidden | HostMismatch => ToolOutcome::Refused,
        _ => ToolOutcome::error(code.mcp_code()),
    };
    retry_after((status, axum::Extension(outcome), error_body(code.as_str())).into_response())
}
/// Names a delay on every 429 (the rate window; a refresh names its own) and 503 (a short pause).
fn retry_after(mut response: Response) -> Response {
    let seconds = match response.status() {
        StatusCode::TOO_MANY_REQUESTS => RATE_WINDOW.as_secs(),
        StatusCode::SERVICE_UNAVAILABLE => 1,
        _ => return response,
    };
    response
        .headers_mut()
        .insert(header::RETRY_AFTER, seconds.into());
    response
}
/// The roles of the routes that list namespaces and report one: their answers
/// are not filtered by row permissions.
const LIST_ROLES: &[ApiKeyRole] = &[ApiKeyRole::Admin, ApiKeyRole::List];

/// The reader's `/v1/` routes, method and path: the ones `schemas/openapi.json`
/// tags `reader`, which a test checks (#1086).
pub const V1_ROUTES: [(&str, &str); 7] = [
    ("POST", "/v1/namespaces/{namespace}/query"),
    ("POST", "/v1/namespaces/{namespace}/fetch"),
    ("POST", "/v1/namespaces/{namespace}/aggregate"),
    ("POST", "/v1/namespaces/{namespace}/recall"),
    ("POST", "/v1/namespaces/{namespace}/prewarm"),
    ("GET", "/v1/namespaces/{namespace}"),
    ("GET", "/v1/namespaces"),
];

/// A JSON route: what it runs, the roles an API key needs one of for it and how
/// its body is read. `POST /v1/namespaces/{namespace}/query`, `.../fetch`,
/// `.../aggregate` and `.../prewarm` need `read`, `.../recall` needs `admin`
/// and `read`, `GET` and `HEAD /v1/namespaces/{namespace}` and
/// `/v1/namespaces` need `admin` or `list`. `/mcp` needs `read` as well. A key
/// without a role of a route gets 403 `forbidden`; `/readyz` and
/// `/admin/refresh` take no API key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JsonRoute {
    /// `GET /v1/namespaces`.
    List,
    /// `GET /v1/namespaces/{namespace}`.
    Report,
    /// `POST .../query`: the `search` tool with the query members.
    Search,
    Fetch,
    Aggregate,
    Prewarm,
    Recall,
}
impl JsonRoute {
    /// The route of `request` and the namespace its path names.
    fn of(request: &Request) -> Option<(Self, Option<String>)> {
        let path = request.uri().path();
        // axum answers HEAD from the GET route: it needs the same admission.
        let read = matches!(*request.method(), Method::GET | Method::HEAD);
        if path == "/v1/namespaces" {
            return read.then_some((Self::List, None));
        }
        let path = path.strip_prefix("/v1/namespaces/")?;
        if read {
            return (!path.contains('/')).then(|| (Self::Report, Some(path.to_owned())));
        }
        if request.method() != Method::POST {
            return None;
        }
        let (namespace, route) = path.split_once('/')?;
        let route = match route {
            "query" => Self::Search,
            "fetch" => Self::Fetch,
            "aggregate" => Self::Aggregate,
            "prewarm" => Self::Prewarm,
            "recall" => Self::Recall,
            _ => return None,
        };
        Some((route, Some(namespace.to_owned())))
    }
    /// The route's label in the metrics.
    fn label(self) -> &'static str {
        match self {
            Self::List => "list",
            Self::Report => "report",
            Self::Search => "search",
            Self::Fetch => "fetch",
            Self::Aggregate => "aggregate",
            Self::Prewarm => "prewarm",
            Self::Recall => "recall",
        }
    }
    /// The roles an API key needs one of.
    fn roles(self) -> &'static [ApiKeyRole] {
        match self {
            Self::List | Self::Report => LIST_ROLES,
            Self::Search | Self::Fetch | Self::Aggregate | Self::Prewarm => &[ApiKeyRole::Read],
            Self::Recall => &[ApiKeyRole::Admin],
        }
    }
    /// Roles it needs one of as well: `recall` reads rows, so it needs `read`.
    fn also(self) -> &'static [ApiKeyRole] {
        match self {
            Self::Recall => &[ApiKeyRole::Read],
            _ => &[],
        }
    }
    /// Whether the caller acts as a principal whose reader tokens filter the
    /// rows: every route but the listing and the report, which read none.
    fn principal(self) -> bool {
        !matches!(self, Self::List | Self::Report)
    }
    /// The call its body makes, `None` for a route without one. The body is
    /// read once into the route's request type; one that repeats a member, at
    /// any depth, is refused. A body that asks for `consistency: "strong"`
    /// marks `parts` with [`StrongRead`].
    fn call(
        self,
        bytes: &[u8],
        parts: &mut axum::http::request::Parts,
    ) -> Option<Result<crate::serve::ToolCall, Refused>> {
        use crate::serve::ToolCall;
        use fyrr_core::http_api::{
            AggregateRequest, Consistency, FetchRequest, QueryRequest, RecallRequest,
        };
        let mut read = |consistency: Option<Consistency>| {
            if consistency == Some(Consistency::Strong) {
                parts.extensions.insert(StrongRead);
            }
        };
        let call = match self {
            Self::List | Self::Prewarm => return None,
            Self::Report => return Some(Ok(ToolCall::Report)),
            Self::Search => fyrr_core::mcp::decode_bytes::<QueryRequest>(bytes).map(|request| {
                read(request.consistency);
                ToolCall::Search(Box::new(request))
            }),
            Self::Fetch => fyrr_core::mcp::decode_bytes::<FetchRequest>(bytes).map(|request| {
                read(request.consistency);
                ToolCall::Fetch(request.fetch)
            }),
            Self::Aggregate => {
                fyrr_core::mcp::decode_bytes::<AggregateRequest>(bytes).map(|request| {
                    read(request.consistency);
                    ToolCall::Aggregate(Box::new(request.aggregate))
                })
            }
            Self::Recall => fyrr_core::mcp::decode_bytes::<RecallRequest>(bytes).map(|request| {
                read(request.consistency);
                ToolCall::Recall(Box::new(request.recall))
            }),
        };
        Some(call.and_then(ToolCall::validated))
    }
}

/// Set on a JSON call that asked for `consistency: "strong"`.
#[derive(Clone)]
struct StrongRead;

/// What a request asks of its caller: the roles its route accepts, one of which
/// the caller needs, and, for a route that names one, the namespace.
struct Needs<'a> {
    roles: &'static [ApiKeyRole],
    /// Roles the caller needs one of as well: a route that reads rows needs
    /// `read`, whose readers the published identity binds a key to.
    also: &'static [ApiKeyRole],
    /// Whether the caller acts as a principal of the identity artifact, whose
    /// reader tokens filter the rows it reads. A key with no `read` role has
    /// none, and the route that takes it reads no rows.
    principal: bool,
    /// Whether the route does not wait for the open of its namespace.
    prewarm: bool,
    namespace: Option<&'a str>,
}
impl Needs<'_> {
    /// The namespace the caller acts in: the one the route names, else the
    /// configured one. An API key is hashed in it, as that identity binds it.
    fn acting_in<'s>(&'s self, state: &'s HttpState) -> &'s str {
        self.namespace
            .unwrap_or(state.config.namespace.name.as_str())
    }
}
/// The route of a request for the metrics: a fixed word, never the namespace.
fn route_label(request: &Request) -> &'static str {
    match request.uri().path() {
        "/mcp" | CHATGPT_PATH => "mcp",
        "/readyz" => "readyz",
        "/admin/refresh" => "refresh",
        path if path.starts_with("/.well-known/") => "metadata",
        _ => JsonRoute::of(request).map_or("other", |(route, _)| route.label()),
    }
}

/// A JSON route identifies the tool even before authentication. MCP identifies
/// it only once we have read a tools/call, never from the route alone.
struct ToolMetric {
    tool: Option<&'static str>,
    queries: usize,
    outcome: ToolOutcome,
}

impl ToolMetric {
    fn new(name: &str) -> Self {
        Self {
            tool: crate::metrics::TOOLS.into_iter().find(|&tool| tool == name),
            queries: 1,
            outcome: ToolOutcome::Refused,
        }
    }

    fn record(mut self, response: &Response) {
        let Some(tool) = self.tool.take() else { return };
        let outcome = response
            .extensions()
            .get::<ToolOutcome>()
            .copied()
            .unwrap_or(self.outcome);
        outcome.record(tool, self.queries);
    }
}

impl Drop for ToolMetric {
    fn drop(&mut self) {
        // A disconnect drops the request future before record can disarm it.
        if let Some(tool) = self.tool {
            ToolOutcome::Failed.record(tool, self.queries);
        }
    }
}

async fn boundary(
    State(state): State<Arc<HttpState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let route = route_label(&request);
    let modern_mcp = request.uri().path() == state.public.path()
        && request
            .headers()
            .get("MCP-Protocol-Version")
            .is_some_and(|version| version == rmcp::model::ProtocolVersion::V_2026_07_28.as_str());
    let arrived = tokio::time::Instant::now();
    request.extensions_mut().insert(arrived);
    let mut metric = ToolMetric::new(route);
    let mut audit = state
        .audit
        .as_ref()
        .filter(|_| matches!(route, "search" | "fetch" | "mcp"))
        .map(|_| audit::Entry::default());
    let mut response = tokio::time::timeout(
        REQUEST_TIMEOUT,
        boundary_inner(&state, request, next, &mut metric, audit.as_mut()),
    )
    .await
    .unwrap_or_else(|_| error(StatusCode::GATEWAY_TIMEOUT, DeadlineExceeded));
    // MCP cacheScope binds a result to the caller. HTTP intermediaries
    // cannot see that field, so keep these responses out of their caches.
    if modern_mcp {
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-store"),
        );
    }
    if let Some(entry) = audit {
        entry.finish(&state, route, &metric, response.status(), arrived.elapsed());
    }
    metric.record(&response);
    crate::metrics::observe(
        &crate::metrics::HTTP_REQUESTS,
        &[("route", route), ("code", response.status().as_str())],
        arrived.elapsed(),
    );
    response
}
async fn boundary_inner(
    state: &HttpState,
    mut request: Request,
    next: Next,
    metric: &mut ToolMetric,
    mut audit: Option<&mut audit::Entry>,
) -> Response {
    let foreign_host = match screen(&request, state.public.authority()) {
        Ok(foreign_host) => foreign_host,
        Err((status, code)) => return error(status, code),
    };
    let (tool, namespace) = JsonRoute::of(&request).unzip();
    let namespace = namespace.flatten();
    let public = state.http().public_read
        && tool == Some(JsonRoute::Search)
        && !request.headers().contains_key(header::AUTHORIZATION);
    if state.http().public_read
        && (tool == Some(JsonRoute::List)
            || namespace
                .as_ref()
                .is_some_and(|name| name != &state.config.namespace.name))
    {
        return error(StatusCode::FORBIDDEN, Forbidden);
    }
    let mut needs = Needs {
        roles: tool.map_or(&[ApiKeyRole::Read][..], JsonRoute::roles),
        also: tool.map_or(&[][..], JsonRoute::also),
        principal: tool.is_none_or(JsonRoute::principal),
        prewarm: tool == Some(JsonRoute::Prewarm),
        namespace: namespace.as_deref(),
    };
    let body = request.uri().path() == state.public.path() || tool.is_some();
    // Refuse only what the headers and in-memory keys can settle. Admission
    // checks again after upload and bounds any refresh by the call's deadline.
    if body && !public {
        let token = bearer(request.headers());
        if let Err(Unauthorized) = credential(state, token, needs.acting_in(state), true).await {
            return authentication_failure(state, Unauthorized);
        }
    }
    if request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_REQUEST_BYTES as u64)
    {
        return error(StatusCode::PAYLOAD_TOO_LARGE, InvalidArgument);
    }
    if body {
        let call = match read_call(request, tool, state.service.mcp_format, metric).await {
            Ok(call) => call,
            Err(response) => return response,
        };
        let parsed = call
            .parts
            .extensions
            .get::<Result<crate::serve::ToolCall, Refused>>();
        if let Some(entry) = audit.as_deref_mut() {
            let name = needs.acting_in(state);
            entry.namespace = is_namespace_name(name).then(|| name.to_owned());
            if state.http().audit_queries
                && let Some(Ok(
                    crate::serve::ToolCall::Search(args)
                    | crate::serve::ToolCall::ChatgptSearch(args),
                )) = parsed
            {
                entry.queries = args
                    .search
                    .query
                    .iter()
                    .chain(args.search.queries.iter().flatten())
                    .chain(
                        args.members
                            .sub_queries
                            .iter()
                            .flatten()
                            .filter_map(|s| s.query.as_ref()),
                    )
                    .cloned()
                    .collect();
            }
        }
        if let Some(Ok(crate::serve::ToolCall::Search(args))) = parsed
            && args.members.diagnostics == Some(true)
        {
            needs.also = &[ApiKeyRole::Admin];
        }
        request = match if public && needs.also.is_empty() {
            admit_public(state, call).await
        } else {
            admit_call(state, call, &needs, audit.as_deref_mut()).await
        } {
            Ok(request) => request,
            Err(response) => {
                // A syntactically valid API key alone proves nothing. Only a
                // known bearer can reach a role or request limit refusal.
                if let Some(entry) = audit
                    && !matches!(
                        response.status(),
                        StatusCode::FORBIDDEN | StatusCode::TOO_MANY_REQUESTS
                    )
                {
                    entry.principal = None;
                }
                return response;
            }
        };
    }
    if foreign_host {
        return next.run(request).await.status().into_response();
    }
    accounted(request, next, metric, audit).await
}
/// Refuses a request on its headers alone: too many or too large, an `Origin`,
/// or a `Host` other than `expected` on any route but `/readyz`. Whether the
/// `Host` is foreign, which a probe of `/readyz` may be; else the status and
/// code of the refusal.
fn screen(request: &Request, expected: &str) -> Result<bool, (StatusCode, ReaderError)> {
    if request.headers().len() > MAX_HEADERS
        || request
            .headers()
            .iter()
            .map(|(k, v)| k.as_str().len() + v.as_bytes().len())
            .sum::<usize>()
            > MAX_HEADER_BYTES
    {
        return Err((StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE, InvalidArgument));
    }
    if request.headers().contains_key(header::ORIGIN) {
        return Err((StatusCode::FORBIDDEN, InvalidArgument));
    }
    let foreign_host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        != Some(expected);
    // Probes reach /readyz under other Host names; they get only the status.
    let probe = request.uri().path() == "/readyz";
    if foreign_host && !probe {
        crate::telemetry::emit(format_args!("http refused code={}", HostMismatch));
        return Err((StatusCode::FORBIDDEN, HostMismatch));
    }
    Ok(foreign_host)
}
/// An MCP or JSON request whose body has been read.
struct Call {
    parts: axum::http::request::Parts,
    bytes: axum::body::Bytes,
    /// The MCP message; none for a JSON route.
    message: Option<rmcp::model::ClientJsonRpcMessage>,
    /// The MCP message names one of its own members twice: no valid request.
    invalid: bool,
    arrived: tokio::time::Instant,
    /// The deadline of its tool call, or the default one, from its arrival.
    deadline: tokio::time::Instant,
}
/// Reads the body of `request` for the JSON route `tool`, or the MCP route
/// without one, and puts the tool call it parses into its extensions. 413 for
/// a body over `MAX_REQUEST_BYTES` and 408 for one slower than `IO_TIMEOUT` or
/// a deadline already past.
#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
async fn read_call(
    request: Request,
    tool: Option<JsonRoute>,
    format: fyrr_core::config::McpFormat,
    metric: &mut ToolMetric,
) -> Result<Call, Response> {
    let (mut parts, body) = request.into_parts();
    let bytes =
        match tokio::time::timeout(IO_TIMEOUT, axum::body::to_bytes(body, MAX_REQUEST_BYTES)).await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(_)) => {
                return Err(error(StatusCode::PAYLOAD_TOO_LARGE, InvalidArgument));
            }
            Err(_) => {
                return Err(error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded));
            }
        };
    let (message, parsed, bytes, invalid, ms) = if let Some(route) = tool {
        let parsed = route.call(&bytes, &mut parts);
        let ms = deadline_ms(&parsed);
        (None, parsed, bytes, false, ms)
    } else {
        let read = mcp_call(&bytes, format);
        let bytes = read.forward.map_or(bytes, Into::into);
        (
            read.message,
            read.parsed,
            bytes,
            read.invalid,
            read.deadline_ms,
        )
    };
    if let Some(rmcp::model::ClientJsonRpcMessage::Request(rpc)) = &message {
        use rmcp::model::ClientRequest;
        let name = match &rpc.request {
            ClientRequest::CallToolRequest(call) => Some(call.params.name.as_ref()),
            // rmcp keeps a call with non-object arguments as a custom request.
            ClientRequest::CustomRequest(call) if call.method == "tools/call" => call
                .params
                .as_ref()
                .and_then(|params| params["name"].as_str()),
            _ => None,
        };
        if let Some(name) = name {
            *metric = ToolMetric::new(name);
        }
    }
    if let Some(parsed) = parsed {
        if let Ok(crate::serve::ToolCall::Search(args)) = &parsed {
            metric.queries = args
                .search
                .queries
                .as_ref()
                .map(Vec::len)
                .or_else(|| args.members.sub_queries.as_ref().map(Vec::len))
                .unwrap_or(1);
        }
        parts.extensions.insert(parsed);
    }
    let Some(&arrived) = parts.extensions.get::<tokio::time::Instant>() else {
        unreachable!("the HTTP boundary records arrival before reading the body");
    };
    let deadline = arrived + Duration::from_millis(u64::from(ms));
    if tokio::time::Instant::now() >= deadline {
        return Err(error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded));
    }
    Ok(Call {
        parts,
        bytes,
        message,
        invalid,
        arrived,
        deadline,
    })
}
#[cfg(test)]
thread_local! {
    /// The full parses of a request body on this thread.
    static PARSES: std::cell::Cell<u32> = const { std::cell::Cell::new(0) };
}
/// `parsed`, the result of a full parse of a request body in [`mcp_call`],
/// which tests count.
fn full_parse<T>(parsed: T) -> T {
    #[cfg(test)]
    PARSES.with(|n| n.set(n.get() + 1));
    parsed
}
/// The deadline that the tool call `parsed` asks for, or the default one.
fn deadline_ms(parsed: &Option<Result<crate::serve::ToolCall, Refused>>) -> u32 {
    parsed
        .as_ref()
        .and_then(|result| result.as_ref().ok())
        .map_or(
            fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS,
            crate::serve::ToolCall::deadline_ms,
        )
}
/// What [`mcp_call`] reads of a body.
struct McpRead {
    /// The MCP message, which the boundary reads a cancellation from.
    message: Option<rmcp::model::ClientJsonRpcMessage>,
    /// The tool call of the message, or its refusal.
    parsed: Option<Result<crate::serve::ToolCall, Refused>>,
    /// The bytes to forward to rmcp in place of the body, if any.
    forward: Option<Vec<u8>>,
    /// The message names one of its own members twice: the reader answers
    /// it as no valid request.
    invalid: bool,
    /// The deadline its call asks for, from its arrival.
    deadline_ms: u32,
}
/// The MCP message of a body, the tool call it makes, and what to forward to
/// rmcp. The body is read once, into the tree that refuses a repeated or
/// reserved member; the arguments of a call are moved out of it and the
/// message is read from the rest. Only a body that tree refuses is read
/// again: as before, for everything decided before authentication, and to be
/// answered after it. rmcp keeps the last of repeated members, and a tool
/// call that repeats one inside its params, at any depth, is refused as JSON
/// routes are.
fn mcp_call(bytes: &[u8], format: fyrr_core::config::McpFormat) -> McpRead {
    use fyrr_core::mcp::NotUnique;
    use rmcp::model::{
        CallToolRequest, CallToolRequestParams, ClientJsonRpcMessage, ClientRequest,
    };
    let mut tree = match full_parse(fyrr_core::mcp::unique(bytes)) {
        Ok(tree) => tree,
        Err(fault) => {
            let envelope = full_parse(Envelope::read(bytes));
            // Until authentication a refused body is read as before: its
            // message, for the slot of a cancellation, and its call, for the
            // deadline.
            let (message, before) = as_before(bytes, format);
            let deadline_ms = deadline_ms(&before);
            // A member of the message itself named twice, known or not, is
            // answered after authentication.
            if envelope.as_ref().is_some_and(|envelope| envelope.repeated) {
                return McpRead {
                    message,
                    parsed: before,
                    forward: None,
                    invalid: true,
                    deadline_ms,
                };
            }
            // A repeat inside the params of a call, whatever rmcp would make
            // of the params, which may be another method or no message: rmcp
            // is handed the call without its params, and `call_tool` answers
            // it with the refusal put next to it.
            let id = envelope.and_then(|envelope| envelope.tool_call_id());
            if let (NotUnique::Repeat, Some(id)) = (fault, id) {
                let call = ClientJsonRpcMessage::request(
                    ClientRequest::CallToolRequest(CallToolRequest::new(
                        CallToolRequestParams::new(""),
                    )),
                    id,
                );
                return McpRead {
                    forward: serde_json::to_vec(&call).ok(),
                    message,
                    parsed: Some(Err(Refused::default())),
                    invalid: false,
                    deadline_ms,
                };
            }
            // Any other message, or no JSON: rmcp answers.
            return McpRead {
                message,
                parsed: before.map(|_| Err(Refused::default())),
                forward: None,
                invalid: false,
                deadline_ms,
            };
        }
    };
    // Arguments that are no object stay, for rmcp to refuse the message.
    // Remove rather than null out `/params/arguments`: rmcp rejects an explicit
    // `"arguments": null`.
    let arguments = tree
        .pointer_mut("/params")
        .and_then(serde_json::Value::as_object_mut)
        .and_then(|params| {
            params
                .get("arguments")
                .is_some_and(serde_json::Value::is_object)
                .then(|| params.remove("arguments"))
                .flatten()
        });
    let message = serde_json::from_value::<ClientJsonRpcMessage>(tree).ok();
    let parsed = match &message {
        Some(ClientJsonRpcMessage::Request(rpc)) => match &rpc.request {
            ClientRequest::CallToolRequest(call) => Some(crate::serve::ToolCall::parse_in(
                format,
                &call.params.name,
                arguments.unwrap_or_else(|| serde_json::Value::Object(Default::default())),
            )),
            _ => None,
        },
        _ => None,
    };
    McpRead {
        deadline_ms: deadline_ms(&parsed),
        message,
        parsed,
        forward: None,
        invalid: false,
    }
}
/// The MCP message of `bytes` as rmcp reads it, which keeps the last of
/// repeated members, and the tool call it makes: the reading of a body before
/// a repeated member was refused.
fn as_before(
    bytes: &[u8],
    format: fyrr_core::config::McpFormat,
) -> (
    Option<rmcp::model::ClientJsonRpcMessage>,
    Option<Result<crate::serve::ToolCall, Refused>>,
) {
    use rmcp::model::{ClientJsonRpcMessage, ClientRequest};
    let message = full_parse(serde_json::from_slice::<ClientJsonRpcMessage>(bytes).ok());
    let parsed = match &message {
        Some(ClientJsonRpcMessage::Request(rpc)) => match &rpc.request {
            ClientRequest::CallToolRequest(call) => Some(crate::serve::ToolCall::parse_in(
                format,
                &call.params.name,
                serde_json::Value::Object(call.params.arguments.clone().unwrap_or_default()),
            )),
            _ => None,
        },
        _ => None,
    };
    (message, parsed)
}
/// The members of a JSON-RPC message as their JSON text; its params are not
/// read.
struct Envelope<'a> {
    members: std::collections::BTreeMap<String, &'a serde_json::value::RawValue>,
    /// A member is named twice, or as [`fyrr_core::mcp::RAW_VALUE`].
    repeated: bool,
}
impl<'a> Envelope<'a> {
    /// The members of the JSON object `bytes`.
    fn read(bytes: &'a [u8]) -> Option<Self> {
        serde_json::from_slice(bytes).ok()
    }
    /// The id of a `tools/call` request, which has params and neither a
    /// result nor an error. The id is a JSON string or integer, read from its
    /// text as it is: any other is none.
    fn tool_call_id(&self) -> Option<rmcp::model::RequestId> {
        use rmcp::model::NumberOrString;
        let member = |name: &str| self.members.get(name).map(|raw| raw.get());
        let text = |name: &str| serde_json::from_str::<String>(member(name)?).ok();
        let request = text("jsonrpc")? == "2.0"
            && text("method")? == "tools/call"
            && member("params").is_some()
            && member("result").is_none()
            && member("error").is_none();
        let id = member("id").filter(|_| request)?;
        if id.starts_with('"') {
            serde_json::from_str::<String>(id)
                .ok()
                .map(|id| NumberOrString::String(id.into()))
        } else {
            id.parse().ok().map(NumberOrString::Number)
        }
    }
}
impl<'de> serde::Deserialize<'de> for Envelope<'de> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = Envelope<'de>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON-RPC message")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Envelope<'de>, A::Error> {
                let mut envelope = Envelope {
                    members: std::collections::BTreeMap::new(),
                    repeated: false,
                };
                while let Some(key) = map.next_key::<String>()? {
                    if key == fyrr_core::mcp::RAW_VALUE || envelope.members.contains_key(&key) {
                        envelope.repeated = true;
                        map.next_value::<serde::de::IgnoredAny>()?;
                    } else {
                        envelope.members.insert(key, map.next_value()?);
                    }
                }
                Ok(envelope)
            }
        }
        deserializer.deserialize_map(Visitor)
    }
}
/// The answer to an MCP message that is no valid request: 400 and the
/// JSON-RPC error `-32600`, with the `"id": null` of a request whose id
/// cannot be read.
fn invalid_request() -> Response {
    let error = rmcp::ErrorData::invalid_request("a member of the message is named twice", None);
    let body = serde_json::json!({"jsonrpc": "2.0", "id": null, "error": error});
    (StatusCode::BAD_REQUEST, axum::Json(body)).into_response()
}
/// The cancellation that `message` is, if it is one.
fn cancellation_of(
    message: &Option<rmcp::model::ClientJsonRpcMessage>,
) -> Option<&rmcp::model::CancelledNotification> {
    match message {
        Some(rmcp::model::ClientJsonRpcMessage::Notification(notification)) => {
            match &notification.notification {
                rmcp::model::ClientNotification::CancelledNotification(cancel) => Some(cancel),
                _ => None,
            }
        }
        _ => None,
    }
}
/// Runs `request` and holds the claims of its answer until its body is gone.
async fn accounted(
    mut request: Request,
    next: Next,
    metric: &mut ToolMetric,
    audit: Option<&mut audit::Entry>,
) -> Response {
    let claims = Arc::new(crate::serve::ResponseClaims::new(audit.is_some()));
    request.extensions_mut().insert(claims.clone());
    let (parts, body) = next.run(request).await.into_parts();
    metric.outcome = *crate::sync::lock(&claims.outcome);
    if let (Some(entry), Some(docs)) = (audit, &claims.documents) {
        entry.documents = std::mem::take(&mut *crate::sync::lock(docs));
    }
    Response::from_parts(
        parts,
        axum::body::Body::new(AccountedBody {
            body,
            _claims: claims,
        }),
    )
}
/// Only the configured query route can install this access marker.
#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
async fn admit_public(state: &HttpState, call: Call) -> Result<Request, Response> {
    timeout_at(call.deadline, spend(state, None))
        .await?
        .map_err(|code| refusal(state, false, code))?;
    let mut request = Request::from_parts(call.parts, axum::body::Body::empty());
    request.extensions_mut().insert(RequestAccess::Public);
    Ok(request)
}

/// Return the request to forward, or `Err` with a refusal or cancellation
/// response. A cancellation takes a control slot before authentication.
/// Refuse invalid envelopes after admitting the caller and before acting
/// on the message.
#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
async fn admit_call(
    state: &HttpState,
    call: Call,
    needs: &Needs<'_>,
    audit: Option<&mut audit::Entry>,
) -> Result<Request, Response> {
    let deadline = call.deadline;
    let token = bearer(&call.parts.headers);
    let cancellation = if let Some(cancel) = cancellation_of(&call.message) {
        let permit = state
            .controls
            .clone()
            .try_acquire_owned()
            .map_err(|_| error(StatusCode::SERVICE_UNAVAILABLE, Busy))?;
        let fingerprint = Sha256::digest(token.unwrap_or_default().as_bytes()).into();
        let mut limits = timeout_at(deadline, state.control_limits.lock()).await?;
        if !limits.before_auth(fingerprint) {
            return Err(error(
                StatusCode::TOO_MANY_REQUESTS,
                limits::rate_limited("control"),
            ));
        }
        Some((cancel, fingerprint, permit))
    } else {
        None
    };
    let mut subject = authenticate(state, token, needs.acting_in(state), deadline).await?;
    if let Some(entry) = audit {
        entry.principal = Some(subject.api_key_hash().unwrap_or(&subject.key).to_owned());
    }
    let api_key = subject.api_key.is_some();
    let refuse = |code| refusal(state, api_key, code);
    let strong = call.parts.extensions.get::<StrongRead>().is_some();
    let (named, opened) = open_named(
        state,
        &subject,
        needs,
        strong,
        call.arrived,
        deadline,
        refuse,
    )
    .await?;
    let (config, admission): (_, &admission::Admission) = match &named {
        Some(Named::Served(served)) => (&*served.config, &served.admission),
        Some(Named::Opening(opening)) => (&opening.config, &opening.admission),
        None => (&*state.config, &state.admission),
    };
    // The lookup of an API key precedes everything else, a cancellation included.
    let admit = || async {
        timeout_at(deadline, async {
            // Every role of the route holds as the request is admitted, not
            // only as the namespace was opened.
            if !needs.also.is_empty() {
                admission
                    .grant(&subject, needs.roles, needs.also, &config.namespace.name)
                    .await?;
            }
            admission
                .authorize(config, &subject, needs.roles, needs.also)
                .await
        })
        .await?
        .map_err(refuse)
    };
    // Authenticated control traffic has its own concurrency bound and never
    // spends a user's or group's request allowance. IDs remain subject-scoped.
    if cancellation.is_some() {
        if subject.api_key.is_some() {
            admit().await?;
        }
    } else if needs.principal {
        let (principal, groups, identity, read, admitted) = admit().await?;
        subject.identity = Some(identity);
        subject.admitted = Some(admitted);
        subject.read_storage = opened || read;
        // Named routes already spent their reader and subject allowances.
        let mcp = named.is_none().then_some(&subject);
        count_principal(state, deadline, mcp, principal, groups).await?;
    }
    if let Some(key) = subject.api_key.as_mut() {
        let check = crate::auth::ApiKeyGrantCheck::new(
            admission.api_keys(),
            key.hash.clone(),
            needs.roles,
            needs.also,
            config.namespace.name.clone(),
        )
        .map_err(refuse)?;
        // A namespace report includes totals for every source.
        if !needs.principal && needs.namespace.is_some() && check.sources.is_some() {
            return Err(refuse(Forbidden));
        }
        key.grant = Some(check);
    }
    if call.invalid {
        return Err(invalid_request());
    }
    if let Some((cancel, fingerprint, _permit)) = cancellation {
        return Err(control(state, cancel, fingerprint, &subject.key, deadline).await);
    }
    let mut request = Request::from_parts(call.parts, axum::body::Body::from(call.bytes));
    request.extensions_mut().insert(subject);
    if let Some(named) = named {
        request.extensions_mut().insert(named);
    }
    Ok(request)
}
/// The caller that `token` authenticates in `namespace`: an API key on a reader
/// whose configuration declares API keys, an OIDC token otherwise.
#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
async fn authenticate(
    state: &HttpState,
    token: Option<&str>,
    namespace: &str,
    deadline: tokio::time::Instant,
) -> Result<crate::auth::AuthenticatedSubject, Response> {
    let authenticated = timeout_at(deadline, credential(state, token, namespace, false)).await?;
    authenticated.map_err(|code| authentication_failure(state, code))
}
/// The caller that `token` authenticates in `namespace`, or the code of its
/// refusal. `early`, before the body is read: an API key that the young copy
/// of the published keys does not hold is `Unauthorized` as admission finds it
/// later, and signing keys are never fetched.
async fn credential(
    state: &HttpState,
    token: Option<&str>,
    namespace: &str,
    early: bool,
) -> Result<crate::auth::AuthenticatedSubject, ReaderError> {
    match (token, &state.auth) {
        // Only a reader whose own configuration declares API keys takes
        // this path; any other reader treats the bearer as an OIDC token.
        (Some(token), _)
            if !state.config.identity.api_keys.is_empty()
                && token.starts_with(fyrr_core::config::API_KEY_PREFIX) =>
        {
            let subject = crate::auth::api_key(&state.config, namespace, token)?;
            let unknown = |keys: Arc<fyrr_core::identity::ApiKeysArtifact>| {
                subject
                    .api_key_hash()
                    .is_some_and(|hash| keys.grant(hash).is_none())
            };
            if early
                && state
                    .admission
                    .api_keys()
                    .held_in_memory()
                    .is_some_and(unknown)
            {
                return Err(Unauthorized);
            }
            Ok(subject)
        }
        (Some(token), Some(auth)) if early => auth.authenticate_cached(token).await,
        (Some(token), Some(auth)) => auth.authenticate(token).await,
        _ => Err(Unauthorized),
    }
}
/// The answer to an authenticated caller that admission refuses with `code`;
/// `api_key` when the caller presented one.
fn refusal(state: &HttpState, api_key: bool, code: ReaderError) -> Response {
    match code {
        Unauthorized => authentication_failure(state, code),
        Forbidden => error(StatusCode::FORBIDDEN, Forbidden),
        InvalidArgument => error(StatusCode::NOT_FOUND, InvalidArgument),
        RateLimited => error(StatusCode::TOO_MANY_REQUESTS, RateLimited),
        Busy => error(StatusCode::SERVICE_UNAVAILABLE, Busy),
        // To an API key only: its refusal is 401 in a namespace that does not
        // exist and 503 while storage is unreadable, under any name. An OIDC
        // user is refused alike for every name, so the code must not tell that
        // storage was read for the configured one.
        StorageUnavailable if api_key => error(StatusCode::SERVICE_UNAVAILABLE, StorageUnavailable),
        _ => error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable),
    }
}
/// The namespace the route names, admitted and open (or, for a prewarm, what
/// admits callers to it), and whether opening it read storage; none for a
/// route that names none, which only the published keys admit when it reads
/// no rows.
///
/// A route that names a namespace reads nothing of it, and opens none, before
/// what the deployment holds has admitted the caller: the role and prefix of
/// an API key in the published keys, and the caller's request counted. OIDC
/// users read the configured namespace only: no identity of another is
/// consulted for them. Whatever then keeps a caller out of a namespace,
/// including that it does not exist or has no content, is answered as a
/// caller its identity does not bind.
#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
async fn open_named(
    state: &HttpState,
    subject: &crate::auth::AuthenticatedSubject,
    needs: &Needs<'_>,
    strong: bool,
    arrived: tokio::time::Instant,
    deadline: tokio::time::Instant,
    refuse: impl Fn(ReaderError) -> Response + Copy,
) -> Result<(Option<Named>, bool), Response> {
    let Some(name) = needs.namespace else {
        debug_assert!(!strong, "strong reads always name a namespace");
        // The listing names no namespace and reads no rows: the published keys
        // alone admit it, and the handler filters its names by the key's prefix.
        if !needs.principal {
            timeout_at(deadline, async {
                state.admission.scope(subject, needs.roles).await?;
                spend(state, Some(subject)).await
            })
            .await?
            .map_err(refuse)?;
        }
        return Ok((None, false));
    };
    let (named, opened) = timeout_at(deadline, async {
        state
            .admission
            .grant(subject, needs.roles, needs.also, name)
            .await?;
        spend(state, Some(subject)).await?;
        if strong && subject.api_key.is_some() {
            state
                .admission
                .verify_strong_api_key(subject, needs.roles, needs.also, name, arrived)
                .await?;
        }
        let unbound = if subject.api_key.is_some() {
            Unauthorized
        } else {
            AuthorizationUnavailable
        };
        if !is_namespace_name(name) {
            return Err(InvalidArgument);
        }
        if subject.api_key.is_none() && name != state.config.namespace.name {
            return Err(unbound);
        }
        // What opening it does is answered apart from admission: when
        // its storage is unavailable, so is the namespace.
        let named = if needs.prewarm {
            let named = state.namespaces.named(name).await;
            named.map(|named| named.map(|named| (named, false)))
        } else {
            let served = state.namespaces.get(name).await;
            served.map(|found| found.map(|(served, read)| (Named::Served(served), read)))
        };
        Ok(named.and_then(|named| named.ok_or(unbound)))
    })
    .await?
    .map_err(refuse)?
    .map_err(|code| match code {
        StorageUnavailable | StorageConfigurationInvalid | NamespaceUnavailable => {
            error(StatusCode::SERVICE_UNAVAILABLE, StorageUnavailable)
        }
        _ => refuse(code),
    })?;
    Ok((Some(named), opened))
}
/// An authenticated cancellation gets 429 at its rate limit, 503 if the
/// reader cannot track another subject, or 202 once handled.
async fn control(
    state: &HttpState,
    cancel: &rmcp::model::CancelledNotification,
    fingerprint: [u8; 32],
    key: &str,
    deadline: tokio::time::Instant,
) -> Response {
    let mut limits = match timeout_at(deadline, state.control_limits.lock()).await {
        Ok(limits) => limits,
        Err(response) => return response,
    };
    if let Err(code) = limits.authenticated(fingerprint, key) {
        return refusal(state, false, code);
    }
    if let Some(id) = &cancel.params.request_id {
        state.service.cancel(key, id);
    }
    StatusCode::ACCEPTED.into_response()
}

/// 401 for an unauthenticated caller and 503 when authentication cannot be
/// decided. The challenge points at the OIDC resource metadata only when an
/// authorization server exists.
fn authentication_failure(state: &HttpState, code: ReaderError) -> Response {
    let mut response = error(
        if code == Unauthorized {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::SERVICE_UNAVAILABLE
        },
        code,
    );
    let challenge = match state.oidc() {
        Some(oidc) => format!(
            "Bearer resource_metadata=\"{}://{}{METADATA}{}\", \
                scope=\"{}\"",
            state.public.scheme(),
            state.public.authority(),
            state.public.path(),
            oidc.advertised_scope.as_ref().unwrap_or(&oidc.scope)
        ),
        None => "Bearer".to_owned(),
    };
    if let Ok(value) = challenge.parse() {
        response
            .headers_mut()
            .insert(header::WWW_AUTHENTICATE, value);
    }
    response
}

struct AccountedBody {
    body: axum::body::Body,
    _claims: Arc<crate::serve::ResponseClaims>,
}
struct AccountedBytes {
    bytes: axum::body::Bytes,
    _claims: Arc<crate::serve::ResponseClaims>,
}
impl AsRef<[u8]> for AccountedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
impl hyper::body::Body for AccountedBody {
    type Data = axum::body::Bytes;
    type Error = axum::Error;
    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let claims = self._claims.clone();
        std::pin::Pin::new(&mut self.body)
            .poll_frame(cx)
            .map(|frame| {
                frame.map(|frame| {
                    frame.map(|frame| {
                        frame.map_data(|bytes| {
                            axum::body::Bytes::from_owner(AccountedBytes {
                                bytes,
                                _claims: claims,
                            })
                        })
                    })
                })
            })
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

async fn metadata(State(state): State<Arc<HttpState>>) -> axum::Json<serde_json::Value> {
    let Some(oidc) = state.oidc() else {
        unreachable!("the metadata routes are registered only with an OIDC configuration");
    };
    let resource = if state.public.path() == CHATGPT_PATH {
        state.public.as_str()
    } else {
        &state.http().public_url
    };
    let mut metadata = json!({"resource":resource,
            "authorization_servers":[oidc.authorization_server.as_ref().unwrap_or(&oidc.issuer)],
            "scopes_supported":[oidc.advertised_scope.as_ref().unwrap_or(&oidc.scope)],
            "bearer_methods_supported":["header"]});
    // Not a registered name. Clients ignore it, and a setup tool can read it.
    if let Some(id) = &state.http().oauth_client_id {
        metadata["fyrr_oauth_client_id"] = json!(id);
    }
    axum::Json(metadata)
}
async fn readiness(State(state): State<Arc<HttpState>>) -> Response {
    if let Some(auth) = &state.auth {
        if !auth.ready().await {
            return error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable);
        }
    } else if !state.config.identity.api_keys.is_empty() && !state.admission.holds_api_keys() {
        return error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable);
    }
    // The head the version checks hold: a probe reads no storage. It is gone
    // once a check failed or the head is two check intervals old.
    let Some(head) = state.admission.held_head().await else {
        return error(StatusCode::SERVICE_UNAVAILABLE, PublicationUnavailable);
    };
    // The identity the version check read, also with no read of storage.
    if head.namespace != state.config.namespace.name
        || !state
            .admission
            .held_identity(&state.config, &head.identity)
            .await
            .is_some_and(|identity| fyrr_storage::directory_published(&state.config, &identity))
    {
        return error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable);
    }
    let serde_json::Value::Object(mut readiness) = state.service.publication().await else {
        unreachable!("serving readiness is an object");
    };
    // Not ready from a failed version check until a later one succeeds.
    if state.service.check_failed().await {
        readiness.insert("ready".into(), false.into());
    }
    readiness.retain(|key, _| {
        matches!(
            key.as_str(),
            "ready" | "publication_id" | "state" | "warm_ready"
        )
    });
    let status = if readiness["ready"] == true {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    retry_after((status, axum::Json(serde_json::Value::Object(readiness))).into_response())
}
/// Runs the parsed call the boundary authenticated through the scheduler that
/// serves MCP and answers its output as plain JSON.
async fn tool_json(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let mut extensions = request.into_parts().0.extensions;
    let (Some(arrived), Some(parsed), Some(claims)) = (
        extensions.remove::<tokio::time::Instant>(),
        extensions.remove::<Result<crate::serve::ToolCall, Refused>>(),
        extensions.remove::<Arc<crate::serve::ResponseClaims>>(),
    ) else {
        unreachable!("the HTTP boundary parses, admits and accounts a JSON call before routing it");
    };
    let (_served, service, access) =
        if let Some(RequestAccess::Public) = extensions.remove::<RequestAccess>() {
            (None, state.service.clone(), RequestAccess::Public)
        } else if let (Some(Named::Served(served)), Some(subject)) = (
            extensions.remove::<Named>(),
            extensions.remove::<crate::auth::AuthenticatedSubject>(),
        ) {
            let service = served.service.clone();
            (Some(served), service, RequestAccess::Authenticated(subject))
        } else {
            return authentication_failure(&state, Unauthorized);
        };
    let call = match parsed {
        Ok(call) => call,
        Err(refusal) => return refused(&refusal),
    };
    let strong = extensions.get::<StrongRead>().is_some();
    let tool = call.name();
    let code = match service
        .call_json(call, access, arrived, claims, strong)
        .await
    {
        Ok(bytes) => return ([(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
        Err(code @ (NamespaceHasNoVectors | MeRequiresLinkedAccount)) => {
            return error(StatusCode::BAD_REQUEST, code);
        }
        Err(code) => {
            code.log_if_renamed(tool);
            code.mcp_code()
        }
    };
    let status = match code {
        ErrorCode::InvalidArgument | ErrorCode::ScanLimitExceeded => StatusCode::BAD_REQUEST,
        ErrorCode::EmbeddingProviderRefused => StatusCode::FAILED_DEPENDENCY,
        ErrorCode::StaleCursor => StatusCode::CONFLICT,
        ErrorCode::DeadlineExceeded => StatusCode::REQUEST_TIMEOUT,
        ErrorCode::RateLimited => StatusCode::TOO_MANY_REQUESTS,
        ErrorCode::Cancelled => CLIENT_CLOSED_REQUEST,
        ErrorCode::AuthorizationUnavailable
        | ErrorCode::StorageUnavailable
        | ErrorCode::IncompatibleIndex
        | ErrorCode::Busy => StatusCode::SERVICE_UNAVAILABLE,
    };
    retry_after(
        (
            status,
            axum::Extension(ToolOutcome::error(code)),
            error_body(code.as_str()),
        )
            .into_response(),
    )
}
/// `POST /v1/namespaces/{namespace}/prewarm`: opens and warms the namespace in
/// the background, for the caller the boundary has admitted. It takes no
/// arguments: no body, or an empty object.
async fn prewarm(State(state): State<Arc<HttpState>>, mut request: Request) -> Response {
    let extensions = request.extensions_mut();
    let (Some(named), Some(subject)) = (
        extensions.remove::<Named>(),
        extensions.remove::<crate::auth::AuthenticatedSubject>(),
    ) else {
        unreachable!("the HTTP boundary admits a prewarm before routing it");
    };
    let Ok(body) = axum::body::to_bytes(request.into_body(), MAX_REQUEST_BYTES).await else {
        unreachable!("the HTTP boundary has read the body");
    };
    if !body.is_empty()
        && !serde_json::from_slice::<serde_json::Map<String, serde_json::Value>>(&body)
            .is_ok_and(|arguments| arguments.is_empty())
    {
        return error(StatusCode::BAD_REQUEST, InvalidArgument);
    }
    if subject.into_grant().verify().is_err() {
        return error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable);
    }
    let started = match named {
        Named::Served(served) => {
            let until = tokio::time::Instant::now() + prewarm_limit();
            served.service.prewarm(until)
        }
        Named::Opening(opening) => state.namespaces.prewarm(&opening),
    };
    match started {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(code) => error(StatusCode::SERVICE_UNAVAILABLE, code),
    }
}
/// Page size opts into backend order. A continuation repeats that size.
async fn list_namespaces(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Some(subject) = request
        .extensions()
        .get::<crate::auth::AuthenticatedSubject>()
    else {
        unreachable!("the HTTP boundary authenticates a listing before routing it");
    };
    let invalid = || error(StatusCode::BAD_REQUEST, InvalidArgument);
    let (mut prefix, mut size, mut cursor) = (None, None, None);
    if let Some(query) = request.uri().query() {
        for pair in query.split('&') {
            match pair.split_once('=') {
                Some(("prefix", value)) if prefix.is_none() && is_namespace_prefix(value) => {
                    prefix = Some(value);
                }
                Some(("page_size", value))
                    if size.is_none() && value.bytes().all(|b| b.is_ascii_digit()) =>
                {
                    let Ok(n @ 1..=1000) = value.parse::<u16>() else {
                        return invalid();
                    };
                    size = Some(n);
                }
                Some(("cursor", value))
                    if cursor.is_none()
                        && (1..=4096).contains(&value.len())
                        && value
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b)) =>
                {
                    cursor = Some(value);
                }
                _ => return invalid(),
            }
        }
    }
    if cursor.is_some() && size.is_none() {
        return invalid();
    }
    match state
        .admission
        .namespaces(&state.config, subject, prefix, size, cursor)
        .await
    {
        Ok(page) => axum::Json(page).into_response(),
        Err(StaleCursor) => error(StatusCode::CONFLICT, StaleCursor),
        Err(TooManyNamespaces) => error(StatusCode::BAD_REQUEST, TooManyNamespaces),
        Err(StorageUnavailable) => error(StatusCode::SERVICE_UNAVAILABLE, StorageUnavailable),
        // A key removed since the boundary admitted it.
        Err(_) => error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable),
    }
}
async fn refresh(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Some(credential) = &state.http().operator_credential else {
        unreachable!("the refresh route is registered only with an operator credential");
    };
    let Ok(expected) = credential.resolve(&ProcessEnvironment) else {
        return error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable);
    };
    if !bearer(request.headers()).is_some_and(|value| {
        constant_time_eq::constant_time_eq(value.as_bytes(), expected.expose().as_bytes())
    }) {
        return error(StatusCode::UNAUTHORIZED, Unauthorized);
    }
    match tokio::time::timeout(
        IO_TIMEOUT,
        axum::body::to_bytes(request.into_body(), MAX_REQUEST_BYTES),
    )
    .await
    {
        Ok(Ok(_)) => {}
        Ok(Err(_)) => return error(StatusCode::PAYLOAD_TOO_LARGE, InvalidArgument),
        Err(_) => return error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded),
    }
    let mut refresh = state.refresh.lock().await;
    if refresh.is_some_and(|t| t.elapsed() < MIN_REFRESH_INTERVAL) {
        let mut response = error(
            StatusCode::TOO_MANY_REQUESTS,
            limits::rate_limited("refresh"),
        );
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, MIN_REFRESH_INTERVAL.as_secs().into());
        return response;
    }
    *refresh = Some(Instant::now());
    // The namespace is refreshed even when the published keys could not be
    // read, and either failure is the answer: a 200 says both are current.
    let keys = if state.config.identity.api_keys.is_empty() {
        Ok(())
    } else {
        state.admission.refresh_api_keys().await
    };
    match (state.service.refresh().await, keys) {
        (Ok(p), Ok(())) => axum::Json(p).into_response(),
        (Err(code), _) | (Ok(_), Err(code)) => error(StatusCode::SERVICE_UNAVAILABLE, code),
    }
}
/// The listener and the SIGTERM stream of a reader that waited for its
/// namespace's first content publication ([`serve_once_published`]).
pub(crate) type Waited = (tokio::net::TcpListener, tokio::signal::unix::Signal);

/// `reader serve` over HTTP for a namespace that has no content publication
/// yet (#926). Until it has one, the listener answers every request `503
/// publication_unavailable`, `/readyz` included, and the namespace is opened
/// again at each version check, or at once on SIGHUP; then the reader serves on
/// the same listener. The metrics listener is bound only then. SIGTERM ends
/// the wait, and any other failure to open ends the process, as at a start
/// with a publication.
pub(crate) async fn serve_once_published(config: &fyrr_core::config::Config) -> Result<()> {
    let h = config.reader.http.as_ref().ok_or(ConfigurationInvalid)?;
    let listener = tokio::net::TcpListener::bind(&h.listen)
        .await
        .map_err(|_| TransportUnavailable)?;
    // One stream for the whole process: a SIGTERM while the reader starts
    // stops it once it serves.
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .map_err(|_| TransportUnavailable)?;
    let mut hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
        .map_err(|_| TransportUnavailable)?;
    crate::telemetry::emit(format_args!(
        "telemetry namespace=waiting reason=publication_unavailable"
    ));
    let interval = config.reader.version_check_interval.as_duration();
    let stop = tokio_util::sync::CancellationToken::new();
    let opened = {
        let router = Router::new()
            .fallback(|| async { error(StatusCode::SERVICE_UNAVAILABLE, PublicationUnavailable) });
        let waiting = crate::listener::serve_from(
            "reader",
            |cx| listener.poll_accept(cx).map_ok(|(socket, _)| socket),
            router,
            stop.clone(),
        );
        tokio::pin!(waiting);
        // The listener ends only once `stop` is cancelled.
        let mut ended = false;
        let opened = loop {
            // SIGHUP opens at once, as it forces a version check once serving.
            let open = async {
                tokio::select! {
                    () = tokio::time::sleep(interval) => {}
                    _ = hangup.recv() => {}
                }
                crate::search::PreparedReader::open(config).await
            };
            tokio::select! {
                () = &mut waiting => {
                    ended = true;
                    break Err(TransportUnavailable);
                }
                _ = terminate.recv() => break Ok(None),
                opened = open => match opened {
                    Ok(reader) => break Ok(Some(reader)),
                    Err(PublicationUnavailable) => {}
                    Err(code) => break Err(code),
                },
            }
        };
        stop.cancel();
        if !ended {
            (&mut waiting).await;
        }
        opened
    };
    match opened? {
        Some(reader) => serve(reader, Some((listener, terminate))).await,
        None => Ok(()),
    }
}

pub(crate) async fn serve(
    reader: crate::search::PreparedReader,
    waited: Option<Waited>,
) -> Result<()> {
    let config = reader.namespace.config.clone();
    let h = config.reader.http.as_ref().ok_or(ConfigurationInvalid)?;
    let public: reqwest::Url = h.public_url.parse().map_err(|_| ConfigurationInvalid)?;
    let auth = config
        .identity
        .oidc
        .is_some()
        .then(|| crate::auth::Authenticator::new(&config))
        .transpose()?;
    let (listener, terminate) = match waited {
        Some((listener, terminate)) => (listener, Some(terminate)),
        None => (
            tokio::net::TcpListener::bind(&h.listen)
                .await
                .map_err(|_| TransportUnavailable)?,
            None,
        ),
    };
    let metrics = match &h.metrics_listen {
        Some(address) => {
            crate::metrics::init_tool_calls();
            Some(
                crate::metrics::listen(address, crate::metrics::router())
                    .await
                    .map_err(|_| TransportUnavailable)?,
            )
        }
        None => None,
    };
    crate::metrics::set(&crate::metrics::OPEN_NAMESPACES, &[], 1);
    let api_keys_wake = Arc::new(tokio::sync::Notify::new());
    let api_keys = crate::head_cache::HeadCache::for_file(&config, fyrr_storage::API_KEYS_FILE)
        .with_stale_wake(api_keys_wake.clone());
    let admission = Served::admission_of(&reader, api_keys.clone());
    let budget = reader.namespace.budget.clone();
    // Only a reader that declares API keys takes bearers for them, so only it
    // reads the published ones: at start, on SIGHUP, on coalesced thaw
    // wakeups, and at each version check. Until they are read, API-key
    // requests are refused and OIDC ones are not, so the first read ends
    // before the reader answers any request, and the background loop starts
    // before `start_guarded` so slow warm-up cannot age out the initial copy.
    let api_keys_refresh = if !config.identity.api_keys.is_empty() {
        let interval = config
            .reader
            .version_check_interval
            .as_duration()
            .min(Duration::from_secs(30));
        let hangup = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())
            .map_err(|_| TransportUnavailable)?;
        // A copy is as old as the start of its read, so the next read is due
        // an interval after this one started, however long it took.
        let started = tokio::time::Instant::now();
        let last_attempt = (started, fyrr_core::clock::now());
        let _ = admission.refresh_api_keys().await;
        Some(tokio::spawn(run_api_keys_refresh(
            admission.clone(),
            interval,
            started,
            last_attempt,
            api_keys_wake,
            hangup,
            MIN_REFRESH_INTERVAL,
        )))
    } else {
        None
    };
    // The namespaces of this reader ask here for room in the mirror.
    let (asks, mut wants) = tokio::sync::mpsc::unbounded_channel();
    let configured_reply: Arc<crate::serve::RoomReply> = Arc::default();
    let room = crate::serve::Room {
        name: config.namespace.name.clone(),
        asks: asks.clone(),
        reply: configured_reply.clone(),
    };
    let service = match crate::serve::start_guarded(reader, (), false, true, Some(room)).await {
        Ok(service) => service,
        Err(err) => {
            if let Some(task) = api_keys_refresh {
                task.abort();
            }
            return Err(err);
        }
    };
    let namespaces = Arc::new(Namespaces::new(
        config.clone(),
        budget,
        api_keys,
        Arc::new(Served {
            config: config.clone(),
            admission: admission.clone(),
            service: service.clone(),
            room_reply: Some(configured_reply),
        }),
        asks,
    ));
    // A namespace that has no room left in the mirror takes the room of the
    // least recently used other one that serves nothing, and warms again.
    // With no such namespace it reads from storage, as before. This ends with
    // the namespaces that ask.
    let held = Arc::downgrade(&namespaces);
    tokio::spawn(async move {
        while let Some((requester, reply)) = wants.recv().await {
            let Some(namespaces) = held.upgrade() else {
                break;
            };
            namespaces.make_room(&requester, &reply).await;
        }
    });
    let state = Arc::new(HttpState {
        audit: h.audit_log.clone().map(audit::start),
        admission,
        service: service.clone(),
        namespaces,
        config: config.clone(),
        public: public.clone(),
        auth,
        controls: Arc::new(Semaphore::new(MAX_CONTROLS_IN_FLIGHT)),
        control_limits: Arc::new(Mutex::new(ControlLimits {
            subjects: Windows::default(),
            tokens: Windows::default(),
            attempts: (Instant::now(), 0),
        })),
        limits: Arc::new(Mutex::new(Windows::default())),
        refresh: Arc::new(Mutex::new(None)),
    });

    let mut transport = StreamableHttpServerConfig::default().enforce_origin_validation();
    transport.max_request_body_bytes = MAX_REQUEST_BYTES;
    transport.legacy_session_mode = false;
    transport.json_response = true;
    transport.allowed_hosts = vec![public.authority().to_owned()];
    let dedicated = config.reader.mcp_format == McpFormat::Chatgpt;
    let mut chatgpt_url = public.clone();
    chatgpt_url.set_path(CHATGPT_PATH);
    // Never give a token for the existing resource a second audience.
    let serve_chatgpt_path = !dedicated
        && state
            .oidc()
            .is_none_or(|oidc| oidc.audience != chatgpt_url.as_str());
    let mut router = Router::new().route("/readyz", get(readiness));
    if h.connect_page {
        let page = connect::page(
            &public,
            config.identity.oidc.is_some(),
            h.oauth_client_id.as_deref(),
            dedicated,
            serve_chatgpt_path,
        );
        router = router.route("/", get(page));
    }
    // Without an authorization server there is no metadata to advertise: the
    // routes are absent (404), which clients read as "no OAuth here".
    if config.identity.oidc.is_some() {
        router = router.route(METADATA, get(metadata));
    }
    for (method, path) in V1_ROUTES {
        let route = match (method, path) {
            ("GET", "/v1/namespaces") => get(list_namespaces),
            ("POST", "/v1/namespaces/{namespace}/prewarm") => post(prewarm),
            ("GET", _) => get(tool_json),
            ("POST", _) => post(tool_json),
            _ => unreachable!("{method} {path}: no handler"),
        };
        router = router.route(path, route);
    }
    if h.operator_credential.is_some() {
        router = router.route("/admin/refresh", post(refresh));
    }
    let mount = |mut routes: Router<Arc<HttpState>>, state: Arc<HttpState>| {
        let path = state.public.path();
        let service = state.service.clone();
        let mcp = StreamableHttpService::new(
            move || Ok(service.clone()),
            Arc::new(NeverSessionManager::default()),
            transport.clone(),
        );
        if state.auth.is_some() {
            routes = routes.route(&format!("{METADATA}{path}"), get(metadata));
        }
        routes
            .route_service(path, mcp)
            .layer(middleware::from_fn_with_state(state.clone(), boundary))
            .with_state(state)
    };
    let mut router = mount(router, state.clone());
    if serve_chatgpt_path {
        let mut chatgpt = (*state).clone();
        chatgpt.public = chatgpt_url;
        chatgpt.service.mcp_format = McpFormat::Chatgpt;
        chatgpt.auth = chatgpt.auth.map(|auth| auth.for_resource(&chatgpt.public));
        router = router.merge(mount(Router::new(), Arc::new(chatgpt)));
    }
    accept(
        listener,
        router,
        metrics,
        api_keys_refresh,
        &service,
        terminate,
    )
    .await
}

/// Whether `(monotonic, wall)` is still within `window` on both clocks: a
/// host freeze advances the wall clock while the monotonic clock stands still,
/// and a backward wall-clock jump also ends the window.
fn within_both_clocks(
    at: (tokio::time::Instant, chrono::DateTime<chrono::Utc>),
    window: Duration,
) -> bool {
    let wall = fyrr_core::clock::now().signed_duration_since(at.1);
    at.0.elapsed() < window && wall.to_std().is_ok_and(|age| age < window)
}

/// Background refresh loop for `api-keys.json`: refreshes on every periodic
/// tick, immediately on `SIGHUP`, and on coalesced stale/wall-clock-thaw
/// wakeups (rate-limited by `wake_cooldown` across both clocks).
async fn run_api_keys_refresh(
    admission: Arc<admission::Admission>,
    interval: Duration,
    started: tokio::time::Instant,
    mut last_attempt: (tokio::time::Instant, chrono::DateTime<chrono::Utc>),
    wake: Arc<tokio::sync::Notify>,
    mut hangup: tokio::signal::unix::Signal,
    wake_cooldown: Duration,
) {
    let mut tick = tokio::time::interval_at(started + interval, interval);
    // A read longer than an interval is followed by one read, not several.
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let reset_tick = tokio::select! {
            _ = tick.tick() => false,
            _ = hangup.recv() => true,
            () = wake.notified() => {
                if admission.has_fresh_api_keys() || within_both_clocks(last_attempt, wake_cooldown) {
                    continue;
                }
                true
            }
        };
        let attempt_started = tokio::time::Instant::now();
        last_attempt = (attempt_started, fyrr_core::clock::now());
        let _ = admission.refresh_api_keys().await;
        if reset_tick {
            let next = attempt_started + interval;
            if next > tokio::time::Instant::now() {
                tick.reset_at(next);
            } else {
                tick.reset();
            }
        }
    }
}

/// Serves `router` on `listener` until SIGTERM, or until the scheduler of the
/// configured namespace (`scheduler`) fails: then, as stdio does, the process
/// ends with an error after the drain, so that its supervisor restarts it. A
/// namespace opened by path has a scheduler of its own; a failed one answers
/// `503` for that namespace only.
pub(crate) async fn accept(
    listener: tokio::net::TcpListener,
    router: Router,
    metrics: Option<tokio::task::JoinHandle<()>>,
    api_keys_refresh: Option<tokio::task::JoinHandle<()>>,
    scheduler: &crate::serve::McpService,
    terminate: Option<tokio::signal::unix::Signal>,
) -> Result<()> {
    let mut terminate = match terminate {
        Some(terminate) => terminate,
        None => tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|_| TransportUnavailable)?,
    };
    // SIGTERM, or the failure of the configured scheduler, stops the listener
    // and metrics; the connections in flight drain while the API-key refresh
    // loop keeps held keys fresh and observes revocations until drain ends.
    let stop = tokio_util::sync::CancellationToken::new();
    let failed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let (stopping, ended, scheduler) = (stop.clone(), failed.clone(), scheduler.clone());
    tokio::spawn(async move {
        tokio::select! {
            _ = terminate.recv() => {},
            () = scheduler.closed() => {
                crate::telemetry::emit(format_args!("http reader_exit reason=scheduler_failed"));
                ended.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        stopping.cancel();
        if let Some(metrics) = metrics {
            metrics.abort();
        }
    });
    crate::listener::serve_with_limit(
        "reader",
        listener,
        router,
        stop,
        crate::listener::READER_MAX_CONNECTIONS,
    )
    .await;
    if let Some(api_keys_refresh) = api_keys_refresh {
        api_keys_refresh.abort();
        let _ = api_keys_refresh.await;
    }
    if failed.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(TransportUnavailable);
    }
    Ok(())
}

#[expect(clippy::result_large_err)] // Forward Axum's response without boxing it.
async fn timeout_at<T>(
    deadline: tokio::time::Instant,
    future: impl std::future::Future<Output = T>,
) -> Result<T, Response> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded))
}

/// The parse of a JSON route's body, and of an MCP tool's arguments, for the
/// fuzz targets in `fuzz/`. `route` is one of [`fuzz::CALLS`]; a refusal is
/// its error code.
#[cfg(fuzzing)]
pub mod fuzz {
    use super::*;

    /// The JSON routes with a body, then the MCP tools.
    pub const CALLS: [&str; 8] = [
        "query",
        "fetch",
        "aggregate",
        "recall",
        "search",
        "mcp_fetch",
        "list_filters",
        "mcp_aggregate",
    ];

    pub fn call(route: &str, bytes: &[u8]) -> Result<(), &'static str> {
        let (mut parts, ()) = axum::http::Request::new(()).into_parts();
        let route = match route {
            "query" => JsonRoute::Search,
            "fetch" => JsonRoute::Fetch,
            "aggregate" => JsonRoute::Aggregate,
            "recall" => JsonRoute::Recall,
            tool => {
                let name = tool.strip_prefix("mcp_").unwrap_or(tool);
                let arguments = serde_json::from_slice(bytes).map_err(|_| "not_json")?;
                return crate::serve::ToolCall::parse(name, arguments)
                    .map(drop)
                    .map_err(|_| InvalidArgument.as_str());
            }
        };
        match route.call(bytes, &mut parts) {
            None => Ok(()),
            Some(call) => call.map(drop).map_err(|_| InvalidArgument.as_str()),
        }
    }
}

#[cfg(test)]
mod response_memory_tests;

#[cfg(test)]
mod scheduler_tests;

#[cfg(test)]
mod place_tests;

#[cfg(test)]
mod route_tests;

mod windows;
use windows::Windows;

mod namespaces;
use namespaces::{Named, Namespaces, Served, prewarm_limit};
#[cfg(test)]
use namespaces::{Open, Slot, close_idle, place};

mod limits;
use limits::{ControlLimits, count_principal, spend};

mod admission;
mod audit;
mod connect;
