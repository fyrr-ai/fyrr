//! Bounded HTTP resource boundary; MCP messages and sessions belong to rmcp.
use crate::error::*;
use axum::{
    Router,
    extract::{Request, State},
    http::{Method, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use fyrr_core::config::{
    ApiKeyRole, Config, ProcessEnvironment, is_namespace_name, is_namespace_prefix,
};
use fyrr_core::mcp::ErrorCode;
use rmcp::transport::streamable_http_server::{
    StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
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
const MAX_HEADERS: usize = 64;
const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BEARER_BYTES: usize = 16 * 1024;
pub(crate) const MAX_CONNECTIONS: usize = 64;
/// Namespaces opened by request path besides the configured one. The least
/// recently used one is closed when another needs the place.
const MAX_OPEN_NAMESPACES: usize = 8;
const MAX_REQUESTS_IN_FLIGHT: usize = 64;
const MAX_CONTROLS_IN_FLIGHT: usize = 8;
const MAX_CONTROL_KEYS: usize = 1024;
const MAX_CONTROL_REQUESTS_PER_MINUTE: u32 = 30;
const MAX_CONTROL_ATTEMPTS_PER_SECOND: u32 = 32;
const MAX_TRACKED_RATE_KEYS: usize = 32768;
const RATE_WINDOW: Duration = Duration::from_secs(60);
const CONTROL_ATTEMPT_WINDOW: Duration = Duration::from_secs(1);
const IO_TIMEOUT: Duration = Duration::from_secs(5);
const MIN_REFRESH_INTERVAL: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(301);
/// The caller went away before its answer; no standard status says so.
const CLIENT_CLOSED_REQUEST: StatusCode = match StatusCode::from_u16(499) {
    Ok(status) => status,
    Err(_) => unreachable!(),
};

/// What every request shares, behind one `Arc`: a request copies none of it.
struct HttpState {
    admission: Arc<admission::Admission>,
    service: crate::serve::McpService,
    namespaces: Arc<Namespaces>,
    config: Arc<Config>,
    public: reqwest::Url,
    /// Absent when only API keys authenticate callers.
    auth: Option<crate::auth::Authenticator>,
    permits: Arc<Semaphore>,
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

/// A namespace this reader serves: its configuration, admission and scheduler.
struct Served {
    config: Arc<Config>,
    admission: Arc<admission::Admission>,
    service: crate::serve::McpService,
}
impl Served {
    /// The admission of `reader`; every namespace shares the deployment's API keys.
    fn admission_of(
        reader: &crate::search::PreparedReader,
        api_keys: crate::storage::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
    ) -> Arc<admission::Admission> {
        Arc::new(admission::Admission::new(
            reader.control_store.clone(),
            reader.control_root.clone(),
            reader.identity_cache.clone(),
            reader.head_cache.clone(),
            api_keys,
        ))
    }
}

/// What admits callers to a prewarm of a namespace that is not open yet.
struct Opening {
    config: Config,
    admission: admission::Admission,
    identities: crate::storage::ArtifactCache<fyrr_core::identity::IndexedIdentity>,
}

/// What a route that names a namespace acts on: the namespace, open, or what
/// admits a caller to a prewarm that is yet to open it.
#[derive(Clone)]
enum Named {
    Served(Arc<Served>),
    Opening(Arc<Opening>),
}

/// The namespaces a request path can name: the configured one, always, and
/// others opened on their first request. At most `MAX_OPEN_NAMESPACES` others
/// are open, each with an eighth of the reader's subject-cache budget, inside
/// the configured reader's memory envelope. A namespace that the envelope
/// cannot fund in full closes the least recently used idle one and opens
/// again. All of them keep their mirror in the directory of the configured
/// one, so together they stay inside `reader.mirror_max_bytes`.
struct Namespaces {
    /// The configuration the file holds, to which a namespace's name is added.
    process: Arc<Config>,
    budget: crate::generation::MemoryPool,
    api_keys: crate::storage::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
    configured: Arc<Served>,
    open: std::sync::Mutex<Open<Served>>,
    /// The namespaces that a prewarm waits for.
    opening: std::sync::Mutex<BTreeMap<String, Arc<Opening>>>,
    /// One per live namespace, held by its scheduler until it ends.
    slots: Arc<Semaphore>,
    /// Woken when a namespace has ended and returned what it held.
    closed: Arc<tokio::sync::Notify>,
    /// Where a namespace asks for room in the mirror.
    asks: tokio::sync::mpsc::UnboundedSender<(String, Arc<crate::serve::RoomReply>)>,
}
/// A place among the live namespaces. It goes with the scheduler of the
/// namespace, which has stopped by then.
struct Slot {
    closed: Arc<tokio::sync::Notify>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}
impl Drop for Slot {
    fn drop(&mut self) {
        // The scheduler's readers, and the memory they held, are gone by now.
        self.closed.notify_waiters();
    }
}
/// How long a prewarm may wait and keep a namespace awake.
fn prewarm_limit() -> Duration {
    #[cfg(feature = "test-store")]
    if let Some(limit) = crate::storage::test_store::preparation_limit() {
        return limit;
    }
    fyrr_core::limits::MAX_PREPARATION
}
/// Open namespaces, least recently used first. Each has one place that
/// concurrent requests share, so a namespace is opened once.
type Open<T> = VecDeque<(String, Arc<tokio::sync::OnceCell<Arc<T>>>)>;

/// Closes the least recently used namespace that nothing but `open` holds: not
/// one that is opening, failed to open or serves a request, and not `except`.
/// Its name, if there was one.
fn close_idle<T>(open: &mut Open<T>, except: Option<&str>) -> Option<String> {
    let idle = open.iter().position(|(name, cell)| {
        Some(name.as_str()) != except
            && Arc::strong_count(cell) == 1
            && cell
                .get()
                .is_some_and(|served| Arc::strong_count(served) == 1)
    })?;
    open.remove(idle).map(|(name, _)| name)
}

/// The place of `name` in `open`, made most recent. A name without one gets it
/// only with `create`, by dropping the places of failed opens or else closing
/// the least recently used namespace that nothing but `open` holds: not one
/// that is opening or serving a request. `Busy` when there is none.
fn place<T>(
    open: &mut Open<T>,
    name: &str,
    create: bool,
    capacity: usize,
) -> Result<Option<Arc<tokio::sync::OnceCell<Arc<T>>>>> {
    let held = open
        .iter()
        .position(|(held, _)| held == name)
        .and_then(|index| open.remove(index));
    let entry = match held {
        Some(entry) => entry,
        None if create => {
            if open.len() >= capacity {
                open.retain(|(_, cell)| Arc::strong_count(cell) > 1 || cell.get().is_some());
            }
            if open.len() >= capacity && close_idle(open, None).is_none() {
                return Err(Busy);
            }
            (name.to_owned(), Arc::default())
        }
        None => return Ok(None),
    };
    let cell = entry.1.clone();
    open.push_back(entry);
    Ok(Some(cell))
}
/// Sets `fyrr_reader_open_namespaces`: the configured namespace, which is
/// always open, and those of `open` that opened, not one whose open is under
/// way or failed.
fn report_open<T>(open: &Open<T>) {
    let opened = open.iter().filter(|(_, cell)| cell.get().is_some()).count();
    crate::metrics::set(
        &crate::metrics::OPEN_NAMESPACES,
        &[],
        i64::try_from(opened + 1).unwrap_or(i64::MAX),
    );
}
impl Namespaces {
    fn new(
        process: Arc<Config>,
        budget: crate::generation::MemoryPool,
        api_keys: crate::storage::HeadCache<fyrr_core::identity::ApiKeysArtifact>,
        configured: Arc<Served>,
        asks: tokio::sync::mpsc::UnboundedSender<(String, Arc<crate::serve::RoomReply>)>,
    ) -> Self {
        Self {
            process,
            budget,
            api_keys,
            configured,
            asks,
            open: std::sync::Mutex::default(),
            opening: std::sync::Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_OPEN_NAMESPACES)),
            closed: Arc::default(),
        }
    }
    /// The configuration of the namespace `name`.
    fn config(&self, name: &str) -> Config {
        let mut config = (*self.process).clone();
        name.clone_into(&mut config.namespace.name);
        config
    }
    fn cell(
        &self,
        name: &str,
        create: bool,
    ) -> Result<Option<Arc<tokio::sync::OnceCell<Arc<Served>>>>> {
        let mut open = crate::sync::lock(&self.open);
        let cell = place(&mut open, name, create, MAX_OPEN_NAMESPACES);
        report_open(&open);
        cell
    }
    /// Closes the least recently used namespace that serves nothing, except
    /// `except`, logged with `reason`. Whether there was one.
    fn close_idle(&self, except: Option<&str>, reason: &str) -> bool {
        let mut open = crate::sync::lock(&self.open);
        let Some(name) = close_idle(&mut open, except) else {
            return false;
        };
        report_open(&open);
        crate::telemetry::emit(format_args!(
            "telemetry namespace=closed reason={reason} name={name}"
        ));
        true
    }
    /// Makes the room that `requester` asked for in the mirror: closes the
    /// least recently used namespace but it that serves nothing and, once a
    /// namespace has ended, lets the requester warm again. A requester that
    /// has been closed since it asked gets nothing.
    async fn make_room(&self, requester: &str, reply: &crate::serve::RoomReply) {
        let open = requester == self.configured.config.namespace.name
            || crate::sync::lock(&self.open)
                .iter()
                .any(|(name, _)| name == requester);
        if !open {
            return;
        }
        let closed = self.closed.notified();
        tokio::pin!(closed);
        closed.as_mut().enable();
        if self.close_idle(Some(requester), "mirror_capacity") {
            // shortcut: any close or the timeout wakes the requester, which may
            // warm before the victim's pins are gone and then close one more
            // namespace than needed; wait for that victim itself if it shows.
            let _ = tokio::time::timeout(IO_TIMEOUT, closed).await;
            reply.made.notify_one();
        } else {
            reply
                .denied
                .store(true, std::sync::atomic::Ordering::Relaxed);
        }
    }
    /// The namespace `name`, if it is open.
    fn opened(&self, name: &str) -> Result<Option<Arc<Served>>> {
        if name == self.configured.config.namespace.name {
            return Ok(Some(self.configured.clone()));
        }
        Ok(self.cell(name, false)?.and_then(|cell| cell.get().cloned()))
    }
    /// The namespace `name`, opened if it is not; `None` when it has no head
    /// or no content. A namespace that cannot be served costs one read of its
    /// head and nothing is kept for it. The open outlives a request that gives
    /// up on it. Whether this request read storage for it comes with it.
    async fn get(self: &Arc<Self>, name: &str) -> Result<Option<(Arc<Served>, bool)>> {
        if let Some(served) = self.opened(name)? {
            return Ok(Some((served, false)));
        }
        if crate::storage::unopened_head(&self.config(name))
            .await?
            .is_none_or(|head| head.content.is_none())
        {
            return Ok(None);
        }
        let Some(cell) = self.cell(name, true)? else {
            unreachable!("a place is made on request");
        };
        let (this, name) = (self.clone(), name.to_owned());
        let namespaces = self.clone();
        tokio::spawn(async move {
            let opened = cell
                .get_or_try_init(|| async move {
                    // A namespace that is closing holds its place until it is gone.
                    let permit =
                        tokio::time::timeout(IO_TIMEOUT, this.slots.clone().acquire_owned())
                            .await
                            .map_err(|_| Busy)?
                            .map_err(|_| Busy)?;
                    let config = this.config(&name);
                    // The mirror of the configured namespace: one budget for all.
                    let mirror =
                        crate::search::PreparedReader::mirror_dataset_directory(&this.process)?;
                    let slot = Slot {
                        closed: this.closed.clone(),
                        _permit: permit,
                    };
                    let reader = loop {
                        let reader = crate::search::PreparedReader::open_in(
                            &config,
                            this.budget.clone(),
                            crate::search::AUTHORIZATION_CACHE_MAX_BYTES / MAX_OPEN_NAMESPACES,
                            Some(mirror.clone()),
                        )
                        .await?;
                        let funded = reader.readiness_state();
                        if funded.state != crate::generation::GenerationState::Cold
                            && !funded.cache_degraded
                        {
                            break reader;
                        }
                        // The envelope is shared by every open namespace: one it
                        // cannot fund in full takes the memory of the least
                        // recently used one that serves nothing, once that has ended.
                        let closed = this.closed.notified();
                        tokio::pin!(closed);
                        closed.as_mut().enable();
                        if !this.close_idle(None, "memory_budget") {
                            break reader;
                        }
                        drop(reader);
                        let _ = tokio::time::timeout(IO_TIMEOUT, closed).await;
                    };
                    let config = reader.config.clone();
                    let admission = Served::admission_of(&reader, this.api_keys.clone());
                    let room = crate::serve::Room {
                        name: name.clone(),
                        asks: this.asks.clone(),
                        reply: Arc::default(),
                    };
                    let service =
                        crate::serve::start_guarded(reader, slot, true, Some(room)).await?;
                    Ok(Arc::new(Served {
                        config,
                        admission,
                        service,
                    }))
                })
                .await
                .cloned();
            // Here, not in the caller, which may have stopped waiting.
            if opened.is_ok() {
                report_open(&crate::sync::lock(&namespaces.open));
            }
            opened
        })
        .await
        .map_err(|_| StorageUnavailable)?
        .map(|served| Some((served, true)))
    }
    /// The namespace `name` for a request to prewarm it, which does not wait for
    /// its open: the open one, or what admits callers to one that is not, read
    /// anew when a prewarm that waits for it holds none young enough; `None` as
    /// for [`Self::get`].
    async fn named(&self, name: &str) -> Result<Option<Named>> {
        let known = crate::sync::lock(&self.opening).get(name).cloned();
        if let Some(opening) = &known
            && opening.admission.holds_head().await
        {
            return Ok(Some(Named::Opening(opening.clone())));
        }
        if let Some(served) = self.opened(name)? {
            return Ok(Some(Named::Served(served)));
        }
        let config = self.config(name);
        let Some(heads) = crate::storage::HeadCache::first(&config).await? else {
            return Ok(None);
        };
        let identities = known.map_or_else(Arc::default, |known| known.identities.clone());
        let (store, root) = crate::storage::unopened_store(&config)?;
        let found = Arc::new(Opening {
            admission: admission::Admission::new(
                store,
                root,
                identities.clone(),
                heads,
                self.api_keys.clone(),
            ),
            config,
            identities,
        });
        if let Some(known) = crate::sync::lock(&self.opening).get_mut(name) {
            known.clone_from(&found);
        }
        Ok(Some(Named::Opening(found)))
    }
    /// Opens a namespace in the background, as a query does, and asks it to
    /// warm, unless a prewarm waits for it already. `Busy` without a place. It
    /// waits no longer than a preparation may take; the open goes on.
    fn prewarm(self: &Arc<Self>, asked: &Arc<Opening>) -> Result<()> {
        let until = tokio::time::Instant::now() + prewarm_limit();
        let name = asked.config.namespace.name.clone();
        let mut opening = crate::sync::lock(&self.opening);
        if opening.contains_key(&name) {
            return Ok(());
        }
        let place = self.cell(&name, true)?;
        opening.insert(name.clone(), asked.clone());
        drop(opening);
        let held = Prewarming {
            namespaces: self.clone(),
            name,
        };
        tokio::spawn(async move {
            let Prewarming { namespaces, name } = &held;
            let opened = tokio::time::timeout_at(until, namespaces.get(name)).await;
            drop(place);
            let warming = match opened {
                Ok(Ok(Some((served, _)))) => served.service.prewarm(until),
                Ok(Ok(None)) => return,
                Ok(Err(code)) => Err(code),
                Err(_) => Err(PreparationDeadline),
            };
            if let Err(code) = warming {
                crate::telemetry::emit(format_args!(
                    "telemetry namespace=prewarm_failed reason={code} name={name}"
                ));
            }
        });
        Ok(())
    }
}
/// A prewarm that waits for a namespace to open.
struct Prewarming {
    namespaces: Arc<Namespaces>,
    name: String,
}
impl Drop for Prewarming {
    fn drop(&mut self) {
        crate::sync::lock(&self.namespaces.opening).remove(&self.name);
    }
}

// Verified fingerprints let exhausted subjects be refused before signature work.
struct ControlLimits {
    subjects: Windows<String, u32>,
    tokens: Windows<[u8; 32], String>,
    attempts: (Instant, u32),
}
impl ControlLimits {
    fn before_auth(&mut self, token: [u8; 32]) -> bool {
        self.subjects.expire(Instant::now());
        self.tokens.expire(Instant::now());
        if self.tokens.get(&token).is_some_and(|(_, subject)| {
            self.subjects
                .get(subject)
                .is_some_and(|(_, n)| *n >= MAX_CONTROL_REQUESTS_PER_MINUTE)
        }) {
            return false;
        }
        if self.attempts.0.elapsed() >= CONTROL_ATTEMPT_WINDOW {
            self.attempts = (Instant::now(), 0);
        }
        if self.attempts.1 >= MAX_CONTROL_ATTEMPTS_PER_SECOND {
            return false;
        }
        self.attempts.1 += 1;
        true
    }
    fn authenticated(&mut self, token: [u8; 32], subject: &str) -> bool {
        if !self.subjects.contains_key(subject) && self.subjects.len() >= MAX_CONTROL_KEYS {
            return false;
        }
        if self.tokens.len() < MAX_CONTROL_KEYS {
            self.tokens
                .insert(token, Instant::now(), subject.to_owned());
        }
        let (_, count) = self
            .subjects
            .or_insert(subject.to_owned(), Instant::now(), 0);
        if *count >= MAX_CONTROL_REQUESTS_PER_MINUTE {
            return false;
        }
        *count += 1;
        true
    }
}
/// The body of every error answer: `{"error": code}`.
fn error_body(code: &str) -> axum::Json<fyrr_core::http_api::ErrorBody> {
    axum::Json(fyrr_core::http_api::ErrorBody {
        error: code.to_owned(),
    })
}
fn error(status: StatusCode, code: ReaderError) -> Response {
    retry_after((status, error_body(code.as_str())).into_response())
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
    /// The call its body makes, `None` for a route without one. A body that
    /// asks for `consistency: "strong"` marks `parts` with [`StrongRead`].
    fn call(
        self,
        bytes: &[u8],
        parts: &mut axum::http::request::Parts,
    ) -> Option<Result<crate::serve::ToolCall, ReaderError>> {
        use crate::serve::ToolCall;
        let mut arguments = || {
            serde_json::from_slice(bytes)
                .map_err(|_| InvalidArgument)
                .and_then(|mut arguments| {
                    if strong_read(&mut arguments)? {
                        parts.extensions.insert(StrongRead);
                    }
                    Ok(arguments)
                })
        };
        Some(match self {
            Self::List | Self::Prewarm => return None,
            Self::Report => Ok(ToolCall::Report),
            Self::Recall => arguments().and_then(ToolCall::recall),
            Self::Search => arguments().and_then(|arguments| {
                let (members, arguments) =
                    fyrr_core::mcp::QueryMembers::split(arguments).ok_or(InvalidArgument)?;
                ToolCall::query(arguments, members)
            }),
            Self::Fetch => arguments().and_then(|arguments| ToolCall::parse("fetch", arguments)),
            Self::Aggregate => {
                arguments().and_then(|arguments| ToolCall::parse("aggregate", arguments))
            }
        })
    }
}

/// Set on a JSON call that asked for `consistency: "strong"`.
#[derive(Clone)]
struct StrongRead;
/// Takes `consistency` off the arguments of a JSON call, where it is no
/// argument of the tool, and says whether it is `strong`; `cached` is the default,
/// also for `null`.
fn strong_read(arguments: &mut serde_json::Value) -> Result<bool, ReaderError> {
    match arguments
        .as_object_mut()
        .and_then(|arguments| arguments.remove("consistency"))
    {
        None | Some(serde_json::Value::Null) => Ok(false),
        Some(level) => match level.as_str() {
            Some("cached") => Ok(false),
            Some("strong") => Ok(true),
            _ => Err(InvalidArgument),
        },
    }
}

/// What a request asks of its caller: the roles its route accepts, one of which
/// the caller needs, and, for a route that names one, the namespace.
struct Needs<'a> {
    roles: &'a [ApiKeyRole],
    /// Roles the caller needs one of as well: a route that reads rows needs
    /// `read`, whose readers the published identity binds a key to.
    also: &'a [ApiKeyRole],
    /// Whether the caller acts as a principal of the identity artifact, whose
    /// reader tokens filter the rows it reads. A key with no `read` role has
    /// none, and the route that takes it reads no rows.
    principal: bool,
    /// Whether the route does not wait for the open of its namespace.
    prewarm: bool,
    namespace: Option<&'a str>,
}
/// The bearer token of a request, for every route of the reader, the write
/// API and the writer's administration: one `Authorization` header of visible
/// ASCII, the scheme `Bearer` in any case (RFC 9110, section 11.1), one space
/// and a token of 1 to `max_bytes` bytes, which each route sets (the reader 16
/// KiB). Any other header, a second one included, is no token.
pub fn bearer(headers: &axum::http::HeaderMap, max_bytes: usize) -> Option<&str> {
    let mut values = headers.get_all(header::AUTHORIZATION).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let (scheme, token) = value.to_str().ok()?.split_once(' ')?;
    (scheme.eq_ignore_ascii_case("Bearer") && !token.is_empty() && token.len() <= max_bytes)
        .then_some(token)
}
/// The route of a request for the metrics: a fixed word, never the namespace.
fn route_label(request: &Request) -> &'static str {
    match request.uri().path() {
        "/mcp" => "mcp",
        "/readyz" => "readyz",
        "/admin/refresh" => "refresh",
        path if path.starts_with("/.well-known/") => "metadata",
        _ => JsonRoute::of(request).map_or("other", |(route, _)| route.label()),
    }
}
async fn boundary(
    State(state): State<Arc<HttpState>>,
    mut request: Request,
    next: Next,
) -> Response {
    let route = route_label(&request);
    let arrived = tokio::time::Instant::now();
    request.extensions_mut().insert(arrived);
    let response = tokio::time::timeout(REQUEST_TIMEOUT, boundary_inner(state, request, next))
        .await
        .unwrap_or_else(|_| error(StatusCode::GATEWAY_TIMEOUT, DeadlineExceeded));
    crate::metrics::observe(
        &crate::metrics::HTTP_REQUESTS,
        &[("route", route), ("code", response.status().as_str())],
        arrived.elapsed(),
    );
    response
}
async fn boundary_inner(state: Arc<HttpState>, mut request: Request, next: Next) -> Response {
    let h = state.http();
    let public = &state.public;
    let expected = public.authority().to_owned();
    if request.headers().len() > MAX_HEADERS
        || request
            .headers()
            .iter()
            .map(|(k, v)| k.as_str().len() + v.as_bytes().len())
            .sum::<usize>()
            > MAX_HEADER_BYTES
    {
        return error(StatusCode::REQUEST_HEADER_FIELDS_TOO_LARGE, InvalidArgument);
    }
    if request.headers().contains_key(header::ORIGIN) {
        return error(StatusCode::FORBIDDEN, InvalidArgument);
    }
    let foreign_host = request
        .headers()
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        != Some(expected.as_str());
    // Probes reach /readyz under other Host names; they get only the status.
    let probe = request.uri().path() == "/readyz";
    if foreign_host && !probe {
        crate::telemetry::emit(format_args!("http refused code={}", HostMismatch));
        return error(StatusCode::FORBIDDEN, HostMismatch);
    }
    let (tool, namespace) = JsonRoute::of(&request).unzip();
    let namespace = namespace.flatten();
    let needs = Needs {
        roles: tool.map_or(&[ApiKeyRole::Read][..], JsonRoute::roles),
        also: tool.map_or(&[][..], JsonRoute::also),
        principal: tool.is_none_or(JsonRoute::principal),
        prewarm: tool == Some(JsonRoute::Prewarm),
        namespace: namespace.as_deref(),
    };
    let _permit = if request.uri().path() != "/mcp" && tool.is_none() {
        match state.permits.clone().try_acquire_owned() {
            Ok(p) => Some(p),
            Err(_) => return error(StatusCode::SERVICE_UNAVAILABLE, Busy),
        }
    } else {
        None
    };
    if request
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .is_some_and(|n| n > MAX_REQUEST_BYTES as u64)
    {
        return error(StatusCode::PAYLOAD_TOO_LARGE, InvalidArgument);
    }
    if request.uri().path() == "/mcp" || tool.is_some() {
        let token = bearer(request.headers(), MAX_BEARER_BYTES).map(str::to_owned);
        let (mut parts, body) = request.into_parts();
        let bytes =
            match tokio::time::timeout(IO_TIMEOUT, axum::body::to_bytes(body, MAX_REQUEST_BYTES))
                .await
            {
                Ok(Ok(bytes)) => bytes,
                Ok(Err(_)) => {
                    return error(StatusCode::PAYLOAD_TOO_LARGE, InvalidArgument);
                }
                Err(_) => {
                    return error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded);
                }
            };
        let (message, parsed) = if let Some(route) = tool {
            (None, route.call(&bytes, &mut parts))
        } else {
            let message = serde_json::from_slice::<rmcp::model::ClientJsonRpcMessage>(&bytes).ok();
            let parsed = match &message {
                Some(rmcp::model::ClientJsonRpcMessage::Request(rpc)) => match &rpc.request {
                    rmcp::model::ClientRequest::CallToolRequest(call) => {
                        Some(crate::serve::ToolCall::parse(
                            &call.params.name,
                            serde_json::Value::Object(
                                call.params.arguments.clone().unwrap_or_default(),
                            ),
                        ))
                    }
                    _ => None,
                },
                _ => None,
            };
            (message, parsed)
        };
        let ms = parsed
            .as_ref()
            .and_then(|result| result.as_ref().ok())
            .map_or(
                fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS,
                crate::serve::ToolCall::deadline_ms,
            );
        if let Some(parsed) = parsed {
            parts.extensions.insert(parsed);
        }
        let Some(arrived) = parts.extensions.get::<tokio::time::Instant>() else {
            unreachable!("the HTTP boundary records arrival before reading the body");
        };
        let deadline = *arrived + Duration::from_millis(u64::from(ms));
        if tokio::time::Instant::now() >= deadline {
            return error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded);
        }
        let control = matches!(
            &message,
            Some(rmcp::model::ClientJsonRpcMessage::Notification(notification))
                if matches!(
                    &notification.notification,
                    rmcp::model::ClientNotification::CancelledNotification(_)
                )
        );
        let permits = if control {
            state.controls.clone()
        } else {
            state.permits.clone()
        };
        let Ok(_mcp_permit) = permits.try_acquire_owned() else {
            return error(StatusCode::SERVICE_UNAVAILABLE, Busy);
        };
        let (subject, named) =
            match authenticate_mcp(&state, h, token, &message, deadline, &expected, &needs).await {
                Ok(admitted) => admitted,
                Err(response) => return response,
            };
        request = Request::from_parts(parts, axum::body::Body::from(bytes));
        request.extensions_mut().insert(subject);
        if let Some(named) = named {
            request.extensions_mut().insert(named);
        }
    }
    if foreign_host {
        return next.run(request).await.status().into_response();
    }
    let claims = Arc::new(crate::serve::ResponseClaims::default());
    request.extensions_mut().insert(claims.clone());
    let (parts, body) = next.run(request).await.into_parts();
    Response::from_parts(
        parts,
        axum::body::Body::new(AccountedBody {
            body,
            _claims: claims,
        }),
    )
}
async fn authenticate_mcp(
    state: &HttpState,
    h: &fyrr_core::config::HttpConfig,
    token: Option<String>,
    message: &Option<rmcp::model::ClientJsonRpcMessage>,
    deadline: tokio::time::Instant,
    expected: &str,
    needs: &Needs<'_>,
) -> Result<(crate::auth::AuthenticatedSubject, Option<Named>), Response> {
    let cancellation = match message {
        Some(rmcp::model::ClientJsonRpcMessage::Notification(notification)) => {
            match &notification.notification {
                rmcp::model::ClientNotification::CancelledNotification(cancel) => Some(cancel),
                _ => None,
            }
        }
        _ => None,
    };
    let fingerprint: [u8; 32] = Sha256::digest(token.as_deref().unwrap_or("").as_bytes()).into();
    if cancellation.is_some() {
        let mut limits = timeout_at(deadline, state.control_limits.lock()).await?;
        if !limits.before_auth(fingerprint) {
            return Err(error(StatusCode::TOO_MANY_REQUESTS, RateLimited));
        }
    }
    // An API key is hashed in the namespace it acts in, as that identity binds it.
    let namespace = needs
        .namespace
        .unwrap_or(state.config.namespace.name.as_str());
    let authenticated = timeout_at(deadline, async {
        match (token, &state.auth) {
            // Only a reader whose own configuration declares API keys takes
            // this path; any other reader treats the bearer as an OIDC token.
            (Some(token), _)
                if !state.config.identity.api_keys.is_empty()
                    && token.starts_with(fyrr_core::config::API_KEY_PREFIX) =>
            {
                crate::auth::api_key(&state.config, namespace, &token)
            }
            (Some(token), Some(auth)) => auth.authenticate(&token).await,
            _ => Err(Unauthorized),
        }
    })
    .await?;
    let mut subject = match authenticated {
        Ok(s) => s,
        Err(code) => return Err(authentication_failure(state, code, expected)),
    };
    let refuse = |code| match code {
        Unauthorized => authentication_failure(state, code, expected),
        Forbidden => error(StatusCode::FORBIDDEN, Forbidden),
        InvalidArgument => error(StatusCode::NOT_FOUND, InvalidArgument),
        RateLimited => error(StatusCode::TOO_MANY_REQUESTS, RateLimited),
        Busy => error(StatusCode::SERVICE_UNAVAILABLE, Busy),
        // To an API key only: its refusal is 401 in a namespace that does not
        // exist and 503 while storage is unreadable, under any name. An OIDC
        // user is refused alike for every name, so the code must not tell that
        // storage was read for the configured one.
        StorageUnavailable if subject.api_key.is_some() => {
            error(StatusCode::SERVICE_UNAVAILABLE, StorageUnavailable)
        }
        _ => error(StatusCode::SERVICE_UNAVAILABLE, AuthorizationUnavailable),
    };
    // A route that names a namespace reads nothing of it, and opens none,
    // before what the deployment holds has admitted the caller: the role and
    // prefix of an API key in the published keys, and the caller's request
    // counted. OIDC users read the configured namespace only: no identity of
    // another is consulted for them. Whatever then keeps a caller out of a
    // namespace, including that it does not exist or has no content, is
    // answered as a caller its identity does not bind.
    let (named, opened) = if let Some(name) = needs.namespace {
        let (named, opened) = timeout_at(deadline, async {
            state.admission.grant(&subject, needs.roles, name).await?;
            if !needs.also.is_empty() {
                state.admission.grant(&subject, needs.also, name).await?;
            }
            spend(state, subject.api_key.as_deref().unwrap_or(&subject.key)).await?;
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
            StorageUnavailable | StorageConfigurationInvalid => {
                error(StatusCode::SERVICE_UNAVAILABLE, StorageUnavailable)
            }
            _ => refuse(code),
        })?;
        (Some(named), opened)
    } else {
        // The listing names no namespace and reads no rows: the published keys
        // alone admit it, and the handler filters its names by the key's prefix.
        if !needs.principal {
            timeout_at(deadline, async {
                state.admission.scope(&subject, needs.roles).await?;
                spend(state, subject.api_key.as_deref().unwrap_or(&subject.key)).await
            })
            .await?
            .map_err(refuse)?;
        }
        (None, false)
    };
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
                    .grant(&subject, needs.also, &config.namespace.name)
                    .await?;
            }
            admission.authorize(config, &subject, needs.roles).await
        })
        .await?
        .map_err(refuse)
    };
    // Authenticated control traffic has its own concurrency bound and never
    // spends a user's or group's request allowance. IDs remain subject-scoped.
    if let Some(cancel) = cancellation {
        if subject.api_key.is_some() {
            admit().await?;
        }
        let mut limits = timeout_at(deadline, state.control_limits.lock()).await?;
        if !limits.authenticated(fingerprint, &subject.key) {
            return Err(error(StatusCode::TOO_MANY_REQUESTS, RateLimited));
        }
        if let Some(id) = &cancel.params.request_id {
            state.service.cancel(&subject.key, id);
        }
        return Err(StatusCode::ACCEPTED.into_response());
    }
    if !needs.principal {
        return Ok((subject, named));
    }
    let (principal, groups, identity, read) = admit().await?;
    subject.identity = Some(identity);
    subject.read_storage = opened || read;
    let mut limits = timeout_at(deadline, state.limits.lock()).await?;
    limits.expire(Instant::now());
    let mut keys = vec![(format!("user:{principal}"), h.user_requests_per_minute)];
    keys.extend(
        groups
            .into_iter()
            .map(|g| (format!("group:{g}"), h.group_requests_per_minute)),
    );
    // Admission bounds the keys of a subject by `identity.max_tokens_per_user`.
    if limits.len() + keys.iter().filter(|(k, _)| !limits.contains_key(k)).count()
        > MAX_TRACKED_RATE_KEYS
    {
        return Err(error(
            StatusCode::SERVICE_UNAVAILABLE,
            AuthorizationUnavailable,
        ));
    }
    if keys
        .iter()
        .any(|(k, cap)| limits.get(k).is_some_and(|(_, n)| n >= cap))
    {
        return Err(error(StatusCode::TOO_MANY_REQUESTS, RateLimited));
    }
    for (key, _) in keys {
        let count = limits.or_insert(key, Instant::now(), 0);
        count.1 += 1;
    }
    drop(limits);
    Ok((subject, named))
}

/// Counts a request of the caller `id`, a deployment-wide hash of an API key or
/// an OIDC subject, against the per-user limit.
async fn spend(state: &HttpState, id: &str) -> Result<(), ReaderError> {
    let mut limits = state.limits.lock().await;
    limits.expire(Instant::now());
    let key = format!("subject:{id}");
    if !limits.contains_key(&key) && limits.len() >= MAX_TRACKED_RATE_KEYS {
        return Err(AuthorizationUnavailable);
    }
    let count = limits.or_insert(key, Instant::now(), 0);
    if count.1 >= state.http().user_requests_per_minute {
        return Err(RateLimited);
    }
    count.1 += 1;
    Ok(())
}

/// 401 for an unauthenticated caller and 503 when authentication cannot be
/// decided. The challenge points at the OIDC resource metadata only when an
/// authorization server exists.
fn authentication_failure(state: &HttpState, code: ReaderError, expected: &str) -> Response {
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
            "Bearer resource_metadata=\"{}://{}/.well-known/oauth-protected-resource\", \
                scope=\"{}\"",
            state.public.scheme(),
            expected,
            oidc.scope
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
    let h = state.http();
    let Some(oidc) = state.oidc() else {
        unreachable!("the metadata routes are registered only with an OIDC configuration");
    };
    axum::Json(json!({"resource":h.public_url,
            "authorization_servers":[oidc.issuer],
            "scopes_supported":[oidc.scope],
            "bearer_methods_supported":["header"]}))
}
async fn readiness(State(state): State<Arc<HttpState>>) -> Response {
    if let Some(auth) = &state.auth
        && !auth.ready().await
    {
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
            .is_some_and(|identity| crate::storage::directory_published(&state.config, &identity))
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
async fn tool_json(request: Request) -> Response {
    let extensions = request.extensions();
    let (Some(arrived), Some(parsed), Some(claims), Some(Named::Served(served))) = (
        extensions.get::<tokio::time::Instant>().copied(),
        extensions.get::<Result<crate::serve::ToolCall>>().cloned(),
        extensions
            .get::<Arc<crate::serve::ResponseClaims>>()
            .cloned(),
        extensions.get::<Named>().cloned(),
    ) else {
        unreachable!("the HTTP boundary parses, admits and accounts a JSON call before routing it");
    };
    let subject = extensions
        .get::<crate::auth::AuthenticatedSubject>()
        .cloned();
    let call = match parsed {
        Ok(call) => call,
        Err(code) => return error(StatusCode::BAD_REQUEST, code),
    };
    let strong = extensions.get::<StrongRead>().is_some();
    let code = match served
        .service
        .call_json(call, subject, arrived, claims, strong)
        .await
    {
        Ok(value) => return axum::Json(value).into_response(),
        Err(code) => code.mcp_code(),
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
    retry_after((status, error_body(code.as_str())).into_response())
}
/// `POST /v1/namespaces/{namespace}/prewarm`: opens and warms the namespace in
/// the background, for the caller the boundary has admitted. It takes no
/// arguments: no body, or an empty object.
async fn prewarm(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Some(named) = request.extensions().get::<Named>().cloned() else {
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
/// `GET /v1/namespaces[?prefix=P]`: the names of the namespaces that start with
/// `P` and with the `namespace_prefix` of the caller's key, in name order. The
/// boundary has admitted the caller; the only query member is `prefix`.
async fn list_namespaces(State(state): State<Arc<HttpState>>, request: Request) -> Response {
    let Some(subject) = request
        .extensions()
        .get::<crate::auth::AuthenticatedSubject>()
    else {
        unreachable!("the HTTP boundary authenticates a listing before routing it");
    };
    let prefix = match request
        .uri()
        .query()
        .map(|query| query.strip_prefix("prefix="))
    {
        None => None,
        Some(Some(prefix)) if is_namespace_prefix(prefix) => Some(prefix),
        Some(_) => return error(StatusCode::BAD_REQUEST, InvalidArgument),
    };
    match state.admission.namespaces(subject, prefix).await {
        Ok(namespaces) => {
            axum::Json(fyrr_core::http_api::NamespaceList { namespaces }).into_response()
        }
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
    if !bearer(request.headers(), MAX_BEARER_BYTES).is_some_and(|value| {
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
        let mut response = error(StatusCode::TOO_MANY_REQUESTS, RateLimited);
        response
            .headers_mut()
            .insert(header::RETRY_AFTER, MIN_REFRESH_INTERVAL.as_secs().into());
        return response;
    }
    *refresh = Some(Instant::now());
    if !state.config.identity.api_keys.is_empty() {
        let _ = state.admission.refresh_api_keys().await;
    }
    match state.service.refresh().await {
        Ok(p) => axum::Json(p).into_response(),
        Err(code) => error(StatusCode::SERVICE_UNAVAILABLE, code),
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
            crate::listener::Connections::Reader,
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
    let config = reader.config.clone();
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
        Some(address) => Some(
            crate::metrics::listen(address)
                .await
                .map_err(|_| TransportUnavailable)?,
        ),
        None => None,
    };
    crate::metrics::set(&crate::metrics::OPEN_NAMESPACES, &[], 1);
    let api_keys = crate::storage::HeadCache::for_file(&config, crate::storage::API_KEYS_FILE);
    let admission = Served::admission_of(&reader, api_keys.clone());
    let (process, budget) = (
        reader.process_config.clone(),
        reader.preparation_budget.clone(),
    );
    // Only a reader that declares API keys takes bearers for them, so only it
    // reads the published ones: at start and at each version check. Until
    // they are read, API-key requests are refused and OIDC ones are not, so
    // the first read ends before the reader answers any request.
    if !config.identity.api_keys.is_empty() {
        let interval = config
            .reader
            .version_check_interval
            .as_duration()
            .min(Duration::from_secs(30));
        // A copy is as old as the start of its read, so the next read is due
        // an interval after this one started, however long it took.
        let started = tokio::time::Instant::now();
        let _ = admission.refresh_api_keys().await;
        let admission = admission.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval_at(started + interval, interval);
            // A read longer than an interval is followed by one read, not several.
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tick.tick().await;
                let _ = admission.refresh_api_keys().await;
            }
        });
    }
    // The namespaces of this reader ask here for room in the mirror.
    let (asks, mut wants) = tokio::sync::mpsc::unbounded_channel();
    let room = crate::serve::Room {
        name: config.namespace.name.clone(),
        asks: asks.clone(),
        reply: Arc::default(),
    };
    let service = crate::serve::start_guarded(reader, (), false, Some(room)).await?;
    let namespaces = Arc::new(Namespaces::new(
        process,
        budget,
        api_keys,
        Arc::new(Served {
            config: config.clone(),
            admission: admission.clone(),
            service: service.clone(),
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
        admission,
        service: service.clone(),
        namespaces,
        config: config.clone(),
        public: public.clone(),
        auth,
        permits: Arc::new(Semaphore::new(MAX_REQUESTS_IN_FLIGHT)),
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
    let scheduler = service.clone();
    let mcp = StreamableHttpService::new(
        move || Ok(service.clone()),
        Arc::new(LocalSessionManager::default()),
        transport,
    );
    let mut router = Router::new()
        .route_service("/mcp", mcp)
        .route("/readyz", get(readiness));
    // Without an authorization server there is no metadata to advertise: the
    // routes are absent (404), which clients read as "no OAuth here".
    if config.identity.oidc.is_some() {
        router = router
            .route("/.well-known/oauth-protected-resource", get(metadata))
            .route("/.well-known/oauth-protected-resource/mcp", get(metadata));
    }
    router = router
        .route("/v1/namespaces/{namespace}/query", post(tool_json))
        .route("/v1/namespaces/{namespace}/fetch", post(tool_json))
        .route("/v1/namespaces/{namespace}/aggregate", post(tool_json))
        .route("/v1/namespaces/{namespace}/recall", post(tool_json))
        .route("/v1/namespaces/{namespace}/prewarm", post(prewarm))
        .route("/v1/namespaces/{namespace}", get(tool_json))
        .route("/v1/namespaces", get(list_namespaces));
    if h.operator_credential.is_some() {
        router = router.route("/admin/refresh", post(refresh));
    }
    let router = router
        .layer(middleware::from_fn_with_state(state.clone(), boundary))
        .with_state(state);
    accept(listener, router, metrics, &scheduler, terminate).await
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
    scheduler: &crate::serve::McpService,
    terminate: Option<tokio::signal::unix::Signal>,
) -> Result<()> {
    let mut terminate = match terminate {
        Some(terminate) => terminate,
        None => tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .map_err(|_| TransportUnavailable)?,
    };
    // SIGTERM, or the failure of the configured scheduler, stops the listener
    // and the metrics, and the connections in flight drain.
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
    crate::listener::serve(
        "reader",
        listener,
        router,
        crate::listener::Connections::Reader,
        stop,
    )
    .await;
    if failed.load(std::sync::atomic::Ordering::SeqCst) {
        return Err(TransportUnavailable);
    }
    Ok(())
}

pub(crate) async fn serve_connection(
    socket: tokio::net::TcpStream,
    router: Router,
    drain: tokio_util::sync::CancellationToken,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    let _permit = permit;
    let io = hyper_util::rt::TokioIo::new(socket);
    let service = hyper_util::service::TowerToHyperService::new(router);
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .max_buf_size(MAX_HEADER_BYTES)
        .max_headers(MAX_HEADERS)
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(IO_TIMEOUT);
    let connection = builder.serve_connection(io, service);
    tokio::pin!(connection);
    tokio::select! {
        _ = &mut connection => return,
        () = drain.cancelled() => {},
    }
    connection.as_mut().graceful_shutdown();
    let _ = connection.await;
}

async fn timeout_at<T>(
    deadline: tokio::time::Instant,
    future: impl std::future::Future<Output = T>,
) -> Result<T, Response> {
    tokio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| error(StatusCode::REQUEST_TIMEOUT, DeadlineExceeded))
}

#[cfg(test)]
#[path = "http/response_memory_tests.rs"]
mod response_memory_tests;

#[cfg(test)]
#[path = "http/scheduler_tests.rs"]
mod scheduler_tests;

#[cfg(test)]
#[path = "http/place_tests.rs"]
mod place_tests;

#[cfg(test)]
#[path = "http/route_tests.rs"]
mod route_tests;

#[path = "http/windows.rs"]
mod windows;
use windows::Windows;

#[path = "http/admission.rs"]
mod admission;
