//! MCP SDK transports over one bounded, transport-independent request scheduler.
use crate::error::*;
use crate::search::PreparedReader;
use crate::sync::ExecutionSlot;
use crate::telemetry::{emit, micros};
use futures::{StreamExt, stream::FuturesUnordered};
use fyrr_core::http_api::QueryRequest;
use fyrr_core::mcp::{
    AggregateInput, FetchInput, ListFiltersInput, Member, RecallInput, Refused, SearchInput,
    ToolError,
};
use fyrr_core::publication::ServingHead;
use rmcp::{RoleServer, ServerHandler, ServiceExt, model::*, service::RequestContext};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

type VersionPreparation = tokio::task::JoinHandle<Result<Option<PreparedReader>>>;

/// Shared local resources, without ownership of a serving generation's claim.
#[derive(Clone)]
struct PreparationContext {
    #[cfg(test)]
    test_hooks: Arc<TestHooks>,
    namespace: Arc<crate::search::NamespaceResources>,
    providers: crate::search::Providers,
}
struct RequestTiming {
    arrived: Instant,
    deadline: Instant,
    cancelled: CancellationToken,
}
/// The open calls of a caller and request ID. Over HTTP several clients of one
/// caller number their requests on their own, so an ID can name more than one.
type CancellationRegistry =
    Arc<std::sync::Mutex<std::collections::HashMap<(String, RequestId), Vec<CancellationToken>>>>;
/// Stdio reserves at arrival, before SDK tasks can reorder calls. A refusal
/// must reach the handler too, so it cannot try to admit the call a second time.
type StdioAdmission = Option<Arc<Admitted>>;

/// Bounded wait for a namespace admission slot on HTTP before refusing with
/// `Busy`. Short enough to shed true overload quickly while absorbing client
/// bursts cleanly without returning spurious `503 busy`.
pub(super) const MAX_ADMISSION_WAIT: Duration = Duration::from_millis(800);

/// Maximum concurrent HTTP requests waiting for an admission slot per namespace.
/// Bounded below `listener::READER_MAX_CONNECTIONS` (256) even at
/// `CONCURRENCY_MAX = 64` (128 admitted + 64 waiting = 192), so one saturated
/// namespace always leaves listener headroom for `/readyz`,
/// `notifications/cancelled`, and other namespaces while still absorbing 64
/// concurrent clients at `concurrency = 8` (16 admitted + 48 waiting).
pub(super) fn max_admission_waiters(cap: usize) -> usize {
    cap.saturating_mul(4).clamp(48, 64)
}

/// Outcome of a bounded HTTP wait for an admission slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaitOutcome {
    Admit,
    Cancelled,
    DeadlineExceeded,
    Busy,
}

/// Pure decision function ordering concurrent admission-wait events.
/// Priority: caller cancellation > request deadline > scheduler closed >
/// admission wait cap (`MAX_ADMISSION_WAIT`) > slot acquired > queue timeout.
/// When a slot is acquired concurrently with cancellation, deadline expiry,
/// scheduler shutdown, or wait-cap expiry, the caller drops the permit and
/// returns the higher-priority refusal.
fn resolve_admission_wait(
    cancelled: bool,
    deadline_reached: bool,
    scheduler_closed: bool,
    wait_expired: bool,
    acquired: bool,
) -> WaitOutcome {
    if cancelled {
        WaitOutcome::Cancelled
    } else if deadline_reached {
        WaitOutcome::DeadlineExceeded
    } else if scheduler_closed || wait_expired {
        WaitOutcome::Busy
    } else if acquired {
        WaitOutcome::Admit
    } else {
        WaitOutcome::Busy
    }
}

/// The cancellation entry lives with the call. The job and the transport
/// also hold the claims until they finish work and release the response.
struct Admitted {
    claims: Arc<ResponseClaims>,
    key: (String, RequestId),
    registry: CancellationRegistry,
    token: CancellationToken,
}
impl Admitted {
    fn register(
        registry: &CancellationRegistry,
        claims: Arc<ResponseClaims>,
        key: (String, RequestId),
        token: CancellationToken,
    ) -> Result<Arc<Self>> {
        registry
            .lock()
            .map_err(|_| AuthorizationUnavailable)?
            .entry(key.clone())
            .or_default()
            .push(token.clone());
        Ok(Arc::new(Self {
            claims,
            key,
            registry: registry.clone(),
            token,
        }))
    }

    fn new(
        slots: &Arc<tokio::sync::Semaphore>,
        registry: &CancellationRegistry,
        claims: Arc<ResponseClaims>,
        key: (String, RequestId),
        token: CancellationToken,
    ) -> Result<Arc<Self>> {
        claims.admit(slots)?;
        Self::register(registry, claims, key, token)
    }

    /// HTTP MCP admission: registers the request ID first so
    /// `notifications/cancelled` wakes a queued caller, then waits in the
    /// bounded admission queue up to `MAX_ADMISSION_WAIT`.
    async fn admit_waiting(
        slots: &Arc<tokio::sync::Semaphore>,
        waiters: &Arc<tokio::sync::Semaphore>,
        sender: &mpsc::Sender<Job>,
        registry: &CancellationRegistry,
        claims: Arc<ResponseClaims>,
        key: (String, RequestId),
        timing: &RequestTiming,
    ) -> Result<Arc<Self>> {
        let admitted = Self::register(registry, claims, key, timing.cancelled.clone())?;
        admitted
            .claims
            .admit_waiting(slots, waiters, sender, timing)
            .await?;
        Ok(admitted)
    }
}
impl Drop for Admitted {
    fn drop(&mut self) {
        self.token.cancel();
        if let Ok(mut registry) = self.registry.lock()
            && let Some(open) = registry.get_mut(&self.key)
        {
            open.retain(|token| !token.is_cancelled());
            if open.is_empty() {
                registry.remove(&self.key);
            }
        }
    }
}
/// Account a response until the transport sends it or drops the disconnected body.
#[derive(Default)]
pub(crate) struct ResponseClaims {
    pub(crate) documents: Option<std::sync::Mutex<Vec<fyrr_core::mcp::DocumentKey>>>,
    /// The answer before the transport drops its structure. A later error wins.
    pub(crate) outcome: std::sync::Mutex<crate::metrics::ToolOutcome>,
    admission: std::sync::OnceLock<tokio::sync::OwnedSemaphorePermit>,
    scratch: std::sync::Mutex<Option<Arc<tokio::sync::OwnedSemaphorePermit>>>,
}
impl ResponseClaims {
    pub(crate) fn new(audit: bool) -> Self {
        Self {
            documents: audit.then(Default::default),
            ..Self::default()
        }
    }

    fn returned<'a>(&self, documents: impl Iterator<Item = (&'a String, &'a String)>) {
        if let Some(slot) = &self.documents {
            *crate::sync::lock(slot) = documents
                .map(|(source_id, root_id)| fyrr_core::mcp::DocumentKey {
                    source_id: source_id.clone(),
                    root_id: root_id.clone(),
                })
                .collect();
        }
    }
    pub(crate) fn admit(&self, slots: &Arc<tokio::sync::Semaphore>) -> Result<()> {
        let permit = slots.clone().try_acquire_owned().map_err(|_| Busy)?;
        self.admission.set(permit).map_err(|_| Busy)
    }

    /// Reserve a namespace admission slot for HTTP traffic. When a slot is
    /// immediately available this takes the zero-wait fast path; otherwise it
    /// waits inside `waiters` up to `MAX_ADMISSION_WAIT` (capped by the
    /// request's deadline) and wakes immediately on cancellation or scheduler
    /// shutdown.
    async fn admit_waiting(
        &self,
        slots: &Arc<tokio::sync::Semaphore>,
        waiters: &Arc<tokio::sync::Semaphore>,
        sender: &mpsc::Sender<Job>,
        timing: &RequestTiming,
    ) -> Result<()> {
        if self.admission.get().is_some() {
            return Err(Busy);
        }
        if timing.cancelled.is_cancelled() {
            return Err(Cancelled);
        }
        let now = Instant::now();
        if now >= timing.deadline {
            return Err(DeadlineExceeded);
        }
        if sender.is_closed() {
            return Err(Busy);
        }
        if let Ok(permit) = slots.clone().try_acquire_owned() {
            return self.admission.set(permit).map_err(|_| Busy);
        }
        let _waiter = waiters.try_acquire().map_err(|_| Busy)?;
        let wait_until = timing.deadline.min(now + MAX_ADMISSION_WAIT);
        let (scheduler_closed, permit) = tokio::select! {
            biased;
            () = timing.cancelled.cancelled() => (false, None),
            () = sender.closed() => (true, None),
            () = tokio::time::sleep_until(wait_until) => (false, None),
            acquired = slots.clone().acquire_owned() => match acquired {
                Ok(permit) => (false, Some(permit)),
                Err(_) => (true, None),
            },
        };
        let now = Instant::now();
        match resolve_admission_wait(
            timing.cancelled.is_cancelled(),
            now >= timing.deadline,
            scheduler_closed || sender.is_closed(),
            now >= wait_until,
            permit.is_some(),
        ) {
            WaitOutcome::Admit => {
                let permit = permit.expect("admitted outcome requires permit");
                self.admission.set(permit).map_err(|_| Busy)
            }
            WaitOutcome::Cancelled => Err(Cancelled),
            WaitOutcome::DeadlineExceeded => Err(DeadlineExceeded),
            WaitOutcome::Busy => Err(Busy),
        }
    }

    #[cfg(test)]
    fn reserved(service: &McpService) -> Arc<Self> {
        let claims = Arc::new(Self::default());
        claims.admit(&service.slots).unwrap();
        claims
    }
}
type StdioResponseClaims =
    Arc<std::sync::Mutex<std::collections::HashMap<RequestId, Arc<ResponseClaims>>>>;

/// The worker sends HTTP bytes, the structured MCP value, or compact MCP text.
/// The reply channel also determines which representation the budget counts.
enum Reply {
    Json(oneshot::Sender<Result<Vec<u8>>>),
    Mcp(oneshot::Sender<Result<Value>>, usize, Option<usize>),
    McpCompact(oneshot::Sender<Result<String>>, usize, Option<usize>),
}
impl Reply {
    fn refuse(self, error: ReaderError) {
        match self {
            Self::Json(tx) => {
                let _ = tx.send(Err(error));
            }
            Self::Mcp(tx, ..) => {
                let _ = tx.send(Err(error));
            }
            Self::McpCompact(tx, ..) => {
                let _ = tx.send(Err(error));
            }
        }
    }
}

struct Job {
    request: ToolCall,
    reply: Reply,
    timing: RequestTiming,
    access: RequestAccess,
    response_claims: Arc<ResponseClaims>,
    /// Whether the call waits for a version check that started after it
    /// arrived (`consistency: "strong"`).
    strong: bool,
    /// Set while the job waits in the channel and nobody answered it: the
    /// scheduler clears it when it takes the job, the caller when it answers
    /// a job whose deadline passed or that it left before that.
    queued: Arc<std::sync::atomic::AtomicBool>,
    /// The search that runs while a strong read waits in the scheduler.
    early: Option<scheduler::EarlySearch>,
}
#[cfg(test)]
pub(crate) struct TestJob(Job);

#[cfg(test)]
impl TestJob {
    pub(crate) fn answer_json(self, body: Vec<u8>) {
        if let Reply::Json(tx) = self.0.reply {
            let _ = tx.send(Ok(body));
        }
    }
}

#[cfg(test)]
impl McpService {
    pub(crate) fn test_channel() -> (Self, mpsc::Receiver<TestJob>) {
        let (sender, mut rx) = mpsc::channel(4);
        let (tx, jobs) = mpsc::channel(4);
        tokio::spawn(async move {
            while let Some(job) = rx.recv().await {
                if tx.send(TestJob(job)).await.is_err() {
                    break;
                }
            }
        });
        let (reload, _) = mpsc::channel(1);
        let (prewarm, _) = mpsc::channel(1);
        let service = Self {
            native_slots: Arc::new(tokio::sync::Semaphore::new(1)),
            http: true,
            folder_failure: None,
            mcp_format: fyrr_core::config::McpFormat::Structured,
            max_response_bytes: None,
            instructions: None,
            sender,
            cancellations: Default::default(),
            slots: Arc::new(tokio::sync::Semaphore::new(4)),
            waiters: Arc::new(tokio::sync::Semaphore::new(max_admission_waiters(2))),
            reload,
            prewarm,
            publication: Arc::new(tokio::sync::RwLock::new(crate::readiness::Readiness {
                ready: true,
                state: crate::generation::GenerationState::WarmReady,
                ..Default::default()
            })),
        };
        (service, jobs)
    }
}

#[derive(Clone)]
pub(crate) struct McpService {
    #[cfg(test)]
    native_slots: Arc<tokio::sync::Semaphore>,
    http: bool,
    folder_failure: Option<std::path::PathBuf>,
    pub(crate) mcp_format: fyrr_core::config::McpFormat,
    /// `reader.max_response_bytes`, which also bounds a ChatGPT `fetch`.
    max_response_bytes: Option<usize>,
    instructions: Option<String>,
    sender: mpsc::Sender<Job>,
    cancellations: CancellationRegistry,
    slots: Arc<tokio::sync::Semaphore>,
    waiters: Arc<tokio::sync::Semaphore>,
    reload: mpsc::Sender<oneshot::Sender<Result<Value>>>,
    prewarm: mpsc::Sender<Instant>,
    publication: Arc<tokio::sync::RwLock<crate::readiness::Readiness>>,
}

// These gates observe the real scheduler and native scan, without product knobs.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct TestGate {
    pub(crate) enabled: std::sync::atomic::AtomicBool,
    pub(crate) entered: tokio::sync::Notify,
    pub(crate) release: tokio::sync::Semaphore,
}
#[cfg(test)]
impl Default for TestGate {
    fn default() -> Self {
        Self {
            enabled: false.into(),
            entered: tokio::sync::Notify::new(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}
#[cfg(test)]
impl TestGate {
    /// Keep a synchronous poll running even when its task is aborted.
    pub(crate) fn block_once(&self) {
        if self
            .enabled
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(self.hold()));
        }
    }
    pub(crate) async fn wait(&self) {
        if self.enabled.load(std::sync::atomic::Ordering::SeqCst) {
            self.hold().await;
        }
    }
    pub(crate) async fn wait_once(&self) {
        if self
            .enabled
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            self.hold().await;
        }
    }
    async fn hold(&self) {
        self.entered.notify_one();
        self.release
            .acquire()
            .await
            .expect("test gate open")
            .forget();
    }
}
#[cfg(test)]
type RecordedTakes = Vec<(Vec<String>, usize)>;

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct TestHooks {
    pub(crate) request_thread: std::sync::OnceLock<std::thread::ThreadId>,
    pub(crate) scheduler_failed: tokio::sync::Notify,
    /// Set before `start`: the scheduler's busy tick comes once an hour, so
    /// that only what wakes it dispatches a pending request.
    pub(crate) held_tick: std::sync::atomic::AtomicBool,
    pub(crate) request_finished: tokio::sync::Notify,
    /// Holds a finished request's reader in its task, after its native slot
    /// and transport permit are given back, before the scheduler has it.
    pub(crate) request_return: TestGate,
    /// The most request copies of the template seen alive at a dispatch.
    pub(crate) copies_max: std::sync::atomic::AtomicUsize,
    /// A dispatch found a request pending and no copy of the template free.
    pub(crate) copy_waited: tokio::sync::Notify,
    pub(crate) native_work: TestGate,
    /// Set: each exact recall reference asserts its plan, one query for 75 rows.
    pub(crate) recall_plan: std::sync::atomic::AtomicBool,
    pub(crate) building_answer: TestGate,
    pub(crate) completion: TestGate,
    pub(crate) authorization_output: TestGate,
    pub(crate) admission_scan: TestGate,
    pub(crate) partition_walk: TestGate,
    pub(crate) filter_scan: TestGate,
    pub(crate) hybrid_scan: TestGate,
    pub(crate) hydration: TestGate,
    pub(crate) takes: std::sync::Mutex<Option<RecordedTakes>>,
    pub(crate) admission_probe: std::sync::Mutex<Option<AdmissionProbe>>,
    pub(crate) cache_warming: TestGate,
    pub(crate) warming_busy: tokio::sync::Notify,
    pub(crate) cleanup: TestGate,
    /// Set to `Some`: the analyzed plan of the next flat scan of Lance's vector search.
    pub(crate) flat_plan: std::sync::Mutex<Option<String>>,
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct AdmissionProbe {
    row: u64,
    observations: Vec<AdmissionObservation>,
}
#[cfg(test)]
#[derive(Debug)]
struct AdmissionObservation {
    before_cleanup: bool,
    head: fyrr_core::publication::ServingHead,
    selected: bool,
}
#[cfg(test)]
impl TestHooks {
    pub(crate) fn observe_admission(&self, reader: &PreparedReader, before_cleanup: bool) {
        if let Some(probe) = crate::sync::lock(&self.admission_probe).as_mut() {
            probe.observations.push(AdmissionObservation {
                before_cleanup,
                head: reader.head.as_ref().clone(),
                selected: reader.rows.eligible().selected(probe.row),
            });
        }
    }
}

async fn bounded<T>(
    timing: &RequestTiming,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    tokio::select! { biased;
        () = timing.cancelled.cancelled() => Err(Cancelled),
        () = tokio::time::sleep_until(timing.deadline) => Err(DeadlineExceeded),
        result = work => result,
    }
}
/// The cleanup after a request that its deadline or its caller stopped, and
/// the head it read, if it read one. A parked request must not queue behind
/// native work merely to cancel: `interrupted_reading` refuses a changed
/// admission without rebuilding it if no native permit is held, and the next
/// request performs its normal binding. The cleanup ends within 1 s, as under
/// load: a mask that never finished is never served, and the next request
/// binds again.
async fn clean_up(reader: &mut PreparedReader) -> Option<Arc<ServingHead>> {
    let mut read = None;
    let cleanup = async {
        #[cfg(test)]
        reader.test_hooks.cleanup.wait_once().await;
        reader.interrupted_reading(&mut read).await
    };
    let _ = tokio::time::timeout(Duration::from_secs(1), cleanup).await;
    read
}
/// The answer of a request its caller cancelled, after the cleanup: a
/// cancelled request holds no answer, so it is refused as one only when the
/// head the cleanup read grants other rights than the one the request started
/// under. Rights that did not change keep `cancelled`, also when the cleanup
/// failed or did not end within 1 s. A request its deadline stopped is
/// answered before its cleanup, at its deadline (#399 N126); any other result
/// is returned as it is.
async fn settle<T>(
    reader: &mut PreparedReader,
    granted: Arc<ServingHead>,
    result: Result<T>,
) -> Result<T> {
    if matches!(result, Err(Cancelled))
        && clean_up(reader)
            .await
            .is_some_and(|head| head.identity != granted.identity || head.policy != granted.policy)
    {
        return Err(AuthorizationUnavailable);
    }
    result
}

#[cfg(test)]
pub(crate) async fn cache_test_enqueue(
    service: &McpService,
    request: ToolCall,
    subject: crate::auth::AuthenticatedSubject,
) -> oneshot::Receiver<CallToolResult> {
    cache_test_enqueue_for(service, request, subject, Duration::from_secs(300)).await
}

/// `cache_test_enqueue` with a deadline `within` from now.
#[cfg(test)]
pub(crate) async fn cache_test_enqueue_for(
    service: &McpService,
    request: ToolCall,
    subject: crate::auth::AuthenticatedSubject,
    within: Duration,
) -> oneshot::Receiver<CallToolResult> {
    let response_claims = ResponseClaims::reserved(service);
    let (reply, receiver) = oneshot::channel();
    let now = Instant::now();
    service
        .sender
        .send(Job {
            request,
            reply: Reply::Mcp(reply, 0, service.max_response_bytes),
            access: RequestAccess::Authenticated(subject),
            response_claims,
            strong: false,
            queued: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            early: None,
            timing: RequestTiming {
                arrived: now,
                deadline: now + within,
                cancelled: CancellationToken::new(),
            },
        })
        .await
        .unwrap();
    tool_results(receiver)
}

/// The MCP tool result of the scheduler's answer, as `call_tool` builds it.
#[cfg(test)]
fn tool_results(answer: oneshot::Receiver<Result<Value>>) -> oneshot::Receiver<CallToolResult> {
    let (sender, receiver) = oneshot::channel();
    tokio::spawn(async move {
        if let Ok(answer) = answer.await {
            let _ = sender.send(mcp::tool_result(answer));
        }
    });
    receiver
}

#[cfg(test)]
mod tests;

mod chatgpt;
pub(crate) mod compact;
mod interactive;
pub(crate) mod mcp;
mod preparation;
mod request;
mod scheduler;
mod stdio;
pub(crate) use interactive::search_as_you_type;
use preparation::*;
use request::execute;
pub(crate) use request::{RequestAccess, ToolCall, fit_search};
pub(crate) use scheduler::{serving_runtime, start, start_guarded};

/// How the reader answers a namespace that asked for room in the mirror.
#[derive(Default)]
pub(crate) struct RoomReply {
    /// Woken once room has been made.
    pub(crate) made: tokio::sync::Notify,
    /// Set when no room could be made: the next failure may ask again.
    pub(crate) denied: std::sync::atomic::AtomicBool,
}

/// How a namespace asks the reader that holds it for the room of another one
/// in the mirror: `asks` carries its `name` and where to `reply`.
pub(crate) struct Room {
    pub(crate) name: String,
    pub(crate) asks: mpsc::UnboundedSender<(String, Arc<RoomReply>)>,
    pub(crate) reply: Arc<RoomReply>,
}
pub(crate) use stdio::serve_stdio;
#[cfg(feature = "writer-support")]
pub use stdio::{serve_diagnostics, serve_folder};

#[cfg(test)]
use stdio::StdioTransport;
