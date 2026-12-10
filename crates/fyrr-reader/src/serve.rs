//! MCP SDK transports over one bounded, transport-independent request scheduler.
use crate::error::*;
use crate::search::PreparedReader;
use crate::telemetry::{emit, micros};
use futures::{StreamExt, stream::FuturesUnordered};
use fyrr_core::http_api::QueryRequest;
use fyrr_core::mcp::{
    AggregateInput, FetchInput, ListFiltersInput, Member, RecallInput, Refused, SearchInput,
    ToolError,
};
use lance_io::object_store::WrappingObjectStore;
use rmcp::{RoleServer, ServerHandler, ServiceExt, model::*, service::RequestContext};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc, time::Duration};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

type VersionPreparation = tokio::task::JoinHandle<Result<Option<PreparedReader>>>;

#[derive(Debug)]
struct ExecutionState {
    held: Option<tokio::sync::OwnedSemaphorePermit>,
    provider_waiting: bool,
    lexical_finished: bool,
    /// The provider has answered, or failed, and the request has taken its
    /// slot back or kept it.
    provider_answered: bool,
}
/// One request's native turn. The reader and its content pin remain owned by
/// the executing future while only this permit is released for provider wait.
#[derive(Debug)]
pub(crate) struct ExecutionSlot {
    pool: Arc<tokio::sync::Semaphore>,
    /// Wakes the scheduler, which dispatches pending requests with a permit
    /// given up here.
    released: Arc<tokio::sync::Notify>,
    state: std::sync::Mutex<ExecutionState>,
}
impl ExecutionSlot {
    fn new(
        pool: Arc<tokio::sync::Semaphore>,
        released: Arc<tokio::sync::Notify>,
        held: tokio::sync::OwnedSemaphorePermit,
    ) -> Arc<Self> {
        Arc::new(Self {
            pool,
            released,
            state: std::sync::Mutex::new(ExecutionState {
                held: Some(held),
                provider_waiting: false,
                lexical_finished: false,
                provider_answered: false,
            }),
        })
    }
    pub(crate) fn begin_provider_wait(&self) {
        let mut state = crate::sync::lock(&self.state);
        state.provider_waiting = true;
        if state.lexical_finished {
            self.release(&mut state);
        }
    }
    pub(crate) fn lexical_finished(&self) {
        let mut state = crate::sync::lock(&self.state);
        state.lexical_finished = true;
        if state.provider_waiting {
            self.release(&mut state);
        }
    }
    /// Gives the slot up for a provider wait during which the request runs
    /// nothing native; `resume` takes one back before it does.
    pub(crate) fn park(&self) {
        let mut state = crate::sync::lock(&self.state);
        state.provider_waiting = true;
        self.release(&mut state);
    }
    /// Returns the permit before waking the scheduler, so that its dispatch
    /// finds it free unless a resumer queued for it takes it first.
    fn release(&self, state: &mut ExecutionState) {
        if let Some(permit) = state.held.take() {
            drop(permit);
            self.released.notify_one();
        }
    }
    pub(crate) fn held(&self) -> bool {
        crate::sync::lock(&self.state).held.is_some()
    }
    /// Whether the provider answered before the lexical lane finished: the
    /// slot was never given up, and no longer will be.
    pub(crate) fn provider_answered(&self) -> bool {
        let state = crate::sync::lock(&self.state);
        state.provider_answered && state.held.is_some()
    }
    pub(crate) fn try_resume(&self) -> bool {
        let mut state = crate::sync::lock(&self.state);
        state.provider_waiting = false;
        state.provider_answered = true;
        if state.held.is_some() {
            return true;
        }
        if let Ok(permit) = self.pool.clone().try_acquire_owned() {
            state.held = Some(permit);
            return true;
        }
        false
    }
    pub(crate) async fn resume(&self) -> Result<()> {
        let acquire = {
            let mut state = crate::sync::lock(&self.state);
            state.provider_waiting = false;
            state.provider_answered = true;
            state.held.is_none()
        };
        if acquire {
            let permit = self.pool.clone().acquire_owned().await.map_err(|_| Busy)?;
            crate::sync::lock(&self.state).held = Some(permit);
        }
        Ok(())
    }
}
/// A slot dropped with its permit, as by a request that ends while it holds
/// the slot, wakes the scheduler as a release does.
impl Drop for ExecutionSlot {
    fn drop(&mut self) {
        let state = self
            .state
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(permit) = state.held.take() {
            drop(permit);
            self.released.notify_one();
        }
    }
}
/// Shared local resources, without ownership of a serving generation's claim.
#[derive(Clone)]
struct PreparationContext {
    reranker: Option<Arc<crate::rerank::Reranker>>,
    #[cfg(test)]
    test_hooks: Arc<TestHooks>,
    config: fyrr_core::config::Config,
    mirror: Arc<crate::mirror::MirrorStore>,
    query_embeddings: Arc<crate::embedding::QueryEmbeddings>,
    cache: Arc<std::sync::Mutex<crate::search::AuthorizationCache>>,
    budget: crate::generation::MemoryPool,
    control_backend: Arc<dyn object_store::ObjectStore>,
    control_root: object_store::path::Path,
    policy_cache: crate::storage::ArtifactCache<fyrr_core::publication::PolicyArtifact>,
    identity_cache: crate::storage::ArtifactCache<fyrr_core::identity::IndexedIdentity>,
    head_cache: crate::storage::HeadCache,
}
struct RequestTiming {
    arrived: Instant,
    deadline: Instant,
    cancelled: CancellationToken,
    authorization_build_us: u64,
}
/// Reserve stdio capacity at decoded arrival, before SDK task scheduling can reorder it.
#[derive(Clone)]
struct StdioAdmissionSlot {
    permit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    cancellation: CancellationToken,
    /// The call's entry in the cancellation registry, which goes with the
    /// request: when the call ends, or when the SDK answers it without one.
    _registration: Option<Arc<CancellationRegistration>>,
}
type CancellationRegistry =
    Arc<std::sync::Mutex<std::collections::HashMap<(String, RequestId), CancellationToken>>>;
/// Remove completed/disconnected requests without retaining identity-scoped cancellation state.
struct CancellationRegistration {
    key: (String, RequestId),
    registry: CancellationRegistry,
    token: CancellationToken,
}
impl Drop for CancellationRegistration {
    fn drop(&mut self) {
        self.token.cancel();
        if let Ok(mut registry) = self.registry.lock() {
            registry.remove(&self.key);
        }
    }
}
/// Account a response until the transport sends it or drops the disconnected body.
#[derive(Default)]
pub(crate) struct ResponseClaims {
    admission: std::sync::Mutex<Option<Arc<tokio::sync::OwnedSemaphorePermit>>>,
    scratch: std::sync::Mutex<Option<Arc<tokio::sync::OwnedSemaphorePermit>>>,
}
type StdioResponseClaims =
    Arc<std::sync::Mutex<std::collections::HashMap<RequestId, Arc<ResponseClaims>>>>;

struct Job {
    request: ToolCall,
    /// The answer, or the code it failed with. Only `call_tool` makes an MCP
    /// tool result of it.
    reply: oneshot::Sender<Result<Value>>,
    /// How the answer is sent: the response budget sizes what is sent.
    sent: crate::response_budget::Sent,
    timing: RequestTiming,
    subject: Option<crate::auth::AuthenticatedSubject>,
    _permit: Arc<tokio::sync::OwnedSemaphorePermit>,
    response_claims: Arc<ResponseClaims>,
    recall_query_index: usize,
    /// Whether the call waits for a version check that started after it
    /// arrived (`consistency: "strong"`).
    strong: bool,
    /// Set while the job waits in the channel and nobody answered it: the
    /// scheduler clears it when it takes the job, the caller when it answers
    /// a job whose deadline passed or that it left before that.
    queued: Arc<std::sync::atomic::AtomicBool>,
}
#[derive(Clone)]
pub(crate) struct McpService {
    #[cfg(test)]
    sample_events: tokio::sync::broadcast::Sender<Value>,
    #[cfg(test)]
    native_slots: Arc<tokio::sync::Semaphore>,
    http: bool,
    instructions: Option<String>,
    sender: mpsc::Sender<Job>,
    cancellations: CancellationRegistry,
    slots: Arc<tokio::sync::Semaphore>,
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
    pub(crate) scheduler_failed: tokio::sync::Notify,
    pub(crate) embedding_parked: tokio::sync::Notify,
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
    pub(crate) sample_plan: std::sync::atomic::AtomicBool,
    pub(crate) completion: TestGate,
    pub(crate) authorization_output: TestGate,
    pub(crate) admission_scan: TestGate,
    pub(crate) partition_walk: TestGate,
    pub(crate) filter_scan: TestGate,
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
                head: reader.head.clone(),
                selected: reader.admission.eligible.selected(probe.row),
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
/// The grant a request starts under: the identity and policy of the head.
type Grant = (
    fyrr_core::publication::GenerationPointer,
    fyrr_core::publication::GenerationPointer,
);
fn grant(head: &fyrr_core::publication::ServingHead) -> Grant {
    (head.identity.clone(), head.policy.clone())
}
/// The cleanup after a request that its deadline or its caller stopped, and
/// the head it read, if it read one. A parked request must not queue behind
/// native work merely to cancel: `interrupted_reading` refuses a changed
/// admission without rebuilding it if no native permit is held, and the next
/// request performs its normal binding. The cleanup ends within 1 s, as under
/// load: a mask that never finished is never served, and the next request
/// binds again.
async fn clean_up(reader: &mut PreparedReader) -> Option<Arc<fyrr_core::publication::ServingHead>> {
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
async fn settle<T>(reader: &mut PreparedReader, granted: Grant, result: Result<T>) -> Result<T> {
    if matches!(result, Err(Cancelled))
        && clean_up(reader)
            .await
            .is_some_and(|head| grant(&head) != granted)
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
    let permit = Arc::new(service.slots.clone().try_acquire_owned().unwrap());
    let (reply, receiver) = oneshot::channel();
    let now = Instant::now();
    service
        .sender
        .send(Job {
            request,
            reply,
            sent: crate::response_budget::Sent::Mcp,
            subject: Some(subject),
            _permit: permit,
            response_claims: Arc::default(),
            recall_query_index: 0,
            strong: false,
            queued: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            timing: RequestTiming {
                arrived: now,
                deadline: now + within,
                cancelled: CancellationToken::new(),
                authorization_build_us: 0,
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
#[path = "serve/tests.rs"]
mod tests;

pub(crate) mod mcp;
mod preparation;
mod recall;
mod scheduler;
mod stdio;
pub(crate) use mcp::ToolCall;
use mcp::{execute, tool_error};
use preparation::*;
pub(crate) use recall::SampleSkip;
use recall::{SampleResult, SampleWork, recall_telemetry};
pub(crate) use scheduler::{start, start_guarded};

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
pub(crate) use stdio::serve;

#[cfg(test)]
use stdio::StdioTransport;
