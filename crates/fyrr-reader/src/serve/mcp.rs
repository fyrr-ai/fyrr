use super::*;
use fyrr_core::http_api::Object;

pub(super) fn tool_error(code: ReaderError) -> CallToolResult {
    let code = code.mcp_code();
    CallToolResult::structured_error(json!(ToolError {
        code,
        message: code.meaning().into(),
        retryable: code.retryable(),
    }))
}
/// An answer as its transport sends it, made on the worker that answered:
/// an MCP tool result takes a JSON value, a JSON route sends the bytes.
#[derive(Debug, PartialEq)]
pub(crate) enum Reply {
    Mcp(Value),
    Json(Vec<u8>),
}
impl Reply {
    fn of(value: Value, sent: crate::response_budget::Sent) -> Result<Self> {
        match sent {
            crate::response_budget::Sent::Mcp => Ok(Self::Mcp(value)),
            crate::response_budget::Sent::Json => json(&value),
        }
    }
}
/// `answer` as the body of a JSON route.
fn json(answer: &impl serde::Serialize) -> Result<Reply> {
    serde_json::to_vec(answer)
        .map(Reply::Json)
        .map_err(|_| StorageUnavailable)
}
/// The MCP tool result of an answer of the scheduler.
pub(super) fn tool_result(answer: Result<Reply>) -> CallToolResult {
    match answer {
        Ok(Reply::Mcp(value)) => CallToolResult::structured(value),
        Ok(Reply::Json(_)) => unreachable!("an MCP call is answered as a value"),
        Err(code) => tool_error(code),
    }
}
/// A typed answer as JSON.
fn value(answer: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(answer).map_err(|_| StorageUnavailable)
}
/// What a call answers before its telemetry and the response budget: a search
/// stays typed until the budget has trimmed it.
enum Answer {
    Search(Box<fyrr_core::mcp::SearchOutput>),
    Other(Value),
}
#[derive(Clone, Debug)]
pub(crate) enum ToolCall {
    Search(Box<SearchInput>),
    Fetch(FetchInput),
    ListFilters(ListFiltersInput),
    Aggregate(Box<AggregateInput>),
    /// `POST /v1/namespaces/{namespace}/recall`: no MCP tool, so `parse` never
    /// makes it; `recall` does.
    Recall(Box<RecallInput>),
    /// `GET /v1/namespaces/{namespace}`: no MCP tool, so `parse` never makes it.
    Report,
}

impl ToolCall {
    pub(crate) fn parse(name: &str, args: Value) -> Result<Self> {
        let call = match name {
            "search" => Self::Search(Box::new(
                serde_json::from_value(args).map_err(|_| InvalidArgument)?,
            )),
            "fetch" => Self::Fetch(serde_json::from_value(args).map_err(|_| InvalidArgument)?),
            "list_filters" => {
                Self::ListFilters(serde_json::from_value(args).map_err(|_| InvalidArgument)?)
            }
            "aggregate" => {
                let Object(aggregate) =
                    serde_json::from_value(args).map_err(|_| InvalidArgument)?;
                Self::Aggregate(Box::new(aggregate))
            }
            _ => return Err(InvalidArgument),
        };
        match &call {
            Self::Search(args) => args.validate().map_err(|_| InvalidArgument)?,
            Self::Fetch(args) => args.validate().map_err(|_| InvalidArgument)?,
            Self::ListFilters(args) => args.validate().map_err(|_| InvalidArgument)?,
            Self::Aggregate(args) => args.validate().map_err(|_| InvalidArgument)?,
            // `recall` validated its own arguments.
            Self::Recall(_) | Self::Report => {}
        }
        Ok(call)
    }
    /// The call of the JSON `query` route: the `search` arguments and the
    /// members that are no tool arguments, validated together.
    pub(crate) fn query(args: Value, members: fyrr_core::mcp::QueryMembers) -> Result<Self> {
        let mut search: SearchInput = serde_json::from_value(args).map_err(|_| InvalidArgument)?;
        search.members = members;
        search.validate().map_err(|_| InvalidArgument)?;
        Ok(Self::Search(Box::new(search)))
    }
    /// The call of the JSON `recall` route.
    pub(crate) fn recall(args: Value) -> Result<Self> {
        let args: RecallInput = serde_json::from_value(args).map_err(|_| InvalidArgument)?;
        args.validate().map_err(|_| InvalidArgument)?;
        Ok(Self::Recall(Box::new(args)))
    }
    /// The fixed name of the tool or route, for the operator's log.
    pub(crate) const fn name(&self) -> &'static str {
        match self {
            Self::Search(_) => "search",
            Self::Fetch(_) => "fetch",
            Self::ListFilters(_) => "list_filters",
            Self::Aggregate(_) => "aggregate",
            Self::Recall(_) => "recall",
            Self::Report => "report",
        }
    }
    pub(crate) fn deadline_ms(&self) -> u32 {
        match self {
            Self::Search(args) => args.deadline_ms,
            Self::Fetch(args) => args.deadline_ms,
            Self::ListFilters(args) => args.deadline_ms,
            Self::Aggregate(args) => args.deadline_ms,
            Self::Recall(args) => args.deadline_ms,
            Self::Report => None,
        }
        .unwrap_or(fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS)
    }
}
pub(super) async fn execute(
    mut reader: PreparedReader,
    job: Job,
    context: RequestTiming,
) -> (
    PreparedReader,
    Option<(crate::search::DenseCompletion, Option<i64>)>,
) {
    let mut dense = None;
    let request = &job.request;
    let wait = u64::try_from(context.arrived.elapsed().as_millis()).unwrap_or(u64::MAX);
    crate::metrics::observe(&crate::metrics::QUEUE_WAIT, &[], context.arrived.elapsed());
    let mut stopped = false;
    let outcome = if context.cancelled.is_cancelled() {
        Err(Cancelled)
    } else if Instant::now() >= context.deadline {
        Err(DeadlineExceeded)
    } else {
        let granted = grant(&reader.head);
        let work = async {
            #[cfg(test)]
            reader.test_hooks.native_work.wait_once().await;
            match request {
                ToolCall::Search(args) => reader
                    .search_input(
                        args,
                        Some((&mut dense, job.recall_query_index)),
                        Some(context.deadline.into_std()),
                    )
                    .await
                    .map(|output| Answer::Search(Box::new(output))),
                ToolCall::Fetch(args) => {
                    reader.fetch(args).await.and_then(value).map(Answer::Other)
                }
                ToolCall::ListFilters(args) => reader
                    .list_filters(args)
                    .await
                    .and_then(value)
                    .map(Answer::Other),
                ToolCall::Aggregate(args) => reader
                    .aggregate(args)
                    .await
                    .and_then(value)
                    .map(Answer::Other),
                ToolCall::Recall(args) => reader
                    .recall(args, job.subject.as_ref().map(|subject| subject.expires))
                    .await
                    .and_then(value)
                    .map(Answer::Other),
                ToolCall::Report => reader.report().await.map(Answer::Other),
            }
        };
        let result = bounded(&context, work).await;
        // A request its deadline stopped is answered now; its cleanup runs
        // once it is answered (#399 N126).
        stopped = matches!(result, Err(DeadlineExceeded));
        settle(&mut reader, granted, result).await
    };
    let outcome =
        if job.subject.as_ref().is_some_and(|s| {
            !crate::auth::unexpired(s.expires, fyrr_core::clock::now().timestamp())
        }) {
            Err(AuthorizationUnavailable)
        } else {
            outcome
        };
    #[cfg(test)]
    reader.test_hooks.completion.wait().await;
    let successful = outcome.is_ok() && !context.cancelled.is_cancelled();
    let expires = job.subject.as_ref().map(|subject| subject.expires);
    *crate::sync::lock(&job.response_claims.scratch) = reader.response_claim.take();
    let result = outcome.and_then(|answer| match answer {
        Answer::Search(output) => {
            search_answer(*output, reader.config.reader.max_response_bytes, job.sent)
        }
        Answer::Other(mut value) => {
            let with_telemetry = !matches!(request, ToolCall::Recall(_) | ToolCall::Report);
            if with_telemetry && job.subject.is_some() {
                value["metadata"]["telemetry"]["stage_us"]["authorization_cache_build"] =
                    json!(context.authorization_build_us);
            }
            if with_telemetry {
                value["metadata"]["telemetry"]["queue_wait_ms"] = json!(wait);
                value["metadata"]["telemetry"]["stage_us"]["total"] =
                    json!(micros(context.arrived.elapsed()));
            }
            Reply::of(value, job.sent)
        }
    });
    #[cfg(test)]
    reader.test_hooks.observe_admission(&reader, false);
    let sent = job.reply.send(result).is_ok();
    if stopped {
        clean_up(&mut reader).await;
    }
    reader.execution_slot.take();
    (
        reader,
        if successful && sent {
            dense.map(|completion| (completion, expires))
        } else {
            None
        },
    )
}

/// A search's answer: without hits, no telemetry; within the response budget,
/// sized as it is `sent`, and serialized once.
pub(crate) fn search_answer(
    mut output: fyrr_core::mcp::SearchOutput,
    max_response_bytes: Option<usize>,
    sent: crate::response_budget::Sent,
) -> Result<Reply> {
    if output.hits.is_empty() {
        output.metadata.telemetry = fyrr_core::mcp::Telemetry::default();
    }
    if let Some(max) = max_response_bytes {
        crate::response_budget::fit_response(&mut output, max, sent)?;
    }
    match sent {
        crate::response_budget::Sent::Mcp => value(output).map(Reply::Mcp),
        crate::response_budget::Sent::Json => json(&output),
    }
}

impl McpService {
    /// Whether the last version check failed.
    pub(crate) async fn check_failed(&self) -> bool {
        self.publication.read().await.check_failed
    }
    /// Resolves once the scheduler has stopped taking requests: it failed.
    pub(crate) async fn closed(&self) {
        self.sender.closed().await;
    }
    pub(crate) fn cancel(&self, subject: &str, id: &RequestId) {
        if let Ok(registry) = self.cancellations.lock()
            && let Some(token) = registry.get(&(subject.to_owned(), id.clone()))
        {
            token.cancel();
        }
    }
    /// Queues one parsed call on the scheduler and waits for its result. MCP
    /// tools and the JSON routes share this path.
    #[allow(clippy::too_many_arguments)]
    async fn run(
        &self,
        call: ToolCall,
        subject: Option<crate::auth::AuthenticatedSubject>,
        arrived: Instant,
        response_claims: Arc<ResponseClaims>,
        cancelled: CancellationToken,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
        strong: bool,
        sent: crate::response_budget::Sent,
    ) -> Result<Reply> {
        let (reply, mut response) = oneshot::channel();
        let deadline = arrived + Duration::from_millis(u64::from(call.deadline_ms()));
        let queued = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let left = cancelled.clone();
        let job = Job {
            request: call,
            reply,
            sent,
            timing: RequestTiming {
                arrived,
                deadline,
                cancelled,
                authorization_build_us: 0,
            },
            subject,
            _permit: permit,
            response_claims,
            recall_query_index: 0,
            strong,
            queued: queued.clone(),
        };
        if self.sender.try_send(job).is_err() {
            return Err(Busy);
        }
        // The scheduler takes a job from the channel only while fewer than
        // `cap` wait for a worker, and answers one whose deadline passed or
        // whose caller left only once it took it. Such a job still in the
        // channel is answered here instead, when that happens: `Cancelled` for
        // a caller that left, else `DeadlineExceeded`, which is what its
        // deadline means, whatever the scheduler does by the time it takes the
        // job. The job keeps its place in the channel and its admission slot
        // until the scheduler takes it, so which jobs run, in which order, is
        // the same.
        tokio::select! {
            biased;
            answer = &mut response => return answer.unwrap_or(Err(StorageUnavailable)),
            () = left.cancelled() => {},
            () = tokio::time::sleep_until(deadline) => {},
        }
        if queued.swap(false, std::sync::atomic::Ordering::AcqRel) {
            return Err(if left.is_cancelled() {
                Cancelled
            } else {
                DeadlineExceeded
            });
        }
        response.await.unwrap_or(Err(StorageUnavailable))
    }
    /// An authenticated HTTP call without an MCP request ID: the caller's
    /// disconnect, which drops `cancelled`'s guard, cancels it. The answer is
    /// the body.
    pub(crate) async fn call_json(
        &self,
        call: ToolCall,
        subject: Option<crate::auth::AuthenticatedSubject>,
        arrived: Instant,
        response_claims: Arc<ResponseClaims>,
        strong: bool,
    ) -> Result<Vec<u8>> {
        if subject.is_none() {
            return Err(AuthorizationUnavailable);
        }
        let Ok(permit) = self.slots.clone().try_acquire_owned() else {
            return Err(Busy);
        };
        let permit = Arc::new(permit);
        *crate::sync::lock(&response_claims.admission) = Some(permit.clone());
        let cancelled = CancellationToken::new();
        let _cancel_on_drop = cancelled.clone().drop_guard();
        self.run(
            call,
            subject,
            arrived,
            response_claims,
            cancelled,
            permit,
            strong,
            crate::response_budget::Sent::Json,
        )
        .await
        .map(|reply| match reply {
            Reply::Json(body) => body,
            Reply::Mcp(_) => unreachable!("a JSON call is answered as bytes"),
        })
    }
    pub(crate) async fn publication(&self) -> Value {
        let mut readiness = self.publication.read().await.clone();
        if self.sender.is_closed() {
            readiness.ready = false;
        }
        readiness.into_wire()
    }
    /// Asks the scheduler to warm the version it serves, if it has not, and to
    /// stay awake for it, no longer than `until`.
    pub(crate) fn prewarm(&self, until: Instant) -> Result<()> {
        match self.prewarm.try_send(until) {
            // A full queue holds the same request.
            Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Busy),
        }
    }
    pub(crate) async fn refresh(&self) -> Result<Value> {
        let (tx, rx) = oneshot::channel();
        self.reload.try_send(tx).map_err(|_| Busy)?;
        rx.await.map_err(|_| StorageUnavailable)?
    }
}
impl ServerHandler for McpService {
    fn supported_protocol_versions(&self) -> std::borrow::Cow<'static, [ProtocolVersion]> {
        std::borrow::Cow::Owned(vec![
            ProtocolVersion::V_2025_11_25,
            ProtocolVersion::V_2025_06_18,
            ProtocolVersion::V_2025_03_26,
        ])
    }

    fn get_info(&self) -> ServerConfig {
        let mut info = ServerConfig::default();
        info.protocol_version = ProtocolVersion::V_2025_11_25;
        info.capabilities = ServerCapabilities::builder().enable_tools().build();
        info.server_info = Implementation::new("fyrr", env!("CARGO_PKG_VERSION"));
        info.instructions.clone_from(&self.instructions);
        info
    }
    async fn on_cancelled(
        &self,
        notification: CancelledNotificationParam,
        context: rmcp::service::NotificationContext<RoleServer>,
    ) {
        let subject = from_http::<crate::auth::AuthenticatedSubject>(&context.extensions)
            .map_or_else(|| "stdio".into(), |s| s.key);
        if let Some(id) = notification.request_id {
            self.cancel(&subject, &id);
        }
    }
    async fn on_custom_notification(
        &self,
        notification: CustomNotification,
        context: rmcp::service::NotificationContext<RoleServer>,
    ) {
        if notification.method == "fyrr-internal-cancellation"
            && let Some(cancel) = context
                .extensions
                .get::<CancelledNotificationParam>()
                .cloned()
        {
            self.on_cancelled(cancel, context).await;
        }
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        // The catalog is the same for every request of the process: built on
        // the first, cloned for the others.
        static TOOLS: std::sync::LazyLock<Option<ListToolsResult>> =
            std::sync::LazyLock::new(|| serde_json::from_value(fyrr_core::mcp::tools_list()).ok());
        TOOLS
            .clone()
            .ok_or_else(|| rmcp::ErrorData::internal_error("storage_unavailable", None))
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let subject = from_http::<crate::auth::AuthenticatedSubject>(&context.extensions);
        if self.http && subject.is_none() {
            return tool_response(tool_error(AuthorizationUnavailable));
        }
        let arrived = from_http::<Instant>(&context.extensions)
            .or_else(|| context.extensions.get::<Instant>().copied())
            .unwrap_or_else(Instant::now);
        let parsed = context
            .extensions
            .get::<Result<ToolCall>>()
            .cloned()
            .or_else(|| from_http::<Result<ToolCall>>(&context.extensions));
        let call = match parsed.unwrap_or_else(|| {
            ToolCall::parse(
                &request.name,
                Value::Object(request.arguments.unwrap_or_default()),
            )
        }) {
            Ok(call) => call,
            Err(code) => return tool_response(tool_error(code)),
        };
        let permit = if let Some(slot) = context.extensions.get::<StdioAdmissionSlot>() {
            match &slot.permit {
                Some(p) => p.clone(),
                None => {
                    return tool_response(tool_error(Busy));
                }
            }
        } else {
            match self.slots.clone().try_acquire_owned() {
                Ok(p) => Arc::new(p),
                Err(_) => {
                    return tool_response(tool_error(Busy));
                }
            }
        };
        let response_claims = context
            .extensions
            .get::<Arc<ResponseClaims>>()
            .cloned()
            .or_else(|| from_http::<Arc<ResponseClaims>>(&context.extensions))
            .unwrap_or_default();
        *crate::sync::lock(&response_claims.admission) = Some(permit.clone());
        let key = (
            subject
                .as_ref()
                .map_or_else(|| "stdio".into(), |s| s.key.clone()),
            context.id.clone(),
        );
        // A stdio call was registered as it arrived, and its registration
        // goes with the request; any other call registers here.
        let (cancellation, _registration) =
            if let Some(slot) = context.extensions.get::<StdioAdmissionSlot>() {
                (slot.cancellation.clone(), None)
            } else {
                let mut registry = self.cancellations.lock().map_err(|_| {
                    rmcp::ErrorData::internal_error("authorization_unavailable", None)
                })?;
                if registry.contains_key(&key) {
                    return tool_response(tool_error(InvalidArgument));
                }
                registry.insert(key.clone(), context.ct.clone());
                let registration = CancellationRegistration {
                    key,
                    registry: self.cancellations.clone(),
                    token: context.ct.clone(),
                };
                (context.ct.clone(), Some(registration))
            };
        let tool = call.name();
        let answer = self
            .run(
                call,
                subject,
                arrived,
                response_claims,
                cancellation,
                permit,
                false,
                crate::response_budget::Sent::Mcp,
            )
            .await;
        if let Err(code) = answer {
            code.log_if_renamed(tool);
        }
        tool_response(tool_result(answer))
    }
}
/// A value the HTTP transport stored on the request parts; stdio has none.
pub(super) fn from_http<T: Clone + Send + Sync + 'static>(
    extensions: &rmcp::model::Extensions,
) -> Option<T> {
    extensions
        .get::<axum::http::request::Parts>()
        .and_then(|parts| parts.extensions.get::<T>())
        .cloned()
}

pub(crate) fn tool_response(
    mut value: CallToolResult,
) -> Result<CallToolResponse, rmcp::ErrorData> {
    // Preserve the original wire contract; SDK builders default to an explicit result type.
    value.result_type = None;
    Ok(value.into())
}
