use super::*;

/// The tool error of `code`, and of the member of the arguments that failed
/// when `invalid_argument` names one.
pub(super) fn tool_error(code: ReaderError, member: Option<&Member>) -> CallToolResult {
    let code = code.mcp_code();
    CallToolResult::structured_error(json!(ToolError {
        code,
        message: code.meaning().into(),
        retryable: code.retryable(),
        member: member.map(|member| member.as_str().to_owned()),
    }))
}
/// The MCP tool result of an answer of the scheduler.
pub(super) fn tool_result(answer: Result<Value>) -> CallToolResult {
    match answer {
        Ok(value) => CallToolResult::structured(value),
        Err(code) => tool_error(code, None),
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
    /// The `search` tool, with no member besides its arguments, or the JSON
    /// `query` route.
    Search(Box<QueryRequest>),
    Fetch(FetchInput),
    ListFilters(ListFiltersInput),
    Aggregate(Box<AggregateInput>),
    /// `POST /v1/namespaces/{namespace}/recall`: no MCP tool, so `parse` never
    /// makes it.
    Recall(Box<RecallInput>),
    /// `GET /v1/namespaces/{namespace}`: no MCP tool, so `parse` never makes it.
    Report,
}

impl ToolCall {
    /// The call of the MCP tool `name`, validated.
    pub(crate) fn parse(name: &str, args: Value) -> Result<Self, Refused> {
        use fyrr_core::mcp::decode;
        let call = match name {
            "search" => Self::Search(Box::new(QueryRequest::from(decode::<SearchInput>(args)?))),
            "fetch" => Self::Fetch(decode(args)?),
            "list_filters" => Self::ListFilters(decode(args)?),
            "aggregate" => Self::Aggregate(Box::new(decode(args)?)),
            _ => return Err(Refused::default()),
        };
        call.validated()
    }
    /// The call, when its arguments are valid.
    pub(crate) fn validated(self) -> Result<Self, Refused> {
        match &self {
            Self::Search(args) => args.validate(),
            Self::Fetch(args) => args.validate(),
            Self::ListFilters(args) => args.validate(),
            Self::Aggregate(args) => args.validate(),
            Self::Recall(args) => args.validate(),
            Self::Report => Ok(()),
        }?;
        Ok(self)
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
            Self::Search(args) => args.search.deadline_ms,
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
        reader.current.grant = job
            .subject
            .as_ref()
            .map(crate::auth::AuthenticatedSubject::request_grant);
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
        reader.current.grant = None;
        // A request its deadline stopped is answered now; its cleanup runs
        // once it is answered (#399 N126).
        stopped = matches!(result, Err(DeadlineExceeded));
        settle(&mut reader, granted, result).await
    };
    #[cfg(test)]
    reader.test_hooks.building_answer.wait_once().await;
    let expires = job.subject.as_ref().map(|subject| subject.expires);
    *crate::sync::lock(&job.response_claims.scratch) = reader.current.response_claim.take();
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
            Ok(value)
        }
    });
    // Sizing and encoding are synchronous. Count that work against the
    // deadline, but keep an answer completed in time even if delivery waits.
    let late = result.is_ok() && Instant::now() >= context.deadline;
    #[cfg(test)]
    reader.test_hooks.completion.wait().await;
    let result = if job
        .subject
        .as_ref()
        .is_some_and(|s| !s.grant_still_valid(fyrr_core::clock::now().timestamp()))
    {
        Err(AuthorizationUnavailable)
    } else if late {
        Err(DeadlineExceeded)
    } else {
        result
    };
    let successful = result.is_ok() && !context.cancelled.is_cancelled();
    #[cfg(test)]
    reader.test_hooks.observe_admission(&reader, false);
    let sent = job.reply.send(result).is_ok();
    if stopped {
        clean_up(&mut reader).await;
    }
    reader.current.execution_slot.take();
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
/// sized as it is `sent`.
pub(crate) fn search_answer(
    mut output: fyrr_core::mcp::SearchOutput,
    max_response_bytes: Option<usize>,
    sent: crate::response_budget::Sent,
) -> Result<Value> {
    if output.hits.is_empty() {
        output.metadata.telemetry = fyrr_core::mcp::Telemetry::default();
    }
    if let Some(max) = max_response_bytes {
        crate::response_budget::fit_response(&mut output, max, sent)?;
    }
    serde_json::to_value(output).map_err(|_| StorageUnavailable)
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
    /// Whether the scheduler has stopped taking requests.
    pub(crate) fn is_closed(&self) -> bool {
        self.sender.is_closed()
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
    ) -> Result<Value> {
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
    /// disconnect, which drops `cancelled`'s guard, cancels it.
    pub(crate) async fn call_json(
        &self,
        call: ToolCall,
        subject: Option<crate::auth::AuthenticatedSubject>,
        arrived: Instant,
        response_claims: Arc<ResponseClaims>,
        strong: bool,
    ) -> Result<Value> {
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
    }
    pub(crate) async fn publication(&self) -> Value {
        let mut readiness = self.publication.read().await.clone();
        if self.is_closed() {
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
            return tool_response(tool_error(AuthorizationUnavailable, None));
        }
        let arrived = from_http::<Instant>(&context.extensions)
            .or_else(|| context.extensions.get::<Instant>().copied())
            .unwrap_or_else(Instant::now);
        let parsed = context
            .extensions
            .get::<Result<ToolCall, Refused>>()
            .cloned()
            .or_else(|| from_http::<Result<ToolCall, Refused>>(&context.extensions));
        let call = match parsed.unwrap_or_else(|| {
            ToolCall::parse(
                &request.name,
                Value::Object(request.arguments.unwrap_or_default()),
            )
        }) {
            Ok(call) => call,
            Err(refused) => {
                return tool_response(tool_error(InvalidArgument, refused.member.as_ref()));
            }
        };
        let permit = if let Some(slot) = context.extensions.get::<StdioAdmissionSlot>() {
            match &slot.permit {
                Some(p) => p.clone(),
                None => {
                    return tool_response(tool_error(Busy, None));
                }
            }
        } else {
            match self.slots.clone().try_acquire_owned() {
                Ok(p) => Arc::new(p),
                Err(_) => {
                    return tool_response(tool_error(Busy, None));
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
                    return tool_response(tool_error(InvalidArgument, None));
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

#[cfg(test)]
mod completion_grant_tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use fyrr_core::config::ApiKeyRole;
    use fyrr_core::identity::{API_KEYS_CONTRACT_VERSION, ApiKeyGrant, ApiKeysArtifact};
    use fyrr_core::publication::ContentManifest;
    use fyrr_core::write_contract;
    use lance::Dataset;
    use object_store::{ObjectStore, ObjectStoreExt, path::Path};
    use std::sync::atomic::{AtomicUsize, Ordering};

    /// Revoking or narrowing an API key while paused at the `completion` hook
    /// (after tool execution, right before transport handoff) rejects delivery
    /// with `AuthorizationUnavailable` and zero extra storage reads.
    #[tokio::test]
    async fn completion_hook_rechecks_api_key_grant_right_before_reply_send() {
        let scratch = crate::test_support::TempDir::lance_pin("mcp-completion-grant");
        let manifest: ContentManifest = serde_json::from_str(include_str!(
            "../../../../fixtures/contracts/content-manifest/manifest.json"
        ))
        .unwrap();
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(Int64Array::from_iter_values([0]))],
        )
        .unwrap();
        let dataset = Arc::new(
            Dataset::write(
                RecordBatchIterator::new(vec![Ok(batch)], schema),
                &format!("memory://mcp-completion-grant-{}", std::process::id()),
                None,
            )
            .await
            .unwrap(),
        );
        let mut reader =
            crate::search::synthetic_reader(&scratch, dataset, Arc::default(), manifest, 1).await;

        let remote = Arc::new(object_store::memory::InMemory::new());
        let root = Path::from("namespace");
        remote
            .put(
                &root.clone().join("head.json"),
                write_contract(&reader.head).into(),
            )
            .await
            .unwrap();
        let gets = Arc::new(AtomicUsize::new(0));
        let hooked = crate::storage::hooked::Hooked::new(remote.clone()).on_get({
            let gets = gets.clone();
            move |inner, location, options| {
                let gets = gets.clone();
                async move {
                    gets.fetch_add(1, Ordering::SeqCst);
                    inner.get_opts(&location, options).await
                }
            }
        });
        let store: Arc<dyn ObjectStore> = Arc::new(hooked);
        reader.control_store = store.clone();
        let namespace = Arc::get_mut(&mut reader.namespace).unwrap();
        namespace.control_root = root.clone();
        namespace.head_cache =
            crate::storage::HeadCache::with_interval(std::time::Duration::from_secs(60));
        reader
            .namespace
            .head_cache
            .read_fresh(store.as_ref(), &root)
            .await
            .unwrap();

        let hash = format!("key:{}", "2".repeat(64));
        let api_keys = crate::storage::HeadCache::<ApiKeysArtifact>::with_file(
            std::time::Duration::from_secs(60),
            crate::storage::API_KEYS_FILE,
        );
        let keys_root = Path::from("");
        let publish_keys = |roles: &[ApiKeyRole]| {
            let bytes = write_contract(&ApiKeysArtifact {
                schema_version: API_KEYS_CONTRACT_VERSION,
                keys: vec![ApiKeyGrant {
                    subject: hash.clone(),
                    roles: roles.to_vec(),
                    namespace_prefix: None,
                }],
            });
            let remote = remote.clone();
            async move {
                remote
                    .put(&Path::from("api-keys.json"), bytes.into())
                    .await
                    .unwrap();
            }
        };
        publish_keys(&[ApiKeyRole::List]).await;
        api_keys
            .read_fresh(store.as_ref(), &keys_root)
            .await
            .unwrap();

        let subject = crate::auth::AuthenticatedSubject {
            key: hash.clone(),
            expires: i64::MAX,
            identity: None,
            api_key: Some(crate::auth::ApiKeyAuth {
                hash: hash.clone(),
                grant: Some(crate::auth::ApiKeyGrantCheck::new(
                    api_keys.clone(),
                    hash.clone(),
                    &[ApiKeyRole::Admin, ApiKeyRole::List],
                    &[],
                    reader.config.namespace.name.clone(),
                )),
            }),
            read_storage: false,
        };
        let make_job = |subject: crate::auth::AuthenticatedSubject| {
            let (reply, rx) = oneshot::channel();
            let now = Instant::now();
            let sem = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = Arc::new(sem.try_acquire_owned().unwrap());
            let make_timing = || RequestTiming {
                arrived: now,
                deadline: now + Duration::from_secs(10),
                cancelled: CancellationToken::new(),
                authorization_build_us: 0,
            };
            let job = Job {
                request: ToolCall::Report,
                reply,
                sent: crate::response_budget::Sent::Json,
                timing: make_timing(),
                subject: Some(subject),
                _permit: permit,
                response_claims: Arc::default(),
                recall_query_index: 0,
                strong: false,
                queued: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            };
            (job, make_timing(), rx)
        };

        // Control: valid API key delivers the report and clears `reader.current.grant`.
        let (job, timing, rx) = make_job(subject.clone());
        let (reader, _) = execute(reader, job, timing).await;
        assert!(rx.await.unwrap().is_ok());
        assert!(reader.current.grant.is_none());

        // A report can reach its deadline while building the answer.
        let hooks = reader.test_hooks.clone();
        hooks.building_answer.enabled.store(true, Ordering::SeqCst);
        tokio::time::pause();
        let (job, timing, rx) = make_job(subject.clone());
        let deadline = timing.deadline;
        let ((reader, _), ()) = tokio::join!(execute(reader, job, timing), async {
            tokio::time::timeout(
                Duration::from_secs(5),
                hooks.building_answer.entered.notified(),
            )
            .await
            .expect("execute starts building the answer");
            tokio::time::advance(deadline - Instant::now()).await;
            hooks.building_answer.release.add_permits(1);
        });
        tokio::time::resume();
        assert_eq!(rx.await.unwrap(), Err(DeadlineExceeded));

        // Pause right at `completion`, revoke the key in `api-keys.json`, and
        // release: delivery must fail with `AuthorizationUnavailable` and 0
        // extra storage reads.
        hooks.completion.enabled.store(true, Ordering::SeqCst);
        let (job, timing, rx) = make_job(subject);
        let ((reader, _), gets_before_release) =
            tokio::join!(execute(reader, job, timing), async {
                tokio::time::timeout(Duration::from_secs(5), hooks.completion.entered.notified())
                    .await
                    .expect("execute reaches completion hook");
                publish_keys(&[ApiKeyRole::Write]).await;
                api_keys
                    .read_fresh(store.as_ref(), &keys_root)
                    .await
                    .unwrap();
                let count = gets.load(Ordering::SeqCst);
                hooks.completion.enabled.store(false, Ordering::SeqCst);
                hooks.completion.release.add_permits(1);
                count
            });
        assert_eq!(rx.await.unwrap(), Err(AuthorizationUnavailable));
        assert!(reader.current.grant.is_none());
        assert_eq!(
            gets.load(Ordering::SeqCst),
            gets_before_release,
            "final completion check must perform 0 extra storage reads"
        );
    }
}
