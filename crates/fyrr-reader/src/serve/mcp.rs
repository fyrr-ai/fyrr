use super::*;

/// The tool error of `code` formatted according to `format`.
pub(super) fn format_error(
    format: fyrr_core::config::McpFormat,
    code: ReaderError,
    member: Option<&Member>,
) -> CallToolResult {
    match format {
        fyrr_core::config::McpFormat::Structured | fyrr_core::config::McpFormat::Chatgpt => {
            tool_error(code, member)
        }
        fyrr_core::config::McpFormat::Compact => compact::tool_error(code, member),
    }
}

/// The tool error of `code`, and of the member of the arguments that failed
/// when `invalid_argument` names one.
pub(super) fn tool_error(code: ReaderError, member: Option<&Member>) -> CallToolResult {
    let message = code.tool_message().into();
    let code = code.mcp_code();
    CallToolResult::structured_error(json!(ToolError {
        code,
        message,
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

impl ToolCall {
    /// The call of the MCP tool `name`, validated.
    pub(crate) fn parse(name: &str, args: Value) -> Result<Self, Refused> {
        use fyrr_core::mcp::{RerankChoice, Retrieval, TermMatch, decode};
        let call = match name {
            "search" => {
                let mut request = QueryRequest::from(decode::<SearchInput>(args)?);
                // The tool has no arguments for what the lookup of a name needs.
                if request.search.query_match == Some(TermMatch::Identifier)
                    && request.search.queries.is_none()
                {
                    request.members.retrieval = Some(Retrieval::Lexical);
                    request.members.group_documents = Some(false);
                    request.members.rerank = Some(RerankChoice {
                        enabled: Some(false),
                        attribute: None,
                        query: None,
                    });
                }
                Self::Search(Box::new(request))
            }
            "fetch" => Self::Fetch(decode(args)?),
            "list_filters" => Self::ListFilters(decode(args)?),
            "aggregate" => Self::Aggregate(Box::new(decode(args)?)),
            _ => return Err(Refused::default()),
        };
        call.validated()
    }
    /// The call of the MCP tool `name` as `format` offers it, validated.
    pub(crate) fn parse_in(
        format: fyrr_core::config::McpFormat,
        name: &str,
        args: Value,
    ) -> Result<Self, Refused> {
        use fyrr_core::mcp::chatgpt;
        if format != fyrr_core::config::McpFormat::Chatgpt {
            return Self::parse(name, args);
        }
        let call = match name {
            "search" => {
                Self::ChatgptSearch(Box::new(QueryRequest::from(chatgpt::search_input(args)?)))
            }
            "fetch" => match chatgpt::fetch_input(args)? {
                (input, Some(place)) => Self::ChatgptFetch(input, Box::new(place)),
                (input, None) => Self::Fetch(input),
            },
            _ => return Err(Refused::default()),
        };
        call.validated()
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
    /// Whether the scheduler has stopped taking requests.
    pub(crate) fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }
    /// Cancels the open call `id` of `subject`. With several, it cannot tell which
    /// client asks: they go on, and each ends when its client disconnects.
    pub(crate) fn cancel(&self, subject: &str, id: &RequestId) {
        if let Ok(registry) = self.cancellations.lock()
            && let Some([token]) = registry
                .get(&(subject.to_owned(), id.clone()))
                .map(Vec::as_slice)
        {
            token.cancel();
        }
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
            ProtocolVersion::V_2026_07_28,
            ProtocolVersion::V_2025_11_25,
            ProtocolVersion::V_2025_06_18,
            ProtocolVersion::V_2025_03_26,
        ])
    }

    fn get_info(&self) -> ServerConfig {
        let mut info = ServerConfig::default();
        // The newest revision that can answer an initialize handshake.
        info.protocol_version = ProtocolVersion::V_2025_11_25;
        info.capabilities = ServerCapabilities::builder().enable_tools().build();
        info.server_info = server_info();
        info.instructions.clone_from(&self.instructions);
        info
    }
    async fn on_cancelled(
        &self,
        notification: CancelledNotificationParam,
        context: rmcp::service::NotificationContext<RoleServer>,
    ) {
        let subject = prepared::<crate::auth::AuthenticatedSubject>(&context.extensions)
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
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, rmcp::ErrorData> {
        // The catalog is the same for every request of a format: built on
        // the first, cloned for the others.
        static TOOLS: std::sync::LazyLock<Option<ListToolsResult>> =
            std::sync::LazyLock::new(|| serde_json::from_value(fyrr_core::mcp::tools_list()).ok());
        static TOOLS_COMPACT: std::sync::LazyLock<Option<ListToolsResult>> =
            std::sync::LazyLock::new(|| {
                serde_json::from_value(fyrr_core::mcp::tools_list_compact()).ok()
            });
        static TOOLS_CHATGPT: std::sync::LazyLock<Option<ListToolsResult>> =
            std::sync::LazyLock::new(|| {
                serde_json::from_value(fyrr_core::mcp::chatgpt::tools_list()).ok()
            });
        let tools: &Option<ListToolsResult> = match self.mcp_format {
            fyrr_core::config::McpFormat::Structured => &TOOLS,
            fyrr_core::config::McpFormat::Compact => &TOOLS_COMPACT,
            fyrr_core::config::McpFormat::Chatgpt => &TOOLS_CHATGPT,
        };
        let mut list = tools
            .clone()
            .ok_or_else(|| rmcp::ErrorData::internal_error("storage_unavailable", None))?;
        if self.publication.read().await.vectorless
            && let Some(tool) = list.tools.iter_mut().find(|t| t.name == "search")
            && let Some(description) = &mut tool.description
        {
            *description = fyrr_core::mcp::keyword_description(description).into();
        }
        // rmcp supplies resultType, ttlMs: 0 and cacheScope: private only
        // for the new revision. Attach identity to the per-request copy.
        if context.protocol_version() == Some(ProtocolVersion::V_2026_07_28) {
            list.meta = Some(server_meta());
        }
        Ok(list)
    }
    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, rmcp::ErrorData> {
        let modern = context.protocol_version() == Some(ProtocolVersion::V_2026_07_28);
        let tool_response = |value| Ok(wire_result(value, modern).into());
        let subject = prepared::<crate::auth::AuthenticatedSubject>(&context.extensions);
        if self.http && subject.is_none() {
            return tool_response(format_error(
                self.mcp_format,
                AuthorizationUnavailable,
                None,
            ));
        }
        if let Some(failure) = &self.folder_failure {
            // A warm reader may open before the new worker has even started.
            // Wait briefly for its verdict without delaying initialization.
            let pending = failure.with_extension("pending");
            let running = failure.with_extension("running");
            let until = Instant::now() + Duration::from_secs(3);
            loop {
                // Only a live writer holds the exclusive lock. Shared probes
                // cannot mistake another standby for the writer.
                let live = std::fs::File::open(&running).is_ok_and(|file| {
                    matches!(
                        file.try_lock_shared(),
                        Err(std::fs::TryLockError::WouldBlock)
                    )
                });
                let checking = !live || pending.try_exists().unwrap_or(true);
                if failure.try_exists().unwrap_or(true) {
                    return tool_response(CallToolResult::structured_error(json!(ToolError {
                        code: StorageUnavailable.mcp_code(),
                        message: "Folder scan failed. Check folder permissions and worker errors on stderr. Indexing will retry.".into(),
                        retryable: true,
                        member: None,
                    })));
                }
                if !checking {
                    break;
                }
                if Instant::now() >= until {
                    return tool_response(tool_error(PublicationUnavailable, None));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
        // The folder writer can have cleared a failure while this reader
        // still has the preceding publication. Check after the marker read.
        let folder = self.folder_failure.is_some();
        let arrived = if folder {
            Instant::now()
        } else {
            prepared::<Instant>(&context.extensions).unwrap_or_else(Instant::now)
        };
        let parsed = prepared::<Result<ToolCall, Refused>>(&context.extensions);
        let call = match parsed.unwrap_or_else(|| {
            ToolCall::parse_in(
                self.mcp_format,
                &request.name,
                Value::Object(request.arguments.unwrap_or_default()),
            )
        }) {
            Ok(call) => call,
            Err(refused) => {
                return tool_response(format_error(
                    self.mcp_format,
                    InvalidArgument,
                    refused.member.as_ref(),
                ));
            }
        };
        let (admitted, timing) = match context.extensions.get::<StdioAdmission>() {
            Some(reserved) => {
                let admitted = match reserved.clone().ok_or(Busy) {
                    Ok(admitted) => admitted,
                    Err(code) => return tool_response(format_error(self.mcp_format, code, None)),
                };
                let timing = call.timing(arrived, admitted.token.clone());
                (admitted, timing)
            }
            None => {
                let timing = call.timing(arrived, context.ct.clone());
                let admitted = match self
                    .admit_http_mcp(
                        subject.as_ref().map(|s| s.key.as_str()),
                        context.id.clone(),
                        prepared(&context.extensions).unwrap_or_default(),
                        &timing,
                    )
                    .await
                {
                    Ok(admitted) => admitted,
                    Err(AuthorizationUnavailable) => {
                        return Err(rmcp::ErrorData::internal_error(
                            "authorization_unavailable",
                            None,
                        ));
                    }
                    Err(code) => {
                        if let Some(claims) = prepared::<Arc<ResponseClaims>>(&context.extensions) {
                            *crate::sync::lock(&claims.outcome) =
                                crate::metrics::ToolOutcome::error(code.mcp_code());
                        }
                        return tool_response(format_error(self.mcp_format, code, None));
                    }
                };
                (admitted, timing)
            }
        };
        let id_bytes = if matches!(call, ToolCall::Aggregate(_)) {
            fyrr_core::limits::json_len(&context.id, fyrr_core::limits::Json::Compact)
        } else {
            0
        };
        let max = result_budget(self.max_response_bytes, modern);
        let tool = call.name();
        let id = match &call {
            ToolCall::ChatgptFetch(_, place) => Some(place.id()),
            _ => None,
        };
        let access = subject.map_or(RequestAccess::Stdio, RequestAccess::Authenticated);
        // MCP returns tool errors inside HTTP 200, even after a worker built an answer.
        let failed = |code: &ReaderError| {
            *crate::sync::lock(&admitted.claims.outcome) =
                crate::metrics::ToolOutcome::error(code.mcp_code());
            code.log_if_renamed(tool);
        };
        let result = match self.mcp_format {
            format @ (fyrr_core::config::McpFormat::Structured
            | fyrr_core::config::McpFormat::Chatgpt) => {
                let answer = self
                    .run(
                        call,
                        access,
                        timing,
                        admitted.claims.clone(),
                        folder,
                        |tx| Reply::Mcp(tx, id_bytes, max),
                    )
                    .await;
                if format == fyrr_core::config::McpFormat::Chatgpt {
                    // Formatting may still refuse an unknown ID or an oversized result.
                    let result =
                        answer.and_then(|value| chatgpt::tool_result(tool, value, id, max));
                    match result.inspect_err(failed) {
                        Ok(result) => result,
                        Err(InvalidArgument) if tool == "fetch" => tool_error(
                            InvalidArgument,
                            fyrr_core::mcp::chatgpt::unknown_id().member.as_ref(),
                        ),
                        Err(code) => tool_error(code, None),
                    }
                } else {
                    tool_result(answer.inspect_err(failed))
                }
            }
            fyrr_core::config::McpFormat::Compact => {
                let answer = self
                    .run(call, access, timing, admitted.claims.clone(), false, |tx| {
                        Reply::McpCompact(tx, id_bytes, max)
                    })
                    .await
                    .inspect_err(failed);
                compact::tool_result(answer)
            }
        };
        tool_response(result)
    }
}
/// Stdio stores prepared values on the request and HTTP on its parts.
fn prepared<T: Clone + Send + Sync + 'static>(extensions: &rmcp::model::Extensions) -> Option<T> {
    extensions
        .get::<T>()
        .or_else(|| {
            let parts = extensions.get::<axum::http::request::Parts>()?;
            parts.extensions.get::<T>()
        })
        .cloned()
}

fn server_info() -> Implementation {
    Implementation::new("fyrr", env!("CARGO_PKG_VERSION"))
}

fn server_meta() -> MetaObject {
    let mut meta = MetaObject::new();
    meta.insert(
        "io.modelcontextprotocol/serverInfo".into(),
        json!(server_info()),
    );
    meta
}

/// Duplicate stdio IDs are answered directly, outside rmcp's result shaping.
pub(crate) fn wire_result(mut value: CallToolResult, modern: bool) -> CallToolResult {
    value.result_type = modern.then_some(ResultType::COMPLETE);
    value.meta = modern.then(server_meta);
    value
}

/// Search and ChatGPT fetch size the legacy result. Reserve the extra
/// fields once, independent of the content and its text representation.
pub(crate) fn result_budget(max: Option<usize>, modern: bool) -> Option<usize> {
    static EXTRA: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        use fyrr_core::limits::{Json, json_len};
        let size = |modern| {
            json_len(
                &wire_result(CallToolResult::success(vec![]), modern),
                Json::Compact,
            )
        };
        size(true) - size(false)
    });
    max.map(|bytes| {
        if modern {
            bytes.saturating_sub(*EXTRA)
        } else {
            bytes
        }
    })
}
