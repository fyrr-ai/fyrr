use super::*;

/// Only physical line bounds: JSON-RPC parsing and error responses stay in rmcp.
struct BoundedStdin<R: tokio::io::AsyncRead + Unpin> {
    reader: tokio::io::BufReader<R>,
    line_bytes: usize,
}
impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for BoundedStdin<R> {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        out: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        use tokio::io::AsyncBufRead;
        let this = self.get_mut();
        let available = futures::ready!(std::pin::Pin::new(&mut this.reader).poll_fill_buf(cx))?;
        let count = available
            .iter()
            .position(|b| *b == b'\n')
            .map_or(available.len(), |i| i + 1)
            .min(out.remaining());
        if this.line_bytes + count > 1_048_576 {
            return std::task::Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "frame_too_large",
            )));
        }
        let newline = count > 0 && available[count - 1] == b'\n';
        out.put_slice(&available[..count]);
        std::pin::Pin::new(&mut this.reader).consume(count);
        this.line_bytes = if newline { 0 } else { this.line_bytes + count };
        std::task::Poll::Ready(Ok(()))
    }
}
pub(super) struct StdioTransport<R: tokio::io::AsyncRead, W: tokio::io::AsyncWrite> {
    pub(super) inner: rmcp::transport::async_rw::AsyncRwTransport<RoleServer, R, W>,
    pub(super) slots: Arc<tokio::sync::Semaphore>,
    pub(super) cancellations: CancellationRegistry,
    pub(super) response_claims: StdioResponseClaims,
    pub(super) mcp_format: fyrr_core::config::McpFormat,
}
impl<R, W> rmcp::transport::Transport<RoleServer> for StdioTransport<R, W>
where
    R: tokio::io::AsyncRead + Send + Unpin + 'static,
    W: tokio::io::AsyncWrite + Send + Unpin + 'static,
{
    type Error = std::io::Error;
    fn send(
        &mut self,
        message: ServerJsonRpcMessage,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send + 'static {
        let key = match &message {
            ServerJsonRpcMessage::Response(response) => Some(&response.id),
            ServerJsonRpcMessage::Error(error) => error.id.as_ref(),
            _ => None,
        }
        .cloned();
        let claims = key.and_then(|key| crate::sync::lock(&self.response_claims).remove(&key));
        let send = self.inner.send(message);
        async move {
            let _claims = claims;
            send.await
        }
    }
    async fn close(&mut self) -> Result<(), Self::Error> {
        crate::sync::lock(&self.response_claims).clear();
        self.inner.close().await
    }
    async fn receive(&mut self) -> Option<ClientJsonRpcMessage> {
        loop {
            let mut message = self.inner.receive().await?;
            if let ClientJsonRpcMessage::Request(request) = &mut message {
                let key = request.id.clone();
                let duplicate = crate::sync::lock(&self.response_claims).contains_key(&key);
                if duplicate {
                    // rmcp tracks requests by ID too; never let a duplicate overwrite
                    // an executing request's cancellation or response ownership.
                    let modern = request.request.get_meta().protocol_version()
                        == Some(ProtocolVersion::V_2026_07_28);
                    let result =
                        mcp::wire_result(mcp::format_error(self.mcp_format, Busy, None), modern);
                    self.inner
                        .send(ServerJsonRpcMessage::Response(JsonRpcResponse {
                            jsonrpc: Default::default(),
                            id: request.id.clone(),
                            result: ServerResult::CallToolResult(result),
                        }))
                        .await
                        .ok()?;
                    continue;
                }
                if let ClientRequest::CallToolRequest(call) = &request.request {
                    let parsed = ToolCall::parse_in(
                        self.mcp_format,
                        &call.params.name,
                        Value::Object(call.params.arguments.clone().unwrap_or_default()),
                    );
                    let valid = parsed.is_ok();
                    request.request.extensions_mut().insert(parsed);
                    if valid {
                        let admission: StdioAdmission = Admitted::new(
                            &self.slots,
                            &self.cancellations,
                            Arc::default(),
                            ("stdio".into(), request.id.clone()),
                            CancellationToken::new(),
                        )
                        .ok();
                        if let Some(admitted) = &admission {
                            crate::sync::lock(&self.response_claims)
                                .insert(request.id.clone(), admitted.claims.clone());
                        }
                        request.request.extensions_mut().insert(admission);
                    }
                }
                request.request.extensions_mut().insert(Instant::now());
            }
            if let ClientJsonRpcMessage::Notification(notification) = &mut message
                && let ClientNotification::CancelledNotification(cancel) =
                    &notification.notification
            {
                // rmcp deliberately discards cancelled responses. fyrr's contract requires
                // a bounded `cancelled` result; route the SDK-parsed notification internally.
                let mut internal = CustomNotification::new("fyrr-internal-cancellation", None);
                internal.extensions.insert(cancel.params.clone());
                notification.notification = ClientNotification::CustomNotification(internal);
            }
            return Some(message);
        }
    }
}

pub(crate) async fn serve_stdio(reader: PreparedReader) -> Result<()> {
    serve(start(reader).await?).await
}

#[cfg(feature = "writer-support")]
pub async fn serve_folder(
    config: &fyrr_core::config::Config,
    failure: std::path::PathBuf,
) -> Result<()> {
    let mut service = scheduler::launch(Arc::new(config.clone()), None, (), false, false, None);
    service.folder_failure = Some(failure);
    serve(service).await
}

fn stdin() -> BoundedStdin<tokio::io::Stdin> {
    BoundedStdin {
        reader: tokio::io::BufReader::new(tokio::io::stdin()),
        line_bytes: 0,
    }
}

/// A separate stdio session for the full build. Never part of the reader's
/// router or service. Runs one blocking call at a time. Another one waits if
/// `queue` is set and is refused as busy otherwise. The instructions are built
/// for each reply that holds them. A call gets the tool, its arguments and the
/// name that the client gives itself.
#[cfg(feature = "writer-support")]
pub async fn serve_tools(
    name: &'static str,
    instructions: Option<Arc<dyn Fn() -> String + Send + Sync>>,
    queue: bool,
    catalog: Value,
    call: impl Fn(String, Value, Option<String>) -> std::result::Result<Value, Value> + Send + 'static,
) -> Result<()> {
    struct Tools<F> {
        name: &'static str,
        instructions: Option<Arc<dyn Fn() -> String + Send + Sync>>,
        queue: bool,
        tools: ListToolsResult,
        call: Arc<tokio::sync::Mutex<F>>,
    }
    impl<F> Tools<F> {
        async fn instructions(&self) -> std::result::Result<Option<String>, rmcp::ErrorData> {
            let Some(build) = self.instructions.clone() else {
                return Ok(None);
            };
            let text = tokio::task::spawn_blocking(move || build()).await;
            text.map(Some)
                .map_err(|_| rmcp::ErrorData::internal_error("runtime_unavailable", None))
        }
    }
    impl<F> ServerHandler for Tools<F>
    where
        F: Fn(String, Value, Option<String>) -> std::result::Result<Value, Value> + Send + 'static,
    {
        fn get_info(&self) -> ServerConfig {
            let mut info = ServerConfig::default();
            info.capabilities = ServerCapabilities::builder().enable_tools().build();
            info.server_info = Implementation::new(self.name, env!("CARGO_PKG_VERSION"));
            info
        }
        async fn initialize(
            &self,
            request: InitializeRequestParams,
            context: RequestContext<RoleServer>,
        ) -> std::result::Result<InitializeResult, rmcp::ErrorData> {
            let mut result = self.negotiate_initialize(&request)?;
            context.peer.set_peer_info(request);
            result.instructions = self.instructions().await?;
            Ok(result)
        }
        async fn discover(
            &self,
            _: RequestContext<RoleServer>,
        ) -> std::result::Result<DiscoverResult, rmcp::ErrorData> {
            let versions = self.supported_protocol_versions().into_owned();
            let mut result = DiscoverResult::from_server_info(versions, self.get_info());
            result.instructions = self.instructions().await?;
            Ok(result)
        }
        async fn list_tools(
            &self,
            _: Option<PaginatedRequestParams>,
            _: RequestContext<RoleServer>,
        ) -> std::result::Result<ListToolsResult, rmcp::ErrorData> {
            Ok(self.tools.clone())
        }
        async fn call_tool(
            &self,
            request: CallToolRequestParams,
            context: RequestContext<RoleServer>,
        ) -> std::result::Result<CallToolResponse, rmcp::ErrorData> {
            let client = context.meta.client_info().map(|client| client.name);
            let client = client.or_else(|| {
                let info = context.peer.peer_info()?;
                Some(info.client_info.name.clone())
            });
            let call = if self.queue {
                self.call.clone().lock_owned().await
            } else if let Ok(call) = self.call.clone().try_lock_owned() {
                call
            } else {
                return Ok(CallToolResult::structured_error(
                    json!({"code":"busy","next":"Retry after the current check."}),
                )
                .into());
            };
            let result = tokio::task::spawn_blocking(move || {
                call(
                    request.name.into_owned(),
                    Value::Object(request.arguments.unwrap_or_default()),
                    client,
                )
            })
            .await
            .map_err(|_| rmcp::ErrorData::internal_error("runtime_unavailable", None))?;
            Ok(match result {
                Ok(value) => CallToolResult::structured(value),
                Err(value) => CallToolResult::structured_error(value),
            }
            .into())
        }
    }
    Tools {
        name,
        instructions,
        queue,
        tools: serde_json::from_value(catalog).map_err(|_| TransportUnavailable)?,
        call: Arc::new(tokio::sync::Mutex::new(call)),
    }
    .serve((stdin(), tokio::io::stdout()))
    .await
    .map_err(|_| TransportUnavailable)?
    .waiting()
    .await
    .map_err(|_| TransportUnavailable)?;
    Ok(())
}

async fn serve(service: McpService) -> Result<()> {
    let transport = StdioTransport {
        inner: rmcp::transport::async_rw::AsyncRwTransport::new_server(
            stdin(),
            tokio::io::stdout(),
        ),
        slots: service.slots.clone(),
        cancellations: service.cancellations.clone(),
        response_claims: Arc::default(),
        mcp_format: service.mcp_format,
    };
    service.run_stdio(transport).await
}

impl McpService {
    pub(super) async fn run_stdio<R, W>(self, transport: StdioTransport<R, W>) -> Result<()>
    where
        R: tokio::io::AsyncRead + Send + Unpin + 'static,
        W: tokio::io::AsyncWrite + Send + Unpin + 'static,
    {
        let scheduler = self.sender.clone();
        tokio::select! {
            biased;
            result = async move {
                let running = self.serve(transport).await.map_err(|_| TransportUnavailable)?;
                running.waiting().await.map_err(|_| TransportUnavailable)?;
                Ok(())
            } => result,
            () = scheduler.closed() => Err(TransportUnavailable),
        }
    }
}
