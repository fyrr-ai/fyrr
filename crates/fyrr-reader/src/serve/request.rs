//! Request validation, subject binding and execution shared by HTTP and MCP.

use super::*;
use crate::metrics::ToolOutcome;

#[derive(Clone, Debug)]
pub(crate) enum ToolCall {
    /// The `search` tool, with no member besides its arguments, or the JSON
    /// `query` route.
    Search(Box<QueryRequest>),
    Fetch(FetchInput),
    ChatgptSearch(Box<QueryRequest>),
    ChatgptFetch(FetchInput, Box<fyrr_core::mcp::chatgpt::Place>),
    ListFilters(ListFiltersInput),
    Aggregate(Box<AggregateInput>),
    /// `POST /v1/namespaces/{namespace}/recall`: no MCP tool, so `parse` never
    /// makes it.
    Recall(Box<RecallInput>),
    /// `GET /v1/namespaces/{namespace}`: no MCP tool, so `parse` never makes it.
    Report,
}

impl ToolCall {
    /// The call, when its arguments are valid.
    pub(crate) fn validated(self) -> Result<Self, Refused> {
        match &self {
            Self::Search(args) | Self::ChatgptSearch(args) => args.validate(),
            Self::Fetch(args) | Self::ChatgptFetch(args, _) => args.validate(),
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
            Self::Search(_) | Self::ChatgptSearch(_) => "search",
            Self::Fetch(_) | Self::ChatgptFetch(..) => "fetch",
            Self::ListFilters(_) => "list_filters",
            Self::Aggregate(_) => "aggregate",
            Self::Recall(_) => "recall",
            Self::Report => "report",
        }
    }
    pub(crate) fn deadline_ms(&self) -> u32 {
        match self {
            Self::Search(args) | Self::ChatgptSearch(args) => args.search.deadline_ms,
            Self::Fetch(args) | Self::ChatgptFetch(args, _) => args.deadline_ms,
            Self::ListFilters(args) => args.deadline_ms,
            Self::Aggregate(args) => args.deadline_ms,
            Self::Recall(args) => args.deadline_ms,
            Self::Report => None,
        }
        .unwrap_or(fyrr_core::limits::mcp::DEFAULT_DEADLINE_MS)
    }
    pub(super) fn timing(&self, arrived: Instant, cancelled: CancellationToken) -> RequestTiming {
        RequestTiming {
            arrived,
            deadline: arrived + Duration::from_millis(u64::from(self.deadline_ms())),
            cancelled,
        }
    }
}

#[derive(Clone)]
#[expect(
    clippy::large_enum_variant,
    reason = "Keep the subject inline in the bounded job queue to avoid allocating on every authenticated request"
)]
pub(crate) enum RequestAccess {
    Stdio,
    Authenticated(crate::auth::AuthenticatedSubject),
    Public,
}

impl McpService {
    /// Queues one parsed call on the scheduler and waits for its result. MCP
    /// tools and the JSON routes share this path.
    pub(super) async fn run<T>(
        &self,
        call: ToolCall,
        access: RequestAccess,
        timing: RequestTiming,
        response_claims: Arc<ResponseClaims>,
        strong: bool,
        channel: impl FnOnce(oneshot::Sender<Result<T>>) -> Reply,
    ) -> Result<T> {
        let (reply, mut response) = oneshot::channel();
        let deadline = timing.deadline;
        let queued = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let left = timing.cancelled.clone();
        let job = Job {
            request: call,
            reply: channel(reply),
            timing,
            access,
            response_claims,
            strong,
            queued: queued.clone(),
            early: None,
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
    /// HTTP MCP admission helper called by `call_tool` when no `StdioAdmission`
    /// extension is attached.
    pub(super) async fn admit_http_mcp(
        &self,
        subject: Option<&str>,
        id: RequestId,
        claims: Arc<ResponseClaims>,
        timing: &RequestTiming,
    ) -> Result<Arc<Admitted>> {
        Admitted::admit_waiting(
            &self.slots,
            &self.waiters,
            &self.sender,
            &self.cancellations,
            claims,
            (subject.unwrap_or("stdio").to_owned(), id),
            timing,
        )
        .await
    }

    /// An admitted HTTP call without an MCP request ID: the caller's
    /// disconnect, which drops `cancelled`'s guard, cancels it.
    pub(crate) async fn call_json(
        &self,
        call: ToolCall,
        access: RequestAccess,
        arrived: Instant,
        response_claims: Arc<ResponseClaims>,
        strong: bool,
    ) -> Result<Vec<u8>> {
        if matches!(access, RequestAccess::Stdio) {
            return Err(AuthorizationUnavailable);
        }
        let cancelled = CancellationToken::new();
        let _cancel_on_drop = cancelled.clone().drop_guard();
        let timing = call.timing(arrived, cancelled);
        response_claims
            .admit_waiting(&self.slots, &self.waiters, &self.sender, &timing)
            .await?;
        self.run(call, access, timing, response_claims, strong, Reply::Json)
            .await
    }
}

impl Job {
    /// Stdio already has a principal. An HTTP report reads no subject rows.
    pub(super) async fn bind(&self, reader: &mut PreparedReader) -> Result<()> {
        let subject = match &self.access {
            RequestAccess::Stdio => return Ok(()),
            RequestAccess::Public => {
                if !matches!(&self.request, ToolCall::Search(args) if args.members.diagnostics != Some(true))
                {
                    return Err(AuthorizationUnavailable);
                }
                reader.current.public = true;
                return Ok(());
            }
            RequestAccess::Authenticated(subject) => subject,
        };
        let needs_mask = match &self.request {
            ToolCall::Report => return Ok(()),
            ToolCall::Aggregate(_) | ToolCall::ListFilters(_) => false,
            ToolCall::Search(args) | ToolCall::ChatgptSearch(args) => !args.is_listing(),
            ToolCall::Fetch(_) | ToolCall::ChatgptFetch(..) | ToolCall::Recall(_) => true,
        };
        let granted = reader.head.clone();
        let bound = bounded(&self.timing, reader.bind_subject(subject, needs_mask)).await;
        settle(reader, granted, bound).await
    }
}

/// A typed answer as JSON.
fn value(answer: impl serde::Serialize) -> Result<Value> {
    serde_json::to_value(answer).map_err(|_| StorageUnavailable)
}
/// Keep search hits typed for trimming and aggregates typed so HTTP can
/// encode the groups directly without duplicating their strings in a Value.
enum Answer {
    Search(Box<fyrr_core::mcp::SearchOutput>),
    Aggregate(
        Box<fyrr_core::mcp::AggregateOutput>,
        crate::response_budget::AggregateBytes,
    ),
    Other(Value),
}

/// Answers `job` with what an early search found before it had waited so long,
/// else runs its request.
pub(super) async fn execute(
    mut reader: PreparedReader,
    job: Job,
    found: Option<(fyrr_core::mcp::SearchOutput, Duration)>,
) -> PreparedReader {
    let request = &job.request;
    reader.current.chatgpt_search = matches!(request, ToolCall::ChatgptSearch(_));
    let timing = &job.timing;
    let authorization_build_us = reader.current.admission_build_us;
    let waited = (found.as_ref()).map_or_else(|| timing.arrived.elapsed(), |found| found.1);
    let wait = u64::try_from(waited.as_millis()).unwrap_or(u64::MAX);
    crate::metrics::observe(&crate::metrics::QUEUE_WAIT, &[], waited);
    reader.current.grant = match job.access {
        RequestAccess::Authenticated(subject) => Some(subject.into_grant()),
        RequestAccess::Public | RequestAccess::Stdio => None,
    };
    let expires = reader.current.grant.as_ref().map(|grant| grant.expires);
    let mut stopped = false;
    let outcome = if timing.cancelled.is_cancelled() {
        Err(Cancelled)
    } else if Instant::now() >= timing.deadline {
        Err(DeadlineExceeded)
    } else if let Some((output, _)) = found {
        Ok(Answer::Search(Box::new(output)))
    } else {
        let granted = reader.head.clone();
        let work = async {
            #[cfg(test)]
            reader.test_hooks.native_work.wait_once().await;
            match request {
                ToolCall::Search(args) | ToolCall::ChatgptSearch(args) => reader
                    .search_input(args, Some(timing.deadline.into_std()))
                    .await
                    .map(|output| Answer::Search(Box::new(output))),
                ToolCall::Fetch(args) | ToolCall::ChatgptFetch(args, _) => {
                    if let ToolCall::ChatgptFetch(_, place) = request {
                        fyrr_storage::verify_hash(
                            &reader.namespace.config,
                            "chatgpt",
                            &place.payload,
                            &place.signature,
                        )
                        .map_err(|_| InvalidArgument)?;
                        reader.current.chatgpt_place = Some(place.revision().to_owned());
                    }
                    let output = reader.fetch(args).await?;
                    job.response_claims
                        .returned(output.documents.iter().map(|d| (&d.source_id, &d.root_id)));
                    *crate::sync::lock(&job.response_claims.outcome) = if output.document_changed {
                        ToolOutcome::Incomplete
                    } else {
                        ToolOutcome::Complete(u32::from(!output.documents.is_empty()))
                    };
                    value(output).map(Answer::Other)
                }
                ToolCall::ListFilters(args) => {
                    let output = reader.list_filters(args).await?;
                    let filters = || {
                        [&output.projects, &output.source_types, &output.authors]
                            .into_iter()
                            .chain(output.attributes.values())
                    };
                    *crate::sync::lock(&job.response_claims.outcome) = if output
                        .attributes_truncated
                        || filters().any(|f| f.status == fyrr_core::mcp::FilterStatus::TooMany)
                    {
                        ToolOutcome::Incomplete
                    } else {
                        ToolOutcome::Complete(u32::from(filters().any(|f| !f.values.is_empty())))
                    };
                    value(output).map(Answer::Other)
                }
                ToolCall::Aggregate(args) => {
                    let (output, bytes) = reader.aggregate_reserved(args).await?;
                    Ok(Answer::Aggregate(Box::new(output), bytes))
                }
                ToolCall::Recall(args) => reader
                    .recall(args, expires)
                    .await
                    .and_then(value)
                    .map(Answer::Other),
                ToolCall::Report => reader.report().await.map(Answer::Other),
            }
        };
        let result = bounded(timing, work).await;
        // A request its deadline stopped is answered now; its cleanup runs
        // once it is answered (#399 N126).
        stopped = matches!(result, Err(DeadlineExceeded));
        settle(&mut reader, granted, result).await
    };
    #[cfg(test)]
    reader.test_hooks.building_answer.wait_once().await;
    *crate::sync::lock(&job.response_claims.scratch) = reader.current.response_claim.take();
    let reader_live = reader.published().embedding().reader_live;
    let result = outcome.and_then(|mut answer| {
        match &mut answer {
            Answer::Search(output) => {
                // HTTP JSON is trimmed by `encode_json_response` in the reply arm.
                let (max, sent) = match job.reply {
                    Reply::Json(_) => (None, crate::response_budget::Sent::Json),
                    Reply::Mcp(_, _, max) => (max, crate::response_budget::Sent::Mcp),
                    Reply::McpCompact(_, _, max) => (max, crate::response_budget::Sent::McpCompact),
                };
                fit_search(output, max, sent)?;
                if !matches!(job.reply, Reply::Json(_)) {
                    job.response_claims
                        .returned(output.hits.iter().map(|h| (&h.source_id, &h.root_id)));
                    *crate::sync::lock(&job.response_claims.outcome) =
                        ToolOutcome::search(output, reader.current.ranked_hits, reader_live);
                }
            }
            Answer::Aggregate(output, _) => {
                *crate::sync::lock(&job.response_claims.outcome) =
                    ToolOutcome::Complete(u32::from(!output.groups.is_empty()));
                let telemetry = &mut output.metadata.telemetry;
                if reader.current.grant.is_some() {
                    telemetry
                        .stage_us
                        .insert("authorization_cache_build".into(), authorization_build_us);
                }
                telemetry.queue_wait_ms = wait;
                telemetry
                    .stage_us
                    .insert("total".into(), micros(timing.arrived.elapsed()));
            }
            Answer::Other(value) => {
                let with_telemetry = !matches!(request, ToolCall::Recall(_) | ToolCall::Report);
                if with_telemetry && reader.current.grant.is_some() {
                    value["metadata"]["telemetry"]["stage_us"]["authorization_cache_build"] =
                        json!(authorization_build_us);
                }
                if with_telemetry {
                    value["metadata"]["telemetry"]["queue_wait_ms"] = json!(wait);
                    value["metadata"]["telemetry"]["stage_us"]["total"] =
                        json!(micros(timing.arrived.elapsed()));
                }
            }
        }
        Ok(answer)
    });
    let claims = &job.response_claims;
    let mut aggregate = None;
    match job.reply {
        Reply::Json(tx) => {
            let bytes = result.and_then(|answer| match answer {
                Answer::Aggregate(output, mut bytes) => {
                    let json = bytes.encode_json(output)?;
                    aggregate = Some(bytes);
                    Ok(json)
                }
                Answer::Search(mut output) => {
                    let bytes = crate::response_budget::encode_json_response(
                        &mut output,
                        reader.namespace.config.reader.max_response_bytes,
                    )?;
                    claims.returned(output.hits.iter().map(|h| (&h.source_id, &h.root_id)));
                    *crate::sync::lock(&claims.outcome) =
                        ToolOutcome::search(&output, reader.current.ranked_hits, reader_live);
                    Ok(bytes)
                }
                Answer::Other(value) => serde_json::to_vec(&value).map_err(|_| StorageUnavailable),
            });
            deliver(&reader, timing, request, tx, bytes, claims, aggregate).await;
        }
        Reply::Mcp(tx, id_bytes, _) => {
            let structured = result.and_then(|answer| match answer {
                Answer::Search(output) if reader.current.chatgpt_search => {
                    let signer = fyrr_storage::Hasher::new(&reader.namespace.config);
                    let results = fyrr_core::mcp::chatgpt::SearchResults::of(&output, |payload| {
                        signer
                            .principal("chatgpt", payload)
                            .map(|tag| tag[8..].to_owned())
                    })?;
                    value(results)
                }
                Answer::Search(output) => value(output),
                Answer::Aggregate(output, mut bytes) => {
                    bytes.reserve_mcp(&output, id_bytes)?;
                    aggregate = Some(bytes);
                    value(output)
                }
                Answer::Other(value) => Ok(value),
            });
            deliver(&reader, timing, request, tx, structured, claims, aggregate).await;
        }
        Reply::McpCompact(tx, id_bytes, _) => {
            let formatted = result.and_then(|answer| match answer {
                Answer::Search(output) => Ok(compact::format_search(&output)),
                Answer::Aggregate(output, mut bytes) => {
                    // Reserve against the shared 256 MiB cap before allocating the text copy.
                    bytes.reserve_mcp(&output, id_bytes)?;
                    let text = compact::format_aggregate(&output);
                    aggregate = Some(bytes);
                    Ok(text)
                }
                Answer::Other(value) => compact::format_other(request.name(), value),
            });
            deliver(&reader, timing, request, tx, formatted, claims, aggregate).await;
        }
    }
    reader.current.grant = None;
    if stopped {
        tokio::task::yield_now().await;
        clean_up(&mut reader).await;
    }
    reader.current.public = false;
    reader.current.execution_slot.take();
    reader
}

/// Finish sizing and encoding before checking the grant and sending.
async fn deliver<T>(
    reader: &PreparedReader,
    timing: &RequestTiming,
    request: &ToolCall,
    reply: oneshot::Sender<Result<T>>,
    result: Result<T>,
    claims: &ResponseClaims,
    aggregate: Option<crate::response_budget::AggregateBytes>,
) {
    // Sizing and encoding are synchronous. Count that work against the
    // deadline, but keep an answer completed in time even if delivery waits.
    let busy = matches!(request, ToolCall::Aggregate(_)) && matches!(result, Err(Busy));
    let late = (result.is_ok() || busy) && Instant::now() >= timing.deadline;
    #[cfg(test)]
    reader.test_hooks.completion.wait().await;
    let result = if reader
        .current
        .grant
        .as_ref()
        .is_some_and(|grant| grant.verify().is_err())
    {
        Err(AuthorizationUnavailable)
    } else if late {
        Err(DeadlineExceeded)
    } else if busy && timing.cancelled.is_cancelled() {
        reader.check_answer(true).and(Err(Cancelled))
    } else if matches!(
        result,
        Err(DeadlineExceeded | Cancelled | AuthorizationUnavailable)
    ) || (result.is_err() && !reader.current.granted)
    {
        // Already settled, or refused before the request read its grant:
        // neither reveals anything about selected rows.
        result
    } else {
        // Even a scan limit error can reveal the size of the old grant.
        reader
            .check_answer(!matches!(request, ToolCall::Report))
            .and(result)
            .and_then(|answer| {
                if timing.cancelled.is_cancelled() {
                    return Err(Cancelled);
                }
                Ok(answer)
            })
    };
    #[cfg(test)]
    reader.test_hooks.observe_admission(reader, false);
    if let Some(bytes) = aggregate
        && result.is_ok()
    {
        *crate::sync::lock(&claims.scratch) = Some(Arc::new(bytes.claim));
    }
    let _ = reply.send(result);
}

/// Suppress empty search telemetry and fit the output to the transport budget.
pub(crate) fn fit_search(
    output: &mut fyrr_core::mcp::SearchOutput,
    max_response_bytes: Option<usize>,
    sent: crate::response_budget::Sent,
) -> Result<()> {
    if output.hits.is_empty() {
        output.metadata.telemetry = fyrr_core::mcp::Telemetry::default();
    }
    if let Some(max) = max_response_bytes {
        crate::response_budget::fit_response(output, max, sent)?;
    }
    Ok(())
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

    /// Replacing the namespace or narrowing an API key at the completion
    /// hook rejects the report without reading storage again.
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
                write_contract(reader.head.as_ref()).into(),
            )
            .await
            .unwrap();
        let gets = Arc::new(AtomicUsize::new(0));
        let hooked = fyrr_storage::hooked::Hooked::new(remote.clone()).on_get({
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
            crate::head_cache::HeadCache::with_interval(std::time::Duration::from_secs(60));
        reader
            .namespace
            .head_cache
            .read_fresh(store.as_ref(), &root)
            .await
            .unwrap();

        let hash = format!("key:{}", "2".repeat(64));
        let api_keys = crate::head_cache::HeadCache::<ApiKeysArtifact>::with_file(
            std::time::Duration::from_secs(60),
            fyrr_storage::API_KEYS_FILE,
        );
        let keys_root = Path::from("");
        let publish_keys = |roles: &[ApiKeyRole]| {
            let bytes = write_contract(&ApiKeysArtifact {
                limited_keys: Vec::new(),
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
            admitted: None,
            api_key: Some(crate::auth::ApiKeyAuth {
                hash: hash.clone(),
                grant: Some(
                    crate::auth::ApiKeyGrantCheck::new(
                        api_keys.clone(),
                        hash.clone(),
                        &[ApiKeyRole::Admin, ApiKeyRole::List],
                        &[],
                        reader.published().name().to_owned(),
                    )
                    .unwrap(),
                ),
            }),
            read_storage: false,
        };
        let make_job = |subject: crate::auth::AuthenticatedSubject| {
            let (reply, rx) = oneshot::channel();
            let now = Instant::now();
            let timing = RequestTiming {
                arrived: now,
                deadline: now + Duration::from_secs(10),
                cancelled: CancellationToken::new(),
            };
            let job = Job {
                request: ToolCall::Report,
                reply: Reply::Json(reply),
                timing,
                access: RequestAccess::Authenticated(subject),
                response_claims: Arc::default(),
                strong: false,
                queued: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                early: None,
            };
            (job, rx)
        };

        // Control: valid API key delivers the report and clears `reader.current.grant`.
        let (job, rx) = make_job(subject.clone());
        let reader = execute(reader, job, None).await;
        assert!(rx.await.unwrap().is_ok());
        assert!(reader.current.grant.is_none());

        // A report can reach its deadline while building the answer.
        let hooks = reader.test_hooks.clone();
        hooks.building_answer.enabled.store(true, Ordering::SeqCst);
        tokio::time::pause();
        let (job, rx) = make_job(subject.clone());
        let deadline = job.timing.deadline;
        let (reader, ()) = tokio::join!(execute(reader, job, None), async {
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

        // A key change and a namespace replacement can each invalidate a
        // completed report. Only the simulated scheduler refresh may read.
        let mut reader = reader;
        for replace in [false, true] {
            if replace {
                publish_keys(&[ApiKeyRole::List]).await;
                api_keys
                    .read_fresh(store.as_ref(), &keys_root)
                    .await
                    .unwrap();
            }
            subject.clone().into_grant().verify().unwrap();
            let heads = reader.namespace.head_cache.clone();
            hooks.completion.enabled.store(true, Ordering::SeqCst);
            let (job, rx) = make_job(subject.clone());
            let (finished, gets_before_release) = tokio::join!(execute(reader, job, None), async {
                tokio::time::timeout(Duration::from_secs(5), hooks.completion.entered.notified())
                    .await
                    .expect("execute reaches completion hook");
                if replace {
                    let mut head = heads.held_in_memory().unwrap().as_ref().clone();
                    head.incarnation = "a".repeat(32);
                    remote
                        .put(
                            &root.clone().join("head.json"),
                            write_contract(&head).into(),
                        )
                        .await
                        .unwrap();
                    heads.read_fresh(store.as_ref(), &root).await.unwrap();
                } else {
                    publish_keys(&[ApiKeyRole::Write]).await;
                    api_keys
                        .read_fresh(store.as_ref(), &keys_root)
                        .await
                        .unwrap();
                }
                let count = gets.load(Ordering::SeqCst);
                hooks.completion.enabled.store(false, Ordering::SeqCst);
                hooks.completion.release.add_permits(1);
                count
            });
            assert_eq!(
                rx.await.unwrap().unwrap_err(),
                AuthorizationUnavailable,
                "replace={replace}"
            );
            assert!(finished.current.grant.is_none());
            assert_eq!(gets.load(Ordering::SeqCst), gets_before_release);
            reader = finished;
        }
    }
}
