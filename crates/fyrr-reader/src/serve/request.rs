//! Request validation, subject binding and execution shared by HTTP and MCP.

use super::*;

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

impl McpService {
    /// Queues one parsed call on the scheduler and waits for its result. MCP
    /// tools and the JSON routes share this path.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run<T>(
        &self,
        call: ToolCall,
        subject: Option<crate::auth::AuthenticatedSubject>,
        arrived: Instant,
        response_claims: Arc<ResponseClaims>,
        cancelled: CancellationToken,
        permit: Arc<tokio::sync::OwnedSemaphorePermit>,
        strong: bool,
        channel: fn(oneshot::Sender<Result<T>>) -> Reply,
    ) -> Result<T> {
        let (reply, mut response) = oneshot::channel();
        let deadline = arrived + Duration::from_millis(u64::from(call.deadline_ms()));
        let queued = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let left = cancelled.clone();
        let job = Job {
            request: call,
            reply: channel(reply),
            timing: RequestTiming {
                arrived,
                deadline,
                cancelled,
            },
            subject,
            _permit: permit,
            response_claims,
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
            Reply::Json,
        )
        .await
    }
}

impl Job {
    /// Stdio already has a principal. An HTTP report reads no subject rows.
    pub(super) async fn bind(&self, reader: &mut PreparedReader) -> Result<()> {
        let Some(subject) = &self.subject else {
            return Ok(());
        };
        let needs_mask = match &self.request {
            ToolCall::Report => return Ok(()),
            ToolCall::Aggregate(_) | ToolCall::ListFilters(_) => false,
            ToolCall::Search(args) => !args.is_listing(),
            ToolCall::Fetch(_) | ToolCall::Recall(_) => true,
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
/// What a call answers before its telemetry and the response budget: a search
/// stays typed until the budget has trimmed it.
#[derive(serde::Serialize)]
#[serde(untagged)]
enum Answer {
    Search(Box<fyrr_core::mcp::SearchOutput>),
    Other(Value),
}

pub(super) type ExecutionResult = (
    PreparedReader,
    Option<(crate::search::DenseCompletion, Option<i64>)>,
);

pub(super) async fn execute(
    mut reader: PreparedReader,
    job: Job,
    selected_samples: u64,
) -> ExecutionResult {
    let mut dense = None;
    let request = &job.request;
    let timing = &job.timing;
    let authorization_build_us = reader.current.admission_build_us;
    let wait = u64::try_from(timing.arrived.elapsed().as_millis()).unwrap_or(u64::MAX);
    crate::metrics::observe(&crate::metrics::QUEUE_WAIT, &[], timing.arrived.elapsed());
    let mut stopped = false;
    let outcome = if timing.cancelled.is_cancelled() {
        Err(Cancelled)
    } else if Instant::now() >= timing.deadline {
        Err(DeadlineExceeded)
    } else {
        let granted = reader.head.clone();
        reader.current.grant = job
            .subject
            .as_ref()
            .map(crate::auth::AuthenticatedSubject::request_grant);
        let work = async {
            #[cfg(test)]
            reader.test_hooks.native_work.wait_once().await;
            match request {
                ToolCall::Search(args) => {
                    // Keep the sampling counter's wrapping policy.
                    #[allow(clippy::cast_possible_truncation)]
                    let query_index = selected_samples as usize
                        % args.search.queries.as_ref().map_or(1, Vec::len);
                    reader
                        .search_input(
                            args,
                            Some((&mut dense, query_index)),
                            Some(timing.deadline.into_std()),
                        )
                        .await
                        .map(|output| Answer::Search(Box::new(output)))
                }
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
        let result = bounded(timing, work).await;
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
    let result = outcome.and_then(|mut answer| {
        match &mut answer {
            Answer::Search(output) => fit_search(
                output,
                reader.namespace.config.reader.max_response_bytes,
                match job.reply {
                    Reply::Json(_) => crate::response_budget::Sent::Json,
                    Reply::Mcp(_) => crate::response_budget::Sent::Mcp,
                },
            )?,
            Answer::Other(value) => {
                let with_telemetry = !matches!(request, ToolCall::Recall(_) | ToolCall::Report);
                if with_telemetry && job.subject.is_some() {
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
    let subject = job.subject.as_ref();
    let delivered = match job.reply {
        Reply::Json(tx) => {
            let bytes = result
                .and_then(|answer| serde_json::to_vec(&answer).map_err(|_| StorageUnavailable));
            deliver(&reader, timing, request, subject, tx, bytes).await
        }
        Reply::Mcp(tx) => {
            let structured = result.and_then(|answer| match answer {
                Answer::Search(output) => value(output),
                Answer::Other(value) => Ok(value),
            });
            deliver(&reader, timing, request, subject, tx, structured).await
        }
    };
    if stopped {
        clean_up(&mut reader).await;
    }
    reader.current.execution_slot.take();
    (
        reader,
        if delivered {
            dense.map(|completion| (completion, expires))
        } else {
            None
        },
    )
}

/// Finish sizing and encoding before checking the grant and sending.
async fn deliver<T>(
    reader: &PreparedReader,
    timing: &RequestTiming,
    request: &ToolCall,
    subject: Option<&crate::auth::AuthenticatedSubject>,
    reply: oneshot::Sender<Result<T>>,
    result: Result<T>,
) -> bool {
    // Sizing and encoding are synchronous. Count that work against the
    // deadline, but keep an answer completed in time even if delivery waits.
    let late = result.is_ok() && Instant::now() >= timing.deadline;
    #[cfg(test)]
    reader.test_hooks.completion.wait().await;
    let result =
        if subject.is_some_and(|s| !s.grant_still_valid(fyrr_core::clock::now().timestamp())) {
            Err(AuthorizationUnavailable)
        } else if late {
            Err(DeadlineExceeded)
        } else {
            result.and_then(|answer| {
                if matches!(request, ToolCall::Report) {
                    reader.observed_publication()?;
                } else {
                    reader.check_answer_grant()?;
                }
                Ok(answer)
            })
        };
    let successful = result.is_ok() && !timing.cancelled.is_cancelled();
    #[cfg(test)]
    reader.test_hooks.observe_admission(reader, false);
    reply.send(result).is_ok() && successful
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
                    reader.published().name().to_owned(),
                )),
            }),
            read_storage: false,
        };
        let make_job = |subject: crate::auth::AuthenticatedSubject| {
            let (reply, rx) = oneshot::channel();
            let now = Instant::now();
            let sem = Arc::new(tokio::sync::Semaphore::new(1));
            let permit = Arc::new(sem.try_acquire_owned().unwrap());
            let timing = RequestTiming {
                arrived: now,
                deadline: now + Duration::from_secs(10),
                cancelled: CancellationToken::new(),
            };
            let job = Job {
                request: ToolCall::Report,
                reply: Reply::Json(reply),
                timing,
                subject: Some(subject),
                _permit: permit,
                response_claims: Arc::default(),
                strong: false,
                queued: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            };
            (job, rx)
        };

        // Control: valid API key delivers the report and clears `reader.current.grant`.
        let (job, rx) = make_job(subject.clone());
        let (reader, _) = execute(reader, job, 0).await;
        assert!(rx.await.unwrap().is_ok());
        assert!(reader.current.grant.is_none());

        // A report can reach its deadline while building the answer.
        let hooks = reader.test_hooks.clone();
        hooks.building_answer.enabled.store(true, Ordering::SeqCst);
        tokio::time::pause();
        let (job, rx) = make_job(subject.clone());
        let deadline = job.timing.deadline;
        let ((reader, _), ()) = tokio::join!(execute(reader, job, 0), async {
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
            assert!(subject.grant_still_valid(fyrr_core::clock::now().timestamp()));
            let heads = reader.namespace.head_cache.clone();
            hooks.completion.enabled.store(true, Ordering::SeqCst);
            let (job, rx) = make_job(subject.clone());
            let ((finished, _), gets_before_release) =
                tokio::join!(execute(reader, job, 0), async {
                    tokio::time::timeout(
                        Duration::from_secs(5),
                        hooks.completion.entered.notified(),
                    )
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
