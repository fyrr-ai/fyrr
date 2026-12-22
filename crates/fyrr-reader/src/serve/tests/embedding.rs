use super::*;

struct EmbeddingWire {
    write: tokio::io::WriteHalf<tokio::io::DuplexStream>,
    lines: tokio::io::Lines<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
    serving: tokio::task::JoinHandle<Result<()>>,
}
impl EmbeddingWire {
    async fn open(service: McpService) -> Self {
        let mut wire = Self::connect(service);
        wire.initialize().await;
        wire
    }
    /// A stdio client of `service` that has sent nothing yet.
    fn connect(service: McpService) -> Self {
        Self::connect_over(service, 1024 * 1024)
    }
    fn connect_over(service: McpService, buffer: usize) -> Self {
        use tokio::io::AsyncBufReadExt;
        let (client, server) = tokio::io::duplex(buffer);
        let (read, write) = tokio::io::split(server);
        let transport = StdioTransport {
            inner: rmcp::transport::async_rw::AsyncRwTransport::new_server(read, write),
            slots: service.slots.clone(),
            cancellations: service.cancellations.clone(),
            response_claims: Arc::default(),
            mcp_format: service.mcp_format,
        };
        let serving = tokio::spawn(service.run_stdio(transport));
        let (read, write) = tokio::io::split(client);
        Self {
            write,
            lines: tokio::io::BufReader::new(read).lines(),
            serving,
        }
    }
    async fn initialize(&mut self) {
        let wire = self;
        wire.send(json!({"jsonrpc":"2.0",
            "id":0,
            "method":"initialize",
            "params":{"protocolVersion":"2025-03-26",
            "capabilities":{},
            "clientInfo":{"name":"parked-embedding-test",
            "version":"1"}}}))
            .await;
        assert_eq!(wire.reply().await["id"], 0);
        wire.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}))
            .await;
    }
    async fn send(&mut self, value: Value) {
        use tokio::io::AsyncWriteExt;
        self.write
            .write_all(format!("{value}\n").as_bytes())
            .await
            .unwrap();
        self.write.flush().await.unwrap();
    }
    async fn call(&mut self, id: u32, name: &str, args: Value) {
        self.send(json!({"jsonrpc":"2.0",
            "id":id,
            "method":"tools/call",
            "params":{"name":name,
            "arguments":args}}))
            .await;
    }
    async fn reply(&mut self) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(10), self.lines.next_line())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        serde_json::from_str(&line).unwrap()
    }
    async fn cancel(&mut self, id: u32) {
        self.send(json!({"jsonrpc":"2.0",
            "method":"notifications/cancelled",
            "params":{"requestId":id,
            "reason":"test cancellation"}}))
            .await;
    }
    async fn close(self) {
        drop(self.write);
        drop(self.lines);
        self.serving.await.unwrap().unwrap();
    }
}
struct ParkedEmbedding {
    wire: EmbeddingWire,
    service: McpService,
    provider: Arc<TestGate>,
    hooks: Arc<TestHooks>,
    budget: crate::generation::MemoryPool,
    memory: Arc<tokio::sync::Semaphore>,
    baseline_memory: usize,
    /// Queries sent by `parked`; the cache keeps the vector of each.
    embedded: usize,
    probe_row: u64,
    pin: Arc<crate::mirror::MirrorLease>,
    config: fyrr_core::config::Config,
    head: fyrr_core::publication::ServingHead,
    policy: fyrr_core::publication::PolicyArtifact,
    server: tokio::task::JoinHandle<()>,
}
impl ParkedEmbedding {
    async fn open(timeout: &str) -> Self {
        Self::open_with(timeout, false).await
    }
    /// With `held_tick`, the scheduler passes only when something wakes it,
    /// and its version checks come every 30 s.
    async fn open_with(timeout: &str, held_tick: bool) -> Self {
        async fn embed(
            axum::extract::State(gate): axum::extract::State<Arc<TestGate>>,
            axum::Json(request): axum::Json<Value>,
        ) -> std::result::Result<axum::Json<Value>, axum::http::StatusCode> {
            gate.entered.notify_one();
            // A closed gate is a provider that fails, with no repeat.
            let Ok(released) = gate.release.acquire().await else {
                return Err(axum::http::StatusCode::BAD_REQUEST);
            };
            released.forget();
            let vector: Vec<f32> = (0..1024).map(|d| ((d + 7) as f32).sin()).collect();
            let data: Vec<_> = request["input"]
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(index, text)| {
                    if text
                        .as_str()
                        .is_some_and(|text| text.ends_with("invalid-f16"))
                    {
                        json!({"index":index,"embedding":vec![1e-8_f32; 1024]})
                    } else {
                        json!({"index":index,"embedding":vector})
                    }
                })
                .collect();
            Ok(axum::Json(json!({"model":"BAAI/bge-m3","data":data})))
        }

        let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("embedding fixture config");
        let mut config = fyrr_core::config::load(std::path::Path::new(&path))
            .unwrap()
            .config;
        let provider = Arc::new(TestGate::default());

        let app = axum::Router::new()
            .route(
                "/embeddings/models",
                axum::routing::get(|| async { axum::Json(json!({"data":[{"id":"BAAI/bge-m3"}]})) }),
            )
            .route("/embeddings", axum::routing::post(embed))
            .with_state(provider.clone());
        let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        config.embedding.endpoint = format!("http://{}", socket.local_addr().unwrap());
        config.embedding.reader_live = true;
        config.embedding.timeout = serde_json::from_value(json!(timeout)).unwrap();
        config.embedding.spend = Some(fyrr_core::config::SpendConfig {
            limit_microusd: 1000,
            max_call_microusd: 10,
        });
        config.reader.concurrency = 1;
        if held_tick {
            config.reader.version_check_interval = serde_json::from_value(json!("30s")).unwrap();
        }
        let server = tokio::spawn(async move {
            axum::serve(socket, app).await.unwrap();
        });
        let mut reader = PreparedReader::open(&config).await.unwrap();
        reader.prewarm().await.unwrap();
        let probe_row = reader
            .rows
            .eligible()
            .iter_addrs()
            .unwrap()
            .next()
            .unwrap()
            .into();
        let hooks = reader.test_hooks.clone();
        hooks.held_tick.store(held_tick, Ordering::SeqCst);
        let budget = reader.namespace.budget.clone();
        let memory = budget.permits.clone();
        let pin = reader.generation.publication.mirror_pin.clone();
        let head = reader.head.as_ref().clone();
        let (store, root) = fyrr_storage::namespace_store(&config).unwrap();
        let policy = (*crate::head_cache::artifact::<fyrr_core::publication::PolicyArtifact>(
            &config,
            store.as_ref(),
            &root,
            &head.incarnation,
            &head.policy,
        )
        .await
        .unwrap())
        .clone();
        let service = start(reader).await.unwrap();
        let baseline_memory = memory.available_permits();
        let wire = EmbeddingWire::open(service.clone()).await;
        Self {
            wire,
            service,
            provider,
            hooks,
            budget,
            memory,
            baseline_memory,
            embedded: 0,
            probe_row,
            pin,
            config,
            head,
            policy,
            server,
        }
    }
    fn query(id: u32) -> String {
        format!("exactneedle parked{id}")
    }
    async fn parked(&mut self, id: u32) {
        // A text of its own: a cached query vector makes no provider call.
        let args =
            json!({"query":Self::query(id),"limit":4,"output":"metadata","deadline_ms":8000});
        ToolCall::parse("search", args.clone()).unwrap();
        self.wire.call(id, "search", args).await;
        self.embedded += 1;
        tokio::time::timeout(Duration::from_secs(8), self.provider.entered.notified())
            .await
            .unwrap();
        self.wait_free_native().await;
    }
    async fn wait_free_native(&self) {
        let free = async {
            while self.service.native_slots.available_permits() != 1 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(8), free)
            .await
            .unwrap();
    }

    async fn settled(&self, pins: usize, native: usize, admission: usize) {
        let counts = || {
            (
                self.pin.request_count(),
                self.service.native_slots.available_permits(),
                self.service.slots.available_permits(),
                self.memory.available_permits(),
            )
        };
        let cached = self.embedded * crate::generation::pages(1024 * 4 + 512) as usize
            + self.budget.reclaimable_pages();
        let expected = (pins, native, admission, self.baseline_memory - cached);
        tokio::time::timeout(Duration::from_secs(8), async {
            // Worker return and response-claim release happen on separate
            // tasks. Only worker return signals request_finished.
            self.hooks.request_finished.notified().await;
            while counts() != expected {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "request did not settle (pins, native, admission, memory): expected {expected:?}, observed {:?}",
                counts()
            )
        });
    }
    async fn close(self) {
        self.wire.close().await;
        self.server.abort();
    }
}

/// A stdio call that the SDK answers before it reaches the tool, as one sent
/// before `initialize` without the protocol metadata, keeps nothing under its
/// ID: a later call with that ID runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and stdio"]
async fn a_stdio_call_refused_before_dispatch_leaves_its_id_free_on_storage() {
    use tokio::io::AsyncBufReadExt;

    let fixture = ParkedEmbedding::open("10s").await;
    // A reply cannot fit in this pipe until the client reads it.
    let mut wire = EmbeddingWire::connect_over(fixture.service.clone(), 32);
    let count = json!({"aggregations":[{"op":"count"}]});
    wire.call(7, "aggregate", count.clone()).await;
    let refused = wire.reply().await;
    assert_eq!(refused["id"], 7, "{refused}");
    assert!(refused["error"].is_object(), "{refused}");
    let key = ("stdio".to_owned(), rmcp::model::NumberOrString::Number(7));
    tokio::time::timeout(Duration::from_secs(5), async {
        while crate::sync::lock(&fixture.service.cancellations).contains_key(&key) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("no registration stays for the refused call");
    wire.initialize().await;
    fixture
        .hooks
        .native_work
        .enabled
        .store(true, Ordering::SeqCst);
    wire.call(7, "aggregate", count.clone()).await;
    tokio::time::timeout(
        Duration::from_secs(5),
        fixture.hooks.native_work.entered.notified(),
    )
    .await
    .unwrap();
    wire.call(7, "aggregate", count).await;
    let duplicate = wire.reply().await;
    assert_eq!(
        duplicate["result"]["structuredContent"]["code"], "busy",
        "{duplicate}"
    );
    fixture.hooks.native_work.release.add_permits(1);

    // Once the worker finishes, only the blocked send holds the slot.
    tokio::time::timeout(Duration::from_secs(5), async {
        fixture.hooks.request_finished.notified().await;
        assert!(!wire.lines.get_mut().fill_buf().await.unwrap().is_empty());
    })
    .await
    .unwrap();
    assert_eq!(fixture.service.slots.available_permits(), 1);
    let answered = wire.reply().await;
    assert_eq!(answered["id"], 7, "{answered}");
    assert_ne!(answered["result"]["isError"], true, "{answered}");
    let all = tokio::time::timeout(
        Duration::from_secs(5),
        fixture.service.slots.acquire_many(2),
    )
    .await
    .unwrap()
    .unwrap();
    drop(all);
    wire.close().await;
    fixture.close().await;
}

#[tokio::test]
#[ignore = "real native reader over the tools publication"]
async fn fetch_and_ranking_read_only_the_requested_payload_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").unwrap();
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    let hooks = reader.test_hooks.clone();
    let take_counts = |column: &str| {
        std::mem::take(crate::sync::lock(&hooks.takes).as_mut().unwrap())
            .into_iter()
            .filter(|(columns, _)| columns.iter().any(|name| name == column))
            .map(|(_, rows)| rows)
            .collect::<Vec<_>>()
    };
    *crate::sync::lock(&hooks.takes) = Some(vec![]);
    let ask = |value| serde_json::from_value(value).unwrap();
    let page = reader
        .fetch(&ask(json!({"source_id":"allowed","root_id":"split"})))
        .await
        .unwrap();
    assert!(page.next_cursor.is_some());
    let returned = page.documents[0].records.len();
    assert_eq!(take_counts("searchable_text"), [returned]);
    let page = reader
        .fetch(&ask(
            json!({"documents":[{"source_id":"allowed","root_id":"r2"},
        {"source_id":"allowed","root_id":"r0"},{"source_id":"allowed","root_id":"r1"}]}),
        ))
        .await
        .unwrap();
    assert_eq!(
        page.documents
            .iter()
            .map(|doc| doc.root_id.as_str())
            .collect::<Vec<_>>(),
        ["r2", "r0", "r1"]
    );
    let returned: usize = page.documents.iter().map(|doc| doc.records.len()).sum();
    assert_eq!(returned, 6);
    assert_eq!(take_counts("searchable_text"), [returned]);
    // A list of windows reads the one record of each, in one take.
    let windows: Vec<_> = page.documents[1..]
        .iter()
        .map(|doc| {
            let record = &doc.records[0];
            json!({"source_id":doc.source_id,"root_id":doc.root_id,"window":{
                "record_id":record.record_id,"revision":record.revision,"start":1,"end":3}})
        })
        .collect();
    let windowed = reader
        .fetch(&ask(json!({ "documents": windows })))
        .await
        .unwrap();
    for (served, doc) in windowed.documents.iter().zip(&page.documents[1..]) {
        let text: String = doc.records[0].text.chars().skip(1).take(2).collect();
        assert_eq!(served.records[0].text, text);
    }
    assert_eq!(windowed.documents.len(), 2);
    assert_eq!(take_counts("searchable_text"), [2]);
    let mut args: QueryRequest =
        serde_json::from_value(json!({"query":"exactneedle","output":"metadata"})).unwrap();
    args.members = serde_json::from_value(json!({
        "boosts":[{"function":"recency","attribute":"updated_at","weight":2,
            "midpoint":"1d","origin":"2026-09-27T12:00:00Z"}],
        "caps":[{"attribute":"author","max":1}]}))
    .unwrap();
    let hits = reader.search(&args).await.unwrap().hits;
    assert!(!hits.is_empty());
    let takes = crate::sync::lock(&hooks.takes);
    let ranking: Vec<_> = takes
        .as_ref()
        .unwrap()
        .iter()
        .filter(|(columns, _)| {
            columns
                .iter()
                .any(|name| name == "author" || name == "updated_at")
        })
        .collect();
    assert_eq!(ranking.len(), 1, "{ranking:?}");
    assert!(
        ["author", "updated_at"]
            .iter()
            .all(|field| ranking[0].0.iter().any(|column| column == field))
    );
}

/// A text query that gives its slot up for the provider and cannot take one
/// back before its deadline answers `deadline_exceeded` and reads nothing
/// more: hydration would wait at a gate that is never opened.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication, native scheduler and a provider that fails on request"]
async fn a_query_without_its_slot_back_answers_deadline_exceeded_on_storage() {
    let fixture = ParkedEmbedding::open("10s").await;
    let args = ToolCall::parse(
        "search",
        json!({"query": "exactneedle", "limit": 4, "output": "metadata"}),
    )
    .unwrap();
    let token = CancellationToken::new();
    let reply = submit(&fixture.service, args, Duration::from_secs(2), &token).await;
    tokio::time::timeout(Duration::from_secs(8), fixture.provider.entered.notified())
        .await
        .unwrap();
    // The request gives its slot up once its lexical lane has finished.
    let taken = tokio::time::timeout(
        Duration::from_secs(8),
        fixture.service.native_slots.acquire(),
    )
    .await
    .unwrap()
    .unwrap();
    fixture
        .hooks
        .hydration
        .enabled
        .store(true, Ordering::SeqCst);
    fixture.provider.release.close();
    let reply = tokio::time::timeout(Duration::from_secs(8), reply)
        .await
        .unwrap()
        .unwrap();
    let answer = reply.structured_content.unwrap();
    assert_eq!(reply.is_error, Some(true), "{answer}");
    assert_eq!(answer["code"], "deadline_exceeded", "{answer}");
    assert!(fixture.hooks.hydration.enabled.load(Ordering::SeqCst));
    drop(taken);
    fixture.settled(0, 1, 2).await;
    fixture.close().await;
}

/// A request of sub-queries that waits for the provider gives its native slot
/// up meanwhile, as a single query does, and takes one back before it reads:
/// a fetch is answered while the provider stays blocked, and with the slot
/// taken it reads nothing until its deadline. Cancelled, past the provider's
/// timeout, answered by a failed provider or refused by a policy published
/// while it waited, it ends as a single query would, and gives every slot, pin
/// and claim back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication, native scheduler and a gated provider"]
async fn parked_sub_queries_leave_the_native_slot_to_other_requests_on_storage() {
    // Two uncached texts with distinct masks. Every exit must return the
    // extra mask claim as well as the batch claim to the pool.
    fn sub_queries(id: u32) -> ToolCall {
        let mut args: QueryRequest = serde_json::from_value(json!({"output": "metadata"})).unwrap();
        let except = |root: &str| json!({"field":"root_id", "op":"ne", "value":root});
        args.members = serde_json::from_value(json!({"sub_queries": [
            {"query": format!("exactneedle sub{id}a"), "limit": 2, "filter": except("missing-a")},
            {"query": format!("exactneedle sub{id}b"), "limit": 2, "filter": except("missing-b")},
        ]}))
        .unwrap();
        ToolCall::Search(Box::new(args))
    }
    async fn parked(
        fixture: &ParkedEmbedding,
        id: u32,
        deadline: Duration,
    ) -> (oneshot::Receiver<CallToolResult>, CancellationToken) {
        let token = CancellationToken::new();
        let sent = submit(&fixture.service, sub_queries(id), deadline, &token).await;
        tokio::time::timeout(Duration::from_secs(8), fixture.provider.entered.notified())
            .await
            .unwrap();
        fixture.wait_free_native().await;
        (sent, token)
    }
    async fn answer(reply: oneshot::Receiver<CallToolResult>) -> (bool, Value) {
        let reply = tokio::time::timeout(Duration::from_secs(8), reply)
            .await
            .unwrap()
            .unwrap();
        (
            reply.is_error == Some(true),
            reply.structured_content.unwrap(),
        )
    }
    // Even an empty filter is scanned once. Neither copy needs the provider.
    let fixture = ParkedEmbedding::open("10s").await;
    fixture.provider.release.close();
    let supplied = json!({"vector":vec![1.0; 1024], "limit":2});
    let empty = json!({"query":"never embed this text", "limit":2,
        "filter":{"field":"root_id", "op":"eq", "value":"no-such-root"}});
    let mut previous = None;
    let scan = &fixture.hooks.filter_scan;
    for (subs, vector_index) in [
        ([&empty, &supplied, &empty], 1),
        ([&supplied, &empty, &empty], 0),
    ] {
        let mut args: QueryRequest = serde_json::from_value(json!({"output":"metadata"})).unwrap();
        args.members = serde_json::from_value(json!({"sub_queries":subs})).unwrap();
        scan.enabled.store(true, Ordering::SeqCst);
        let reply = enqueue(&fixture.service, ToolCall::Search(Box::new(args))).await;
        tokio::time::timeout(Duration::from_secs(8), scan.entered.notified())
            .await
            .unwrap();
        scan.enabled.store(true, Ordering::SeqCst);
        scan.release.add_permits(1);
        let (failed, result) = tokio::select! {
            result = answer(reply) => result,
            () = scan.entered.notified() => panic!("repeated filter scan"),
        };
        assert!(!failed, "{result}");
        assert_eq!(result["metadata"]["degraded"], json!([]));
        let mut hits = result["hits"].as_array().unwrap().clone();
        assert!(!hits.is_empty());
        for hit in &mut hits {
            assert_eq!(
                hit.as_object_mut().unwrap().remove("query_index"),
                Some(json!(vector_index))
            );
        }
        if let Some(first) = &previous {
            assert_eq!(first, &hits);
        }
        previous = Some(hits);
    }
    assert!(futures::FutureExt::now_or_never(fixture.provider.entered.notified()).is_none());
    fixture.close().await;

    // A fetch is answered while the provider holds the sub-queries.
    let mut fixture = ParkedEmbedding::open("10s").await;
    let (mut held, _token) = parked(&fixture, 1, Duration::from_secs(10)).await;
    let fetch = ToolCall::parse("fetch", json!({"uri": "test://shared"})).unwrap();
    let fetched = enqueue(&fixture.service, fetch).await;
    let (failed, fetched) = answer(fetched).await;
    assert!(!failed, "{fetched}");
    assert!(
        held.try_recv().is_err(),
        "the sub-queries ended before the provider"
    );
    fixture.provider.release.add_permits(1);
    let (failed, answered) = answer(held).await;
    assert!(!failed, "{answered}");
    assert_eq!(answered["metadata"]["degraded"], json!([]), "{answered}");
    assert!(
        !answered["hits"].as_array().unwrap().is_empty(),
        "{answered}"
    );
    // The cache keeps the vectors of both texts.
    fixture.embedded += 2;
    fixture.settled(0, 1, 2).await;
    // Live embedding lets twice the concurrency of copies be alive: the
    // parked request's and the fetch's.
    assert_eq!(fixture.hooks.copies_max.load(Ordering::SeqCst), 2);
    fixture.close().await;

    // A fetch that waits for the slot runs as soon as the sub-queries give it
    // up for the provider, not at the scheduler's next pass (#1060).
    let mut fixture = ParkedEmbedding::open_with("10s", true).await;
    fixture
        .hooks
        .native_work
        .enabled
        .store(true, Ordering::SeqCst);
    let token = CancellationToken::new();
    let held = submit(
        &fixture.service,
        sub_queries(7),
        Duration::from_secs(10),
        &token,
    )
    .await;
    tokio::time::timeout(
        Duration::from_secs(8),
        fixture.hooks.native_work.entered.notified(),
    )
    .await
    .unwrap();
    let fetch = ToolCall::parse("fetch", json!({"uri": "test://shared"})).unwrap();
    let fetched = enqueue(&fixture.service, fetch).await;
    // The scheduler takes the fetch while the sub-queries hold the slot: then
    // only the release can wake it.
    let sender = &fixture.service.sender;
    tokio::time::timeout(Duration::from_secs(8), async {
        while sender.capacity() < sender.max_capacity() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the scheduler takes the fetch");
    fixture.hooks.native_work.release.add_permits(1);
    let (failed, fetched) = answer(fetched).await;
    assert!(!failed, "{fetched}");
    fixture.provider.release.add_permits(1);
    let (failed, answered) = answer(held).await;
    assert!(!failed, "{answered}");
    fixture.embedded += 2;
    fixture.settled(0, 1, 2).await;
    fixture.close().await;

    // Cancelled while it waits.
    let fixture = ParkedEmbedding::open("10s").await;
    let (held, token) = parked(&fixture, 3, Duration::from_secs(10)).await;
    token.cancel();
    let (failed, cancelled) = answer(held).await;
    assert!(failed, "{cancelled}");
    assert_eq!(cancelled["code"], "cancelled", "{cancelled}");
    fixture.settled(0, 1, 2).await;
    fixture.close().await;

    // The vectors are in, but another request holds the only slot: the
    // request waits for it, and reads nothing, until its deadline.
    let mut fixture = ParkedEmbedding::open("10s").await;
    let (held, _token) = parked(&fixture, 6, Duration::from_secs(2)).await;
    let taken = tokio::time::timeout(
        Duration::from_secs(8),
        fixture.service.native_slots.clone().acquire_owned(),
    )
    .await
    .unwrap()
    .unwrap();
    fixture.provider.release.add_permits(1);
    let (failed, late) = answer(held).await;
    assert!(failed, "{late}");
    assert_eq!(late["code"], "deadline_exceeded", "{late}");
    drop(taken);
    fixture.embedded += 2;
    fixture.settled(0, 1, 2).await;
    fixture.close().await;

    // The provider's timeout ends the wait, and the lexical lanes answer with
    // the slot back.
    let fixture = ParkedEmbedding::open("1s").await;
    let (held, _token) = parked(&fixture, 4, Duration::from_secs(10)).await;
    let (failed, late) = answer(held).await;
    assert!(!failed, "{late}");
    assert_eq!(late["metadata"]["degraded"], json!(["dense"]), "{late}");
    assert!(!late["hits"].as_array().unwrap().is_empty(), "{late}");
    fixture.settled(0, 1, 2).await;
    fixture.close().await;

    // A provider that fails: the lexical lanes answer, with the slot back.
    let fixture = ParkedEmbedding::open("10s").await;
    let (held, _token) = parked(&fixture, 5, Duration::from_secs(10)).await;
    fixture.provider.release.close();
    let (failed, degraded) = answer(held).await;
    assert!(!failed, "{degraded}");
    assert_eq!(
        degraded["metadata"]["degraded"],
        json!(["dense"]),
        "{degraded}"
    );
    fixture.settled(0, 1, 2).await;
    fixture.close().await;

    // A policy published while it waits refuses it. Last: the policy stays.
    let mut fixture = ParkedEmbedding::open("10s").await;
    let config = fixture.config.clone();
    let (held, _token) = parked(&fixture, 2, Duration::from_secs(10)).await;
    retire_allowed_source(&config, &mut fixture.head).await;
    fixture.provider.release.add_permits(1);
    let (failed, refused) = answer(held).await;
    assert!(failed, "{refused}");
    assert_eq!(refused["code"], "authorization_unavailable", "{refused}");
    fixture.embedded += 2;
    fixture.settled(0, 1, 2).await;
    fixture.close().await;
}

/// The vectors of a batch are decoded at the dimensions of the attribute that
/// is searched, so the claim grows with them above the built-in vector's.
#[tokio::test]
#[ignore = "real publication and the serving memory budget"]
async fn a_batch_claims_the_dimensions_of_the_attributes_it_names_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    reader.configure_publication(|config| {
        for (name, dimensions) in [("small", 8), ("large", 8192)] {
            config.namespace.settings.vectors.insert(
                name.into(),
                serde_json::from_value(json!({"dimensions": dimensions})).unwrap(),
            );
        }
    });
    // An empty filter contributes neither candidate scratch nor output space,
    // even if its vector attribute is wider than the active query's.
    let active = json!({"vector":vec![1.0; 1024], "limit":1});
    let empty = json!({"vector_attribute":"large", "vector":vec![1.0; 8192], "limit":3,
        "filter":{"field":"root_id","op":"eq","value":"no-such-root"}});
    let mut pages = Vec::new();
    for subs in [
        json!([active]),
        json!([active, empty]),
        json!([empty, active]),
    ] {
        let mut args: QueryRequest = serde_json::from_value(json!({"output":"metadata"})).unwrap();
        args.members = serde_json::from_value(json!({"sub_queries":subs})).unwrap();
        assert_eq!(reader.search(&args).await.unwrap().hits.len(), 1);
        pages.push(reader.current.response_claim.take().unwrap().num_permits());
    }
    assert_eq!(pages, [pages[0]; 3]);

    let mut claims = Vec::new();
    for attributes in [
        &[None, None][..],
        &[Some("small"), Some("small")],
        &[Some("large"), None],
        &[None, Some("large")],
    ] {
        let subs: Vec<_> = attributes
            .iter()
            .map(|attribute| {
                let dimensions = match attribute {
                    None => 1024,
                    Some("small") => 8,
                    Some(_) => 8192,
                };
                json!({"vector": vec![1.0; dimensions], "vector_attribute": attribute, "limit": 1})
            })
            .collect();
        let mut args: QueryRequest = serde_json::from_value(json!({"output": "metadata"})).unwrap();
        args.members = serde_json::from_value(json!({"sub_queries": subs})).unwrap();
        // No row holds `small` or `large`: the claim comes before the search.
        let _ = reader.search(&args).await;
        let pages = reader.current.response_claim.take().unwrap().num_permits();
        claims.push(pages as u64 * crate::generation::PAGE_BYTES);
    }
    // Two sub-queries of 1,200 candidate vectors, 8 bytes for each number,
    // though the fixture selects fewer rows: Lance decodes a batch before the
    // selection masks it.
    let vectors = |dimensions: u64| 2 * 1200 * dimensions * 8;
    let grown = vectors(8192) - vectors(1024);
    assert!(
        claims[2].abs_diff(claims[0] + grown) <= crate::generation::PAGE_BYTES,
        "{claims:?}"
    );
    assert_eq!(claims[2], claims[3]);
    // Never less than the built-in vector's.
    assert_eq!(claims[1], claims[0], "{claims:?}");

    // A listing returns the requested vector without a batch of queries.
    // Its claim must precede the take and survive through answer encoding.
    let mut listing: QueryRequest = serde_json::from_value(json!({
        "order": "updated_at", "output": "metadata", "limit": 1,
        "fields": {"include": ["vector"]}
    }))
    .unwrap();
    let pool = reader.namespace.budget.permits.clone();
    let held = pool
        .clone()
        .try_acquire_many_owned(pool.available_permits().try_into().unwrap())
        .unwrap();
    let mut plain = listing.clone();
    plain.members.fields = None;
    assert_eq!(reader.search(&plain).await.unwrap().hits.len(), 1);
    *crate::sync::lock(&reader.test_hooks.takes) = Some(Vec::new());
    assert_eq!(reader.search(&listing).await.err(), Some(Busy));
    assert!(
        crate::sync::lock(&reader.test_hooks.takes)
            .take()
            .unwrap()
            .is_empty()
    );
    drop(held);
    assert_eq!(reader.search(&listing).await.unwrap().hits.len(), 1);
    let reserved = reader.current.response_claim.take().unwrap();
    assert!(reserved.num_permits() as u64 * crate::generation::PAGE_BYTES >= 1024 * 4);
    listing.search.limit = Some(1000);
    let hits = reader.search(&listing).await.unwrap().hits.len();
    let page = reader.current.response_claim.take().unwrap();
    assert!(page.num_permits() as u64 * crate::generation::PAGE_BYTES >= hits as u64 * 1024 * 4);
    assert!(page.num_permits() <= reserved.num_permits() * hits);
}

/// A row of a multi-vector attribute decodes its whole list, so a batch claims
/// every vector of the 1,200 rows it may rescore: of the rows the caller may
/// read in the publication's `tokens` (128 dimensions), the longest.
#[tokio::test]
#[ignore = "real publication of a multi-vector attribute and the serving memory budget"]
async fn a_batch_claims_the_vectors_of_a_multi_vector_attribute_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let sub = json!({"vectors": [vec![1.0; 128]], "vector_attribute": "tokens", "limit": 1});
    let mut args: QueryRequest = serde_json::from_value(json!({"output": "metadata"})).unwrap();
    args.members = serde_json::from_value(json!({"sub_queries": [sub, sub]})).unwrap();
    let answer = reader.search(&args).await;
    let Some(claim) = reader.current.response_claim.take() else {
        panic!("no claim: {:?}", answer.err());
    };
    let claim = claim.num_permits() as u64 * crate::generation::PAGE_BYTES;
    let mut scan = reader.dataset.scan();
    scan.project(&["tokens"]).unwrap();
    scan.with_row_id()
        .with_row_id_prefilter(reader.selected_rows().as_ref().clone());
    let batch = scan.try_into_batch().await.unwrap();
    let lists = batch["tokens"]
        .as_any()
        .downcast_ref::<arrow_array::ListArray>()
        .unwrap();
    let mut lengths: Vec<u64> = (lists.value_offsets().windows(2))
        .map(|row| u64::try_from(row[1] - row[0]).unwrap())
        .collect();
    lengths.sort_unstable_by(|a, b| b.cmp(a));
    let vectors: u64 = lengths.iter().take(1200).sum();
    assert!(vectors >= 1024, "{lengths:?}");
    // Two sub-queries, 8 bytes for each number.
    assert!(
        claim >= 2 * vectors * 128 * 8,
        "{claim} < {vectors} vectors"
    );
}

/// A warm reader's flat scan decodes batches of at most 1,024 rows: an exact
/// search of the publication's 3,000 rows of one fragment takes three or more.
#[tokio::test]
#[ignore = "real publication of 3,000 rows in one fragment"]
async fn a_warm_flat_scan_decodes_bounded_batches_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    assert!(reader.generation.reservation.warm());
    *reader.test_hooks.flat_plan.lock().unwrap() = Some(String::new());
    let mut vector = vec![0.0; 1024];
    vector[1] = 1.0;
    let args: QueryRequest = serde_json::from_value(json!({
        "vector": vector, "exact": true, "limit": 1, "output": "metadata",
    }))
    .unwrap();
    reader.search(&args).await.unwrap();
    let plan = reader.test_hooks.flat_plan.lock().unwrap().take().unwrap();
    let knn = plan
        .lines()
        .find(|line| line.contains("KNNVectorDistance"))
        .unwrap_or_else(|| panic!("{plan}"));
    // DataFusion writes counts as "3000", "3.00 K" or "1.20 M".
    let metric = |name: &str| -> f64 {
        let value = knn
            .split(&format!("{name}="))
            .nth(1)
            .unwrap_or_else(|| panic!("{knn}"));
        let value = value.split([',', ']']).next().unwrap();
        let (number, unit) = value.split_once(' ').unwrap_or((value, ""));
        let scale = match unit {
            "K" => 1e3,
            "M" => 1e6,
            _ => 1.0,
        };
        number.parse::<f64>().unwrap() * scale
    };
    let (rows, batches) = (metric("output_rows"), metric("output_batches"));
    assert!(rows >= 3000.0, "{knn}");
    assert!(batches >= (rows / 1024.0).ceil(), "{knn}");
    // Lance decodes one batch ahead of the distances.
    assert!(
        plan.contains("flat read: OnePartitionMultipleThreads(1)"),
        "{plan}"
    );
}

#[tokio::test]
#[ignore = "real publication and a hybrid scan held in a synchronous poll"]
async fn a_cancelled_hybrid_scan_keeps_its_claims_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").unwrap();
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = 1;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let hooks = reader.test_hooks.clone();
    let pin = reader.generation.publication.mirror_pin.clone();
    let reservation = Arc::downgrade(&reader.generation.reservation);
    let memory = reader.namespace.budget.permits.clone();
    let service = start(reader).await.unwrap();
    let baseline_memory = memory.available_permits();
    let claims = || {
        (
            service.native_slots.available_permits(),
            reservation.strong_count(),
            pin.request_count(),
        )
    };
    assert_eq!(claims(), (1, 1, 0));
    let call = ToolCall::parse(
        "search",
        json!({
            "query": "row", "vector": vec![1.0; 1024], "exact": true, "limit": 1
        }),
    )
    .unwrap();
    hooks.hybrid_scan.enabled.store(true, Ordering::SeqCst);
    let token = CancellationToken::new();
    let reply = submit(&service, call, Duration::from_secs(60), &token).await;
    let held = tokio::time::timeout(Duration::from_secs(20), async {
        hooks.hybrid_scan.entered.notified().await;
        token.cancel();
        let answer = reply.await;
        hooks.request_finished.notified().await;
        (answer, claims())
    })
    .await;
    hooks.hybrid_scan.release.add_permits(1);
    let (answer, during) = held.unwrap();
    assert_eq!(
        answer.unwrap().structured_content.unwrap()["code"],
        "cancelled"
    );
    // The parent has returned its reader. Only the scan still needs the
    // slot, a reference to the template's reservation and a request pin.
    assert_eq!(during, (0, 2, 1));
    drop(
        tokio::time::timeout(Duration::from_secs(10), service.native_slots.acquire())
            .await
            .unwrap()
            .unwrap(),
    );
    assert_eq!(claims(), (1, 1, 0));
    assert_eq!(memory.available_permits(), baseline_memory);

    // A cancelled filtered `sub_queries` request keeps both `response_claim`
    // and `mask_claims` held until the spawned lexical task exits, and returns
    // all memory claims before releasing the execution slot.
    let cancel_sub_queries = |second_filter: &str| {
        let mut sub_args: QueryRequest =
            serde_json::from_value(json!({"output": "metadata"})).unwrap();
        sub_args.members = serde_json::from_value(json!({
            "sub_queries": [
                {
                    "retrieval": "lexical",
                    "query": "row",
                    "filter": {"field": "root_id", "op": "ne", "value": "missing-a"},
                    "limit": 1
                },
                {
                    "retrieval": "vector",
                    "vector": vec![1.0; 1024],
                    "filter": {"field": "root_id", "op": "ne", "value": second_filter},
                    "limit": 1
                }
            ],
            "fusion": {"method": "rrf"}
        }))
        .unwrap();
        sub_args
    };
    let mut held_during = Vec::new();
    for second_filter in ["missing-a", "missing-b"] {
        hooks.hybrid_scan.enabled.store(true, Ordering::SeqCst);
        let token = CancellationToken::new();
        let reply = submit(
            &service,
            ToolCall::Search(Box::new(cancel_sub_queries(second_filter))),
            Duration::from_secs(60),
            &token,
        )
        .await;
        let held = tokio::time::timeout(Duration::from_secs(20), async {
            hooks.hybrid_scan.entered.notified().await;
            token.cancel();
            let answer = reply.await;
            hooks.request_finished.notified().await;
            (answer, claims(), memory.available_permits())
        })
        .await;
        hooks.hybrid_scan.release.add_permits(1);
        let (answer, during, during_memory) = held.unwrap();
        assert_eq!(
            answer.unwrap().structured_content.unwrap()["code"],
            "cancelled"
        );
        assert_eq!(during, (0, 2, 1));
        held_during.push(during_memory);
        drop(
            tokio::time::timeout(Duration::from_secs(10), service.native_slots.acquire())
                .await
                .unwrap()
                .unwrap(),
        );
        assert_eq!(claims(), (1, 1, 0));
        assert_eq!(memory.available_permits(), baseline_memory);
    }
    // One distinct filter holds `response_claim`; two distinct filters
    // additionally hold `mask_claims` for the retained row mask.
    assert!(
        held_during[0] < baseline_memory,
        "expected response_claim held: {} vs {baseline_memory}",
        held_during[0]
    );
    assert!(
        held_during[1] < held_during[0],
        "expected mask_claims held on top of response_claim: {} vs {}",
        held_during[1],
        held_during[0]
    );
}

/// Leaves `bytes` of the reader's preparation pool free while the permit lives.
fn leave_free(reader: &PreparedReader, bytes: u64) -> tokio::sync::OwnedSemaphorePermit {
    let permits = &reader.namespace.budget.permits;
    let free = u32::try_from(bytes.div_ceil(crate::generation::PAGE_BYTES)).unwrap();
    let held = u32::try_from(permits.available_permits()).unwrap() - free;
    permits.clone().try_acquire_many_owned(held).unwrap()
}

/// Two queries of the built-in vector that its index answers claim no flat scan:
/// they are admitted with 40 MiB of the pool free. Their batch claim is about
/// 37.8 MiB, and any flat scan of 1,024 dimensions claims more than the rest:
/// its top-k alone is 4.7 MiB, whatever the number of compute threads.
#[tokio::test]
#[ignore = "real publication of 3,000 rows with a vector index"]
async fn an_index_search_batch_claims_no_flat_scan_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let mut vector = vec![0.0; 1024];
    vector[1] = 1.0;
    let sub = json!({"vector": vector, "limit": 1});
    let mut args: QueryRequest = serde_json::from_value(json!({"output": "metadata"})).unwrap();
    args.members = serde_json::from_value(json!({"sub_queries": [sub, sub]})).unwrap();
    let held = leave_free(&reader, 40 << 20);
    let answer = reader.search(&args).await.unwrap();
    assert_eq!(answer.hits.len(), 2);
    let base = reader.current.response_claim.take().unwrap().num_permits();

    // The same authorized row appears twice. A single take supplies both
    // copies, but the batch must pay for both arrays before constructing them.
    args.members.fields = Some(serde_json::from_value(json!({"include":["numbers"]})).unwrap());
    assert_eq!(reader.search(&args).await.err(), Some(Busy));
    drop(held);
    let answer = reader.search(&args).await.unwrap();
    assert_eq!(answer.hits.len(), 2);
    for hit in &answer.hits {
        let Some(fyrr_core::mcp::HitAttributes::Fields(fields)) = &hit.attributes else {
            panic!("missing projected attributes");
        };
        assert_eq!(fields["numbers"].as_array().unwrap().len(), 65536);
    }
    let claim = reader.current.response_claim.take().unwrap();
    let extra = (claim.num_permits() - base) as u64 * crate::generation::PAGE_BYTES;
    assert!(
        extra >= 2 * 65536 * std::mem::size_of::<Value>() as u64 - (2 << 20),
        "{extra}"
    );
}

/// A multi-vector attribute of 8,192 dimensions whose rows hold 16 vectors each:
/// a batch of two queries is admitted with 230 MiB of the pool free. The batch
/// claims 169 MiB for the rows it rescores; its flat scan claims the vectors of
/// the table at their 4 bytes while it runs, not 8 bytes for every row a scan
/// could hold.
#[tokio::test]
#[ignore = "real publication of a multi-vector attribute and the serving memory budget"]
async fn a_wide_multi_vector_batch_is_admitted_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let mut vector = vec![0.0; 8192];
    vector[1] = 1.0;
    let sub = json!({"vectors": [vector], "vector_attribute": "wide", "limit": 1});
    let mut args: QueryRequest = serde_json::from_value(json!({"output": "metadata"})).unwrap();
    args.members = serde_json::from_value(json!({"sub_queries": [sub, sub]})).unwrap();
    let _held = leave_free(&reader, 230 << 20);
    let answer = reader.search(&args).await.unwrap();
    assert!(!answer.hits.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication, native scheduler, SDK transport and fake provider"]
async fn embedding_wait_revocation_refuses_old_authorization_on_storage() {
    use object_store::ObjectStoreExt;
    let mut fixture = ParkedEmbedding::open("10s").await;
    fixture.parked(1).await;
    let mut policy = fixture.policy.clone();
    policy.generation += 1;
    policy.fixed_grants = std::collections::BTreeMap::from([("allowed".into(), Vec::new())]);
    let bytes = fyrr_core::write_contract(&policy);
    let (store, root) = fyrr_storage::namespace_store(&fixture.config).unwrap();
    let object = "policies/embedding-wait-revoke.json";
    store
        .put(
            &object_store::path::Path::from(format!("{root}/{object}")),
            bytes.clone().into(),
        )
        .await
        .unwrap();
    fixture.head.policy = fyrr_core::publication::GenerationPointer {
        generation: policy.generation,
        object: object.into(),
        digest: crate::embedding::digest(&bytes),
    };
    store
        .put(
            &root.join("head.json"),
            fyrr_core::write_contract(&fixture.head).into(),
        )
        .await
        .unwrap();
    fixture.provider.release.add_permits(1);
    let reply = fixture.wire.reply().await;
    assert_eq!(reply["result"]["isError"], true);
    assert_eq!(
        reply["result"]["structuredContent"]["code"],
        "authorization_unavailable"
    );
    assert!(reply["result"]["structuredContent"]["hits"].is_null());
    fixture.close().await;
}

/// A policy published while a request waits on its embedding, without a
/// native slot, refuses the request when it is then cancelled: its check finds
/// the change before the reader's head records it. A cancellation that arrives
/// once the answer is encoded refuses it too, and a policy change the reader
/// has read by then still wins. An error raised before the request reads its
/// grant is answered as it is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication, fake provider and stdio cancellation"]
async fn a_policy_change_before_a_cancellation_refuses_the_request_on_storage() {
    let mut fixture = ParkedEmbedding::open("10s").await;
    let config = fixture.config.clone();
    // An error before the request reads its grant depends on no row. A
    // change of identity alone leaves the template's head behind, so the
    // error stays the caller's to correct, also when it is sent again. A
    // request that reads its grant then brings the template up to date.
    let _ = futures::FutureExt::now_or_never(fixture.hooks.request_finished.notified());
    crate::search::authorization_cache_tests::publish_identity_only(&config, &mut fixture.head)
        .await;
    fixture.service.refresh().await.unwrap();
    let unknown_group = json!({"aggregations": [{"op": "count"}], "group_by": ["missing"]});
    for (id, tool, args, code) in [
        (8, "aggregate", unknown_group.clone(), "invalid_argument"),
        (9, "aggregate", unknown_group, "invalid_argument"),
        (10, "list_filters", json!({}), "scan_limit_exceeded"),
    ] {
        fixture.wire.call(id, tool, args).await;
        let reply = fixture.wire.reply().await;
        assert_eq!(reply["id"], id);
        assert_eq!(
            reply["result"]["structuredContent"]["code"], code,
            "{reply}"
        );
        tokio::time::timeout(
            Duration::from_secs(5),
            fixture.hooks.request_finished.notified(),
        )
        .await
        .expect("the request returns its reader to the template");
    }
    // Hold both an encoded success and a scan error. The latter reveals
    // that the caller could read more documents than the configured limit.
    let list_filters = Some(("list_filters", json!({})));
    // An order key is checked only once the request has read its grant.
    let unknown_order = Some((
        "search",
        json!({"order_by": [{"field": "missing", "direction": "asc"}]}),
    ));
    for (id, call, changed, code) in [
        (3, None, false, "cancelled"),
        (4, None, true, "authorization_unavailable"),
        (5, list_filters.clone(), false, "scan_limit_exceeded"),
        (6, list_filters, true, "authorization_unavailable"),
        // Held at the hand-off, the error is replaced only by the change.
        (11, unknown_order.clone(), false, "invalid_argument"),
        (7, unknown_order, true, "authorization_unavailable"),
    ] {
        fixture
            .hooks
            .completion
            .enabled
            .store(true, Ordering::SeqCst);
        if let Some((tool, args)) = &call {
            fixture.wire.call(id, tool, args.clone()).await;
        } else {
            fixture.parked(id).await;
            fixture.provider.release.add_permits(1);
        }
        tokio::time::timeout(
            Duration::from_secs(8),
            fixture.hooks.completion.entered.notified(),
        )
        .await
        .expect("the result is held before delivery");
        if changed {
            publish_policy(&config, &mut fixture.head, |_| {}).await;
            fixture.service.refresh().await.unwrap();
        }
        if call.is_none() {
            let key = (
                "stdio".to_owned(),
                rmcp::model::NumberOrString::Number(id.into()),
            );
            let token = crate::sync::lock(&fixture.service.cancellations)[&key].clone();
            fixture.wire.cancel(id).await;
            tokio::time::timeout(Duration::from_secs(5), token.cancelled())
                .await
                .expect("the reader takes the cancellation");
        }
        fixture
            .hooks
            .completion
            .enabled
            .store(false, Ordering::SeqCst);
        fixture.hooks.completion.release.add_permits(1);
        let reply = fixture.wire.reply().await;
        assert_eq!(reply["id"], id);
        assert_eq!(
            reply["result"]["structuredContent"]["code"], code,
            "{reply}"
        );
    }
    fixture.parked(1).await;
    retire_allowed_source(&config, &mut fixture.head).await;
    fixture.wire.cancel(1).await;
    let reply = fixture.wire.reply().await;
    assert_eq!(reply["id"], 1);
    assert_eq!(
        reply["result"]["structuredContent"]["code"], "authorization_unavailable",
        "{reply}"
    );
    assert!(reply["result"]["structuredContent"]["hits"].is_null());
    fixture.close().await;
}

/// Publishes a policy generation that retires the permission-synced `allowed`
/// source: the grant change that makes a reader rebuild its admission.
async fn retire_allowed_source(
    config: &fyrr_core::config::Config,
    head: &mut fyrr_core::publication::ServingHead,
) {
    use fyrr_core::publication::RetiredSource;

    assert!(config.sources.iter().any(|source| source.id == "allowed"
        && source.permissions == fyrr_core::config::PermissionsMode::Sync));
    publish_policy(config, head, |policy| {
        policy.retired_sources.insert(
            "allowed".into(),
            RetiredSource {
                retired_at: fyrr_core::clock::now(),
                purged_at: None,
            },
        );
    })
    .await;
}

/// Publishes the policy generation that `change` makes of the current one.
async fn publish_policy(
    config: &fyrr_core::config::Config,
    head: &mut fyrr_core::publication::ServingHead,
    change: impl FnOnce(&mut fyrr_core::publication::PolicyArtifact),
) {
    use fyrr_core::publication::{GenerationPointer, PolicyArtifact};
    use object_store::ObjectStoreExt;

    let (store, root) = fyrr_storage::namespace_store(config).unwrap();
    let mut policy: PolicyArtifact = (*crate::head_cache::artifact::<PolicyArtifact>(
        config,
        store.as_ref(),
        &root,
        &head.incarnation,
        &head.policy,
    )
    .await
    .unwrap())
    .clone();
    policy.generation += 1;
    change(&mut policy);
    let bytes = fyrr_core::write_contract(&policy);
    let digest = crate::embedding::digest(&bytes);
    let object = format!("policy/{}-{}.json", policy.generation, &digest[7..]);
    store
        .put(
            &object_store::path::Path::from(format!("{root}/{object}")),
            bytes.into(),
        )
        .await
        .unwrap();
    head.policy = GenerationPointer {
        generation: policy.generation,
        object,
        digest,
    };
    store
        .put(
            &root.join("head.json"),
            fyrr_core::write_contract(head).into(),
        )
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication and stdio cancellation during admission"]
async fn cancelled_admission_rebuild_cannot_reuse_stale_stdio_mask_on_storage() {
    interrupted_admission_rebuild(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication and stdio deadline during admission"]
async fn timed_out_admission_rebuild_cannot_reuse_stale_stdio_mask_on_storage() {
    interrupted_admission_rebuild(true).await;
}

async fn interrupted_admission_rebuild(deadline: bool) {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.dedup_max_bytes = fyrr_core::units::ByteSize::kib(4);
    config.reader.concurrency = 1;
    config.embedding.reader_live = false;
    // An HTTP reader without a bound subject refuses, also where the
    // configuration names a stdio user who may read.
    let mut http = config.clone();
    http.reader.http = Some(
        serde_json::from_value(
            json!({"listen": "127.0.0.1:0", "public_url": "http://127.0.0.1:1/mcp"}),
        )
        .unwrap(),
    );
    let mut unbound = PreparedReader::open(&http).await.unwrap();
    let fetch = serde_json::from_value(json!({"uri": "test://shared"})).unwrap();
    assert_eq!(
        unbound.fetch(&fetch).await.unwrap_err(),
        AuthorizationUnavailable
    );
    let count = serde_json::from_value(json!({"aggregations": [{"op": "count"}]})).unwrap();
    assert_eq!(
        unbound.aggregate(&count).await.unwrap_err(),
        AuthorizationUnavailable
    );
    drop(unbound);
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let mut head = reader.head.as_ref().clone();
    let hooks = reader.test_hooks.clone();
    // Two opens in one reader share one page, as namespaces opened by path do.
    let mut other = PreparedReader::open_in(
        Arc::new(config.clone()),
        reader.namespace.budget.clone(),
        crate::generation::AUTHORIZATION_CACHE_MAX_BYTES,
        None,
    )
    .await
    .unwrap();
    let service = start(reader).await.unwrap();
    let mut wire = EmbeddingWire::open(service).await;
    let args = json!({"query":"exactneedle","limit":4,"output":"metadata"});
    wire.call(1, "search", args.clone()).await;
    let first = wire.reply().await;
    assert_ne!(first["result"]["isError"], true, "{first}");
    assert!(
        !first["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let list = serde_json::from_value(json!({})).unwrap();
    other.list_filters(&list).await.unwrap();
    let count = json!({"aggregations":[{"op":"count"}]});
    let mut filtered = count.clone();
    filtered["filter"] = json!({"field":"source_id","op":"eq","value":"allowed"});
    let mut stopped = filtered.clone();
    stopped["deadline_ms"] = json!(if deadline { 1000 } else { 8000 });
    hooks.filter_scan.enabled.store(true, Ordering::SeqCst);
    wire.call(9, "aggregate", stopped).await;
    tokio::time::timeout(Duration::from_secs(8), hooks.filter_scan.entered.notified())
        .await
        .expect("the count reaches its scan");
    if !deadline {
        assert_eq!(other.list_filters(&list).await.err(), Some(Busy));
        wire.cancel(9).await;
    }
    let stopped = wire.reply().await;
    assert_eq!(
        stopped["result"]["structuredContent"]["code"],
        if deadline {
            "deadline_exceeded"
        } else {
            "cancelled"
        },
        "{stopped}"
    );
    wire.call(10, "aggregate", filtered.clone()).await;
    let counted = wire.reply().await;
    assert_eq!(
        counted["result"]["structuredContent"]["groups"][0]["values"],
        json!([10]),
        "{counted}"
    );
    other.list_filters(&list).await.unwrap();
    drop(other);
    retire_allowed_source(&config, &mut head).await;
    hooks.admission_scan.enabled.store(true, Ordering::SeqCst);
    let mut interrupted = args.clone();
    interrupted["deadline_ms"] = json!(if deadline { 1000 } else { 8000 });
    wire.call(2, "search", interrupted).await;
    tokio::time::timeout(
        Duration::from_secs(8),
        hooks.admission_scan.entered.notified(),
    )
    .await
    .expect("the retired-source rebuild reaches the native scan boundary");
    if !deadline {
        wire.cancel(2).await;
    }
    let stopped = wire.reply().await;
    assert_eq!(stopped["id"], 2);
    let code = stopped["result"]["structuredContent"]["code"]
        .as_str()
        .unwrap();
    assert!(
        code == "authorization_unavailable"
            || code
                == if deadline {
                    "deadline_exceeded"
                } else {
                    "cancelled"
                },
        "{stopped}"
    );
    // After the stopped build a listing reads the new grant, with no mask.
    let listing = json!({"order":"updated_at","limit":1,"output":"metadata"});
    let mut narrowed = listing.clone();
    narrowed["sources"] = json!(["allowed"]);
    for (id, listing) in [(13, &listing), (14, &narrowed)] {
        wire.call(id, "search", listing.clone()).await;
        let listed = wire.reply().await;
        assert_ne!(listed["result"]["isError"], true, "{listed}");
        assert_eq!(
            listed["result"]["structuredContent"]["hits"],
            json!([]),
            "a listing must not see rows of the retired source"
        );
    }
    wire.call(3, "search", args.clone()).await;
    let next = wire.reply().await;
    assert_eq!(next["id"], 3);
    assert_ne!(next["result"]["isError"], true, "{next}");
    assert_eq!(
        next["result"]["structuredContent"]["hits"],
        json!([]),
        "a reused stdio worker must not expose rows from the retired source"
    );
    for (id, count) in [(11, count), (12, filtered)] {
        wire.call(id, "aggregate", count).await;
        let counted = wire.reply().await;
        assert_eq!(
            counted["result"]["structuredContent"]["groups"],
            json!([{"key": [], "values": [0]}]),
            "a count must not see rows of the retired source: {counted}"
        );
    }
    // An open grant reads the rows of the API source alone: the namespace has
    // none. Closed again, the caller lists its rows.
    for (id, open) in [(15, true), (17, false)] {
        publish_policy(&config, &mut head, |policy| {
            policy.retired_sources.clear();
            policy.settings.namespace.write_api =
                open.then(|| fyrr_core::config::WriteApiSettings {
                    text_attribute: "text".into(),
                    open,
                });
        })
        .await;
        for (id, listing) in [(id, &listing), (id + 1, &narrowed)] {
            wire.call(id, "search", listing.clone()).await;
            let listed = wire.reply().await;
            assert_eq!(
                listed["result"]["structuredContent"]["hits"]
                    .as_array()
                    .unwrap()
                    .is_empty(),
                open,
                "{listed}"
            );
        }
    }
    // The page of a listing is not the mask of its grant.
    wire.call(19, "search", args).await;
    let searched = wire.reply().await;
    let hits = searched["result"]["structuredContent"]["hits"].as_array();
    assert_eq!(hits.map(Vec::len), Some(4), "{searched}");
    wire.close().await;
}

/// A request past its deadline whose cleanup does not end within its 1 s, as
/// on a loaded host, answers `deadline_exceeded`, not
/// `authorization_unavailable`, and the reader serves the next request. It is
/// answered at its deadline, before the cleanup ends (#399 N126): main
/// answered once the cleanup gave up, a second later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication and a stdio deadline with a slow cleanup"]
async fn a_slow_cleanup_after_a_deadline_answers_deadline_exceeded_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = 1;
    config.embedding.reader_live = false;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let hooks = reader.test_hooks.clone();
    let service = start(reader).await.unwrap();
    let mut wire = EmbeddingWire::open(service).await;
    let args = json!({"query":"exactneedle","limit":4,"output":"metadata"});
    // The native work outlasts the deadline; the cleanup after it waits on a
    // gate that is never opened.
    hooks.native_work.enabled.store(true, Ordering::SeqCst);
    hooks.cleanup.enabled.store(true, Ordering::SeqCst);
    let mut late = args.clone();
    late["deadline_ms"] = json!(1000);
    let sent = std::time::Instant::now();
    wire.call(1, "search", late).await;
    let stopped = wire.reply().await;
    let answered = sent.elapsed();
    assert_eq!(stopped["id"], 1);
    // The cleanup is held for its whole second: an answer that waited for it
    // comes 2 s after the call at the earliest.
    assert!(
        answered < Duration::from_millis(1700),
        "answered {answered:?} after the call"
    );
    assert_eq!(
        stopped["result"]["structuredContent"]["code"], "deadline_exceeded",
        "{stopped}"
    );
    wire.call(2, "search", args).await;
    let next = wire.reply().await;
    assert_eq!(next["id"], 2);
    assert_ne!(next["result"]["isError"], true, "{next}");
    // The cleanup runs after the answer: with one worker, the next request
    // runs once it ended, so it reached its gate by now.
    assert!(!hooks.cleanup.enabled.load(Ordering::SeqCst));
    wire.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3, MCP stdio lifecycle and a failed native task"]
async fn stdio_terminates_after_scheduler_failure_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = 1;
    config.embedding.reader_live = false;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let hooks = reader.test_hooks.clone();
    let service = start(reader).await.unwrap();
    // Ordinary client EOF remains a successful shutdown, with the same lifecycle adapter.
    tokio::time::timeout(
        Duration::from_secs(5),
        EmbeddingWire::open(service.clone()).await.close(),
    )
    .await
    .unwrap();
    let mut wire = EmbeddingWire::open(service.clone()).await;
    let args = json!({"query":"exactneedle","limit":4,"output":"metadata"});
    wire.call(1, "search", args.clone()).await;
    let first = wire.reply().await;
    assert_ne!(first["result"]["isError"], true, "{first}");
    assert!(
        !first["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    hooks.native_work.enabled.store(true, Ordering::SeqCst);
    wire.call(2, "search", args.clone()).await;
    tokio::time::timeout(Duration::from_secs(5), hooks.native_work.entered.notified())
        .await
        .expect("request reaches the existing native-work boundary");
    // Closing this existing test gate panics only the parked request task.
    hooks.native_work.release.close();
    tokio::time::timeout(Duration::from_secs(5), service.sender.closed())
        .await
        .expect("the failed request task stops the scheduler");
    let stopped = tokio::time::timeout(Duration::from_secs(5), &mut wire.serving).await;
    if stopped.is_err() {
        // Confirm the actual wrong response, rather than inferring failure from a timer.
        wire.call(3, "search", args).await;
        for _ in 0..2 {
            let reply = tokio::time::timeout(Duration::from_secs(5), wire.reply())
                .await
                .unwrap();
            if reply["id"] == 3 {
                assert_eq!(reply["result"]["structuredContent"]["code"], "busy");
                panic!("stdio remained open and returned retryable busy after scheduler failure");
            }
        }
        panic!("failed scheduler produced no observable reply");
    }
    assert_eq!(stopped.unwrap().unwrap(), Err(TransportUnavailable));
    tokio::time::timeout(Duration::from_secs(5), async {
        while wire.lines.next_line().await.unwrap().is_some() {}
    })
    .await
    .expect("failed stdio server closes its output while the client stays connected");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3 publication, SDK transport and gated embedding before rerank refresh"]
async fn rerank_refresh_preserves_rebuilt_admission_on_storage() {
    let mut fixture = ParkedEmbedding::open("10s").await;
    assert!(fixture.config.namespace.rerank.is_some());
    *crate::sync::lock(&fixture.hooks.admission_probe) = Some(AdmissionProbe {
        row: fixture.probe_row,
        observations: Vec::new(),
    });
    let readiness = fixture.service.publication().await;
    // Two requests before the change.
    for id in 1..=2 {
        fixture.parked(id).await;
        fixture.provider.release.add_permits(1);
        let reply = fixture.wire.reply().await;
        assert_eq!(reply["id"], id);
        assert_eq!(reply["result"]["isError"], false);
        assert!(
            reply["result"]["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .iter()
                .any(|hit| hit["source_id"] == "allowed")
        );
        assert_eq!(
            reply["result"]["structuredContent"]["metadata"]["degraded"],
            json!([])
        );
        fixture.settled(0, 1, 2).await;
    }
    fixture.parked(3).await;
    fixture
        .hooks
        .authorization_output
        .enabled
        .store(true, Ordering::SeqCst);
    let config = fixture.config.clone();
    retire_allowed_source(&config, &mut fixture.head).await;
    fixture.provider.release.add_permits(1);
    tokio::time::timeout(
        Duration::from_secs(8),
        fixture.hooks.authorization_output.entered.notified(),
    )
    .await
    .expect("the in-request refresh ends before final request cleanup");
    {
        let probe = crate::sync::lock(&fixture.hooks.admission_probe);
        let before = probe.as_ref().unwrap().observations.last().unwrap();
        assert!(before.before_cleanup);
        assert_eq!(before.head, fixture.head);
        assert!(
            !before.selected,
            "the mid-rerank refresh must first remove the retired source"
        );
    }
    fixture.hooks.authorization_output.release.add_permits(1);
    let refused = fixture.wire.reply().await;
    assert_eq!(refused["id"], 3);
    assert_eq!(
        refused["result"]["structuredContent"]["code"],
        "authorization_unavailable"
    );
    fixture.settled(0, 1, 2).await;
    assert_eq!(fixture.service.publication().await, readiness);

    let mut visible = Vec::new();
    for id in 4..=5 {
        fixture.provider.release.add_permits(1);
        fixture
            .wire
            .call(
                id,
                "search",
                json!({
                    "query":"exactneedle", "limit":4, "output":"metadata", "deadline_ms":8000
                }),
            )
            .await;
        let reply = fixture.wire.reply().await;
        assert_eq!(reply["id"], id);
        visible.push(
            reply["result"]["structuredContent"]["hits"]
                .as_array()
                .map(Vec::len),
        );
        fixture.settled(0, 1, 2).await;
    }
    {
        let probe = crate::sync::lock(&fixture.hooks.admission_probe);
        let observations = &probe.as_ref().unwrap().observations;
        assert_eq!(observations.len(), 10);
        let completed: Vec<_> = observations
            .iter()
            .filter(|state| !state.before_cleanup)
            .collect();
        assert_eq!(completed[2].head, fixture.head);
        assert!(
            !completed[2].selected,
            "final cleanup must preserve rebuilt admission; follow-up hit counts: {visible:?}"
        );
    }
    assert_eq!(
        visible,
        vec![Some(0), Some(0)],
        "both later requests must answer successfully without retired-source rows"
    );
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real S3, MCP filters and cancellation before filter installation"]
async fn request_filters_preserve_base_admission_on_storage() {
    let mut fixture = ParkedEmbedding::open("10s").await;
    *crate::sync::lock(&fixture.hooks.admission_probe) = Some(AdmissionProbe {
        row: fixture.probe_row,
        observations: Vec::new(),
    });
    // An empty selection is a successful filtered request, not a change to
    // the generation's base admission. It also avoids the embedding provider.
    fixture
        .wire
        .call(
            1,
            "search",
            json!({
                "query":"exactneedle", "authors":["no-such-author"],
                "limit":4, "output":"metadata", "deadline_ms":8000
            }),
        )
        .await;
    let filtered = fixture.wire.reply().await;
    assert_eq!(filtered["id"], 1);
    assert_eq!(filtered["result"]["isError"], false);
    assert_eq!(filtered["result"]["structuredContent"]["hits"], json!([]));
    fixture.settled(0, 1, 2).await;

    fixture.parked(2).await;
    fixture.provider.release.add_permits(1);
    let control = fixture.wire.reply().await;
    assert_eq!(control["id"], 2);
    assert_eq!(control["result"]["isError"], false);
    assert!(
        !control["result"]["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    fixture.settled(0, 1, 2).await;

    fixture
        .hooks
        .filter_scan
        .enabled
        .store(true, Ordering::SeqCst);
    fixture
        .wire
        .call(
            3,
            "search",
            json!({
                "query":"exactneedle", "authors":["Ada"],
                "limit":4, "output":"metadata", "deadline_ms":8000
            }),
        )
        .await;
    tokio::time::timeout(
        Duration::from_secs(8),
        fixture.hooks.filter_scan.entered.notified(),
    )
    .await
    .expect("filter construction parks before installing its selection");
    fixture.wire.cancel(3).await;
    let cancelled = fixture.wire.reply().await;
    assert_eq!(cancelled["id"], 3);
    assert_eq!(
        cancelled["result"]["structuredContent"]["code"],
        "cancelled"
    );
    fixture.settled(0, 1, 2).await;
    for id in 4..=5 {
        fixture.parked(id).await;
        fixture.provider.release.add_permits(1);
        let reply = fixture.wire.reply().await;
        assert_eq!(reply["id"], id);
        assert_eq!(reply["result"]["isError"], false);
        assert!(
            !reply["result"]["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        fixture.settled(0, 1, 2).await;
    }
    {
        let probe = crate::sync::lock(&fixture.hooks.admission_probe);
        let observations = &probe.as_ref().unwrap().observations;
        assert_eq!(observations.len(), 9);
        assert!(
            observations.iter().all(|state| state.selected),
            "filtered success and cancellation must never narrow the base admission mask"
        );
        let completed: Vec<_> = observations
            .iter()
            .filter(|state| !state.before_cleanup)
            .collect();
        assert_eq!(completed.len(), 5);
    }
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication and shared embedding cache over MCP"]
async fn empty_selection_metadata_does_not_reveal_query_cache_on_storage() {
    use fyrr_core::config::DenseElement;

    let mut fixture = ParkedEmbedding::open("10s").await;
    fixture.parked(1).await;
    fixture.provider.release.add_permits(1);
    let primed = fixture.wire.reply().await;
    assert_eq!(primed["result"]["isError"], false);
    fixture
        .wire
        .send(json!({"jsonrpc":"2.0","id":900,"method":"ping"}))
        .await;
    assert_eq!(fixture.wire.reply().await["id"], 900);
    let mut metadata = Vec::new();
    let cached_query = ParkedEmbedding::query(1);
    for (id, query) in [(2, cached_query.as_str()), (3, "never-cached-probe")] {
        fixture
            .wire
            .call(
                id,
                "search",
                json!({
                    "query":query, "authors":["no-such-author"],
                    "limit":4, "output":"metadata", "deadline_ms":8000
                }),
            )
            .await;
        let reply = fixture.wire.reply().await;
        assert_eq!(reply["result"]["isError"], false);
        assert_eq!(reply["result"]["structuredContent"]["hits"], json!([]));
        metadata.push(reply["result"]["structuredContent"]["metadata"].clone());
        fixture
            .wire
            .send(json!({"jsonrpc":"2.0","id":900,"method":"ping"}))
            .await;
        assert_eq!(fixture.wire.reply().await["id"], 900);
    }
    assert_eq!(metadata[0]["degraded"], metadata[1]["degraded"]);
    assert_eq!(
        serde_json::to_vec(&metadata[0]).unwrap(),
        serde_json::to_vec(&metadata[1]).unwrap()
    );
    fixture
        .wire
        .call(
            4,
            "search",
            json!({
                "query":cached_query, "limit":4, "output":"metadata", "deadline_ms":8000
            }),
        )
        .await;
    let cached = fixture.wire.reply().await;
    assert_eq!(cached["result"]["isError"], false);
    for response in [&primed, &cached] {
        let telemetry = &response["result"]["structuredContent"]["metadata"]["telemetry"];
        assert!(
            telemetry.get("stage_us").is_none(),
            "search durations reveal provider waiting: {telemetry}"
        );
        assert!(telemetry.get("rerank_us").is_none());
        assert_eq!(telemetry["queue_wait_ms"], 0);
    }

    // Even a primed text cannot opt in through MCP.
    fixture
        .wire
        .call(
            5,
            "search",
            json!({"query":cached_query,"diagnostics":true}),
        )
        .await;
    assert_eq!(
        fixture.wire.reply().await["result"]["structuredContent"]["code"],
        "invalid_argument"
    );

    // The process cache can serve readers of either dense element type.
    let mut reader = PreparedReader::open(&fixture.config).await.unwrap();
    assert_eq!(
        reader.published().settings().dense_element,
        DenseElement::F16
    );
    let query = "exactneedle invalid-f16";
    let runtime = reader.providers().query_embeddings.clone();
    let mut work = runtime.prepare(&[query]).unwrap();
    fixture.provider.release.add_permits(1);
    runtime
        .complete(
            &mut work,
            &[query],
            true,
            std::time::Instant::now() + Duration::from_secs(5),
            DenseElement::F32,
        )
        .await;
    assert!(runtime.prepare(&[query]).unwrap().vectors[0].is_ok());
    for body in [
        json!({"query":query}),
        json!({"sub_queries":[{"query":query,"limit":5}]}),
    ] {
        let output = reader
            .search(&serde_json::from_value(body).unwrap())
            .await
            .unwrap();
        assert!(!output.hits.is_empty());
        assert_eq!(output.metadata.degraded, [fyrr_core::mcp::Lane::Dense]);
    }
    let exact = serde_json::from_value(json!({"query":query,"exact":true})).unwrap();
    assert_eq!(reader.search(&exact).await, Err(EmbeddingInvalid));
    fixture.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication, MCP transport and eight independent native requests"]
async fn default_concurrency_serves_eight_simultaneous_clients_on_storage() {
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = fyrr_core::config::ReaderConfig::default().concurrency;
    config.embedding.reader_live = false;
    let mut reader = PreparedReader::open(&config).await.unwrap();
    reader.prewarm().await.unwrap();
    let hooks = reader.test_hooks.clone();
    hooks.native_work.enabled.store(true, Ordering::SeqCst);
    let service = start(reader).await.unwrap();
    let mut clients = Vec::new();
    for id in 1..=8 {
        let mut wire = EmbeddingWire::open(service.clone()).await;
        hooks.native_work.enabled.store(true, Ordering::SeqCst);
        wire.call(
            id,
            "search",
            json!({"query":"exactneedle","limit":4,"output":"metadata"}),
        )
        .await;
        tokio::time::timeout(Duration::from_secs(5), hooks.native_work.entered.notified())
            .await
            .expect("each client gets an independent prepared native reader");
        clients.push(wire);
    }
    hooks.native_work.enabled.store(false, Ordering::SeqCst);
    hooks.native_work.release.add_permits(8);
    for mut wire in clients {
        let reply = wire.reply().await;
        assert_ne!(reply["result"]["isError"], true, "{reply}");
        assert!(
            !reply["result"]["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        wire.close().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real publication, MCP transport and one namespace saturated by 32 clients"]
async fn saturated_namespace_leaves_another_namespace_every_slot_on_storage() {
    const CLIENTS: u32 = 32;
    let path = std::env::var_os("FYRR_TEST_EMBED_CONFIG").expect("publication fixture config");
    let mut config = fyrr_core::config::load(std::path::Path::new(&path))
        .unwrap()
        .config;
    config.reader.concurrency = fyrr_core::config::ReaderConfig::default().concurrency;
    config.embedding.reader_live = false;
    let cap = u32::try_from(config.reader.concurrency).unwrap();
    // Two schedulers of one process, as two namespaces have: each its own slots.
    let mut saturated = PreparedReader::open(&config).await.unwrap();
    saturated.prewarm().await.unwrap();
    let hooks = saturated.test_hooks.clone();
    let mut other = PreparedReader::open(&config).await.unwrap();
    other.prewarm().await.unwrap();
    let (saturated, other) = (start(saturated).await.unwrap(), start(other).await.unwrap());
    let query = json!({"query":"exactneedle","limit":4,"output":"metadata"});
    let mut clients = Vec::new();
    // The first `cap` requests execute and stay in native work.
    for id in 1..=cap {
        let mut wire = EmbeddingWire::open(saturated.clone()).await;
        hooks.native_work.enabled.store(true, Ordering::SeqCst);
        wire.call(id, "search", query.clone()).await;
        tokio::time::timeout(Duration::from_secs(5), hooks.native_work.entered.notified())
            .await
            .expect("the saturated namespace executes `cap` requests");
        clients.push(wire);
    }
    // The next `cap` wait in its queue; the rest are refused at once.
    for id in cap + 1..=CLIENTS {
        let mut wire = EmbeddingWire::open(saturated.clone()).await;
        wire.call(id, "search", query.clone()).await;
        clients.push(wire);
    }
    // Every request of the other namespace is answered while the first is full.
    let mut served = Vec::new();
    for id in 1..=cap {
        let mut wire = EmbeddingWire::open(other.clone()).await;
        wire.call(id, "search", query.clone()).await;
        served.push(wire);
    }
    for mut wire in served {
        let reply = wire.reply().await;
        assert_ne!(reply["result"]["isError"], true, "{reply}");
        assert!(
            !reply["result"]["structuredContent"]["hits"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        wire.close().await;
    }
    hooks.native_work.release.add_permits(cap as usize);
    let (mut answered, mut busy) = (0, 0);
    for mut wire in clients {
        let reply = wire.reply().await;
        if reply["result"]["isError"] == true {
            assert_eq!(reply["result"]["structuredContent"]["code"], "busy");
            busy += 1;
        } else {
            answered += 1;
        }
        wire.close().await;
    }
    assert_eq!((answered, busy), (2 * cap, CLIENTS - 2 * cap));
}
