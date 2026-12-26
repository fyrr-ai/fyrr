//! Prewarming and warming a namespace, and the API keys a reader reads at
//! each version check.
use super::*;

/// Sends a request and its answer's status and body. A reader refuses with
/// 503 `storage_unavailable`, without a read, while the published keys it
/// holds are older than two version checks, and a loaded host can delay its
/// checks that long: that answer is asked for again, at most 1,200 times.
async fn answered(send: impl Fn() -> reqwest::RequestBuilder) -> (u16, String) {
    wait_until_async(
        "an answer other than storage_unavailable",
        Duration::from_secs(120),
        Duration::from_millis(100),
        async || {
            let response = send().send().await.unwrap();
            let status = response.status().as_u16();
            let body = response.text().await.unwrap();
            let refused = status == 503
                && serde_json::from_str::<Value>(&body).ok()
                    == Some(json!({"error": "storage_unavailable"}));
            if refused {
                Err(body)
            } else {
                Ok((status, body))
            }
        },
    )
    .await
}

/// What a reader that declares API keys adds to the budgets above: one `GET`
/// of the published keys when it starts and one per version check, and nothing
/// per request.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn an_http_reader_with_api_keys_reads_them_once_per_version_check() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = checked_every(&config, "1s").replace_exactly(
        "[reader]",
        "[reader]\nmcp_format = 'compact'",
        1,
    );
    let text = format!(
        "{text}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n\
         [[identity.api_keys]]\nname='outside'\nkey={{env='FYRR_BUDGET_OUTSIDE'}}\nreaders=['usr:out']\nnamespace_prefix='zz'\n"
    );
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    let key = format!("fyrr_key_{:064}", 6);
    with_budget_key(&config, &["writer", "commit"], &key);
    let keys = super::hosts::host_command(&config)
        .args(["writer", "keys"])
        .env("FYRR_BUDGET_KEY", &key)
        .env("FYRR_BUDGET_OUTSIDE", format!("fyrr_key_{:064}", 8))
        .output()
        .unwrap();
    assert!(keys.status.success(), "{}", report(&keys));
    // A second namespace of the deployment, which a request path can name.
    let second = root.join("second.toml");
    std::fs::write(
        &second,
        text.replace_exactly(
            "name = \"dense-fixture\"",
            "name = \"dense-fixture-two\"",
            1,
        ),
    )
    .unwrap();
    success(&second, &["writer", "namespace", "create"]);
    sync_texts(&second, &root, &[("kept.txt", KEPT)]);
    let commit = || with_budget_key(&second, &["writer", "commit"], &key);
    commit();

    let seen = Seen::default();
    let second_reads = Seen::default();
    let (all, named) = (seen.hook(), second_reads.hook());
    let observe: BoundaryHook = Arc::new(move |request, body, after| {
        all(request, body, after)
            || request.contains("/namespaces/dense-fixture-two/") && named(request, body, after)
    });
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, observe);
    let started = std::time::Instant::now();
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    // Requests that carry a key nobody published read no keys.
    let secret = format!("fyrr_key_{:064}", 7);
    let list = |path, token| {
        reader
            .client
            .post(format!("{}{path}", reader.base))
            .bearer_auth(token)
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list"}))
    };
    for i in 0..20 {
        let path = ["/mcp", "/mcp/chatgpt"][i % 2];
        let (status, body) = answered(|| list(path, &secret)).await;
        assert_eq!(status, 401, "{path}: {body}");
    }
    tokio::time::sleep(Duration::from_secs(4)).await;
    let keys_read = || {
        seen.all(0)
            .iter()
            .filter(|request| request.ends_with("/api-keys.json"))
            .count()
    };
    // A loaded host can hold the version checks back: wait for the second read.
    let keys = wait_until_async(
        "the keys are read twice",
        Duration::from_secs(120),
        Duration::from_millis(250),
        async || {
            let keys = keys_read();
            if keys >= 2 { Ok(keys) } else { Err(keys) }
        },
    )
    .await;
    let allowed =
        usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap() + 2;
    assert!(
        (2..=allowed).contains(&keys),
        "the keys were read {keys} times, allowed {allowed}"
    );

    let post_as = |key: usize, namespace: String| {
        let reader = &reader;
        answered(move || {
            reader
                .client
                .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
                .bearer_auth(format!("fyrr_key_{key:064}"))
                .json(&json!({"query":"ledger"}))
        })
    };
    // A namespace that does not exist costs one read of its head and nothing
    // else; one that does opens within the budget of any namespace. Reads of
    // the published keys belong to the version checks, so they are set apart.
    let phase = |from: usize| {
        let reads = seen.all(from);
        let heads = reads.iter().filter(|read| *read == "GET head.json").count();
        let others: Vec<_> = reads
            .into_iter()
            .filter(|read| read != "GET head.json" && !read.ends_with("/api-keys.json"))
            .collect();
        (heads, others)
    };
    // Both MCP formats use the same warm reader and published keys.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for (path, tools) in [
        ("/mcp", fyrr_core::mcp::tools_list_compact()),
        ("/mcp/chatgpt", fyrr_core::mcp::chatgpt::tools_list()),
    ] {
        let (status, body) = answered(|| list(path, &key)).await;
        assert_eq!(status, 200, "{path}: {body}");
        assert_eq!(
            serde_json::from_str::<Value>(&body).unwrap()["result"],
            tools
        );
    }
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within("both MCP formats", phase(mark), 0, intervals + 2);
    let post = |namespace: String| post_as(6, namespace);
    // A key outside its prefix reads no head: nothing of a namespace is read
    // before the published keys admit the caller.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for i in 0..20 {
        let (status, body) = post_as(8, format!("missing-{i}")).await;
        assert_eq!(status, 403, "{body}");
    }
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within("a key outside its prefix", phase(mark), 0, intervals + 2);
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for i in 0..20 {
        let (status, body) = post(format!("missing-{i}")).await;
        assert_eq!(status, 401, "{body}");
    }
    let (heads, others) = phase(mark);
    assert!(heads >= 20, "the observer saw {heads} head reads");
    // Two readers check their version: allow both their reads.
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within(
        "a namespace that does not exist",
        (heads, others),
        0,
        20 + 2 * intervals + 2,
    );
    let (mark, started) = (seen.len(), std::time::Instant::now());
    let (status, body) = post("dense-fixture-two".to_owned()).await;
    assert_eq!(status, 200, "{body}");
    let (mut quiet, mut before) = (0, None);
    wait_until_async(
        "storage reads settle",
        Duration::from_secs(120),
        Duration::from_secs(3),
        async || {
            let others = before.map(|before| phase(before).1);
            quiet = if others.as_ref().is_some_and(Vec::is_empty) {
                quiet + 1
            } else {
                0
            };
            before = Some(seen.len());
            if quiet == 2 { Ok(()) } else { Err(others) }
        },
    )
    .await;
    let (heads, others) = phase(mark);
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within(
        "a namespace opened by its path",
        (heads, others),
        OPEN_BUDGET,
        2 * intervals + 10,
    );

    // Once it has served nothing for an interval it asks for nothing, so
    // only the configured namespace checks its head.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    tokio::time::sleep(Duration::from_secs(8)).await;
    let intervals = usize::try_from(started.elapsed().as_millis() / INTERVAL.as_millis()).unwrap();
    within(
        "an idle namespace opened by its path",
        phase(mark),
        0,
        intervals + 2,
    );
    // Publish while the second namespace sleeps. Its first cached query
    // must wait for the new version even though it never asks for strong.
    sync_texts(&second, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    commit();
    let published = super::hosts::publication(&second).await.1;
    let mark = second_reads.len();
    let (status, body) = post("dense-fixture-two".to_owned()).await;
    assert_eq!(status, 200, "{body}");
    assert!(second_reads.since(mark).0 > 0, "wake did not read the head");
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["metadata"]["publication_id"], published.publication_id);
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A reader of one namespace, and a second one that a key may prewarm. Only
/// the storage operations of the second are seen and held: none of them is a
/// version check of the configured namespace, and before the second is open
/// none is a version check at all.
struct Prewarmed {
    root: FixtureRoot,
    second: PathBuf,
    seen: Seen,
    hold: super::boundary::Hold,
    head: super::boundary::Hold,
    stop: Arc<AtomicBool>,
    _observer: super::boundary::ProxyGuard,
    reader: super::http_reader::Reader,
}
impl Prewarmed {
    const NAME: &str = "dense-fixture-two";

    /// The reader checks versions every `interval`, so it reads the head for a
    /// request once the one it holds is two of them old.
    async fn new(interval: &str) -> Self {
        let (config, root) = setup_on(Backend::Local);
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        assert_eq!(endpoint, "local-storage", "owned by the local CI row");
        let text = checked_every(&config, interval);
        let first = format!("{text}{}", Self::keys(&[6, 8]));
        std::fs::write(&config, &first).unwrap();
        publish_kept(&config, &root);
        let keys = Self::writer(&config).args(["keys"]).output().unwrap();
        assert!(keys.status.success(), "{}", report(&keys));
        let second = root.join("second.toml");
        let named = format!("name = \"{}\"", Self::NAME);
        std::fs::write(
            &second,
            text.replace_exactly("name = \"dense-fixture\"", &named, 1),
        )
        .unwrap();
        success(&second, &["writer", "namespace", "create"]);
        let (seen, hold) = (Seen::default(), super::boundary::Hold::default());
        let observe = seen.hook();
        let hook: BoundaryHook = Arc::new(move |request, body, after| {
            request.contains(&format!("/namespaces/{}/", Self::NAME))
                && observe(request, body, after)
        });
        let head = super::boundary::Hold::default();
        let (observed, stop, _observer) = behind(
            root.join("observed.toml"),
            &first,
            head.hook(hold.hook(hook)),
        );
        sync_texts(&second, &root, &[("kept.txt", KEPT)]);
        let reader =
            super::http_reader::Reader::start_appended(&observed, &root, super::api_key::key_http)
                .await;
        let test = Self {
            root,
            second,
            seen,
            hold,
            head,
            stop,
            _observer,
            reader,
        };
        test.bind(&[6]);
        test.warmed("dense-fixture", 120).await;
        test
    }
    /// The tables of the keys named by their numbers.
    fn keys(keys: &[usize]) -> String {
        keys.iter()
            .map(|n| {
                format!(
                    "\n[[identity.api_keys]]\nname='budget-{n}'\nkey={{env='FYRR_BUDGET_KEY_{n}'}}\nreaders=['usr:budget']\n"
                )
            })
            .collect()
    }
    fn writer(config: &Path) -> std::process::Command {
        let mut command = super::hosts::host_command(config);
        command.arg("writer");
        for n in [6, 8] {
            command.env(format!("FYRR_BUDGET_KEY_{n}"), format!("fyrr_key_{n:064}"));
        }
        command
    }
    /// Publishes the second namespace with exactly `keys` bound in it.
    fn bind(&self, keys: &[usize]) {
        let text = std::fs::read_to_string(&self.second).unwrap();
        let text = text.split("\n[[identity.api_keys]]").next().unwrap();
        std::fs::write(&self.second, format!("{text}{}", Self::keys(keys))).unwrap();
        let committed = Self::writer(&self.second)
            .args(["commit"])
            .output()
            .unwrap();
        assert!(committed.status.success(), "{}", report(&committed));
    }
    /// Deletes the second namespace and creates it again, another incarnation,
    /// with exactly `keys` bound in it.
    fn recreate(&self, keys: &[usize]) {
        let text = std::fs::read_to_string(&self.second).unwrap();
        let text = text.split("\n[[identity.api_keys]]").next().unwrap();
        // The deletion waits for a lease to expire: a short one.
        let ttl = "# fyrr-test-lease-ttl = 1s\n";
        let text = if text.contains(ttl) {
            text.to_owned()
        } else {
            format!("{ttl}{text}")
        };
        std::fs::write(&self.second, text).unwrap();
        for args in [
            &["namespace", "delete", "--delete-data", Self::NAME][..],
            &["namespace", "create"],
        ] {
            let done = Self::writer(&self.second).args(args).output().unwrap();
            assert!(done.status.success(), "{}", report(&done));
        }
        sync_texts(&self.second, &self.root, &[("kept.txt", KEPT)]);
        self.bind(keys);
    }
    /// The files of the second namespace's vector index, which its open does
    /// not read and its warming reads first.
    async fn vector_files(&self) -> String {
        let (_, manifest) = super::hosts::publication(&self.second).await;
        let vector = manifest
            .indexes
            .iter()
            .find(|index| index.name == "vector_idx")
            .unwrap();
        format!("/{}/dataset.lance/_indices/{}/", Self::NAME, vector.uuid)
    }
    fn request(&self, key: usize, route: &str) -> reqwest::RequestBuilder {
        self.reader
            .client
            .post(format!(
                "{}/v1/namespaces/{}/{route}",
                self.reader.base,
                Self::NAME
            ))
            .bearer_auth(format!("fyrr_key_{key:064}"))
            .json(&match route {
                "query" => json!({"query": "ledger"}),
                _ => json!({}),
            })
    }
    async fn post(&self, key: usize, route: &str) -> (u16, String) {
        answered(|| self.request(key, route)).await
    }
    /// One request, answered as it is: `storage_unavailable` is not retried.
    async fn post_once(&self, key: usize, route: &str) -> (u16, String) {
        let response = self.request(key, route).send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.text().await.unwrap())
    }
    /// Asks to prewarm while every storage operation of the namespace is held:
    /// an answer says that the request read nothing of it.
    async fn repeat(&self) {
        self.hold.set(&format!("/namespaces/{}/", Self::NAME));
        for _ in 0..20 {
            let (status, body) = self.post(6, "prewarm").await;
            assert_eq!((status, body.as_str()), (202, ""));
        }
    }
    async fn warmed(&self, name: &str, seconds: u64) {
        self.logged(
            &format!("telemetry namespace=warmed name={name}\n"),
            seconds,
        )
        .await;
    }
    /// Waits until the reader's log has `event`.
    async fn logged(&self, event: &str, seconds: u64) {
        wait_until_async(
            &format!("the reader logs {event}"),
            Duration::from_secs(seconds),
            Duration::from_millis(100),
            async || {
                let log = self.reader.stderr_text();
                if log.contains(event) {
                    Ok(())
                } else {
                    Err(log)
                }
            },
        )
        .await
    }
    async fn end(mut self) {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        self.reader.stop().await;
        std::fs::remove_dir_all(self.root).unwrap();
    }
}

/// A prewarm costs what the first request of a namespace costs and the reads that
/// admit its caller before the open, a repeated one nothing while the namespace opens and while it is warmed, and a caller it
/// refuses the head and the identity.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_prewarm_stays_within_the_budget_of_a_first_request() {
    let test = Prewarmed::new("30s").await;
    let vector = test.vector_files().await;

    assert_eq!(test.post(8, "prewarm").await.0, 401);
    let refused = test.seen.all(0);
    assert!(
        refused.len() == 2
            && refused[0] == "GET head.json"
            && refused[1].starts_with("GET identity/"),
        "{refused:?}"
    );

    let (mark, started) = (test.seen.len(), std::time::Instant::now());
    test.hold
        .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
    let (status, body) = test.post(6, "prewarm").await;
    assert_eq!((status, body.as_str()), (202, ""));
    test.hold.entered().await;
    // The open waits for the read it is held at, and nothing else runs.
    let opening = test.seen.len();
    test.repeat().await;
    assert_eq!(test.seen.all(opening), [] as [String; 0]);
    test.hold.set(&vector);
    test.hold.entered().await;
    test.repeat().await;
    test.hold.release();
    test.warmed(Prewarmed::NAME, 20).await;
    // Besides what a query costs, whose open admits it, the identity and a head
    // read that admit the caller; one more head ends the warming.
    let checks = usize::try_from(started.elapsed().as_secs() / 30).unwrap();
    within(
        "a prewarm",
        test.seen.since(mark),
        OPEN_BUDGET + 1,
        5 + checks,
    );

    let mark = test.seen.len();
    let (status, body) = test.post(6, "query").await;
    assert_eq!(status, 200, "{body}");
    let (_, others) = test.seen.since(mark);
    assert!(others.is_empty(), "{others:?}");
    test.end().await;
}

/// A prewarm in progress is authorized as any request is. While the head it
/// holds is young a repeated one reads nothing, later it reads the head once,
/// and an identity that was published meanwhile once; a binding that was revoked
/// is refused after two intervals, however long the open takes. Head reads of
/// prewarms that overlap a revocation or a re-creation of the namespace, in
/// any order, never leave the pending open admitting by the older head.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_prewarm_in_progress_is_authorized_as_any_request() {
    // Both requests start before either registers an open. The first
    // registers with the old identity while the second reads the revocation.
    let test = Prewarmed::new("30s").await;
    test.hold.set(&format!("/{}/identity/", Prewarmed::NAME));
    let mut first = Box::pin(test.post(6, "prewarm"));
    tokio::select! {
        () = test.hold.entered() => {}
        reply = &mut first => panic!("missing identity read {reply:?}"),
    }
    test.bind(&[8]);
    test.head.set(&format!("/{}/head.json", Prewarmed::NAME));
    let (second, first) = tokio::join!(test.post(6, "prewarm"), async {
        test.head.entered().await;
        test.hold
            .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
        let reply = first.await;
        test.head.release();
        reply
    });
    assert_eq!(first.0, 202);
    test.hold.entered().await;
    let repeated = test.post(6, "prewarm").await;
    test.hold.release();
    test.end().await;
    assert_eq!(second.0, 401);
    assert_eq!(repeated.0, 401);

    // A head read that took its snapshot before the revocation answers after
    // a later one registered the open: the open keeps the newer head, and the
    // late request is answered by it at once.
    let test = Prewarmed::new("30s").await;
    test.head
        .set_answer_once(&format!("/{}/head.json", Prewarmed::NAME));
    let mut older = Box::pin(test.post_once(6, "prewarm"));
    tokio::select! {
        () = test.head.entered() => {}
        reply = &mut older => panic!("missing head read {reply:?}"),
    }
    test.bind(&[8]);
    test.hold
        .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
    assert_eq!(test.post(8, "prewarm").await.0, 202);
    test.hold.entered().await;
    test.head.release();
    let older = older.await;
    let repeated = test.post_once(6, "prewarm").await;
    test.hold.release();
    test.end().await;
    assert_eq!(older.0, 401, "{}", older.1);
    assert_eq!(repeated.0, 401, "{}", repeated.1);

    // The namespace is created again, with only the other key, between two
    // head reads of prewarms that overlap, in either order: the pending open
    // admits by the new incarnation's head as soon as main does, and a key of
    // the new one is admitted without another read.
    for old_registers in [true, false] {
        let test = Prewarmed::new("30s").await;
        // The first head read reaches storage after the re-creation.
        test.head
            .set_once(&format!("/{}/head.json", Prewarmed::NAME));
        let key = if old_registers { 6 } else { 8 };
        let mut first = Box::pin(test.post_once(key, "prewarm"));
        tokio::select! {
            () = test.head.entered() => {}
            reply = &mut first => panic!("missing head read {reply:?}"),
        }
        let late = if old_registers {
            // The second registers the open with the old incarnation's head.
            test.hold
                .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
            assert_eq!(test.post(6, "prewarm").await.0, 202);
            test.hold.entered().await;
            test.recreate(&[8]);
            test.head.release();
            first.await
        } else {
            // The second takes the old incarnation's head and gives it after
            // the first registered the open with the new one.
            test.hold
                .set_answer_once(&format!("/{}/head.json", Prewarmed::NAME));
            let mut second = Box::pin(test.post_once(6, "prewarm"));
            tokio::select! {
                () = test.hold.entered() => {}
                reply = &mut second => panic!("missing head read {reply:?}"),
            }
            test.recreate(&[8]);
            // Lets the first head read go and holds the open it registers.
            test.head
                .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
            assert_eq!(first.await.0, 202);
            test.head.entered().await;
            test.hold.release();
            second.await
        };
        let repeated = test.post_once(6, "prewarm").await;
        let mark = test.seen.len();
        let admitted = test.post_once(8, "prewarm").await;
        let reads = test.seen.all(mark);
        test.head.release();
        test.hold.release();
        test.end().await;
        assert_eq!(late.0, 401, "{}", late.1);
        assert_eq!(repeated.0, 401, "{}", repeated.1);
        assert_eq!(admitted.0, 202, "{}", admitted.1);
        assert_eq!(reads, [] as [String; 0]);
    }

    let test = Prewarmed::new("2s").await;
    let bound = Duration::from_secs(4);
    test.hold
        .set(&format!("/{}/dataset.lance/", Prewarmed::NAME));
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    test.hold.entered().await;

    tokio::time::sleep(bound).await;
    let mark = test.seen.len();
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    assert_eq!(test.seen.all(mark), ["GET head.json"]);

    // An identity alone is published: read once, and it admits its new key.
    test.bind(&[6, 8]);
    tokio::time::sleep(bound).await;
    let mark = test.seen.len();
    assert_eq!(test.post(8, "prewarm").await.0, 202);
    let reads = test.seen.all(mark);
    assert!(
        reads.len() == 2 && reads[0] == "GET head.json" && reads[1].starts_with("GET identity/"),
        "{reads:?}"
    );

    test.bind(&[8]);
    tokio::time::sleep(bound).await;
    assert_eq!(test.post(6, "prewarm").await.0, 401);
    assert_eq!(test.post(8, "prewarm").await.0, 202);
    test.hold.release();
    test.warmed(Prewarmed::NAME, 60).await;
    assert_eq!(test.post(6, "query").await.0, 401);
    assert_eq!(test.post(8, "query").await.0, 200);
    test.end().await;
}

/// Warming goes on although the namespace serves no request for an interval,
/// and the namespace sleeps after it. A repeated prewarm reads no other thing
/// than an identity published meanwhile, once: the version checks read the head.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_prewarmed_namespace_is_awake_until_it_is_warm() {
    let test = Prewarmed::new("1s").await;
    let vector = test.vector_files().await;
    test.hold.set(&vector);
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    test.hold.entered().await;
    test.bind(&[6, 8]);
    let mark = test.seen.len();
    // Four intervals without a request, then every request for two more.
    tokio::time::sleep(4 * INTERVAL).await;
    let started = std::time::Instant::now();
    while started.elapsed() < 2 * INTERVAL {
        assert_eq!(test.post(6, "prewarm").await.0, 202);
        assert_eq!(test.post(8, "prewarm").await.0, 202);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let (heads, others) = test.seen.since(mark);
    assert!(heads > 0, "no version check ran");
    let identities: Vec<_> = others
        .iter()
        .filter(|read| !read.contains("/_indices/"))
        .collect();
    assert!(
        identities.len() == 1 && identities[0].starts_with("GET identity/"),
        "{others:?}"
    );
    test.hold.release();
    test.warmed(Prewarmed::NAME, 20).await;

    tokio::time::sleep(4 * INTERVAL).await;
    let mark = test.seen.len();
    tokio::time::sleep(5 * INTERVAL).await;
    assert_eq!(test.seen.all(mark), [] as [String; 0], "not asleep");
    // One for a warm namespace that sleeps reads the head, and no more.
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    tokio::time::sleep(2 * INTERVAL).await;
    let (heads, others) = test.seen.since(mark);
    assert!(heads > 0 && others.is_empty(), "{heads} {others:?}");
    test.end().await;
}

/// A version published while the one before it is warmed takes its place, and
/// is warmed at once, not after the delay of a version that nobody asked for.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_version_published_during_a_prewarm_is_warmed_in_its_place() {
    let test = Prewarmed::new("1s").await;
    test.hold.set(&test.vector_files().await);
    assert_eq!(test.post(6, "prewarm").await.0, 202);
    test.hold.entered().await;
    sync_texts(
        &test.second,
        &test.root,
        &[("kept.txt", KEPT), ("extra.txt", EXTRA)],
    );
    test.bind(&[6]);
    let published = super::hosts::publication(&test.second).await.1;
    // Its check goes on although no request asks, and ends the warming. The
    // configured namespace is a publication behind: the line is the second's.
    let ready = format!(
        "reader_refresh status=ready content_sequence={}\n",
        published.sequence
    );
    test.logged(&ready, 60).await;
    test.hold.release();
    test.warmed(Prewarmed::NAME, WARM_DELAY_SECS - 10).await;
    let mark = test.seen.len();
    let (status, body) = test.post(6, "query").await;
    assert_eq!(status, 200, "{body}");
    let body: Value = serde_json::from_str(&body).unwrap();
    assert_eq!(body["metadata"]["publication_id"], published.publication_id);
    let (_, others) = test.seen.since(mark);
    assert!(others.is_empty(), "{others:?}");
    test.end().await;
}

/// Warming fills the files of the vector index, which the first query of a
/// subject reads whole, before it asks storage for any other file: the last of
/// them has arrived when the first other one is asked for. No request runs, and
/// the HTTP reader admits no subject before one, so warming alone reads them.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn warming_fills_the_vector_index_files_before_the_others() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        std::fs::read_to_string(&config).unwrap()
    );
    std::fs::write(&config, &text).unwrap();
    let key = format!("fyrr_key_{:064}", 6);
    success(&config, &["writer", "namespace", "create"]);
    sync_texts(&config, &root, &[("kept.txt", KEPT)]);
    with_budget_key(&config, &["writer", "commit"], &key);
    with_budget_key(&config, &["writer", "keys"], &key);
    let (_, manifest) = super::hosts::publication(&config).await;
    let vector = manifest
        .indexes
        .iter()
        .find(|index| index.name == "vector_idx")
        .map(|index| format!("dataset.lance/_indices/{}/", index.uuid))
        .unwrap();

    let seen = Seen::default();
    let files = Arc::new(Mutex::new(Vec::new()));
    let hook: BoundaryHook = {
        let (observe, files) = (seen.hook(), files.clone());
        Arc::new(move |request, body, after| {
            if request.starts_with("GET ") {
                files.lock().unwrap().push((request.to_owned(), after));
            }
            observe(request, body, after)
        })
    };
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    seen.settle();
    let files = files.lock().unwrap().clone();
    let last = files
        .iter()
        .rposition(|(request, after)| *after && request.contains(&vector))
        .unwrap();
    // Opening the reader reads parts of the other indexes, never these files.
    let other = files
        .iter()
        .position(|(request, _)| {
            request.contains("/page_data.lance ") || request.contains("/dataset.lance/data/")
        })
        .unwrap();
    assert!(last < other, "{files:#?}");
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}
