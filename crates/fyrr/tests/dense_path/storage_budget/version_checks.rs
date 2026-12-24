//! The version check of a running reader: readiness, strong and cached reads,
//! revokes, failed checks and readers stopped past a check.
use super::*;
use std::sync::atomic::AtomicUsize;

/// `/readyz` answers from what the version checks hold: probes read no
/// storage. It answers not-ready after a check that failed, here one that
/// cannot read a new publication's manifest while the head stays readable, and
/// while storage refuses every request; ready again after a check succeeds.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn readiness_reads_no_storage_and_follows_the_version_check() {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    // An HTTP reader needs a way to authenticate callers: one API key.
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        checked_every(&config, "1s")
    );
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    with_budget_key(&config, &["writer", "keys"], &format!("fyrr_key_{:064}", 6));
    let seen = Seen::default();
    let [outage, manifests]: [Arc<AtomicBool>; 2] = Default::default();
    let hook: BoundaryHook = {
        let (seen, outage, manifests) = (seen.hook(), outage.clone(), manifests.clone());
        Arc::new(move |request, body, after| {
            let manifest = request
                .lines()
                .next()
                .unwrap_or_default()
                .contains("/publications/");
            seen(request, body, after)
                || (!after && outage.load(Ordering::SeqCst))
                || (!after && manifest && manifests.load(Ordering::SeqCst))
        })
    };
    let (observed, _stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ready = || async {
        reader
            .client
            .get(format!("{}/readyz", reader.base))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16()
    };
    // What the version check reads besides the head: the published keys.
    let others = |mark: usize| -> Vec<String> {
        seen.since(mark)
            .1
            .into_iter()
            .filter(|read| !read.ends_with("/api-keys.json"))
            .collect()
    };
    // Warming and the first reads end before probes are counted.
    let (mut quiet, mut mark) = (0, None);
    wait_until_async(
        "storage reads settle",
        Duration::from_secs(120),
        Duration::from_secs(3),
        async || {
            let read = mark.map(others);
            quiet = if read.as_ref().is_some_and(Vec::is_empty) {
                quiet + 1
            } else {
                0
            };
            mark = Some(seen.len());
            if quiet == 2 { Ok(()) } else { Err(read) }
        },
    )
    .await;
    // Probes read nothing: the head reads are the version checks', one per interval.
    let (mark, started) = (seen.len(), std::time::Instant::now());
    for _ in 0..50 {
        assert_eq!(ready().await, 200);
    }
    let allowed = head_reads_allowed(started.elapsed(), 0);
    let heads = seen.since(mark).0;
    assert!(
        heads <= allowed,
        "50 probes read the head {heads} times, the version checks {allowed} at most"
    );
    assert_eq!(others(mark), Vec::<String>::new(), "50 probes read storage");

    // A new publication whose manifest cannot be read, while the head can: the
    // check fails, strong reads are refused, and readiness follows the check.
    manifests.store(true, Ordering::SeqCst);
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    // The commit binds the declared key to the namespace, so it reads the key.
    with_budget_key(
        &config,
        &["writer", "commit"],
        &format!("fyrr_key_{:064}", 6),
    );
    wait_until_async(
        "not ready after the check failed",
        Duration::from_secs(30),
        Duration::from_millis(100),
        async || match ready().await {
            status if status != 200 => Ok(()),
            status => Err(status),
        },
    )
    .await;
    let strong = reader
        .client
        .post(format!(
            "{}/v1/namespaces/dense-fixture/aggregate",
            reader.base
        ))
        .bearer_auth(format!("fyrr_key_{:064}", 6))
        .json(&json!({"aggregations":[{"op":"count"}],"consistency":"strong"}))
        .send()
        .await
        .unwrap();
    assert_eq!(strong.status().as_u16(), 503);
    assert_eq!(ready().await, 503, "ready after a refused strong read");
    manifests.store(false, Ordering::SeqCst);
    wait_until_async(
        "ready again after the manifest became readable",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || match ready().await {
            200 => Ok(()),
            status => Err(status),
        },
    )
    .await;

    outage.store(true, Ordering::SeqCst);
    // Two intervals of validity, and the check that finds it gone.
    wait_until_async(
        "not ready in the outage",
        4 * INTERVAL + Duration::from_secs(10),
        Duration::from_millis(100),
        async || match ready().await {
            status if status != 200 => Ok(()),
            status => Err(status),
        },
    )
    .await;
    outage.store(false, Ordering::SeqCst);
    wait_until_async(
        "ready again after storage came back",
        Duration::from_secs(60),
        Duration::from_millis(100),
        async || match ready().await {
            200 => Ok(()),
            status => Err(status),
        },
    )
    .await;
}

/// A published one-document namespace with one API key, and its HTTP reader,
/// which checks the head every second behind `hook`: the configuration of the
/// writer, its text, the fixture root and the reader.
async fn readiness_fixture(
    hook: BoundaryHook,
    reader_only: &str,
) -> (
    PathBuf,
    String,
    FixtureRoot,
    super::http_reader::Reader,
    super::boundary::ProxyGuard,
) {
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let text = format!(
        "{}\n[[identity.api_keys]]\nname='budget'\nkey={{env='FYRR_BUDGET_KEY'}}\nreaders=['usr:budget']\n",
        checked_every(&config, "1s")
    );
    std::fs::write(&config, &text).unwrap();
    publish_kept(&config, &root);
    with_budget_key(&config, &["writer", "keys"], &format!("fyrr_key_{:064}", 6));
    let (observed, _stop, observer) = behind(
        root.join("observed.toml"),
        &format!("{reader_only}{text}"),
        hook,
    );
    let reader = super::http_reader::Reader::start_http(&observed, &root).await;
    (config, text, root, reader, observer)
}

/// A commit that changes only the identity: the version check reads the new
/// identity once and the reader holds it, so readiness follows it with no
/// request of anyone and the next request reads no identity. The process-wide
/// artifact cache is off, as for an identity over its size bound.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn readiness_follows_an_identity_only_change() {
    let seen = Seen::default();
    let (config, text, _root, reader, _observer) =
        readiness_fixture(seen.hook(), "# fyrr-test-artifact-cache = off\n").await;
    assert_eq!(readyz(&reader).await, 200);
    let before = super::hosts::publication(&config).await.0;
    // Another reader of the key changes the identity, not the content.
    std::fs::write(
        &config,
        text.replace_exactly(
            "readers=['usr:budget']",
            "readers=['usr:budget','usr:other']",
            1,
        ),
    )
    .unwrap();
    with_budget_key(
        &config,
        &["writer", "commit"],
        &format!("fyrr_key_{:064}", 6),
    );
    let after = super::hosts::publication(&config).await.0;
    assert!(after.identity.generation > before.identity.generation);
    assert_eq!(
        after.content.map(|content| content.sequence),
        before.content.map(|content| content.sequence)
    );
    let identity_reads = || {
        seen.all(0)
            .iter()
            .filter(|seen| seen.starts_with("GET ") && seen.ends_with(&after.identity.object))
            .count()
    };
    wait_until_async(
        "ready after an identity-only change",
        Duration::from_secs(20),
        Duration::from_millis(100),
        async || {
            let state = (readyz(&reader).await, identity_reads());
            (state.0 == 200 && state.1 > 0).then_some(()).ok_or(state)
        },
    )
    .await;
    // Later checks and probes keep it without a read, and so does a request.
    for _ in 0..5 {
        tokio::time::sleep(INTERVAL).await;
        assert_eq!(readyz(&reader).await, 200, "not ready at a later check");
    }
    let answered = reader
        .client
        .post(format!(
            "{}/v1/namespaces/dense-fixture/aggregate",
            reader.base
        ))
        .bearer_auth(format!("fyrr_key_{:064}", 6))
        .json(&json!({"aggregations":[{"op":"count"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(answered.status().as_u16(), 200);
    assert_eq!(identity_reads(), 1, "{:?}", seen.all(0));
}

/// A request that arrives while the version check reads a new identity waits
/// for that read and uses what it read: one `GET` of the identity in all.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_request_during_the_checks_identity_read_reads_it_not_again() {
    let seen = Seen::default();
    let (hold, entered) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicBool::new(false)),
    );
    let hook = {
        let (observe, hold, entered) = (seen.hook(), hold.clone(), entered.clone());
        Arc::new(move |request: &str, body: &[u8], after: bool| {
            let refused = observe(request, body, after);
            if !after && request.starts_with("GET ") && request.contains("/identity/") {
                // One proxy thread per connection: only this read waits.
                while hold.load(Ordering::SeqCst) {
                    entered.store(true, Ordering::SeqCst);
                    std::thread::sleep(Duration::from_millis(20));
                }
            }
            refused
        }) as BoundaryHook
    };
    let (config, text, _root, reader, _observer) =
        readiness_fixture(hook, "# fyrr-test-artifact-cache = off\n").await;
    assert_eq!(readyz(&reader).await, 200);
    hold.store(true, Ordering::SeqCst);
    std::fs::write(
        &config,
        text.replace_exactly(
            "readers=['usr:budget']",
            "readers=['usr:budget','usr:other']",
            1,
        ),
    )
    .unwrap();
    with_budget_key(
        &config,
        &["writer", "commit"],
        &format!("fyrr_key_{:064}", 6),
    );
    let after = super::hosts::publication(&config).await.0;
    wait_until_async(
        "a check reads the new identity",
        Duration::from_secs(20),
        Duration::from_millis(20),
        async || {
            entered
                .load(Ordering::SeqCst)
                .then_some(())
                .ok_or("not read")
        },
    )
    .await;
    // The check's read waits at the boundary; a request arrives.
    let request = tokio::spawn({
        let (client, base) = (reader.client.clone(), reader.base.clone());
        async move {
            client
                .post(format!("{base}/v1/namespaces/dense-fixture/aggregate"))
                .bearer_auth(format!("fyrr_key_{:064}", 6))
                .json(&json!({"aggregations":[{"op":"count"}]}))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    hold.store(false, Ordering::SeqCst);
    assert_eq!(request.await.unwrap(), 200);
    let reads = seen
        .all(0)
        .iter()
        .filter(|seen| seen.starts_with("GET ") && seen.ends_with(&after.identity.object))
        .count();
    assert_eq!(reads, 1, "{:?}", seen.all(0));
}

/// What a strong read adds to the budgets above: one `GET` of the head when it
/// has not moved. A cached read adds none.
const STRONG_HEAD_READS: usize = 1;

/// A `strong` read of the HTTP JSON route reads the head after it arrived: one
/// request when the head has not moved, the new publication when it has, and
/// a retryable refusal, never the held view, when the head cannot be read. It
/// searches the held view while the head read waits, and that answer leaves
/// only if the head still names the same version and rights.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_strong_read_checks_the_head_and_never_answers_from_a_held_view() {
    let (config, root, text, namespace, key) = keyed("readers=['grp:allow']");

    let seen = Seen::default();
    let [unreadable, held]: [Arc<AtomicBool>; 2] = Default::default();
    let searches = Arc::new(AtomicUsize::new(0));
    let hook: BoundaryHook = {
        let (observe, unreadable) = (seen.hook(), unreadable.clone());
        let (held, searches) = (held.clone(), searches.clone());
        Arc::new(move |request, body, after| {
            if !after && request.starts_with("AUTHORIZE ") {
                searches.fetch_add(1, Ordering::SeqCst);
            }
            let head = request
                .lines()
                .next()
                .is_some_and(|line| line.starts_with("GET ") && line.contains("/head.json "));
            let refused = observe(request, body, after);
            // Not for good: a failed assertion leaves it held.
            let entered = std::time::Instant::now();
            while !after
                && head
                && held.load(Ordering::SeqCst)
                && entered.elapsed() < Duration::from_secs(10)
            {
                std::thread::sleep(Duration::from_millis(5));
            }
            refused || (!after && head && unreadable.load(Ordering::SeqCst))
        })
    };
    // Only a search that calls no provider runs before its check has ended.
    let plain = text.replace_exactly("reader_live = true", "reader_live = false", 1);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &plain, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let post = |body: Value| {
        let request = reader
            .client
            .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
            .bearer_auth(&key)
            .json(&body);
        async move {
            let response = request.send().await.unwrap();
            let retry = response.headers().get("retry-after").cloned();
            (
                response.status().as_u16(),
                response.json::<Value>().await.unwrap(),
                retry,
            )
        }
    };
    let ask = |consistency: Option<&str>| {
        let mut body = json!({"query":"ledger"});
        if let Some(level) = consistency {
            body["consistency"] = json!(level);
        }
        post(body)
    };
    let publication = |body: &Value| {
        body["metadata"]["publication_id"]
            .as_str()
            .unwrap()
            .to_owned()
    };
    // The requests of a phase other than reads of the published keys.
    let phase = |from: usize| {
        let (heads, others) = seen.since(from);
        let others: Vec<_> = others
            .into_iter()
            .filter(|read| !read.ends_with("/api-keys.json"))
            .collect();
        (heads, others)
    };
    // A strong read whose check waits for the head, and the search it runs.
    let ask_held = || {
        searches.store(0, Ordering::SeqCst);
        held.store(true, Ordering::SeqCst);
        tokio::spawn(ask(Some("strong")))
    };
    let searched = async || {
        wait_until_async(
            "a strong read searches while its check runs",
            Duration::from_secs(5),
            Duration::from_millis(5),
            async || {
                let searched = searches.load(Ordering::SeqCst) > 0;
                searched.then_some(()).ok_or("no search")
            },
        )
        .await;
    };
    // Lets that check read the head. Nothing was answered until then.
    let checked = async |mut answer: tokio::task::JoinHandle<_>| {
        let early = tokio::time::timeout(Duration::from_millis(200), &mut answer).await;
        assert!(early.is_err(), "answered before its check: {early:?}");
        held.store(false, Ordering::SeqCst);
        answer.await.unwrap()
    };
    let hits = |body: &Value| body["hits"].as_array().unwrap().len();

    let (status, body, _) = ask(None).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(hits(&body), 1, "{body}");
    let first = publication(&body);
    // A value that is no level is refused before anything is read.
    let (status, body, _) = ask(Some("eventual")).await;
    assert_eq!(
        (status, body),
        (
            400,
            json!({"error":"invalid_argument","member":"consistency"})
        )
    );
    seen.settle();
    // The first strong read starts the check that the next ones follow.
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), first);

    // Nothing moved: a cached read asks storage nothing, a strong one reads the head once.
    let mark = seen.len();
    let (status, ..) = ask(Some("cached")).await;
    assert_eq!(status, 200);
    let (status, ..) = ask(None).await;
    assert_eq!(status, 200);
    within("a cached read", phase(mark), 0, 0);
    let mark = seen.len();
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), first);
    let (heads, others) = phase(mark);
    assert_eq!(
        heads, STRONG_HEAD_READS,
        "a strong read reads the head once"
    );
    within("a strong read", (heads, others), 0, STRONG_HEAD_READS);

    // The same with the head read held: one search, one head read.
    let mark = seen.len();
    let answer = ask_held();
    searched().await;
    let (status, body, _) = checked(answer).await;
    assert_eq!((status, hits(&body)), (200, 1), "{body}");
    assert_eq!(publication(&body), first);
    assert_eq!(searches.load(Ordering::SeqCst), 1);
    within("a strong read", phase(mark), 0, STRONG_HEAD_READS);

    // A check that fails refuses the read, whatever its search found.
    let answer = ask_held();
    searched().await;
    unreadable.store(true, Ordering::SeqCst);
    let (status, body, _) = checked(answer).await;
    assert_eq!(
        (status, body),
        (503, json!({"error":"storage_unavailable"}))
    );
    unreadable.store(false, Ordering::SeqCst);
    assert_eq!(ask(Some("strong")).await.0, 200);

    // A search that fails before its check has ended answers nothing: the
    // request runs again and gets the error a cached one gets.
    let mut body = json!({"query":"ledger","filter":{"field":"nope","op":"eq","value":1}});
    let cached = post(body.clone()).await;
    assert_eq!(cached.0, 400, "{cached:?}");
    searches.store(0, Ordering::SeqCst);
    body["consistency"] = json!("strong");
    assert_eq!(post(body).await, cached);
    assert_eq!(searches.load(Ordering::SeqCst), 2);

    // An identity committed alone, after the search and before the check reads
    // the head: the held head names the old identity, and a strong read is
    // admitted on the head it reads, which names the new one.
    let answer = ask_held();
    searched().await;
    std::fs::write(
        &config,
        text.replace_exactly("readers=['grp:allow']", "readers=['usr:budget']", 1),
    )
    .unwrap();
    with_budget_key(&config, &["writer", "commit"], &key);
    let (status, body, _) = checked(answer).await;
    assert_eq!((status, hits(&body)), (200, 0), "{body}");
    assert_eq!(publication(&body), first);
    let mark = seen.len();
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    within("a strong read", phase(mark), 0, STRONG_HEAD_READS);

    // A write acknowledged after the search and before the check reads the
    // head: the held view lacks it, a strong read has it.
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    let answer = ask_held();
    searched().await;
    with_budget_key(&config, &["writer", "commit"], &key);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(second, first);
    let (status, body, _) = ask(Some("cached")).await;
    assert_eq!(status, 200);
    assert_eq!(publication(&body), first, "the held view is not refreshed");
    let (status, body, _) = checked(answer).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), second);

    // Losing storage leaves a young copy usable until a check fails.
    unreadable.store(true, Ordering::SeqCst);
    let mark = seen.len();
    let (status, body, _) = ask(Some("cached")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), second);
    assert_eq!(phase(mark).0, 0, "the held copy needs no head read");
    let (status, body, retry) = ask(Some("strong")).await;
    assert_eq!(
        (status, body),
        (503, json!({"error":"storage_unavailable"}))
    );
    assert_eq!(retry.unwrap(), "1");
    let (status, body, _) = ask(Some("cached")).await;
    assert_eq!(
        (status, body),
        (503, json!({"error":"storage_unavailable"}))
    );
    unreadable.store(false, Ordering::SeqCst);
    let (status, body, _) = ask(Some("strong")).await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(publication(&body), second);

    stop.store(true, Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(root).unwrap();
}

/// A published revocation binds every request that starts two version check
/// intervals later, also when no version check has read a head since: here the
/// check waits for storage, and the request reads the head itself.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn revoke_binds_a_request_two_intervals_later_while_the_version_check_waits() {
    use std::sync::atomic::Ordering;
    let (config, root) = setup_on(Backend::Local);
    publish_kept(&config, &root);

    let seen = Seen::default();
    let held = Arc::new(AtomicBool::new(false));
    let (gate, hook) = super::boundary::RequestGate::new({
        let held = held.clone();
        move |request, _, after| {
            !after && request.contains("/head.json ") && held.load(Ordering::SeqCst)
        }
    });
    let observe = seen.hook();
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        observe(request, body, after) || hook(request, body, after)
    });
    let stop = Arc::new(AtomicBool::new(false));
    let (endpoint, proxy) = proxy_at_boundary("local-storage".into(), stop.clone(), hook);
    let gate = gate;
    let observed = root.join("observed.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &observed,
        text.replace_exactly("local-storage", &endpoint, 1)
            .replace_exactly("# fyrr-test-head-check = every", "", 1)
            .replace_exactly("[reader]", "[reader]\nversion_check_interval = '1s'", 1),
    )
    .unwrap();
    let mut client = super::mcp::Mcp::open(&observed);
    let reads = |hits: &str, source: &str| hits.contains(&format!("\"source_id\":\"{source}\""));
    assert!(reads(&served(&mut client).unwrap().1, "allowed"));

    // Once warming has ended, the next head read without a request is the check's.
    seen.settle();
    held.store(true, Ordering::SeqCst);
    gate.entered();
    let revoked = root.join("revoked.toml");
    std::fs::write(
        &revoked,
        text.replace_exactly(
            "stdio_readers = [\"grp:allow\"]",
            "stdio_readers = [\"grp:deny\"]",
            1,
        ),
    )
    .unwrap();
    success(&revoked, &["writer", "commit"]);
    let published = std::time::Instant::now();
    loop {
        let late = published.elapsed() >= 2 * INTERVAL;
        match served(&mut client) {
            Ok((_, hits)) if late => {
                assert!(!reads(&hits, "allowed") && reads(&hits, "denied"), "{hits}");
                break;
            }
            Ok(_) => {}
            // The request that meets the new head answers nothing.
            Err(code) => assert_eq!(code, "authorization_unavailable"),
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    stop.store(true, Ordering::SeqCst);
    drop(client);
    drop(gate);
    drop(proxy);
    std::fs::remove_dir_all(root).unwrap();
}

/// A stdio reader stopped (SIGSTOP) for more than six seconds, which resumes
/// just after a version check came due, notices that it did not run: its
/// first answer comes from the publication made while it was stopped, and
/// holds the document that publication added.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_reader_stopped_past_its_check_answers_from_the_new_publication() {
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    let (config, root) = setup_on(Backend::Local);
    publish_kept(&config, &root);
    let seen = Seen::default();
    let delay = Arc::new(AtomicBool::new(false));
    let observe = seen.hook();
    let slow = delay.clone();
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        observe(request, body, after);
        if !after && request.contains("/head.json ") && slow.swap(false, Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(400));
        }
        false
    });
    let (observed, stop, _observer) = behind(
        root.join("observed.toml"),
        &checked_every(&config, "6s"),
        hook,
    );
    let mut client = super::mcp::Mcp::open(&observed);
    let first = served(&mut client).unwrap().0;
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    seen.settle();
    let mark = seen.len();
    wait_until(
        "a periodic check reads the head",
        Duration::from_secs(8),
        Duration::from_millis(5),
        || (seen.since(mark).0 > 0).then_some(()).ok_or("no head read"),
    );
    let checked = Instant::now();
    std::thread::sleep(Duration::from_millis(200));
    client.signal("STOP");
    success(&config, &["writer", "commit"]);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(first, second);
    delay.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(6300).saturating_sub(checked.elapsed()));
    let elapsed = checked.elapsed();
    client.signal("CONT");
    assert!(
        elapsed < Duration::from_millis(6650),
        "the test missed its resume window: {elapsed:?}"
    );
    let (actual, hits) = served(&mut client).unwrap();
    stop.store(true, Ordering::SeqCst);
    drop(client);
    assert_eq!(
        actual, second,
        "the first answer after a resume at {elapsed:?}, previous publication {first}"
    );
    assert!(hits.contains(EXTRA), "{hits}");
}

/// With one request at a time, a cached read that arrives while an earlier
/// strong read waits for its check answers only after it, in arrival order.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_cached_read_waits_behind_an_earlier_strong_one() {
    use std::sync::atomic::Ordering;
    let (_config, root, text, namespace, key) = keyed("readers=['usr:budget']");
    let held = Arc::new(AtomicBool::new(false));
    let toggle = held.clone();
    let (gate, hook) = super::boundary::RequestGate::new(move |request, _, after| {
        !after && request.contains("/head.json ") && toggle.load(Ordering::SeqCst)
    });
    let text = text
        .replace_exactly("[reader]", "[reader]\nconcurrency=1", 1)
        .replace_exactly("reader_live = true", "reader_live = false", 1);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    let ask = |level: &str| {
        reader
            .client
            .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
            .bearer_auth(&key)
            .json(&json!({"query":"ledger","consistency":level}))
            .send()
    };
    assert_eq!(ask("cached").await.unwrap().status(), 200);
    // Warming, which starts once that read ends, reads the head last: held,
    // it would leave the strong read's check free, and both reads answer.
    reader.warm().await;
    held.store(true, Ordering::SeqCst);
    let first = tokio::spawn(ask("strong"));
    gate.entered();
    let mut second = tokio::spawn(ask("cached"));
    let early = tokio::time::timeout(Duration::from_millis(1100), &mut second)
        .await
        .ok();
    gate.release();
    assert_eq!(first.await.unwrap().unwrap().status(), 200);
    let overtook = early.is_some();
    let answered = match early {
        Some(response) => response,
        None => second.await,
    };
    assert_eq!(answered.unwrap().unwrap().status(), 200);
    stop.store(true, Ordering::SeqCst);
    reader.stop().await;
    assert!(
        !overtook,
        "the cached read answered before the strong read's check was released"
    );
}

/// A stdio reader stopped for about 1.15 s across its due check notices that
/// it did not run for a second or more: its first answer comes from the
/// publication made before the stop, which the check reads.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_reader_stopped_a_second_past_its_check_answers_from_the_new_publication() {
    use std::sync::atomic::Ordering;
    use std::time::Instant;
    let (config, root) = setup_on(Backend::Local);
    publish_kept(&config, &root);
    let seen = Seen::default();
    let delay = Arc::new(AtomicBool::new(false));
    let observe = seen.hook();
    let slow = delay.clone();
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        observe(request, body, after);
        if !after && request.contains("/head.json ") && slow.swap(false, Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(400));
        }
        false
    });
    let (observed, stop, _observer) = behind(
        root.join("observed.toml"),
        &checked_every(&config, "6s"),
        hook,
    );
    let mut client = super::mcp::Mcp::open(&observed);
    let first = served(&mut client).unwrap().0;
    sync_texts(&config, &root, &[("kept.txt", KEPT), ("extra.txt", EXTRA)]);
    seen.settle();
    let mark = seen.len();
    wait_until(
        "a periodic check reads the head",
        Duration::from_secs(8),
        Duration::from_millis(5),
        || (seen.since(mark).0 > 0).then_some(()).ok_or("no head read"),
    );
    let checked = Instant::now();
    // The reader runs and is idle: it reads the head again only at its next check.
    success(&config, &["writer", "commit"]);
    let second = super::hosts::publication(&config).await.1.publication_id;
    assert_ne!(first, second);
    let committed = checked.elapsed();
    assert!(
        committed < Duration::from_millis(4950),
        "the test missed its commit window: {committed:?}"
    );
    assert_eq!(seen.since(mark).0, 1, "a check ran before the stop");
    delay.store(true, Ordering::SeqCst);
    std::thread::sleep(Duration::from_millis(5250).saturating_sub(checked.elapsed()));
    let stopped = checked.elapsed();
    client.signal("STOP");
    std::thread::sleep(Duration::from_millis(6400).saturating_sub(checked.elapsed()));
    let resumed = checked.elapsed();
    client.signal("CONT");
    let actual = served(&mut client).unwrap().0;
    stop.store(true, Ordering::SeqCst);
    drop(client);
    assert_eq!(
        actual,
        second,
        "the first answer after a stop of {:?} ({stopped:?}..{resumed:?} after the check)",
        resumed - stopped
    );
}

/// A head read that the test holds on its first call until `release`, and
/// fails on the call `failing` a second after it came. A head read that comes
/// while the first is held, as a request's own read of the head, is not
/// counted. The second gives the scheduler, which takes a request in only
/// when it holds fewer than `concurrency`, the time to take in the ones that
/// wait: a check that failed at once could end before it took in the next one
/// on a loaded host (#399 N127).
fn held_head_reads(
    armed: Arc<AtomicBool>,
    failing: usize,
) -> (
    BoundaryHook,
    std::sync::mpsc::Receiver<()>,
    std::sync::mpsc::SyncSender<()>,
) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let heads = AtomicUsize::new(0);
    let holding = AtomicBool::new(false);
    let (entered_tx, entered) = std::sync::mpsc::sync_channel::<()>(1);
    let (release, release_rx) = std::sync::mpsc::sync_channel::<()>(1);
    let release_rx = Mutex::new(release_rx);
    let hook: BoundaryHook = Arc::new(move |request, _, after| {
        if after
            || !request.contains("/head.json ")
            || !armed.load(Ordering::SeqCst)
            || holding.load(Ordering::SeqCst)
        {
            return false;
        }
        let n = heads.fetch_add(1, Ordering::SeqCst) + 1;
        if n == 1 {
            holding.store(true, Ordering::SeqCst);
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(60))
                .unwrap();
            holding.store(false, Ordering::SeqCst);
        }
        if n == failing {
            std::thread::sleep(Duration::from_secs(1));
        }
        n == failing
    });
    (hook, entered, release)
}

/// The answers, in order, to reads of the `kinds` of consistency with two
/// requests at a time: the first starts a check that is held while the others
/// arrive behind it, 200 ms apart; the first check passes and the second fails.
async fn answers_around_a_held_check(kinds: &[&str]) -> Vec<u16> {
    use std::sync::atomic::Ordering;
    let (_config, root, text, namespace, key) = keyed("readers=['usr:budget']");
    let armed = Arc::new(AtomicBool::new(false));
    let (hook, entered, release) = held_head_reads(armed.clone(), 2);
    let text = text.replace_exactly("[reader]", "[reader]\nconcurrency=2", 1);
    let (observed, stop, _observer) = behind(root.join("observed.toml"), &text, hook);
    let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
    // Cold reads on a loaded host can outlast the default 10 s deadline.
    let ask = |level: &str| {
        reader
            .client
            .post(format!("{}/v1/namespaces/{namespace}/query", reader.base))
            .bearer_auth(&key)
            .json(&json!({"query":"ledger","consistency":level,"deadline_ms":120_000}))
            .timeout(Duration::from_secs(125))
            .send()
    };
    assert_eq!(ask("cached").await.unwrap().status(), 200);
    // Warming reads the head in the background: the reads counted are the
    // requests' ones, once the reader is warm.
    reader.warm().await;
    armed.store(true, Ordering::SeqCst);
    let mut calls = vec![tokio::spawn(ask(kinds[0]))];
    entered.recv_timeout(Duration::from_secs(60)).unwrap();
    for kind in &kinds[1..] {
        tokio::time::sleep(Duration::from_millis(200)).await;
        calls.push(tokio::spawn(ask(kind)));
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    release.send(()).unwrap();
    let mut statuses = Vec::new();
    for call in calls {
        statuses.push(call.await.unwrap().unwrap().status().as_u16());
    }
    stop.store(true, Ordering::SeqCst);
    reader.stop().await;
    statuses
}

/// Four strong reads with two requests at a time: the failed check fails the
/// two requests main holds then, and the fourth waits for the next check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_failed_check_fails_only_the_requests_main_holds() {
    let kinds = ["strong", "strong", "strong", "strong"];
    assert_eq!(
        answers_around_a_held_check(&kinds).await,
        [200, 503, 503, 200]
    );
}

/// Strong, strong, cached and strong reads with two requests at a time: main
/// holds the cached read and the fourth one when the second check fails, so
/// the cached one is answered and the strong one fails with the check.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_failed_check_fails_the_strong_reads_main_holds_beside_a_cached_one() {
    let kinds = ["strong", "strong", "cached", "strong"];
    assert_eq!(
        answers_around_a_held_check(&kinds).await,
        [200, 503, 200, 503]
    );
}
