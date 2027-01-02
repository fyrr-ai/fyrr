//! Pinned local issuer, real reader executable and storage: no model/API calls.
use super::hosts::worker_sync;
use super::http_reader::{Issuer, Reader, fixture, fixture_with_documents, publish_directory};
use super::*;
use fyrr_core::directory::DirectoryGroup;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

/// How long the reader trusts fetched keys, and the least time between two fetches.
const JWKS_VALIDITY: Duration = Duration::from_secs(300);
/// Ends a wait for what never comes; no step is to be this fast.
const WATCHDOG: Duration = Duration::from_secs(120);

/// Waits until no head read of the reader is under way.
async fn idle_heads(active: &AtomicUsize) {
    wait_until_async(
        "no head read is under way",
        WATCHDOG,
        Duration::from_millis(5),
        async || {
            let reads = active.load(Ordering::SeqCst);
            (reads == 0).then_some(()).ok_or(reads)
        },
    )
    .await
}

/// Waits until a head read after the `before`th has ended and no other is under way.
async fn head_check_after(before: usize, completed: &AtomicUsize, active: &AtomicUsize) {
    wait_until_async(
        "a head read ends with no other under way",
        WATCHDOG,
        Duration::from_millis(5),
        async || {
            let state = (
                completed.load(Ordering::SeqCst),
                active.load(Ordering::SeqCst),
            );
            (state.0 != before && state.1 == 0)
                .then_some(())
                .ok_or(state)
        },
    )
    .await
}
const JWKS_REFRESH_INTERVAL: Duration = Duration::from_secs(5);

fn advance(time: Duration) {
    fyrr_core::clock::advance(time).unwrap();
}

/// A head read that storage has not answered yet. It belongs to the thread that
/// serves it, which also ends when the reader that sent it is stopped meanwhile:
/// then no answer is observed.
struct ActiveHead(Arc<AtomicUsize>);
impl Drop for ActiveHead {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
thread_local! {
    static ACTIVE_HEAD: std::cell::RefCell<Option<ActiveHead>> =
        const { std::cell::RefCell::new(None) };
}

#[tokio::test]
#[ignore = "real HTTP MCP and faulted local storage boundaries; scripts/ci"]
async fn identity_http_deadline_cancellation_busy_inflight_refusal_and_active_drain_on_storage() {
    use std::sync::atomic::AtomicBool;
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, commit, root, mut snapshot) = fixture(&issuer).await;
    let loaded = fyrr_core::config::load(&worker).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let gate = Arc::new(AtomicUsize::new(0));
    let heads = Arc::new(AtomicUsize::new(0));
    let completed_heads = Arc::new(AtomicUsize::new(0));
    let active_heads = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(AtomicBool::new(false));
    let stall_before = Arc::new(AtomicBool::new(false));
    let publication_hook = Arc::new(Mutex::new(None::<super::boundary::BoundaryHook>));
    let hook = {
        let gate = gate.clone();
        let heads = heads.clone();
        let completed_heads = completed_heads.clone();
        let active_heads = active_heads.clone();
        let entered = entered.clone();
        let stall_before = stall_before.clone();
        let publication_hook = publication_hook.clone();
        Arc::new(move |request: &str, body: &[u8], after: bool| {
            let pause = || {
                entered.store(true, Ordering::SeqCst);
                let publication = publication_hook.lock().unwrap().clone();
                if let Some(hold) = publication {
                    hold(request, body, after);
                } else {
                    std::thread::sleep(Duration::from_secs(2));
                }
            };
            if request.starts_with("GET ") && request.contains("/head.json ") {
                if !after {
                    active_heads.fetch_add(1, Ordering::SeqCst);
                    ACTIVE_HEAD.set(Some(ActiveHead(active_heads.clone())));
                    let n = heads.fetch_add(1, Ordering::SeqCst) + 1;
                    if stall_before.load(Ordering::SeqCst)
                        && gate
                            .compare_exchange(n, 0, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                    {
                        pause();
                    }
                } else {
                    let wanted = gate.load(Ordering::SeqCst);
                    if wanted != 0
                        && heads.load(Ordering::SeqCst) == wanted
                        && gate
                            .compare_exchange(wanted, 0, Ordering::SeqCst, Ordering::SeqCst)
                            .is_ok()
                    {
                        pause();
                    }
                    completed_heads.fetch_add(1, Ordering::SeqCst);
                    ACTIVE_HEAD.take();
                }
            }
            false
        }) as super::boundary::BoundaryHook
    };
    let (endpoint, proxy) = super::boundary::proxy_at_boundary(
        loaded
            .config
            .storage
            .endpoint
            .clone()
            .unwrap_or_else(|| "local-storage".into()),
        stop.clone(),
        hook,
    );
    let mut proxy_guard = proxy;
    proxy_guard.resume = Arc::new(AtomicBool::new(false));
    let config = root.join("http-faulted.toml");
    let text = std::fs::read_to_string(&worker)
        .unwrap()
        .replace_exactly(
            loaded
                .config
                .storage
                .endpoint
                .as_deref()
                .unwrap_or("local-storage"),
            &endpoint,
            1,
        )
        .replace_exactly(
            "[reader]",
            "[reader]\nconcurrency=1\nversion_check_interval='10s'",
            1,
        )
        // This boundary test isolates request head reads from physical warming.
        // Mirror warming is exercised by the maintenance tests.
        .replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 0", 1);
    std::fs::write(&config, text).unwrap();
    let mut reader = Reader::start(&config, &root, &issuer, 1000, 1000).await;
    let token = issuer.token("subject-0", json!({}), json!({}));
    let allowed = issuer.token("subject-2", json!({}), json!({}));
    let visible = reader
        .call(&allowed, 21, "search", json!({"query":"fixture query"}))
        .await;
    assert_eq!(visible["isError"], false);
    assert!(
        visible["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .iter()
            .all(|h| h["source_id"] == "allowed")
    );
    assert!(
        !visible["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    // Live embedding has more than one worker. A single successful request
    // refreshes only its worker; start every deadline worker from the fresh head.
    let head_stderr = reader.stderr.clone();
    reader.stop().await;
    reader = Reader::start(&config, &root, &issuer, 1000, 1000).await;
    async fn blocked(entered: &AtomicBool) {
        wait_until_async(
            "the real storage boundary is reached",
            WATCHDOG,
            Duration::from_millis(10),
            async || {
                entered
                    .load(Ordering::SeqCst)
                    .then_some(())
                    .ok_or("not reached")
            },
        )
        .await
    }
    let arm = |n| {
        let (heads, completed, active, entered, gate) =
            (&heads, &completed_heads, &active_heads, &entered, &gate);
        async move {
            assert_eq!(gate.load(Ordering::SeqCst), 0);
            // Drain a cancelled request's proxy worker before observing the next
            // idle interval check. Only one reader is live at each gated phase.
            idle_heads(active).await;
            let before = completed.load(Ordering::SeqCst);
            head_check_after(before, completed, active).await;
            // The completed background check leaves a clean ten-second window;
            // the two-second gate now belongs to the request's chosen head read.
            heads.store(0, Ordering::SeqCst);
            entered.store(false, Ordering::SeqCst);
            gate.store(n, Ordering::SeqCst);
        }
    };
    if let Some(report) = std::env::var_os("FYRR_TEST_IO_REPORT") {
        let mut samples = Vec::new();
        for (id, subject) in [
            (9000, "subject-2"),
            (9001, "subject-2"),
            (9002, "subject-3"),
        ] {
            arm(usize::MAX).await;
            let access = issuer.token(subject, json!({}), json!({}));
            let started = std::time::Instant::now();
            let result = reader.search_task(&access, id, 10000).await.unwrap();
            let head_gets = heads.load(Ordering::SeqCst);
            gate.store(0, Ordering::SeqCst);
            assert_ne!(result["isError"], true, "{result}");
            samples.push(json!({
                "head_gets": head_gets,
                "elapsed_us": started.elapsed().as_micros(),
                "telemetry": result["structuredContent"]["metadata"]["telemetry"],
            }));
        }
        let mut unread = Vec::new();
        let mut statuses = Vec::new();
        for id in 9100..9106 {
            let response = reader
                .rpc(
                    &token,
                    id,
                    "tools/call",
                    json!({
                        "name":"search", "arguments":{"query":"fixture query","deadline_ms":10000}
                    }),
                )
                .await;
            statuses.push(response.status().as_u16());
            unread.push(response);
        }
        let result = reader.search_task(&token, 9200, 10000).await.unwrap();
        drop(unread);
        reader.stop().await;
        let checked_config = root.join("http-every-check.toml");
        let checked_text = std::fs::read_to_string(&config).unwrap().replace_exactly(
            "[reader]\n",
            "# fyrr-test-version-check = every\n[reader]\n",
            1,
        );
        std::fs::write(&checked_config, checked_text).unwrap();
        reader = Reader::start(&checked_config, &root, &issuer, 1000, 1000).await;
        idle_heads(&active_heads).await;
        heads.store(0, Ordering::SeqCst);
        let checked = reader.search_task(&token, 9300, 10000).await.unwrap();
        let checked_heads = heads.load(Ordering::SeqCst);
        assert_ne!(checked["isError"], true, "{checked}");
        let report_value = json!({
            "searches": samples,
            "application_unread_responses": statuses.len(),
            "per_request_version_check_head_gets": checked_heads,
            "http_statuses": statuses,
            "following_search_is_error": result["isError"],
            "scope":"four-document local fixture; application-unread small responses, not TCP write saturation"
        });
        std::fs::write(report, serde_json::to_vec_pretty(&report_value).unwrap()).unwrap();
        reader.stop().await;
        drop(proxy_guard);
        return;
    }
    arm(2).await;
    let deadline = reader.search_task(&token, 1, 1000);
    blocked(&entered).await;
    assert_eq!(
        deadline.await.unwrap()["structuredContent"]["code"],
        "deadline_exceeded"
    );
    arm(2).await;
    let cancelled = reader.search_task(&token, 2, 10000);
    blocked(&entered).await;
    let other_token = issuer.token("subject-1", json!({}), json!({}));
    let other_cancel = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .bearer_auth(&other_token)
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-11-25")
        .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2}}))
        .send()
        .await
        .unwrap();
    assert_eq!(other_cancel.status(), 202);
    assert!(
        !cancelled.is_finished(),
        "another subject cannot cancel this request"
    );
    let wrong_id = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .bearer_auth(&token)
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-11-25")
        .json(
            &json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":"2"}}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_id.status(), 202);
    assert!(
        !cancelled.is_finished(),
        "string and numeric request IDs are distinct"
    );
    // A cancellation that names a member twice is no valid request: it is
    // refused after authentication and cancels nothing.
    let repeated = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .bearer_auth(&token)
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-11-25")
        .header("Content-Type", "application/json")
        .body(r#"{"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2},"x":1,"x":2}"#)
        .send()
        .await
        .unwrap();
    assert_eq!(repeated.status(), 400);
    assert_eq!(
        repeated.json::<serde_json::Value>().await.unwrap()["error"]["code"],
        -32600
    );
    assert!(
        !cancelled.is_finished(),
        "a cancellation that names a member twice cancels nothing"
    );
    let notification = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .bearer_auth(&token)
        .header("Accept", "application/json, text/event-stream")
        .header("MCP-Protocol-Version", "2025-11-25")
        .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":2}}))
        .send()
        .await
        .unwrap();
    assert_eq!(notification.status(), 202);
    assert_eq!(
        cancelled.await.unwrap()["structuredContent"]["code"],
        "cancelled"
    );
    arm(3).await;
    let running = reader.search_task(&token, 3, 10000);
    blocked(&entered).await;
    let queued = reader.search_task(&token, 4, 10000);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let busy = reader.search_task(&token, 5, 10000).await.unwrap();
    assert_eq!(busy["structuredContent"]["code"], "busy");
    assert_eq!(running.await.unwrap()["isError"], false);
    assert_eq!(queued.await.unwrap()["isError"], false);
    let hold_publication = || {
        let (gate, hook) = super::boundary::RequestGate::new(|_, _, _| true);
        *publication_hook.lock().unwrap() = Some(hook);
        gate
    };
    // A token that expires while its request is held: the clock passes its
    // expiry only then, however long signing and admission took.
    let expiring = issuer.token(
        "subject-0",
        json!({"exp":fyrr_core::clock::now().timestamp()+60}),
        json!({}),
    );
    let held = hold_publication();
    arm(3).await;
    let expired = reader.search_task(&expiring, 8, 10000);
    blocked(&entered).await;
    held.entered();
    advance(Duration::from_secs(61));
    held.release();
    *publication_hook.lock().unwrap() = None;
    assert_eq!(
        expired.await.unwrap()["structuredContent"]["code"],
        "authorization_unavailable"
    );
    // Hold the old admitted head response, publish a revoke, then release it.
    let previous_identity = super::hosts::publication(&commit).await.0.identity;
    let held = hold_publication();
    arm(3).await;
    let inflight = reader.search_task(&token, 6, 30000);
    blocked(&entered).await;
    held.entered();
    snapshot.users[1].active = false;
    publish_directory(&commit, &root, &mut snapshot);
    assert_ne!(
        super::hosts::publication(&commit).await.0.identity,
        previous_identity,
        "the directory change must be published before releasing the head read"
    );
    assert!(
        !inflight.is_finished(),
        "the request must still be held at the real storage boundary"
    );
    held.release();
    *publication_hook.lock().unwrap() = None;
    let response = inflight.await.unwrap();
    assert_eq!(
        response["structuredContent"]["code"], "authorization_unavailable",
        "{response}"
    );
    // Stall before the admission refresh reads G+1, after S was bound under G.
    // Rebinding and removal must refuse, without caching A under S/G+1.
    let subject = snapshot.users[0].subjects[0].clone();
    stall_before.store(true, Ordering::SeqCst);
    let previous_identity = super::hosts::publication(&commit).await.0.identity;
    let held = hold_publication();
    arm(3).await;
    let rebinding = reader.search_task(&token, 40, 30000);
    blocked(&entered).await;
    held.entered();
    snapshot.users[0].subjects.clear();
    snapshot.users[2].subjects.push(subject.clone());
    publish_directory(&commit, &root, &mut snapshot);
    assert_ne!(
        super::hosts::publication(&commit).await.0.identity,
        previous_identity,
        "the directory change must be published before releasing the head read"
    );
    assert!(
        !rebinding.is_finished(),
        "the request must still be held at the real storage boundary"
    );
    held.release();
    *publication_hook.lock().unwrap() = None;
    let response = rebinding.await.unwrap();
    assert_eq!(
        response["structuredContent"]["code"], "authorization_unavailable",
        "{response}"
    );
    let namespace = &loaded.config.namespace.name;
    let rebound = reader
        .call(
            &token,
            41,
            "fetch",
            json!({"source_id":"incremental","root_id":format!("{namespace}-http-2")}),
        )
        .await;
    assert_eq!(rebound["isError"], false, "{rebound}");
    assert_eq!(
        rebound["structuredContent"]["documents"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let old = reader
        .call(
            &token,
            42,
            "fetch",
            json!({"source_id":"incremental","root_id":format!("{namespace}-http-0")}),
        )
        .await;
    assert!(
        old["structuredContent"]["documents"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let previous_identity = super::hosts::publication(&commit).await.0.identity;
    let held = hold_publication();
    arm(3).await;
    let unbinding = reader.search_task(&token, 43, 30000);
    blocked(&entered).await;
    held.entered();
    // Deliberately outlast the former two-second timer before publishing.
    tokio::time::sleep(Duration::from_secs(3)).await;
    snapshot.users[2].subjects.retain(|s| s != &subject);
    publish_directory(&commit, &root, &mut snapshot);
    assert_ne!(
        super::hosts::publication(&commit).await.0.identity,
        previous_identity,
        "the directory change must be published before releasing the head read"
    );
    assert!(
        !unbinding.is_finished(),
        "the request must still be held at the real storage boundary"
    );
    held.release();
    *publication_hook.lock().unwrap() = None;
    let response = unbinding.await.unwrap();
    assert_eq!(
        response["structuredContent"]["code"], "authorization_unavailable",
        "{response}"
    );
    assert_eq!(
        reader
            .rpc(&token, 44, "tools/list", json!({}))
            .await
            .status(),
        503
    );
    snapshot.users[0].subjects.push(subject);
    snapshot.users[0].subjects.push(
        fyrr_writer::directory::subject_key(&loaded.config, &issuer.url, "subject-linked").unwrap(),
    );
    publish_directory(&commit, &root, &mut snapshot);
    stall_before.store(false, Ordering::SeqCst);

    // A linked subject shares its canonical user's bucket. Authenticated
    // cancellation still works with either the user or group bucket exhausted.
    let linked = issuer.token("subject-linked", json!({}), json!({}));
    let group_peer = issuer.token("subject-2", json!({}), json!({}));
    // Keep unrelated readers' interval checks out of the shared fault gate.
    let initial_stderr = reader.stderr.clone();
    reader.stop().await;
    for (user_cap, group_cap, exhausted_token) in [(1, 1000, &linked), (1000, 1, &group_peer)] {
        let mut limited = Reader::start(&config, &root, &issuer, user_cap, group_cap).await;
        arm(3).await;
        let work = limited.search_task(&token, 60, 10000);
        blocked(&entered).await;
        assert_eq!(
            limited
                .rpc(exhausted_token, 61, "tools/list", json!({}))
                .await
                .status(),
            429
        );
        let started = std::time::Instant::now();
        let cancel = limited.client.post(format!("{}/mcp", limited.base)).bearer_auth(&token)
            .header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":60}})).send().await.unwrap();
        assert_eq!(cancel.status(), 202);
        assert_eq!(
            work.await.unwrap()["structuredContent"]["code"],
            "cancelled"
        );
        assert!(
            started.elapsed() < Duration::from_millis(1100),
            "control path stops work without waiting for the request bucket"
        );
        limited.stop().await;
    }

    // A bogus-ID flood is subject-limited before further JWT work. Another
    // subject can still cancel its real request through the bounded control path.
    let mut flood_reader = Reader::start(&config, &root, &issuer, 1000, 1000).await;
    arm(3).await;
    let legitimate = flood_reader.search_task(&group_peer, 70, 10000);
    blocked(&entered).await;
    for i in 0..50 {
        let r = flood_reader.client.post(format!("{}/mcp", flood_reader.base))
            .bearer_auth(&token).header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9000+i}}))
            .send().await.unwrap();
        assert_eq!(r.status(), if i < 30 { 202 } else { 429 });
    }
    let r = flood_reader
        .client
        .post(format!("{}/mcp", flood_reader.base))
        .bearer_auth(&group_peer)
        .header("Accept", "application/json, text/event-stream")
        .json(
            &json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":70}}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(r.status(), 202);
    assert_eq!(
        legitimate.await.unwrap()["structuredContent"]["code"],
        "cancelled"
    );
    advance(JWKS_VALIDITY);
    *issuer.state.lock().unwrap() = (408, issuer.jwks.clone());
    let before = issuer.requests.load(Ordering::SeqCst);
    assert_eq!(flood_reader.client.post(format!("{}/mcp", flood_reader.base))
        .bearer_auth(&token).header("Accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":9999}}))
        .send().await.unwrap().status(), 429);
    // Trust expired above, so verifying the token would have refreshed the keys.
    assert_eq!(
        issuer.requests.load(Ordering::SeqCst),
        before,
        "JWT work before the limit"
    );
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    flood_reader.stop().await;

    // Expired trust forces a slow refresh; concurrent requests wait for it
    // within their deadline and do no authorization or tool work.
    let mut auth_reader = Reader::start(&config, &root, &issuer, 1000, 1000).await;
    // A read that the reader before this one was stopped in ends without an answer.
    idle_heads(&active_heads).await;
    let checked = completed_heads.load(Ordering::SeqCst);
    advance(JWKS_VALIDITY);
    // The version check that the advance makes due reads the head; let it end
    // before the reads below are counted.
    head_check_after(checked, &completed_heads, &active_heads).await;
    *issuer.state.lock().unwrap() = (408, issuer.jwks.clone());
    let before = issuer.requests.load(Ordering::SeqCst);
    let client = auth_reader.client.clone();
    let url = format!("{}/mcp", auth_reader.base);
    let access = token.clone();
    let stalled = tokio::spawn(async move {
        client.post(url).bearer_auth(access).header("Accept", "application/json, text/event-stream")
            .json(&json!({"jsonrpc":"2.0","id":80,"method":"tools/call","params":{"name":"search","arguments":{"query":"fixture query","deadline_ms":10000}}})).send().await.unwrap()
    });
    wait_until_async(
        "the reader asks the issuer for its keys",
        WATCHDOG,
        Duration::from_millis(10),
        async || {
            let requests = issuer.requests.load(Ordering::SeqCst);
            (requests != before).then_some(()).ok_or(requests)
        },
    )
    .await;
    let s3_before = heads.load(Ordering::SeqCst);
    let started = std::time::Instant::now();
    let short = auth_reader
        .rpc(
            &token,
            81,
            "tools/call",
            json!({"name":"search","arguments":{"query":"fixture query","deadline_ms":100}}),
        )
        .await;
    assert_eq!(short.status(), 408);
    assert!(started.elapsed() < Duration::from_millis(1100));
    assert_eq!(
        heads.load(Ordering::SeqCst),
        s3_before,
        "authentication timeout did no authorization or tool work"
    );
    assert_eq!(stalled.await.unwrap().status(), 503);
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    auth_reader.stop().await;

    reader = Reader::start(&config, &root, &issuer, 1000, 1000).await;
    arm(2).await;
    let draining = reader.search_task(&token, 7, 10000);
    blocked(&entered).await;
    assert!(
        Command::new("kill")
            .args(["-TERM", &reader.child.id().to_string()])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        reader.child.try_wait().unwrap().is_none(),
        "active request must drain"
    );
    assert_eq!(draining.await.unwrap()["isError"], false);
    wait_until_async(
        "the drained reader exits",
        Duration::from_secs(3),
        Duration::from_millis(10),
        async || reader.child.try_wait().unwrap().ok_or("running"),
    )
    .await;
    for stderr in [head_stderr, initial_stderr, reader.stderr.clone()] {
        let log = std::fs::read_to_string(stderr).unwrap();
        for private in [
            &token[..],
            "subject-0",
            "http-0@example.test",
            "owned-http-operator-canary",
        ] {
            assert!(!log.contains(private));
        }
    }
    drop(proxy_guard);
}

/// `reader.mcp_format = "chatgpt"` over Streamable HTTP: a search finds what
/// the caller may read with a url to cite, a fetch of its id returns the text,
/// and the id fetched by another caller, an unknown id and a tampered one are
/// refused alike, naming nothing of the document.
#[tokio::test]
#[ignore = "real HTTP MCP executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_chatgpt_search_and_fetch_cite_and_fail_closed_on_storage() {
    use fyrr_core::mcp::chatgpt::{document_id, tools_list};
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let text = "Zálohy běží v noci 😀; obnova trvá hodinu.";
    let mut cited = super::incremental_source::doc("cited", "r1", text);
    cited["readers"] = json!(["usr:u0"]);
    cited["title"] = json!("Příručka záloh");
    // Put the one-character reply above the minimum configurable budget.
    cited["labels"] = json!(["a".repeat(900), "b".repeat(900)]);
    cited["uri"] = json!("https://docs.example.test/zálohy?část=1");
    // 200 KiB, with the match beyond both the byte and record limits of a page.
    let section = "Příliš ".repeat(512);
    let needle = "žluťoučký koník";
    let end = format!("😀 {needle}.");
    let tail = format!(
        "{}{}{end}",
        "příloha ".repeat(500),
        " ".repeat(5120 - 5000 - end.len())
    );
    let handbook_path = format!("{}a.md", "dir/".repeat(94));
    let mut handbook = super::incremental_source::doc(&handbook_path, "r1", &tail);
    handbook["uri"] = json!(format!("file:///{}{handbook_path}", "ab/".repeat(41)));
    handbook["readers"] = json!(["usr:u0"]);
    let mut sections = vec![section.as_str(); 39];
    let early_needle = "červenobílý jelen";
    let early = tail.replace(needle, early_needle);
    sections[10] = &early;
    sections.push(&tail);
    assert_eq!(sections.concat().len(), 200 * 1024);
    handbook["texts"] = json!(sections);
    handbook["section_readers"] = json!(vec![false; sections.len()]);
    let mut lines: Vec<_> = (1..=80).map(|i| format!("Řádek {i}. ")).collect();
    lines[6] = "Zahájení schůze. ".into();
    lines[59] = "Hlasování o rozpočtu. ".into();
    let mut minutes = super::incremental_source::doc("minutes", "r1", &lines[0]);
    minutes["readers"] = json!(["usr:u0"]);
    minutes["texts"] = json!(lines);
    minutes["section_readers"] = json!(vec![false; lines.len()]);
    let (worker, commit, root, mut snapshot) = fixture_with_documents(
        &issuer.url,
        Backend::selected(),
        vec![cited, minutes, handbook],
    )
    .await;
    root.embedding
        .insert_both(needle, root.embedding.vector(&tail));
    root.embedding
        .insert_both(early_needle, root.embedding.vector(&early));
    let query = "zálohy obnova";
    root.embedding
        .insert_both(query, root.embedding.vector(text));
    let id = document_id("incremental", "cited");
    let mut reader = Reader::start_appended(&worker, &root, |address, base| {
        format!("\n[identity.oidc]\nissuer='{0}'\naudience='{base}/mcp'\njwks_url='{0}/jwks'\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\noauth_client_id=\"tým & <app> ' \\\"\"\nuser_requests_per_minute=4\n", issuer.url)
    }).await;
    let token = |subject, path: &str| {
        issuer.token(
            subject,
            json!({"aud":format!("{}{path}", reader.base)}),
            json!({}),
        )
    };
    let paths = ["/mcp", "/mcp/chatgpt"];
    for (path, wrong, tools, args) in [
        (paths[1], paths[0], tools_list(), json!({"id": id})),
        (
            paths[0],
            paths[1],
            fyrr_core::mcp::tools_list(),
            json!({"source_id":"incremental","root_id":"cited"}),
        ),
    ] {
        let rpc = async |token: &str, method: &str, params| {
            reader.rpc_at(path, token, 1, method, params).await
        };
        let challenge = rpc(&token("subject-0", wrong), "tools/list", json!({})).await;
        assert_eq!(challenge.status(), 401, "{path}");
        let metadata = format!("{}/.well-known/oauth-protected-resource{path}", reader.base);
        assert!(
            challenge.headers()["www-authenticate"]
                .to_str()
                .unwrap()
                .contains(&format!("resource_metadata=\"{metadata}\""))
        );
        let info: Value = reader
            .client
            .get(metadata)
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        // Public, so it holds nothing else from the configuration.
        let public = json!({
            "resource": format!("{}{path}", reader.base),
            "authorization_servers": [issuer.url],
            "scopes_supported": ["fyrr:read"],
            "bearer_methods_supported": ["header"],
            "fyrr_oauth_client_id": "tým & <app> ' \"",
        });
        assert_eq!(info, public);
        let owner = token("subject-0", path);
        let listed = rpc(&owner, "tools/list", json!({}))
            .await
            .json::<Value>()
            .await
            .unwrap();
        assert_eq!(listed["result"], tools);
        let fetch = async |subject| {
            let response = rpc(
                &token(subject, path),
                "tools/call",
                json!({"name":"fetch","arguments":args}),
            )
            .await;
            assert_eq!(response.status(), 200);
            response.json::<Value>().await.unwrap()["result"].clone()
        };
        let found = fetch("subject-0").await;
        let denied = fetch("subject-1").await;
        if path == "/mcp" {
            assert_eq!(
                found["structuredContent"]["documents"][0]["records"][0]["text"],
                text
            );
            assert_eq!(denied["structuredContent"]["documents"], json!([]));
        } else {
            assert_eq!(found["structuredContent"]["text"], text);
            assert_eq!(denied["structuredContent"]["code"], "invalid_argument");
        }
    }
    // Two requests per path exhaust one user's allowance across both.
    for path in paths {
        assert_eq!(
            reader
                .rpc_at(path, &token("subject-0", path), 2, "tools/list", json!({}))
                .await
                .status(),
            429
        );
    }
    snapshot.users[1].active = false;
    publish_directory(&commit, &root, &mut snapshot);
    for path in paths {
        assert_eq!(
            reader
                .rpc_at(path, &token("subject-1", path), 3, "tools/list", json!({}))
                .await
                .status(),
            503
        );
    }
    reader.stop().await;

    // A dedicated ChatGPT reader still serves that format on /mcp.
    std::fs::write(
        &worker,
        std::fs::read_to_string(&worker).unwrap().replace_exactly(
            "[reader]",
            "[reader]\nmcp_format = \"chatgpt\"",
            1,
        ),
    )
    .unwrap();
    let metrics = free_address();
    let reader = Reader::start_appended(&worker, &root, |address, base| {
        format!("\n[identity.oidc]\nissuer='{0}'\naudience='fyrr-http-test'\njwks_url='{0}/jwks'\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\nmetrics_listen='{metrics}'\noperator_credential={{env='FYRR_HTTP_OPERATOR'}}\n", issuer.url)
    }).await;
    let owner = issuer.token("subject-0", json!({}), json!({}));
    let other = issuer.token("subject-2", json!({}), json!({}));
    let listed: Value = reader
        .rpc(&owner, 1, "tools/list", json!({}))
        .await
        .json()
        .await
        .unwrap();
    assert_eq!(listed["result"], tools_list());

    let url = "https://docs.example.test/z%C3%A1lohy?%C4%8D%C3%A1st=1";
    let found = reader
        .call(&owner, 2, "search", json!({"query": query}))
        .await;
    assert_eq!(found["isError"], false, "{found}");
    let results = &found["structuredContent"];
    let copy: Value = serde_json::from_str(found["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(copy, *results);
    let results = results["results"].as_array().unwrap();
    let id = results.iter().find(|r| r["url"] == url).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(results.contains(&json!({"id": id, "title": "Příručka záloh", "url": url})));
    // The fixture's other documents have `test://` URIs: nothing to cite.
    assert!(
        results
            .iter()
            .all(|r| r["id"] == id || r.get("url").is_none())
    );

    let fetched = reader.call(&owner, 3, "fetch", json!({"id": id})).await;
    assert_eq!(fetched["isError"], false, "{fetched}");
    let document = &fetched["structuredContent"];
    assert_eq!(
        (
            &document["id"],
            &document["title"],
            &document["text"],
            &document["url"]
        ),
        (
            &json!(id),
            &json!("Příručka záloh"),
            &json!(text),
            &json!(url)
        )
    );
    assert_eq!(document["metadata"]["source_id"], "incremental");
    assert_eq!(document["metadata"]["root_id"], "cited");
    assert_eq!(document["metadata"]["truncated"], false);

    // Size both wire copies with exactly the first character and the shorter
    // `true` flag. The saved ID must work down to this exact budget.
    let mut single = fetched;
    single["structuredContent"]["text"] = json!("Z");
    single["structuredContent"]["metadata"]["truncated"] = json!(true);
    single["content"][0]["text"] = json!(single["structuredContent"].to_string());
    let exact = single.to_string().len();

    let refused = reader.call(&other, 4, "fetch", json!({"id": id})).await;
    assert_eq!(refused["isError"], true, "{refused}");
    assert_eq!(refused["structuredContent"]["code"], "invalid_argument");
    assert_eq!(refused["structuredContent"]["member"], "id");
    let mut tampered = id.clone();
    let last = tampered.pop().unwrap();
    tampered.push(if last == 'a' { 'b' } else { 'a' });
    for (token, id) in [
        (&owner, document_id("incremental", "missing")),
        (&owner, document_id("allowed", "cited")),
        (&owner, tampered),
        (&owner, id.replacen('.', "", 1)),
        (&other, "not an id".to_owned()),
    ] {
        assert_eq!(
            reader.call(token, 5, "fetch", json!({"id": id})).await,
            refused,
            "{id}"
        );
    }
    let scrape = reader
        .client
        .get(format!("http://{metrics}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert!(scrape.lines().any(|line| line == r#"fyrr_reader_tool_calls_total{tool="fetch",outcome="refused"} 6"#), "{scrape}");
    let theirs = reader
        .call(&other, 6, "search", json!({"query": query}))
        .await;
    assert_eq!(theirs["isError"], false, "{theirs}");
    assert!(!theirs.to_string().contains(&id), "{theirs}");

    // Keep the first page for an early hit and both neighbors of a later hit.
    for index in [6, 59] {
        let found = reader
            .call(&owner, 11, "search", json!({"query": lines[index]}))
            .await;
        let hit = found["structuredContent"]["results"]
            .as_array()
            .unwrap()
            .iter()
            .find(|hit| hit["title"] == "minutes")
            .unwrap();
        let fetched = reader
            .call(&owner, 12, "fetch", json!({"id": hit["id"]}))
            .await;
        let page = &fetched["structuredContent"];
        let part = page["text"].as_str().unwrap();
        assert_eq!(page["metadata"]["truncated"], true);
        assert!(
            part.contains(&lines[index - 1..=index + 1].concat()),
            "{part}"
        );
        assert!(lines.windows(32).any(|window| window.concat() == part));
        if index == 6 {
            assert_eq!(part, lines[..32].concat());
        }
    }

    let found = reader
        .call(&owner, 7, "search", json!({"query": needle}))
        .await;
    let hit = found["structuredContent"]["results"]
        .as_array()
        .unwrap()
        .iter()
        .find(|hit| hit["title"] == handbook_path)
        .unwrap();
    let args = json!({"id": hit["id"]});
    let fetched = reader.call(&owner, 8, "fetch", args.clone()).await;
    let document = &fetched["structuredContent"];
    let part = document["text"].as_str().unwrap();
    assert!(part.contains(&end), "missing late match");
    assert!(part.len() <= 64 * 1024 && sections.concat().ends_with(part));
    assert_eq!(document["metadata"]["truncated"], true);
    assert_eq!(document["id"], hit["id"]);

    // The wire budget includes both copies of the text. Context must give
    // way to the matching record, even when it was on the first page.
    let config = std::fs::read_to_string(&worker).unwrap();
    let limited = root.join("limited.toml");
    for max in [16384, 32768, 65536, 100000, 4096, exact, exact - 1] {
        std::fs::write(
            &limited,
            config.replace_exactly(
                "[reader]",
                &format!("[reader]\nmax_response_bytes={max}"),
                1,
            ),
        )
        .unwrap();
        if max == 4096 {
            // The saved signed ID, path and URI no longer fit even without text.
            let log = root.join("oversized.jsonl");
            let capped = Reader::start_appended(&limited, &root, |address, base| {
                format!("\n[identity.oidc]\nissuer='{0}'\naudience='fyrr-http-test'\njwks_url='{0}/jwks'\n[reader.http]\nlisten='{address}'\npublic_url='{base}/mcp'\naudit_log='{1}'\n", issuer.url, log.display())
            }).await;
            let reply = capped.call(&owner, 15, "fetch", args.clone()).await;
            let bytes = reply.to_string().len();
            assert!(bytes <= max, "{bytes} bytes");
            assert_eq!(reply["isError"], true);
            assert_eq!(reply["structuredContent"]["code"], "busy");
            let event: Value =
                wait_until("refused fetch", WATCHDOG, Duration::from_millis(20), || {
                    serde_json::from_slice(&std::fs::read(&log).unwrap_or_default())
                });
            assert_eq!(event["status"], 200);
            assert_eq!(event["result"], "refused");
            assert_eq!(event["hits"], 0);
            assert_eq!(event["documents"], json!([]));
            continue;
        }
        let capped = Reader::start(&limited, &root, &issuer, 1000, 1000).await;
        if max == exact || max == exact - 1 {
            let reply = capped.call(&owner, 16, "fetch", json!({"id": id})).await;
            assert!(reply.to_string().len() <= max);
            if max == exact {
                assert_eq!(reply["structuredContent"]["text"], "Z");
                assert_eq!(reply, single);
            } else {
                assert_eq!(reply["isError"], true);
                assert_eq!(reply["structuredContent"]["code"], "busy");
            }
            continue;
        }
        for (query, expected) in [(needle, &tail), (early_needle, &early)] {
            let found = capped
                .call(&owner, 13, "search", json!({"query": query}))
                .await;
            let result = found["structuredContent"]["results"]
                .as_array()
                .unwrap()
                .iter()
                .find(|hit| hit["title"] == handbook_path)
                .unwrap();
            let reply = capped
                .call(&owner, 14, "fetch", json!({"id": result["id"]}))
                .await;
            assert!(reply.to_string().len() <= max);
            let page = &reply["structuredContent"];
            assert_eq!(page["metadata"]["truncated"], true);
            let kept = page["text"].as_str().unwrap();
            assert!(kept.contains(expected), "match lost at {max} bytes");
            assert!(sections.concat().contains(kept));
        }
    }

    let mut input: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    input["epoch"] = json!(2);
    let edit = input["content"][0]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap();
    edit["revision"] = json!("r2");
    edit["texts"][0] = json!(text);
    super::incremental_source::input(&root, input.clone());
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    super::incremental_source::publish(&commit);
    reader.refresh().await;
    let edited = reader.call(&owner, 9, "fetch", args.clone()).await;
    let current = &edited["structuredContent"];
    assert!(current["text"].as_str().unwrap().starts_with(text));
    assert_eq!(current["metadata"]["truncated"], true);
    assert_eq!(current["metadata"]["document_changed"], true);

    input["epoch"] = json!(3);
    let permissions = input["permissions"][0]
        .as_array_mut()
        .unwrap()
        .last_mut()
        .unwrap();
    permissions["revision"] = json!("p2");
    permissions["readers"] = json!(["usr:u2"]);
    super::incremental_source::input(&root, input);
    worker_sync(&worker, &["incremental", "--kind", "permissions"]);
    super::incremental_source::publish(&commit);
    reader.refresh().await;
    assert_eq!(reader.call(&owner, 10, "fetch", args).await, refused);
}
#[tokio::test]
#[ignore = "real HTTP MCP executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_subject_in_more_groups_than_the_default_token_limit_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, commit, root, mut snapshot) = fixture(&issuer).await;
    for path in [&worker, &commit] {
        let text = std::fs::read_to_string(path).unwrap().replace_exactly(
            "[identity]\n",
            "[identity]\nmax_tokens_per_user = 6000\n",
            1,
        );
        std::fs::write(path, text).unwrap();
    }
    let config = fyrr_core::config::load(&commit).unwrap().config;
    let member = snapshot.users[0].key.clone();
    snapshot.groups.extend((0..5001).map(|i| DirectoryGroup {
        token: principal_hash(&config, "tok", &format!("grp:many-{i}")),
        members: vec![member.clone()],
    }));
    publish_directory(&commit, &root, &mut snapshot);
    let reader = Reader::start(&worker, &root, &issuer, 1000, 1000).await;
    let token = issuer.token("subject-0", json!({}), json!({}));
    let result = reader
        .call(&token, 1, "search", json!({"query":"fixture query"}))
        .await;
    assert_eq!(result["isError"], false, "{result}");
    assert!(
        !result["structuredContent"]["hits"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}
#[tokio::test]
#[ignore = "real HTTP MCP executable, pinned JWKS and local storage; scripts/ci"]
async fn identity_http_authentication_isolation_rate_limits_drain_and_refresh_on_storage() {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (worker, commit, root, mut snapshot) = fixture(&issuer).await;
    std::fs::write(
        &worker,
        std::fs::read_to_string(&worker).unwrap().replace_exactly(
            "[reader]",
            "# fyrr-test-version-check = held\n[reader]",
            1,
        ),
    )
    .unwrap();
    let namespace = fyrr_core::config::load(&worker)
        .unwrap()
        .config
        .namespace
        .name;
    let mut reader = Reader::start(&worker, &root, &issuer, 1000, 1000).await;
    let tokens: Vec<_> = (0..4)
        .map(|i| issuer.token(&format!("subject-{i}"), json!({}), json!({})))
        .collect();
    let challenge = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .send()
        .await
        .unwrap();
    assert_eq!(challenge.status(), 401);
    assert!(challenge.headers().contains_key("www-authenticate"));
    for path in ["/mcp/", "/mcp/extra", "/mcp%2Fextra"] {
        let response=reader.client.post(format!("{}{path}",reader.base)).header("Accept","application/json, text/event-stream").json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"fetch","arguments":{"source_id":"allowed","root_id":"0.txt"}}})).send().await.unwrap();
        assert_eq!(
            response.status(),
            404,
            "only the authenticated exact route may serve MCP"
        );
    }
    let metadata: Value = reader
        .client
        .get(format!(
            "{}/.well-known/oauth-protected-resource",
            reader.base
        ))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(metadata["resource"], format!("{}/mcp", reader.base));
    assert_eq!(metadata.get("fyrr_oauth_client_id"), None);
    let tools = reader
        .rpc(&tokens[0], 1, "tools/list", json!({}))
        .await
        .json::<Value>()
        .await
        .unwrap();
    assert_eq!(tools["result"], fyrr_core::mcp::tools_list());
    for (claims, header) in [
        (json!({"iss":"https://other.invalid"}), json!({})),
        (json!({"aud":"other"}), json!({})),
        (json!({"aud":["other", "account"]}), json!({})),
        (json!({"aud":[]}), json!({})),
        (json!({"scope":"other"}), json!({})),
        (json!({"exp":1}), json!({})),
        (
            json!({"nbf":fyrr_core::clock::now().timestamp()+600}),
            json!({}),
        ),
        (json!({}), json!({"typ":"JWT"})),
        (json!({}), json!({"alg":"HS256"})),
        (json!({}), json!({"alg":"none"})),
        (json!({}), json!({"kid":"x".repeat(129)})),
        (json!({}), json!({"kid":"unknown"})),
        (json!({"sub":""}), json!({})),
        (json!({"exp":null}), json!({})),
        (json!({"exp":"9999999999"}), json!({})),
        (json!({"exp":-1}), json!({})),
        (json!({"nbf":"x"}), json!({})),
    ] {
        let token = issuer.token("subject-0", claims, header);
        assert_eq!(
            reader
                .rpc(&token, 2, "tools/list", json!({}))
                .await
                .status(),
            401
        );
    }
    // RFC 7519 §4.1.3: `aud` is a string or an array that contains the audience.
    for audience in [
        json!("fyrr-http-test"),
        json!(["fyrr-http-test"]),
        json!(["account", "fyrr-http-test"]),
    ] {
        let token = issuer.token("subject-0", json!({ "aud": audience }), json!({}));
        assert_eq!(
            reader
                .rpc(&token, 2, "tools/list", json!({}))
                .await
                .status(),
            200,
            "aud {audience}"
        );
    }
    let mut bad_signature = tokens[0].clone();
    let start = bad_signature.rfind('.').unwrap() + 1;
    bad_signature.replace_range(
        start..start + 1,
        if &bad_signature[start..start + 1] == "A" {
            "B"
        } else {
            "A"
        },
    );
    assert_eq!(
        reader
            .rpc(&bad_signature, 2, "tools/list", json!({}))
            .await
            .status(),
        401
    );
    // An untrusted header URL never overrides the operator-pinned JWKS endpoint.
    let untrusted_url = issuer.token(
        "subject-0",
        json!({}),
        json!({"jku":"http://127.0.0.1:9/evil"}),
    );
    assert_eq!(
        reader
            .rpc(&untrusted_url, 2, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    advance(JWKS_REFRESH_INTERVAL);
    let unknown = issuer.token("subject-0", json!({}), json!({"kid":"unknown"}));
    let before = issuer.requests.load(Ordering::SeqCst);
    let misses = futures::future::join_all(
        (0..10).map(|i| reader.rpc(&unknown, 800 + i, "tools/list", json!({}))),
    )
    .await;
    assert!(misses.iter().all(|r| r.status() == 401));
    assert_eq!(
        issuer.requests.load(Ordering::SeqCst) - before,
        1,
        "single-flight refresh"
    );
    // A slow unknown-kid refresh must not block a still-trusted key. The refresh
    // fails and waits, holding the refresh lock, before it stores its result.
    advance(JWKS_REFRESH_INTERVAL);
    *issuer.state.lock().unwrap() = (503, issuer.jwks.clone());
    let good = issuer.token("subject-0", json!({}), json!({}));
    let before = issuer.requests.load(Ordering::SeqCst);
    let parked = crate::common::park("jwks");
    let refresh = reader.rpc(&unknown, 900, "tools/list", json!({}));
    let current = async {
        parked.reached().await;
        let answer =
            tokio::time::timeout(WATCHDOG, reader.rpc(&good, 901, "tools/list", json!({})));
        assert_eq!(answer.await.expect("blocked by the refresh").status(), 200);
        advance(JWKS_VALIDITY);
        drop(parked);
    };
    let (miss, ()) = tokio::join!(refresh, current);
    // The initiating request outlives the trust validity.
    assert_eq!(miss.status(), 503);
    assert_eq!(issuer.requests.load(Ordering::SeqCst) - before, 1);
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    // Rotation uses only the pinned endpoint, and rejects the retired kid.
    let mut rotated = issuer.jwks.clone();
    rotated["keys"][0]["kid"] = json!("rotated");
    *issuer.state.lock().unwrap() = (200, rotated);
    advance(JWKS_REFRESH_INTERVAL);
    let rotated_token = issuer.token("subject-0", json!({}), json!({"kid":"rotated"}));
    assert_eq!(
        reader
            .rpc(&rotated_token, 2, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    assert_eq!(
        reader
            .rpc(&tokens[0], 2, "tools/list", json!({}))
            .await
            .status(),
        401
    );
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(JWKS_REFRESH_INTERVAL);
    assert_eq!(
        reader
            .rpc(&tokens[0], 2, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    // A call can wait past the default deadline for a rotated key when its
    // own deadline allows it.
    let mut later = issuer.jwks.clone();
    later["keys"][0]["kid"] = json!("later");
    *issuer.state.lock().unwrap() = (200, later);
    advance(JWKS_REFRESH_INTERVAL);
    let late = issuer.token("subject-0", json!({}), json!({"kid":"later"}));
    let parked = crate::common::park("jwks");
    let search = json!({"query":"x","limit":1,"deadline_ms":30000});
    let call = reader.call(&late, 3, "search", search);
    let hold = async {
        parked.reached().await;
        tokio::time::sleep(Duration::from_secs(12)).await;
        drop(parked);
    };
    let (result, ()) = tokio::join!(call, hold);
    assert_eq!(result["isError"], false, "{result}");
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(JWKS_REFRESH_INTERVAL);
    assert_eq!(
        reader
            .rpc(&tokens[0], 2, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    let key = issuer.jwks["keys"][0].clone();
    let mut enc = key.clone();
    enc["use"] = json!("enc");
    let mut alg = key.clone();
    alg["alg"] = json!("RS512");
    let mut sign = key.clone();
    sign["key_ops"] = json!(["sign"]);
    let mut short = key.clone();
    short["n"] = json!("AA");
    let mut bad_id = key.clone();
    bad_id["kid"] = json!("not a token id");
    let mut small = key.clone();
    // Same encoded length as a 2048-bit modulus, one significant bit short.
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    small["n"] = json!(URL_SAFE_NO_PAD.encode([0x7f; 256]));
    let mut malformed = key.clone();
    malformed["n"] = json!("!".repeat(342));
    // The fixture's 2048-bit modulus is odd and uses its top bit: each key
    // below breaks one rule only, within the encoded length.
    let modulus = URL_SAFE_NO_PAD.decode(key["n"].as_str().unwrap()).unwrap();
    let mut padded = key.clone();
    padded["n"] = json!(URL_SAFE_NO_PAD.encode([&[0][..], &modulus].concat()));
    let mut even = key.clone();
    let mut even_modulus = modulus.clone();
    *even_modulus.last_mut().unwrap() &= 0xfe;
    even["n"] = json!(URL_SAFE_NO_PAD.encode(even_modulus));
    // An unknown id refreshes the fresh keys. A set that also holds an
    // unusable key replaces them: its usable key verifies, and a key it no
    // longer holds does not. An empty set is a failed fetch: the previous
    // set stays.
    let mut mixed = key.clone();
    mixed["kid"] = json!("mixed");
    let mixed_token = issuer.token("subject-0", json!({}), json!({"kid":"mixed"}));
    let fetches = || issuer.requests.load(Ordering::SeqCst);
    for (keys, refreshing, then) in [
        (
            json!([bad_id.clone(), mixed]),
            (&mixed_token, 200),
            (&tokens[0], 401),
        ),
        (json!([]), (&rotated_token, 401), (&mixed_token, 200)),
    ] {
        *issuer.state.lock().unwrap() = (200, json!({"keys":keys}));
        advance(JWKS_REFRESH_INTERVAL);
        let before = fetches();
        for (token, status) in [refreshing, then] {
            assert_eq!(
                reader.rpc(token, 2, "tools/list", json!({})).await.status(),
                status
            );
        }
        assert_eq!(fetches() - before, 1);
    }
    // A failed fetch keeps the original expiry, and a probe of fresh keys
    // fetches nothing. Set A is fetched at 0 s; the issuer answers an empty
    // set at 290 s, A again at the probe at 296 s, then B. At 302 s A has
    // expired, and the fetch of B refuses a token for A.
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(JWKS_VALIDITY);
    let a = reader.rpc(&tokens[0], 2, "tools/list", json!({})).await;
    assert_eq!(a.status(), 200);
    *issuer.state.lock().unwrap() = (200, json!({"keys":[]}));
    advance(Duration::from_secs(290));
    let before = fetches();
    let unknown = reader.rpc(&rotated_token, 2, "tools/list", json!({}));
    assert_eq!(unknown.await.status(), 401);
    assert_eq!(fetches() - before, 1);
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(Duration::from_secs(6));
    let readyz = format!("{}/readyz", reader.base);
    assert_eq!(
        reader.client.get(&readyz).send().await.unwrap().status(),
        200
    );
    assert_eq!(fetches() - before, 1);
    let mut b = issuer.jwks.clone();
    b["keys"][0]["kid"] = json!("rotated");
    *issuer.state.lock().unwrap() = (200, b);
    advance(Duration::from_secs(6));
    let expired = reader.rpc(&tokens[0], 2, "tools/list", json!({}));
    assert_eq!(expired.await.status(), 401);
    // A set with only an unusable key replaces fresh keys at once: the
    // token of the replaced set is refused, not accepted until they expire.
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(JWKS_VALIDITY);
    let a = reader.rpc(&tokens[0], 2, "tools/list", json!({})).await;
    assert_eq!(a.status(), 200);
    *issuer.state.lock().unwrap() = (200, json!({"keys":[bad_id.clone()]}));
    advance(JWKS_REFRESH_INTERVAL);
    let before = fetches();
    for token in [&rotated_token, &tokens[0]] {
        assert_eq!(
            reader.rpc(token, 2, "tools/list", json!({})).await.status(),
            503
        );
    }
    assert_eq!(fetches() - before, 1);
    // A set without a key that can verify a token, whether the fetch refuses
    // it or it holds only unusable keys, admits nobody: 503, and the reader
    // is not ready.
    for (jwks, expected) in [
        (json!({"keys":[]}), 503),
        (json!({"keys":[key.clone(), key]}), 503),
        (json!({"keys":[enc]}), 503),
        (json!({"keys":[alg]}), 503),
        (json!({"keys":[sign]}), 503),
        (json!({"keys":[short]}), 503),
        (json!({"keys":[bad_id]}), 503),
        (json!({"keys":[small]}), 503),
        (json!({"keys":[malformed]}), 503),
        (json!({"keys":[padded]}), 503),
        (json!({"keys":[even]}), 503),
        (json!({"keys":[],"padding":"x".repeat(256*1024)}), 503),
    ] {
        *issuer.state.lock().unwrap() = (200, jwks);
        advance(JWKS_VALIDITY);
        let probe = reader.client.get(&readyz).send().await.unwrap();
        assert_eq!(probe.status(), 503);
        assert_eq!(
            reader
                .rpc(&tokens[0], 2, "tools/list", json!({}))
                .await
                .status(),
            expected
        );
    }
    *issuer.state.lock().unwrap() = (302, issuer.jwks.clone());
    advance(JWKS_VALIDITY);
    let before = issuer.requests.load(Ordering::SeqCst);
    assert_eq!(
        reader
            .rpc(&tokens[0], 2, "tools/list", json!({}))
            .await
            .status(),
        503
    );
    assert_eq!(
        issuer.requests.load(Ordering::SeqCst) - before,
        1,
        "no JWKS redirects"
    );
    *issuer.state.lock().unwrap() = (408, issuer.jwks.clone());
    advance(JWKS_REFRESH_INTERVAL);
    let started = std::time::Instant::now();
    assert_eq!(
        reader
            .rpc(&tokens[0], 2, "tools/list", json!({}))
            .await
            .status(),
        503
    );
    // The reader gives up on the issuer after 3 s; the issuer answers after 20 s.
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "bounded JWKS timeout"
    );
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(JWKS_REFRESH_INTERVAL);
    let unmapped = issuer.token("unmapped", json!({}), json!({}));
    assert_eq!(
        reader
            .rpc(&unmapped, 3, "tools/list", json!({}))
            .await
            .status(),
        503
    );
    // Probes may send any Host to /readyz; they get the status code only.
    let probe = reader
        .client
        .get(format!("{}/readyz", reader.base))
        .header("Host", "10.0.0.7:8080")
        .send()
        .await
        .unwrap();
    assert_eq!(probe.status(), 200);
    assert!(
        probe.bytes().await.unwrap().is_empty(),
        "a foreign Host never sees the publication"
    );
    // Every other route keeps Host enforcement, with a distinct code.
    let wrong_host = reader
        .client
        .post(format!("{}/mcp", reader.base))
        .header("Host", "untrusted.invalid")
        .bearer_auth(&tokens[0])
        .header("Accept", "application/json, text/event-stream")
        .json(&json!({"jsonrpc":"2.0","id":1,"method":"tools/list","params":{}}))
        .send()
        .await
        .unwrap();
    assert_eq!(wrong_host.status(), 403);
    assert_eq!(
        wrong_host.json::<Value>().await.unwrap()["error"],
        "host_mismatch"
    );
    for path in ["/admin/refresh", "/.well-known/oauth-protected-resource"] {
        let request = if path.starts_with("/admin") {
            reader.client.post(format!("{}{path}", reader.base))
        } else {
            reader.client.get(format!("{}{path}", reader.base))
        };
        assert_eq!(
            request
                .header("Host", "untrusted.invalid")
                .send()
                .await
                .unwrap()
                .status(),
            403,
            "{path}"
        );
    }
    assert_eq!(
        reader
            .client
            .get(format!("{}/readyz", reader.base))
            .header("Origin", "https://browser.invalid")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    for round in 0..10 {
        let replies = futures::future::join_all(tokens.iter().map(|t| {
            reader.call(
                t,
                100 + round as u64,
                "search",
                json!({"query":"fixture query","sources":["incremental"],"limit":5}),
            )
        }))
        .await;
        for (i, result) in replies.iter().enumerate() {
            assert_eq!(
                result["isError"], false,
                "bounded error: {}",
                result["structuredContent"]["code"]
            );
            let hits = result["structuredContent"]["hits"].as_array().unwrap();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0]["root_id"], format!("{namespace}-http-{i}"));
        }
    }
    let bad = reader
        .call(&tokens[0], 8, "search", json!({"query":"x","limit":76}))
        .await;
    assert_eq!(bad["structuredContent"]["code"], "invalid_argument");
    let fetched = reader
        .call(
            &tokens[1],
            9,
            "fetch",
            json!({"source_id":"incremental","root_id":format!("{namespace}-http-1")}),
        )
        .await;
    assert_eq!(fetched["isError"], false);
    let record = &fetched["structuredContent"]["documents"][0]["records"][0];
    let window = reader.call(&tokens[1], 10, "fetch", json!({"source_id":"incremental","root_id":format!("{namespace}-http-1"),"window":{"record_id":record["record_id"],"revision":record["revision"],"start":0,"end":7}})).await;
    assert_eq!(
        window["structuredContent"]["documents"][0]["records"][0]["text"],
        "fixture"
    );
    let changed = reader.call(&tokens[1], 11, "fetch", json!({"source_id":"incremental","root_id":format!("{namespace}-http-1"),"window":{"record_id":record["record_id"],"revision":"stale","start":0,"end":7}})).await;
    assert_eq!(changed["structuredContent"]["document_changed"], true);
    let cursor = reader
        .call(&tokens[1], 12, "fetch", json!({"cursor":"untrusted"}))
        .await;
    assert_eq!(cursor["structuredContent"]["code"], "stale_cursor");
    let filters = reader.call(&tokens[1], 13, "list_filters", json!({})).await;
    assert_eq!(filters["isError"], false);
    assert_eq!(
        filters["structuredContent"]["source_types"]["values"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    // The Content-Length guard rejects before consuming a body. Uploading a
    // megabyte concurrently races that early response and can give the client
    // BrokenPipe instead of the 413. Headers alone exercise the same guard.
    {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let host = reader.base.strip_prefix("http://").unwrap();
        let mut stream = tokio::net::TcpStream::connect(host).await.unwrap();
        stream.write_all(format!("POST /mcp HTTP/1.1\r\nHost: {host}\r\nAuthorization: Bearer {}\r\nContent-Type: application/json\r\nAccept: application/json, text/event-stream\r\nContent-Length: 1048577\r\nConnection: close\r\n\r\n",tokens[1]).as_bytes()).await.unwrap();
        let mut status = String::new();
        tokio::time::timeout(
            Duration::from_secs(15),
            tokio::io::BufReader::new(stream).read_line(&mut status),
        )
        .await
        .unwrap()
        .unwrap();
        assert!(
            status.starts_with("HTTP/1.1 413 "),
            "oversized headers must be rejected without a body"
        );
    }
    assert_eq!(
        reader
            .client
            .post(format!("{}/admin/refresh", reader.base))
            .bearer_auth(&tokens[0])
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    let refresh = reader
        .client
        .post(format!("{}/admin/refresh", reader.base))
        .bearer_auth("owned-http-operator-canary")
        .send()
        .await
        .unwrap();
    assert_eq!(refresh.status(), 200);
    let publication: Value = refresh.json().await.unwrap();
    let early = reader
        .client
        .post(format!("{}/admin/refresh", reader.base))
        .bearer_auth("owned-http-operator-canary")
        .send()
        .await
        .unwrap();
    assert_eq!(early.status(), 429);
    assert_eq!(early.headers()["retry-after"], "5");
    tokio::time::sleep(Duration::from_secs(5)).await;
    let repeated: Value = reader
        .client
        .post(format!("{}/admin/refresh", reader.base))
        .bearer_auth("owned-http-operator-canary")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(repeated, publication);
    // A normal content update stays pinned in off mode until operator refresh.
    let mut input: Value =
        serde_json::from_slice(&std::fs::read(root.join("input.json")).unwrap()).unwrap();
    input["epoch"] = json!(2);
    input["content"][0][3]["revision"] = json!("r2");
    std::fs::write(root.join("input.json"), serde_json::to_vec(&input).unwrap()).unwrap();
    worker_sync(&worker, &["incremental", "--kind", "content"]);
    let updated = super::incremental_source::publish(&commit);
    let serving: Value = reader
        .client
        .get(format!("{}/readyz", reader.base))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(serving["publication_id"], publication["publication_id"]);
    tokio::time::sleep(Duration::from_secs(5)).await;
    let refreshed: Value = reader
        .client
        .post(format!("{}/admin/refresh", reader.base))
        .bearer_auth("owned-http-operator-canary")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_ne!(refreshed["publication_id"], publication["publication_id"]);
    assert_eq!(refreshed["publication_id"], updated["publication_id"]);
    // Revocation is published by the real pull and observed by the running process.
    snapshot.users[0].active = false;
    publish_directory(&commit, &root, &mut snapshot);
    assert_eq!(
        reader
            .rpc(&tokens[0], 9, "tools/list", json!({}))
            .await
            .status(),
        503
    );
    assert_eq!(
        reader
            .call(
                &tokens[1],
                10,
                "fetch",
                json!({"source_id":"incremental","root_id":format!("{namespace}-http-0")})
            )
            .await["structuredContent"]["documents"],
        json!([])
    );
    // A trust outage after the key lifetime refuses old keys.
    *issuer.state.lock().unwrap() = (503, json!({}));
    advance(JWKS_VALIDITY);
    assert_eq!(
        reader
            .rpc(&tokens[1], 11, "tools/list", json!({}))
            .await
            .status(),
        503
    );
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    advance(JWKS_REFRESH_INTERVAL);
    assert_eq!(
        reader
            .rpc(&tokens[1], 12, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    assert!(issuer.requests.load(Ordering::SeqCst) > 1);
    // A rotation while the old keys are still fresh must respect the call's
    // short deadline even while the issuer's new keys await publication.
    advance(JWKS_REFRESH_INTERVAL);
    let mut next = issuer.jwks.clone();
    next["keys"][0]["kid"] = json!("next");
    *issuer.state.lock().unwrap() = (200, next);
    let next = issuer.token("subject-0", json!({}), json!({"kid":"next"}));
    let parked = crate::common::park("jwks");
    let short = reader.rpc(
        &next,
        13,
        "tools/call",
        json!({"name":"search","arguments":{"query":"fixture query","deadline_ms":100}}),
    );
    let (answer, ()) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(short, parked.reached())
    })
    .await
    .expect("the deadline must expire while the refresh is parked");
    assert_eq!(answer.status(), 408);
    drop(parked);
    *issuer.state.lock().unwrap() = (200, issuer.jwks.clone());
    reader.stop().await;
    let logs = std::fs::read_to_string(&reader.stderr).unwrap();
    assert!(
        logs.contains("http refused code=host_mismatch"),
        "refused Host names are logged with their own code"
    );
    assert!(!logs.contains("untrusted.invalid"));
    for marker in tokens.iter().map(String::as_str).chain([
        "subject-0",
        "http-0@example.test",
        "owned-http-operator-canary",
    ]) {
        assert!(!logs.contains(marker));
    }
    let mut user_limited = Reader::start(&worker, &root, &issuer, 2, 1000).await;
    for id in 0..2 {
        assert_eq!(
            user_limited
                .rpc(&tokens[1], id, "tools/list", json!({}))
                .await
                .status(),
            200
        );
    }
    assert_eq!(
        user_limited
            .rpc(&tokens[1], 3, "tools/list", json!({}))
            .await
            .status(),
        429
    );
    user_limited.stop().await;
    let mut group_limited = Reader::start(&worker, &root, &issuer, 1000, 2).await;
    assert_eq!(
        group_limited
            .rpc(&tokens[1], 1, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    assert_eq!(
        group_limited
            .rpc(&tokens[2], 2, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    assert_eq!(
        group_limited
            .rpc(&tokens[3], 3, "tools/list", json!({}))
            .await
            .status(),
        429
    );
    group_limited.stop().await;
    // Without an operator credential the refresh route does not exist.
    let mut keycloak =
        Reader::start_configured(&worker, &root, &issuer, 1000, 1000, true, false).await;
    assert_eq!(
        keycloak
            .client
            .post(format!("{}/admin/refresh", keycloak.base))
            .bearer_auth("owned-http-operator-canary")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    let access = issuer.token("subject-1", json!({"typ":"Bearer"}), json!({"typ":"JWT"}));
    assert_eq!(
        keycloak
            .rpc(&access, 1, "tools/list", json!({}))
            .await
            .status(),
        200
    );
    for claims in [json!({"typ":"ID"}), json!({"typ":null})] {
        let id_token = issuer.token("subject-1", claims, json!({"typ":"JWT"}));
        assert_eq!(
            keycloak
                .rpc(&id_token, 2, "tools/list", json!({}))
                .await
                .status(),
            401
        );
    }
    keycloak.stop().await;
    let keycloak_log = std::fs::read_to_string(&keycloak.stderr).unwrap();
    assert!(!keycloak_log.contains(&access) && !keycloak_log.contains("subject-1"));
    // Same principal, group and source tokens with one key differ across namespaces.
    let (other_worker, _, other_root, _) = fixture(&issuer).await;
    let a = fyrr_core::config::load(&worker).unwrap();
    let b = fyrr_core::config::load(&other_worker).unwrap();
    for (kind, value) in [
        ("key", "http-1@example.test"),
        ("tok", "grp:all"),
        ("tok", "incremental:usr:u1"),
    ] {
        assert_ne!(
            principal_hash(&a.config, kind, value),
            principal_hash(&b.config, kind, value)
        );
    }
    let mut other = Reader::start(&other_worker, &other_root, &issuer, 1000, 1000).await;
    let result = other
        .call(
            &tokens[1],
            1,
            "search",
            json!({"query":"fixture query","sources":["incremental"]}),
        )
        .await;
    assert_eq!(
        result["structuredContent"]["hits"][0]["root_id"],
        format!("{}-http-1", b.config.namespace.name)
    );
    other.stop().await;
}

/// A failed scheduler of the configured namespace refuses readiness and ends
/// the HTTP reader's serving loop with an error, which `fyrr reader serve`
/// turns into a nonzero exit code, so that its supervisor restarts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage, native request failure and HTTP readiness"]
async fn tools_failed_scheduler_refuses_readiness_on_storage() {
    scheduler_test("http::scheduler_tests::readiness_refuses_failed_scheduler_on_storage").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage and a first admission held past the deadline"]
async fn tools_first_admission_past_the_deadline_answers_deadline_exceeded_on_storage() {
    scheduler_test(
        "http::scheduler_tests::a_first_admission_past_the_deadline_answers_deadline_exceeded_on_storage",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage and an answer held past the deadline"]
async fn tools_taken_request_is_answered_by_the_scheduler_after_its_deadline_on_storage() {
    scheduler_test(
        "http::scheduler_tests::a_taken_request_is_answered_by_the_scheduler_after_its_deadline_on_storage",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage and an answer held past a queued request's deadline"]
async fn tools_queued_request_is_answered_at_its_deadline_on_storage() {
    scheduler_test("serve::tests::a_queued_request_is_answered_at_its_deadline_on_storage").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage and a finished request held in its task"]
async fn tools_finished_request_holds_its_copy_until_the_scheduler_has_it_on_storage() {
    scheduler_test(
        "serve::tests::a_finished_request_holds_its_copy_until_the_scheduler_has_it_on_storage",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage and a warming held before its reservation"]
async fn tools_warming_copy_counts_until_its_reservation_is_taken_on_storage() {
    scheduler_test("serve::tests::a_warming_copy_counts_until_its_reservation_is_taken_on_storage")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local storage and a namespace whose open has not ended"]
async fn tools_open_under_way_is_not_an_open_namespace_on_storage() {
    scheduler_test("http::scheduler_tests::an_open_under_way_is_not_an_open_namespace_on_storage")
        .await;
}

/// Runs the reader's scheduler test `name` on a published fixture, as an OIDC subject.
async fn scheduler_test(name: &str) {
    let (_, issuer_root) = setup();
    let issuer = Issuer::new(&issuer_root).await;
    let (_, config, _root, _) = fixture(&issuer).await;
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, format!(
        "{text}\n[identity.oidc]\nissuer='{}'\naudience='fyrr-http-test'\njwks_url='{}/jwks'\n[reader.http]\nlisten='127.0.0.1:0'\npublic_url='http://127.0.0.1:1/mcp'\noperator_credential={{env='FYRR_HTTP_OPERATOR'}}\n",
        issuer.url, issuer.url,
    )).unwrap();
    let loaded = fyrr_core::config::load(&config).unwrap();
    let subject =
        fyrr_writer::directory::subject_key(&loaded.config, &issuer.url, "subject-0").unwrap();
    let output = Command::new(std::env::var_os("FYRR_ROUTING_TEST_BINARY").unwrap())
        .args([name, "--exact", "--ignored", "--nocapture"])
        .env("FYRR_TEST_EMBED_CONFIG", &config)
        .env("FYRR_TEST_SCHEDULER_SUBJECT", subject)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed; 0 failed"));
}
