//! The answer of a write whose publication was lost, killed or failed
//! anywhere: what the publication holds, once.
use super::*;

pub(super) async fn write_key(writer: &Writer) -> Value {
    write_key_for(writer, "dense-fixture").await
}

pub(super) async fn write_key_for(writer: &Writer, namespace: &str) -> Value {
    let response = writer
        .client
        .post(format!(
            "{}/v1/namespaces/{namespace}/write-key",
            writer.base
        ))
        .bearer_auth(secret(ADMIN_KEY))
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), 200);
    response.json::<Value>().await.unwrap()["idempotency_key"].take()
}

/// A lost answer is recovered from the original publication. Deleting the
/// namespace destroys that evidence, even if a new head exists at the same path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_answers_from_a_publication_whose_answer_was_lost_on_storage() {
    for change in [Namespace::Kept, Namespace::Deleted, Namespace::Recreated] {
        lost_patch(change).await;
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Namespace {
    Kept,
    Deleted,
    Recreated,
}

async fn lost_patch(change: Namespace) {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // Maintenance would publish too. Deletion waits for the lease to drain.
    let text = std::fs::read_to_string(&config).unwrap();
    let serve = "[writer.serve]\nmaintenance=false\n# fyrr-test-lease-ttl = 3s\n";
    std::fs::write(&config, text + serve).unwrap();
    let (gate, hook) = RequestGate::rejecting(|request, body, after| {
        after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|head| head["content"]["sequence"] == 2)
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let first = json!({"settings": {"attributes": {"owner": "string"}},
        "upserts": [{"id": "d", "text": "d", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let patch = json!({"patches": [{"id": "d", "owner": "ann"}],
        "conditions": {"d": {"field": "owner", "op": "eq", "value": null}}});
    let (answer, ()) = tokio::join!(writer.post(ADMIN_KEY, "dense-fixture", &patch), async {
        gate.entered_async().await;
        if change != Namespace::Kept {
            assert_eq!(super::hosts::publication(&config).await.1.sequence, 2);
            fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
            let delete = [
                "writer",
                "namespace",
                "delete",
                "--delete-data",
                "dense-fixture",
            ];
            success(&config, &delete);
            if change == Namespace::Recreated {
                success(&config, &["writer", "namespace", "create"]);
            }
        }
        gate.release();
    });
    if change == Namespace::Kept {
        assert_eq!(
            answer,
            (
                200,
                json!({"upserted": 0, "deleted": 0, "patched": 1, "skipped": 0})
            )
        );
        assert_eq!(super::hosts::publication(&config).await.1.sequence, 2);
    } else {
        assert_eq!(
            answer,
            (503, json!({"error": "outcome_unknown"})),
            "{change:?}"
        );
        let loaded = fyrr_core::config::load(&config).unwrap();
        let head = fyrr_storage::optional_head(&loaded.config).await.unwrap();
        assert_eq!(head.is_some(), change == Namespace::Recreated);
        assert!(head.is_none_or(|head| head.content.is_none()));
    }
    drop(writer);
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(log.contains("code=head_cas_failed"), "{log}");
    if change == Namespace::Kept {
        assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// Each write keeps its own condition and filter counts, also when another
/// process overwrites its document before the request is answered, and when the
/// answer of the head is lost meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_counts_what_its_own_publication_applied_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let _spill = crate::common::park("api-memory");
    for lost in [false, true] {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        // Maintenance would publish too.
        let text = std::fs::read_to_string(&config).unwrap();
        std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
        let held = |request: &str, body: &[u8], after: bool| {
            after
                && request.starts_with("PUT ")
                && request.contains("/head.json")
                && serde_json::from_slice::<Value>(body)
                    .is_ok_and(|head| head["content"]["sequence"] == 2)
        };
        let (gate, hook) = match lost {
            true => RequestGate::rejecting(held),
            false => RequestGate::new(held),
        };
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
        let gate = gate; // Released before the proxy is joined.
        let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let row = |id: &str, owner: Value| json!({"id": id, "text": id, "vector": vector(0, 1024), "owner": owner});
        let first = json!({"settings": {"attributes": {"owner": "string"}},
            "upserts": [row("a", Value::Null), row("b", Value::Null), row("c", json!("cy"))]});
        assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
        let free = json!({"field": "owner", "op": "eq", "value": null});
        // The second filter sees d from the first request in the same publication.
        let lease = held_lease(&config).await;
        let before = objects(&config, "dataset.lance/data").len();
        let add = json!({
            "upserts": [row("d", json!("new"))],
            "patch_where": {"filter": {"field": "owner", "op": "eq", "value": "cy"},
                "set": {"owner": "dan"}}});
        let claim = json!({
            "delete_where": {"field": "owner", "op": "eq", "value": "new"},
            "patch_where": {"filter": free, "set": {"owner": "eve"}},
            "patches": [{"id": "a", "owner": "ann"}],
            "upserts": [row("b", json!("ann")), row("c", json!("ann"))],
            "deletes": ["gone"],
            "conditions": {"a": free, "b": free, "c": free, "gone": free}});
        let (added, answer, ()) = tokio::join!(
            writer.post(ADMIN_KEY, "dense-fixture", &add),
            async {
                staged(&config, before, 1).await;
                writer.post(ADMIN_KEY, "dense-fixture", &claim).await
            },
            async {
                enqueued(&writer, &config, before, 2).await;
                lease.release().await.unwrap();
                gate.entered_async().await;
                // The lease of the writer runs out.
                fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
                let other = another(&config, &root, address, "other").await;
                let over = json!({"upserts": [row("a", json!("bob")), row("d", json!("bob"))], "deletes": ["b"]});
                assert_eq!(other.post(WRITE_KEY, "dense-fixture", &over).await.0, 200);
                drop(other);
                gate.release();
            }
        );
        assert_eq!(
            added,
            (
                200,
                json!({"upserted": 1, "deleted": 0, "patch_where_matched": 1})
            )
        );
        assert_eq!(
            answer,
            (
                200,
                json!({"upserted": 1, "deleted": 0, "patched": 1, "skipped": 2,
                    "delete_where_matched": 1, "patch_where_matched": 2})
            ),
            "lost: {lost}"
        );
        let (_, manifest) = super::hosts::publication(&config).await;
        assert_eq!(manifest.sequence, 3, "lost: {lost}");
        assert_eq!(
            stored(&config, "root_id IN ('a', 'd') AND owner = 'bob'")
                .await
                .num_rows(),
            2
        );
        assert_eq!(
            stored(&config, "root_id = 'c' AND owner = 'dan'")
                .await
                .num_rows(),
            1
        );
        assert_eq!(stored(&config, "root_id = 'b'").await.num_rows(), 0);
        drop(writer);
        std::fs::remove_dir_all(root).unwrap();
    }
}

fn recovery_answer(reply: &(u16, Value)) -> &'static str {
    match (reply.0, reply.1["error"].as_str()) {
        (200, None) => "ok",
        (503, Some("outcome_unknown")) => "unknown",
        (409, Some("rejected")) => "rejected",
        (409, Some("idempotency_key_invalid")) => "expired",
        _ => "unexpected",
    }
}

/// A batch of skipped writes publishes receipts without a new manifest.
/// A surviving receipt says nothing about an unkeyed or evicted neighbour.
async fn lost_receipts(mixed: bool) {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let _spill = crate::common::park("api-memory");
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let (gate, hook) = RequestGate::rejecting(|request, body, after| {
        after
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|head| head["writes"]["generation"].as_u64().unwrap_or(0) > 0)
    });
    let (proxy, _guard) = proxy_at_boundary(
        "local-storage".into(),
        Arc::new(AtomicBool::new(false)),
        hook,
    );
    let gate = gate;
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let ns = "dense-fixture";
    let row = |id: &str| json!({"id":id,"text":id,"vector":vector(0,1024)});
    let seed = json!({"upserts":[row("a"),row("b")]});
    assert_eq!(writer.post(WRITE_KEY, ns, &seed).await.0, 200);
    let skipped = |id: &str| {
        json!({"upserts":[row(id)],
            "conditions":{(id):{"field":"root_id","op":"eq","value":"missing"}}})
    };
    let mut a = skipped("a");
    let mut b = skipped("b");
    a["idempotency_key"] = write_key(&writer).await;
    if !mixed {
        b["idempotency_key"] = write_key(&writer).await;
    }
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data").len();
    let mut trace = Vec::new();
    let observe = async || {
        let (head, manifest) = super::hosts::publication(&config).await;
        assert_eq!(manifest.sequence, 1);
        let window = head.writes.unwrap();
        let retained = |request: &Value| {
            request["idempotency_key"].as_str().is_some_and(|key| {
                let hash = fyrr_core::limits::digest(key.as_bytes());
                window.receipts.iter().any(|r| r.key == hash)
            })
        };
        json!({"generation":window.generation,"a":retained(&a),"b":retained(&b)})
    };
    let (one, two, ()) = tokio::join!(
        writer.post(ADMIN_KEY, ns, &a),
        async {
            staged(&config, before, 1).await;
            writer.post(ADMIN_KEY, ns, &b).await
        },
        async {
            enqueued(&writer, &config, before, 2).await;
            lease.release().await.unwrap();
            gate.entered_async().await;
            let mut initial = observe().await;
            initial["mixed"] = json!(mixed);
            trace.push(json!({"state":initial}));
            if !mixed {
                // Fill the window up to the exact point where only B survives.
                fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
                let other = another(&config, &root, address, "other").await;
                for _ in 1..fyrr_core::publication::WRITE_WINDOW {
                    let miss = json!({"idempotency_key":write_key(&other).await,
                            "delete_where":{"field":"root_id","op":"eq","value":"missing"}});
                    assert_eq!(other.post(ADMIN_KEY, ns, &miss).await.0, 200);
                }
                trace.push(json!({"action":"EvictFirst","state":observe().await}));
            }
            gate.release();
        }
    );
    let ok = (200, json!({"upserted":0,"deleted":0,"skipped":1}));
    let unknown = (503, json!({"error":"outcome_unknown"}));
    trace.push(json!({"action":"Resolve","state":{
            "one":recovery_answer(&one),"two":recovery_answer(&two)}}));
    assert_eq!(
        (&one, &two),
        if mixed {
            (&ok, &unknown)
        } else {
            (&unknown, &ok)
        }
    );
    let before_retry = observe().await;
    drop(writer);
    let restarted = another(&config, &root, address, "retry").await;
    let retry = restarted.post(ADMIN_KEY, ns, &a).await;
    let invalid = (409, json!({"error":"idempotency_key_invalid"}));
    assert_eq!(retry, if mixed { ok } else { invalid });
    let mut state = observe().await;
    assert_eq!(state, before_retry, "a retry must not consume another slot");
    state["retry"] = json!(recovery_answer(&retry));
    trace.push(json!({"action":"Retry","state":state}));
    record_trace(
        if mixed {
            "BatchRecovery.mixed"
        } else {
            "BatchRecovery.evicted"
        },
        json!(trace),
    );
}

/// What happens between the head whose answer is lost and the next try.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Meanwhile {
    Nothing,
    /// Another process publishes.
    Publication,
    /// Another process publishes, and maintenance cuts the history before that.
    Cut {
        keyed: bool,
    },
}

/// Two writes share a publication that refuses the second, whose rows are gone
/// meanwhile, and its head's answer is lost, the head written or not.
async fn lost_head(written: bool, meanwhile: Meanwhile) {
    let _spill = crate::common::park("api-memory");
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    let (gate, hook) = RequestGate::rejecting(move |request, body, after| {
        after == written
            && request.starts_with("PUT ")
            && request.contains("/head.json")
            && serde_json::from_slice::<Value>(body)
                .is_ok_and(|head| head["content"]["sequence"] == 2)
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let gate = gate; // Released before the proxy is joined.
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = writer.post(WRITE_KEY, "dense-fixture", &row("first")).await;
    assert_eq!(first.0, 200);
    let before = objects(&config, "dataset.lance/data");
    let lease = held_lease(&config).await;
    let (mut taken, refused) = (row("taken"), row("refused"));
    let keyed = matches!(meanwhile, Meanwhile::Cut { keyed: true });
    if keyed {
        taken["idempotency_key"] = write_key(&writer).await;
    }
    let receipt = |head: &ServingHead| {
        taken["idempotency_key"].as_str().is_some_and(|key| {
            let hash = fyrr_core::limits::digest(key.as_bytes());
            head.writes
                .as_ref()
                .is_some_and(|w| w.receipts.iter().any(|r| r.key == hash))
        })
    };
    let mut trace = Vec::new();
    let between = async {
        staged(&config, before.len(), 1).await;
        let rows = objects(&config, "dataset.lance/data");
        enqueued(&writer, &config, before.len(), 2).await;
        let both = objects(&config, "dataset.lance/data");
        let gone = both.difference(&rows).next().unwrap();
        let file = storage(&config).join("dataset.lance/data").join(gone);
        std::fs::rename(&file, file.with_extension("gone")).unwrap();
        lease.release().await.unwrap();
        gate.entered_async().await;
        if matches!(meanwhile, Meanwhile::Cut { .. }) {
            let (head, manifest) = super::hosts::publication(&config).await;
            trace.push(
                json!({"state":{"seq":manifest.sequence-1, "landed":manifest.sequence==2,
                "receipt":receipt(&head)}}),
            );
        }
        if meanwhile != Meanwhile::Nothing {
            fyrr_core::clock::advance(Duration::from_secs(120)).unwrap();
            let other = another(&config, &root, address, "other").await;
            let answer = other.post(WRITE_KEY, "dense-fixture", &row("other")).await;
            assert_eq!(answer.0, 200, "{answer:?}");
            drop(other);
        }
        if matches!(meanwhile, Meanwhile::Cut { .. }) {
            use futures::TryStreamExt;
            let (_, manifest) = super::hosts::publication(&config).await;
            trace.push(json!({"action":"OtherWriter","state":{"seq":manifest.sequence-1}}));
            fyrr_core::clock::advance(Duration::from_secs(25 * 3600)).unwrap();
            for _ in 0..2 {
                run_when_free(&config, &["writer", "maintain"]).await;
            }
            let loaded = fyrr_core::config::load(&config).unwrap();
            let (store, ns) = fyrr_storage::namespace_store(&loaded.config).unwrap();
            let head = fyrr_storage::optional_head(&loaded.config)
                .await
                .unwrap()
                .unwrap();
            let chain = fyrr_storage::manifest_chain(
                store,
                ns,
                Some(head.content.as_ref().unwrap().manifest.clone()),
            )
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
            let retained = chain.iter().any(|m| m.sequence == 2);
            trace.push(json!({"action":"Trim","state":{
                "first":if retained {"ours"} else {"gap"},
                "receipt":receipt(&head)}}));
        }
        std::fs::rename(file.with_extension("gone"), &file).unwrap();
        gate.release();
    };
    let second = async {
        staged(&config, before.len(), 1).await;
        writer.post(WRITE_KEY, "dense-fixture", &refused).await
    };
    let (one, two, ()) = tokio::join!(
        writer.post(
            if keyed { ADMIN_KEY } else { WRITE_KEY },
            "dense-fixture",
            &taken
        ),
        second,
        between
    );
    if matches!(meanwhile, Meanwhile::Cut { .. }) {
        trace.push(json!({"action":"Resolve","state":{
            "answer":recovery_answer(&one),"companion":recovery_answer(&two)}}));
        record_trace(
            if keyed {
                "Recovery.keyed"
            } else {
                "Recovery.unkeyed"
            },
            json!(trace),
        );
    }
    let case = format!("written: {written}, {meanwhile:?}");
    let ok = (200, json!({"upserted": 1, "deleted": 0}));
    let unknown = (503, json!({"error": "outcome_unknown"}));
    let expected = match (written, meanwhile) {
        (true, Meanwhile::Cut { keyed: true }) => (ok, unknown),
        (true, Meanwhile::Cut { keyed: false }) => (unknown.clone(), unknown),
        (true, _) => (ok, (409, json!({"error": "rejected"}))),
        // Neither was published: both are judged again, with the rows back.
        (false, _) => (ok.clone(), ok),
    };
    assert_eq!((one, two), expected, "{case}");
    let count = async |id: &str| {
        stored(&config, &format!("root_id = '{id}'"))
            .await
            .num_rows()
    };
    assert_eq!(count("taken").await, 1, "{case}");
    assert_eq!(count("refused").await, usize::from(!written), "{case}");
    let other = usize::from(meanwhile != Meanwhile::Nothing);
    assert_eq!(count("other").await, other, "{case}");
    drop(writer);
    let manifest = super::hosts::publication(&config).await.1;
    if !matches!(meanwhile, Meanwhile::Cut { .. }) {
        assert_eq!(manifest.sequence, 2 + other as u64, "{case}");
    }
    assert_eq!(manifest.envelope_ids, [""; 0]);
    assert!(objects(&config, "rejections").is_empty());
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(log.contains("code=head_cas_failed"), "{log}");
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A publication whose head is served although its answer was lost is found by the
/// next try, and each write of it gets the answer it had there, once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_lost_answer_is_what_the_publication_holds_on_storage() {
    lost_head(true, Meanwhile::Nothing).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_lost_answer_is_found_behind_another_publication_on_storage() {
    lost_head(true, Meanwhile::Publication).await;
}

/// Only a retained receipt can answer after a history cut. The same
/// applies when the batch changed only the receipt window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_lost_answer_out_of_the_history_is_unknown_on_storage() {
    for keyed in [false, true] {
        lost_head(true, Meanwhile::Cut { keyed }).await;
    }
    for mixed in [true, false] {
        lost_receipts(mixed).await;
    }
}

/// One whose head was never written is published by the next try, also after another
/// publication took its sequence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_head_that_was_not_written_is_published_again_on_storage() {
    lost_head(false, Meanwhile::Nothing).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_head_whose_sequence_another_took_is_published_again_on_storage() {
    lost_head(false, Meanwhile::Publication).await;
}

/// Storage fails one write of a request, before it or after it, whichever: the one
/// answer is what storage holds, and the rows are there once.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real HTTP, CLI and local storage; scripts/ci"]
async fn identity_write_api_a_write_that_fails_anywhere_is_answered_once_on_storage() {
    use super::boundary::{BoundaryHook, proxied, proxy_at_boundary};
    use std::sync::{Arc, Mutex, atomic::AtomicBool};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text + "[writer.serve]\nmaintenance=false\n").unwrap();
    // The writes to pass, and whether the next one fails before it or after it.
    let fault = Arc::new(Mutex::new(None::<(usize, bool)>));
    let armed = fault.clone();
    let lost = Mutex::new(None::<String>);
    let hook: BoundaryHook = Arc::new(move |request: &str, _: &[u8], after: bool| {
        if !request.starts_with("PUT ") {
            return false;
        }
        let mut lost = lost.lock().unwrap();
        if after {
            return lost.take_if(|at| at == request).is_some();
        }
        let mut armed = armed.lock().unwrap();
        match *armed {
            Some((0, false)) => {
                *armed = None;
                true
            }
            Some((0, true)) => {
                *armed = None;
                *lost = Some(request.to_owned());
                false
            }
            Some((n, after)) => {
                *armed = Some((n - 1, after));
                false
            }
            None => false,
        }
    });
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    let (proxy, _guard) = proxy_at_boundary(endpoint, Arc::new(AtomicBool::new(false)), hook);
    let writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    let first = writer.post(WRITE_KEY, "dense-fixture", &row("first")).await;
    assert_eq!(first.0, 200);
    let mut published = 0;
    for after in [false, true] {
        for writes in 0.. {
            let id = format!("{after}-{writes}");
            *fault.lock().unwrap() = Some((writes, after));
            let answer = writer.post(WRITE_KEY, "dense-fixture", &row(&id)).await;
            let failed = fault.lock().unwrap().take().is_none();
            let rows = stored(&config, &format!("root_id = '{id}'"))
                .await
                .num_rows();
            match answer.0 {
                200 => assert_eq!(rows, 1, "{id}"),
                503 => assert!(failed && rows <= 1, "{id}: {answer:?}, {rows} rows"),
                _ => panic!("{id}: {answer:?}"),
            }
            published += usize::from(answer.0 == 200);
            if !failed {
                assert!(writes > 4, "{writes} writes");
                break;
            }
        }
    }
    assert!(published > 4, "{published} of them published");
    drop(writer);
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A writer killed while it publishes a request, at the boundaries of
/// `coordination_crash_boundaries_on_storage`, sends no answer, and the
/// namespace serves the old head, or the whole request once the head was
/// written. The repeat is answered 200 and leaves the documents of the request,
/// once each.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_killed_while_it_publishes_converges_when_repeated_on_storage() {
    use super::boundary::{RequestGate, proxied, proxy_at_boundary};
    use std::sync::{Arc, atomic::AtomicBool, atomic::Ordering};
    let cases = [
        ("lance-not-sent", "/_versions/", false, false),
        ("lance-applied-without-response", "/_versions/", true, false),
        ("manifest-not-sent", "/publications/", false, false),
        ("head-not-sent", "/head.json", false, false),
        // The head of the attribute that the request adds, before its rows.
        ("policy-head-not-sent", "/head.json", false, false),
        ("head-response-lost", "/head.json", true, true),
        ("keyed-before", "/head.json", false, false),
        ("keyed-after", "/head.json", true, true),
    ];
    for (name, boundary, after, published) in cases {
        let (config, root) = setup_sized(Backend::Local, 0);
        let address = free_address();
        configure(&config, &address, "open = true");
        // Maintenance would publish too.
        let text = std::fs::read_to_string(&config).unwrap();
        let mut service = text.replace("[writer]", "[writer]\ndelete_version_retention='7d'")
            + "[writer.serve]\nmaintenance=false\n";
        if name == "keyed-after" {
            // Deleting the namespace waits for two lease periods.
            service.push_str("# fyrr-test-lease-ttl = 3s\n");
        }
        std::fs::write(&config, service).unwrap();
        embed(&root, &["blue shirt", "red hat", "green coat"]);
        let namespace = "dense-fixture";
        let attributes = match name {
            "policy-head-not-sent" => json!({"version": "int"}),
            _ => json!({"price": "float", "version": "int"}),
        };
        let writer = Writer::start(&config, &root, address).await;
        let first = json!({"settings": {"attributes": attributes}, "upserts": [
            {"id": "kept", "text": "blue shirt"}, {"id": "gone", "text": "red hat", "version": 1}]});
        assert_eq!(
            writer.post(WRITE_KEY, namespace, &first).await,
            (200, json!({"upserted": 2, "deleted": 0}))
        );
        drop(writer);
        // The served documents: all, those before the request, those after it.
        let served = async || {
            let rows = async |filter| stored(&config, filter).await.num_rows();
            (
                rows("true").await,
                rows("searchable_text IN ('blue shirt', 'red hat')").await,
                rows("root_id IN ('kept', 'new') AND searchable_text = 'green coat'").await,
            )
        };
        let (before, whole) = ((2, 2, 0), (2, 0, 2));
        assert_eq!(served().await, before, "{name}");

        let stop = Arc::new(AtomicBool::new(false));
        let (gate, hook) = RequestGate::rejecting(move |request, body, response| {
            request.starts_with("PUT ")
                && request.contains(boundary)
                && response == after
                && (boundary != "/head.json"
                    || serde_json::from_slice::<Value>(body)
                        .is_ok_and(|head| head["content"]["sequence"] == 2))
        });
        let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
        let (proxy, proxy_guard) = proxy_at_boundary(endpoint, stop.clone(), hook);
        let gate = gate; // Release a blocked request before joining the proxy on unwind.
        let mut writer = Writer::start(&proxied(&config, &proxy), &root, address).await;
        let keyed = name.starts_with("keyed-");
        let mut request = json!({"deletes": ["gone"], "upserts": [
            {"id": "kept", "text": "green coat", "price": 1.5}, {"id": "new", "text": "green coat"}]});
        request["conditions"] = json!({"gone": {"field": "version", "op": "lt", "value": 5}});
        if keyed {
            request["idempotency_key"] = write_key(&writer).await;
            request["delete_where"] = json!({"field": "price", "op": "eq", "value": null});
        }
        let unanswered = tokio::spawn(
            writer
                .documents(namespace)
                .bearer_auth(secret(ADMIN_KEY))
                .json(&request)
                .send(),
        );
        gate.entered();
        stop.store(true, Ordering::SeqCst);
        writer.child.kill().unwrap();
        let answer = unanswered.await.unwrap();
        assert!(answer.is_err(), "{name}: {answer:?}");
        drop(writer);
        gate.release();
        drop(proxy_guard);
        assert_eq!(
            served().await,
            if published { whole } else { before },
            "{name}"
        );

        // The killed writer cannot release its lease: advance past its deadline.
        let (held, _) = super::hosts::publication(&config).await;
        let remaining = held.lease.unwrap().expires_at - fyrr_core::clock::now();
        fyrr_core::clock::advance(
            remaining.to_std().unwrap_or_default() + Duration::from_millis(50),
        )
        .unwrap();
        let check_delete = async |writer: &Writer| {
            let late = json!({"upserts": [{"id": "gone", "text": "red hat", "version": 3}],
                "conditions": {"gone": {"field": "version", "op": "lt", "value": {"row": "version"}}}});
            assert_eq!(
                writer.post(ADMIN_KEY, namespace, &late).await,
                (200, json!({"upserted": 0, "deleted": 0, "skipped": 1})),
                "{name}"
            );
        };
        if keyed {
            let receipt = (
                200,
                json!({"upserted": 2, "deleted": 1, "skipped": 0, "delete_where_matched": 2}),
            );
            if !published {
                // Two processes and two callers in the same process race the retry.
                let writer = Writer::start(&config, &root, address).await;
                let other = another(&config, &root, address, "other").await;
                let (one, two, three) = tokio::join!(
                    writer.post(ADMIN_KEY, namespace, &request),
                    writer.post(ADMIN_KEY, namespace, &request),
                    other.post(ADMIN_KEY, namespace, &request),
                );
                for answer in [one, two, three] {
                    assert_eq!(answer, receipt);
                }
                assert_eq!(super::hosts::publication(&config).await.1.sequence, 2);
            }
            assert_eq!(served().await, whole);
            let writer = Writer::start(&config, &root, address).await;
            check_delete(&writer).await;
            let later = json!({"upserts": [{"id": "later", "text": "red hat"},
                {"id": "kept", "text": "blue shirt"}]});
            assert_eq!(writer.post(WRITE_KEY, namespace, &later).await.0, 200);
            drop(writer);
            let writer = Writer::start(&config, &root, address).await;
            let publication = async || super::hosts::publication(&config).await.1.publication_id;
            let before = publication().await;
            assert_eq!(writer.post(ADMIN_KEY, namespace, &request).await, receipt);
            let mut changed = request.clone();
            changed["deletes"] = json!(["gone", "later"]);
            assert_eq!(
                writer.post(ADMIN_KEY, namespace, &changed).await,
                (409, json!({"error":"idempotency_key_conflict"}))
            );
            assert_eq!(publication().await, before);
            assert_eq!(served().await, (3, 2, 1));
            if !published {
                // Skipping a missing manifest during restore keeps the receipt too.
                drop(writer);
                let head = super::hosts::publication(&config).await.0;
                std::fs::remove_file(storage(&config).join(head.content.unwrap().manifest))
                    .unwrap();
                assert_eq!(
                    success(&config, &["writer", "restore", "--missing-head"])["restored"],
                    true
                );
                let writer = Writer::start(&config, &root, address).await;
                assert_eq!(writer.post(ADMIN_KEY, namespace, &request).await, receipt);
                assert_eq!(served().await, (3, 2, 1));
            } else {
                let key = write_key(&writer).await;
                let fresh = json!({"idempotency_key":key,"deletes":["later"]});
                assert_eq!(writer.freeze(ADMIN_KEY, namespace, true).await.0, 200);
                assert_eq!(writer.post(ADMIN_KEY, namespace, &request).await, receipt);
                assert_eq!(
                    writer.post(ADMIN_KEY, namespace, &fresh).await,
                    (409, json!({"error":"namespace_read_only"}))
                );
                assert_eq!(writer.freeze(ADMIN_KEY, namespace, false).await.0, 200);
                for (caller, body, status) in [
                    (
                        WRITE_KEY,
                        json!({"idempotency_key":key,"deletes":["later"]}),
                        409,
                    ),
                    (
                        ADMIN_KEY,
                        json!({"idempotency_key":null,"deletes":["later"]}),
                        400,
                    ),
                    (ADMIN_KEY, json!({"idempotency_key":key,"settings":{}}), 409),
                    (
                        ADMIN_KEY,
                        json!({"idempotency_key":key,"patches":[{"id":"later","undeclared":42}]}),
                        409,
                    ),
                ] {
                    assert_eq!(writer.post(caller, namespace, &body).await.0, status);
                }
                let text = std::fs::read_to_string(&config).unwrap();
                std::fs::write(&config, text.replace("['write','admin']", "['write']")).unwrap();
                publish_keys(&config);
                assert_eq!(writer.post(ADMIN_KEY, namespace, &request).await.0, 403);
                std::fs::write(&config, text).unwrap();
                publish_keys(&config);
                // Even a zero-match success consumes a slot without a content publication.
                let mut skipped = json!({"delete_where": {"field":"price","op":"eq","value":42}});
                let zero = (
                    200,
                    json!({"deleted":0,"upserted":0,"delete_where_matched":0}),
                );
                // All keys start in the same generation. The last unused key
                // is still admissible exactly at the window boundary.
                let mut keys = Vec::new();
                for _ in 0..=16 {
                    keys.push(write_key(&writer).await);
                }
                for (n, key) in (1..).zip(keys) {
                    skipped["idempotency_key"] = key;
                    assert_eq!(writer.post(ADMIN_KEY, namespace, &skipped).await, zero);
                    assert_eq!(writer.post(ADMIN_KEY, namespace, &skipped).await, zero);
                    if n == 15 {
                        assert_eq!(writer.post(ADMIN_KEY, namespace, &request).await, receipt);
                    } else if n == 16 {
                        assert_eq!(
                            writer.post(ADMIN_KEY, namespace, &request).await,
                            (409, json!({"error":"idempotency_key_invalid"}))
                        );
                    }
                }
                for invalid in [fresh, json!({"idempotency_key":"bad","deletes":["later"]})] {
                    assert_eq!(
                        writer.post(ADMIN_KEY, namespace, &invalid).await,
                        (409, json!({"error":"idempotency_key_invalid"}))
                    );
                }
                assert_eq!(publication().await, before);
                let window = super::hosts::publication(&config).await.0.writes.unwrap();
                assert_eq!((window.generation, window.receipts.len()), (18, 16));
                assert_eq!(writer.delete(ADMIN_KEY, namespace).await.0, 200);
                assert_eq!(writer.post(WRITE_KEY, namespace, &first).await.0, 200);
                assert_eq!(writer.post(ADMIN_KEY, namespace, &skipped).await.0, 409);
                drop(writer);
            }
            assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
            std::fs::remove_dir_all(root).unwrap();
            continue;
        }
        let writer = Writer::start(&config, &root, address).await;
        if published {
            // Check before retrying so a retry cannot repair a missing record.
            check_delete(&writer).await;
        }
        assert_eq!(
            writer.post(ADMIN_KEY, namespace, &request).await,
            (200, json!({"upserted": 2, "deleted": 1, "skipped": 0})),
            "{name}"
        );
        if !published {
            check_delete(&writer).await;
        }
        drop(writer);
        assert_eq!(served().await, whole, "{name}");
        assert_eq!(
            success(&config, &["writer", "verify"])["verified"],
            true,
            "{name}"
        );
        std::fs::remove_dir_all(root).unwrap();
    }
}
