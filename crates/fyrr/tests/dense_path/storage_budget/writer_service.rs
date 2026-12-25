//! The storage requests of a writer service that publishes, maintains and
//! takes write API requests.
use super::*;

/// Index segments `writer maintain` allows an index before it merges them.
const SEGMENT_CAP: usize = 64;

/// The served publication, once `done` holds of it before `deadline`: a
/// service maintains in its own time, so a test waits on what it published,
/// not on how long it took.
async fn served_until(
    config: &Path,
    deadline: std::time::Instant,
    what: &str,
    done: impl Fn(&ContentManifest) -> bool,
) -> ContentManifest {
    wait_until_async(
        what,
        deadline.saturating_duration_since(std::time::Instant::now()),
        Duration::from_millis(250),
        async || {
            let (_, manifest) = super::hosts::publication(config).await;
            if done(&manifest) {
                Ok(manifest)
            } else {
                Err(manifest.sequence)
            }
        },
    )
    .await
}

/// A service that only serves keeps its namespace bounded: it maintains a
/// namespace never maintained, compacts a fragment with deletions once the
/// grace has passed, and more commits than the cap leave at most the cap of
/// segments per index, with no `writer maintain` run. Each write waits for its
/// publication, so a loaded host only slows the test.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_service_maintains_the_namespace_it_serves() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    // One deadline for the whole case, its budget in CI.
    let deadline = std::time::Instant::now() + Duration::from_secs(600);
    let (config, root) = setup_on(Backend::Local);
    assert_eq!(
        std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap(),
        "local-storage",
        "owned by the local CI row"
    );
    let address = free_address();
    configure(&config, &address, "open = true");
    let revised = "ledger entry zero, revised";
    let texts: Vec<String> = (0..SEGMENT_CAP + 4)
        .map(|i| format!("ledger entry {i}"))
        .collect();
    let mut known: Vec<&str> = texts.iter().map(String::as_str).collect();
    known.push(revised);
    embed(&root, &known);
    let writer = Writer::start(&config, &root, address).await;
    let write = |id: usize, text: &str| {
        let body = json!({"upserts": [{"id": id.to_string(), "text": text}]});
        let writer = &writer;
        async move {
            assert_eq!(
                writer.post(WRITE_KEY, "dense-fixture", &body).await,
                (200, json!({"upserted": 1, "deleted": 0}))
            );
        }
    };
    // Two documents in one fragment. A namespace never maintained is due.
    let first = json!({"upserts": [
        {"id": "0", "text": texts[0]},
        {"id": "1", "text": texts[1]},
    ]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &first).await,
        (200, json!({"upserted": 2, "deleted": 0}))
    );
    served_until(&config, deadline, "the first maintenance", |manifest| {
        manifest.maintenance_completed_at.is_some()
    })
    .await;
    // A replaced document leaves a deletion in its fragment.
    write(0, revised).await;
    let (_, manifest) = super::hosts::publication(&config).await;
    assert!(
        manifest
            .files
            .iter()
            .any(|file| file.path.starts_with("_deletions/")),
        "{:?}",
        manifest.files
    );
    // Deletions wait for `VERSION_GRACE` after the last maintenance, so
    // that steady upserts do not run it on every publication. The next
    // publication finds the grace passed.
    fyrr_core::clock::advance(Duration::from_secs(2 * 3600)).unwrap();
    write(2, &texts[2]).await;
    served_until(&config, deadline, "maintenance of a deletion", |manifest| {
        manifest
            .files
            .iter()
            .all(|file| !file.path.starts_with("_deletions/"))
    })
    .await;
    for (id, text) in texts.iter().enumerate().skip(3) {
        write(id, text).await;
    }
    served_until(
        &config,
        deadline,
        "maintenance of the segments",
        |manifest| {
            let mut segments = std::collections::BTreeMap::<&str, usize>::new();
            for index in &manifest.indexes {
                *segments.entry(&index.name).or_default() += 1;
            }
            segments.values().all(|count| *count <= SEGMENT_CAP)
        },
    )
    .await;
    drop(writer);
    let log = std::fs::read_to_string(root.join("service.stderr")).unwrap();
    assert!(!log.contains("maintenance_failed"), "{log}");
    success(&config, &["writer", "verify"]);
    std::fs::remove_dir_all(root).unwrap();
}

/// The storage requests of a writer service in each round of `rounds`: a write
/// of one row to every namespace the round names, `conditional` or not, and what
/// follows the answers. A round of none is an idle window.
async fn requests_per_round(rounds: &[&[&str]], conditional: bool) -> Vec<Vec<String>> {
    use super::write_service::{ADMIN_KEY, Writer, configure, embed};
    let (config, root) = setup_on(Backend::Local);
    let endpoint = std::env::var("FYRR_TEST_S3_ENDPOINT").unwrap();
    assert_eq!(endpoint, "local-storage", "owned by the local CI row");
    let address = free_address();
    configure(&config, &address, "open = true");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "# fyrr-test-head-check = every",
        "",
        1,
    );
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let writer = Writer::start(&service, &root, address).await;
    let texts: Vec<String> = (0..rounds.len())
        .map(|i| format!("ledger entry {i}"))
        .collect();
    embed(&root, &texts.iter().map(String::as_str).collect::<Vec<_>>());
    let mut requests = Vec::new();
    for (round, names) in rounds.iter().enumerate() {
        let mark = seen.len();
        let writer = &writer;
        let replies = futures::future::join_all(names.iter().map(|name| {
            let id = round.to_string();
            let mut body = json!({"upserts": [{"id": id, "text": texts[round]}]});
            if conditional {
                // Of a document that is not there: it is met.
                body["conditions"] =
                    json!({id: {"field": "root_id", "op": "eq", "value": "other"}});
            }
            async move { writer.post(ADMIN_KEY, name, &body).await }
        }))
        .await;
        let mut applied = json!({"upserted": 1, "deleted": 0});
        if conditional {
            applied["skipped"] = 0.into();
        }
        for reply in replies {
            assert_eq!(reply, (200, applied.clone()));
        }
        // The reads that follow the answer belong to this round too.
        tokio::time::sleep(Duration::from_secs(3)).await;
        requests.push(seen.all(mark));
    }
    if conditional {
        // Both rows are skipped. The lease still takes and releases head.json,
        // but the writer must not create another publication.
        let mark = seen.len();
        let body = json!({
            "upserts": [{"id": "0", "text": texts[0]}],
            "deletes": ["missing"],
            "conditions": {
                "0": {"field": "root_id", "op": "eq", "value": "other"},
                "missing": {"field": "root_id", "op": "eq", "value": "other"},
            },
        });
        assert_eq!(
            writer.post(ADMIN_KEY, "dense-fixture", &body).await,
            (200, json!({"upserted": 0, "deleted": 0, "skipped": 2}))
        );
        let skipped = seen.all(mark);
        assert!(
            skipped
                .iter()
                .all(|op| !op.starts_with("PUT ") || op == "PUT head.json"),
            "{skipped:?}"
        );
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
    requests
}

/// Reads of index files by a write of one row: the segments of the last two
/// publications without connector metadata indexes. Rereading older segments
/// would grow the cost with every publication since the last merge.
const WRITE_INDEX_READS: usize = 16;

/// Reads of each vector segment by a commit that adds one: Lance's commit reads
/// the type and the metric of every segment the index keeps from its file
/// (`validate_committed_vector_segments`, `compatibility.rs:108` of Lance 15.0.0).
/// Both checks share one download. The append itself opens only the newest live segment.
const VECTOR_SEGMENT_READS: usize = 1;

/// A round after the first reads of the indexes only the newest segments: the older
/// ones stay in the namespace's session, but for the type and the metric of each
/// vector segment.
fn assert_rounds(requests: &[Vec<String>], namespaces: usize) {
    let reads: Vec<_> = requests
        .iter()
        .map(|requests| {
            requests
                .iter()
                .filter(|request| request.starts_with("GET dataset.lance/_indices/"))
                .count()
        })
        .collect();
    assert!(
        (2..).zip(&reads[1..]).all(|(segments, indexes)| *indexes
            <= (WRITE_INDEX_READS + VECTOR_SEGMENT_READS * segments) * namespaces),
        "GET _indices/ per round: {reads:?}"
    );
}

/// A writer service that publishes one namespace again and again reads no index
/// segment again and again, but for the type and the metric of each vector
/// segment (`VECTOR_SEGMENT_READS`).
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_publishing_writer_service_reads_the_newest_index_segments() {
    assert_rounds(
        &requests_per_round(&[&["dense-fixture"][..]; 8], false).await,
        1,
    );
}

/// The same for a service that publishes four namespaces in turn.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_writer_service_publishing_four_namespaces_reads_the_newest_segments_of_each() {
    let names: &[&str] = &["shop-a", "shop-b", "shop-c", "shop-d"];
    assert_rounds(&requests_per_round(&[names; 5], false).await, 4);
}

/// The storage requests of one warm API write of one row by method and kind of
/// object, as measured, to the configured namespace or to another. A kind that
/// is not here, a cursor or an envelope, is not asked for. The writes are exact;
/// the reads are upper bounds, for the first of the writes that are counted, which
/// makes the third vector segment (`VECTOR_SEGMENT_READS` each; 36 other reads).
/// `GET other` is the least of three writes: 57 before the identity and the
/// served manifest were kept by digest, 54 before the prepare of a write took
/// the digest of its staged file from what it wrote (#1095), 53 before a warm
/// commit stopped hashing each staged file a second time in `accept::refusal`
/// (#1095), 52 before API batches bypassed staging, 50 before API documents
/// reused the root index for record and URI lookups, 46 before the two segment
/// checks shared a read and the receipt reused the published manifest, 42 before
/// the new segment reused its bytes for the partition count, and 40 before
/// the writer omitted the four empty connector metadata indexes.
const API_WRITE_REQUESTS: [(&str, usize); 5] = [
    ("PUT head.json", 3),
    ("PUT other", 19),
    ("GET head.json", 3),
    ("GET other", 36),
    ("HEAD other", 19),
];

/// One warm API write of one row stays within its requests, and the idle window
/// after it, which the committer's timer does not reach, makes none.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn one_api_write_stays_within_its_storage_request_budget() {
    api_write_stays_within_its_budget(false).await;
}

/// So does one with a condition: its counts cost no request.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn one_conditional_api_write_stays_within_the_same_storage_request_budget() {
    api_write_stays_within_its_budget(true).await;
}

async fn api_write_stays_within_its_budget(conditional: bool) {
    let names = ["dense-fixture", "shop-a"];
    let (one, other) = (&names[..1], &names[1..]);
    let mut rounds = requests_per_round(
        &[&names, &names, one, other, one, other, one, other, &[]],
        conditional,
    )
    .await;
    let idle = rounds.pop().unwrap();
    assert!(idle.is_empty(), "requests of an idle window: {idle:?}");
    let writes: Vec<_> = rounds[2..]
        .iter()
        .map(|requests| {
            let mut counts = std::collections::BTreeMap::new();
            for request in requests {
                let (method, path) = request.split_once(' ').unwrap();
                let kind = ["cursors/", "envelopes/", "rejections/", "head.json"]
                    .into_iter()
                    .find(|kind| path.starts_with(kind))
                    .unwrap_or("other");
                *counts.entry(format!("{method} {kind}")).or_insert(0) += 1;
            }
            counts
        })
        .collect();
    for (at, name) in names.into_iter().enumerate() {
        // A loaded host adds polls of the waiting request and lease renewals to
        // a write: the least of three counts.
        let writes: Vec<_> = writes.iter().skip(at).step_by(2).collect();
        for (kind, measured) in API_WRITE_REQUESTS {
            let least = writes.iter().map(|counts| *counts.get(kind).unwrap_or(&0));
            let least = least.min().unwrap();
            assert!(
                least == measured || (least < measured && !writes_storage(kind)),
                "a write to {name} made {least} {kind}, {measured} measured: {writes:?}"
            );
        }
        let known = |kind: &String| API_WRITE_REQUESTS.iter().any(|known| known.0 == kind);
        assert!(
            writes.iter().any(|counts| counts.keys().all(known)),
            "a write to {name} asks for other objects: {writes:?}"
        );
    }
}

/// Unknown keys share the next read. A published key can start one at
/// once, even when all places for unknown keys are taken. Only a read
/// started after a request arrives can admit it or refuse its key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "real executable and local storage; scripts/ci"]
async fn requests_to_the_write_api_read_the_published_keys_one_read_at_a_time() {
    use super::write_service::{
        READ_KEY, WRITE_KEY, Writer, configure, publish_keys, secret, vector,
    };
    use futures::{StreamExt, stream::FuturesUnordered};
    const UNKNOWN: usize = 999;
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "open = true");
    let seen = Seen::default();
    // What a read of the keys found is delivered late while it is set.
    let slow = Arc::new(AtomicBool::new(false));
    let (observe, delay) = (seen.hook(), slow.clone());
    let hook: BoundaryHook = Arc::new(move |request, body, after| {
        let held = after
            && request.starts_with("GET ")
            && request.contains("/api-keys.json ")
            && delay.load(std::sync::atomic::Ordering::SeqCst);
        let refuse = observe(request, body, after);
        if held {
            std::thread::sleep(Duration::from_millis(1200));
        }
        refuse
    });
    let text = std::fs::read_to_string(&config).unwrap();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, hook);
    let writer = Writer::start(&service, &root, address).await;
    let row = json!({"upserts": [{"id": "a", "text": "ledger"}]});
    let reads = |mark| {
        let requests = seen.all(mark);
        let keys = requests
            .iter()
            .filter(|request| request.ends_with("/api-keys.json"));
        keys.count()
    };
    let refused = (401, json!({"error": "unauthorized"}));
    let forbidden = (403, json!({"error": "forbidden"}));
    let unavailable = (503, json!({"error": "unavailable"}));

    // Distinct unknown keys arriving at different times share one read.
    let start = std::time::Instant::now();
    assert_eq!(writer.post(UNKNOWN, "any", &row).await, refused);
    let mark = seen.len();
    let burst = (1..=10).map(async |i| {
        tokio::time::sleep(Duration::from_millis(20 * i as u64)).await;
        let key = UNKNOWN + i;
        match i % 3 {
            0 => writer.frozen(key, "any", true).await,
            1 => writer.deleted(key, "any").await,
            _ => writer.post(key, "any", &row).await,
        }
    });
    for answer in futures::future::join_all(burst).await {
        assert_eq!(answer, refused);
    }
    assert_eq!(reads(mark), 1, "one read for ten unknown keys");
    assert!(start.elapsed() >= Duration::from_secs(1));

    let mark = seen.len();
    for _ in 0..10 {
        assert_eq!(writer.post(READ_KEY, "any", &row).await, forbidden);
    }
    assert_eq!(reads(mark), 10, "one read per published key request");

    // The extra request finishes first. A known key starts a fresh read
    // without waiting for the timer and the other 32 share it.
    let mark = seen.len();
    let mut waiting: FuturesUnordered<_> = (0..33)
        .map(|i| writer.post(UNKNOWN + i, "any", &row))
        .collect();
    assert_eq!(
        waiting.next().await.unwrap(),
        (503, json!({"error":"busy"}))
    );
    assert_eq!(reads(mark), 0);
    let known = std::time::Instant::now();
    assert_eq!(writer.post(READ_KEY, "any", &row).await, forbidden);
    while let Some(answer) = waiting.next().await {
        assert_eq!(answer, refused);
    }
    drop(waiting);
    assert_eq!(
        reads(mark),
        1,
        "the published key's read served all waiters"
    );
    assert!(known.elapsed() < Duration::from_millis(900));

    // A token of 16 KiB is judged against a read of the keys; a longer one is
    // refused without a request to storage, on the write API and on an admin
    // route alike.
    let longest = format!("fyrr_key_{}", "a".repeat(16 * 1024 - "fyrr_key_".len()));
    let longer = format!("{longest}a");
    for route in ["write", "admin"] {
        let send = |token: &str| {
            let request = if route == "write" {
                writer.documents("dense-fixture").json(&row)
            } else {
                let url = format!("{}/v1/namespaces/dense-fixture", writer.base);
                let body = json!({"namespace": "dense-fixture"});
                writer.client.delete(url).json(&body)
            };
            request.bearer_auth(token).send()
        };
        let mark = seen.len();
        assert_eq!(send(&longest).await.unwrap().status(), 401, "{route}");
        let keys: Vec<_> = seen
            .all(mark)
            .into_iter()
            .filter(|request| request.ends_with("/api-keys.json"))
            .collect();
        assert!(
            matches!(&keys[..], [read] if read.starts_with("GET ")),
            "{route}: one read of the keys: {keys:?}"
        );
        let mark = seen.len();
        let answer = send(&longer).await.unwrap();
        assert_eq!(answer.status(), 401, "{route}");
        assert_eq!(answer.headers()["www-authenticate"], "Bearer", "{route}");
        assert_eq!(answer.json::<Value>().await.unwrap(), refused.1, "{route}");
        assert_eq!(seen.all(mark), Vec::<String>::new(), "{route}: no request");
    }

    // Slow reads: callers that went away start no more of them, and those that
    // wait share one. Two are needed, and a stalled host may take some more.
    slow.store(true, std::sync::atomic::Ordering::SeqCst);
    let mark = seen.len();
    let client = reqwest::Client::new();
    let post = |patience| {
        client
            .post(format!("http://{address}/v1/namespaces/any/documents"))
            .bearer_auth(secret(UNKNOWN))
            .json(&row)
            .timeout(patience)
            .send()
    };
    for _ in 0..20 {
        let _ = post(Duration::from_millis(50)).await;
    }
    let waiting = (0..20).map(|_| post(Duration::from_secs(300)));
    for answer in futures::future::join_all(waiting).await {
        assert_eq!(answer.unwrap().status(), 401);
    }
    assert!(reads(mark) < 10, "{} reads", reads(mark));
    slow.store(false, std::sync::atomic::Ordering::SeqCst);

    // Away and back: the next answer follows.
    let loaded = fyrr_core::config::load(&config).unwrap();
    let keys = PathBuf::from(loaded.config.storage.uri.strip_prefix("file://").unwrap())
        .join("api-keys.json");
    let away = root.join("away.json");
    std::fs::rename(&keys, &away).unwrap();
    for key in [UNKNOWN, WRITE_KEY] {
        assert_eq!(writer.post(key, "Any", &row).await.0, 404);
        assert_eq!(writer.post(key, "any", &row).await, unavailable);
    }
    std::fs::rename(&away, &keys).unwrap();
    assert_eq!(
        writer.post(UNKNOWN, "any", &row).await,
        refused,
        "a failed read is not kept"
    );
    // A set without the keys, as `writer keys` publishes one.
    let mut none: Value = serde_json::from_slice(&std::fs::read(&keys).unwrap()).unwrap();
    none["keys"] = json!([]);
    let none = serde_json::to_vec(&none).unwrap();
    // A read that found the key is on its way while the key is revoked.
    slow.store(true, std::sync::atomic::Ordering::SeqCst);
    let mark = seen.len();
    let earlier = tokio::spawn(post(Duration::from_secs(300)));
    while reads(mark) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    std::fs::write(&keys, none).unwrap();
    assert_eq!(writer.post(WRITE_KEY, "any", &row).await, refused);
    assert_eq!(earlier.await.unwrap().unwrap().status(), 401);

    // Publish the removed key again while two requests with it wait.
    slow.store(false, Ordering::SeqCst);
    assert_eq!(writer.post(WRITE_KEY, "any", &row).await, refused);
    let mark = seen.len();
    let body = json!({"upserts":[{"id":"new","text":"ledger","vector":vector(0, 1024)}]});
    let (a, b, first) = tokio::join!(
        writer.post(WRITE_KEY, "any", &body),
        writer.post(WRITE_KEY, "other", &body),
        async {
            tokio::time::sleep(Duration::from_millis(100)).await;
            publish_keys(&config);
            writer.post(WRITE_KEY, "dense-fixture", &body).await
        }
    );
    let one = (200, json!({"upserted":1,"deleted":0}));
    assert_eq!(first, one);
    assert_eq!((a, b), (one.clone(), one));
    assert_eq!(
        reads(mark),
        1,
        "the waiting requests saw the new key together"
    );
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// A service can start on an unpublished namespace, then get a write for a
/// namespace that was published with a different key.
#[tokio::test]
#[ignore = "real executable and local storage; scripts/ci"]
async fn a_wrong_key_write_is_refused_before_embedding_or_schema_changes() {
    use super::write_service::{WRITE_KEY, Writer, configure, embed};
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    embed(&root, &["seed", "ledger"]);
    let writer = Writer::start(&config, &root, address).await;
    let seed = json!({"upserts":[{"id":"seed","text":"seed"}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &seed).await.0, 200);
    drop(writer);
    let (published, _) = hosts::publication(&config).await;
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("name = \"dense-fixture\"", "name = \"other\"", 1)
        .replace_exactly(
            "hashing_key = { env = \"FYRR_TEST_SECRET\" }",
            "hashing_key = { env = \"FYRR_TEST_ENCRYPTION_KEY\" }",
            1,
        );
    let seen = Seen::default();
    let (service, stop, _observer) = behind(root.join("service.toml"), &text, seen.hook());
    let writer = Writer::start(&service, &root, address).await;
    let mark = seen.len();
    let calls = root.embedding.calls();
    let mut replies = Vec::new();
    for body in [
        json!({"upserts":[{"id":"a","text":"ledger"}]}),
        json!({"settings":{"attributes":{"z":"int"}}}),
        json!({"upserts":[{"id":"new","text":"ledger","inferred":1}]}),
    ] {
        let reply = tokio::time::timeout(
            Duration::from_secs(10),
            writer.post(WRITE_KEY, "dense-fixture", &body),
        )
        .await
        .expect("write kept retrying");
        replies.push(reply);
    }
    assert_eq!(
        replies,
        vec![(503, json!({"error":"hashing_key_mismatch"})); 3]
    );
    assert_eq!(root.embedding.calls(), calls);
    assert!(
        seen.all(mark)
            .iter()
            .all(|request| !writes_storage(request))
    );
    let (after, _) = hosts::publication(&config).await;
    assert_eq!(after.policy, published.policy);
    assert_eq!(after.content, published.content);
    stop.store(true, Ordering::SeqCst);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}
