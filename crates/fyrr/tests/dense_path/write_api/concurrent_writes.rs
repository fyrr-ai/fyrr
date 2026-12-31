//! Requests that arrive together: the order they are published in, what
//! one refused blocks, and the memory the bodies in preparation take.
use super::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

/// The peak resident memory of a process, in bytes.
fn peak_memory(pid: u32) -> u64 {
    std::fs::read_to_string(format!("/proc/{pid}/status"))
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("VmHWM:"))
        .and_then(|rest| rest.trim().strip_suffix("kB"))
        .map(|kb| kb.trim().parse::<u64>().unwrap() * 1024)
        .expect("VmHWM")
}

#[tokio::test]
#[ignore = "real writer executable on local storage, 240 MiB body; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn identity_write_api_largest_body_stays_under_the_worker_memory_limit_on_storage() {
    let (config, root, writer) = started("").await;
    embed(&root, &["same text", "small text"]);
    let loaded = fyrr_core::config::load(&config).unwrap();
    let limit = loaded.config.writer.worker_memory_max_bytes.as_u64();

    // The most rows a request may carry, each short with 100 attributes: a body
    // of 240 MiB, under the limit of a body.
    let rows = fyrr_core::limits::write::MAX_ROWS;
    let attributes: serde_json::Map<String, Value> = (0..100)
        .map(|n| (format!("a{n:03}"), json!("string")))
        .collect();
    let value = "x".repeat(40);
    // The namespace exists, with its schema and its indexes, before the large
    // body: the indexes of a first publication are built apart from the body.
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": {"attributes": attributes}, "upserts": [{"id": "first", "text": "small text"}]})
            )
            .await
            .0,
        200
    );
    let mut body = String::from("{\"upserts\":[");
    for n in 0..rows {
        if n > 0 {
            body.push(',');
        }
        body.push_str(&format!("{{\"id\":\"r{n}\",\"text\":\"same text\""));
        for a in 0..100 {
            body.push_str(&format!(",\"a{a:03}\":\"{value}\""));
        }
        body.push('}');
    }
    body.push_str("]}");
    assert!(body.len() as u64 <= loaded.config.writer.envelope_max_bytes().as_u64());
    eprintln!("body {} MiB", body.len() >> 20);

    // The peak from the first byte of the body to its rows being in storage:
    // the part of a request that the body's size decides. The publication that
    // follows (indexes of the rows) is the committer's, as for any connector.
    let fixture = config.clone();
    let count = move || objects(&fixture, "dataset.lance/data").len();
    let before = count();
    let pid = writer.child.id();
    let prepared = tokio::spawn(async move {
        while count() <= before {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        peak_memory(pid)
    });
    let client = writer.client.clone();
    let url = format!("{}/v1/namespaces/dense-fixture/documents", writer.base);
    let large = tokio::spawn({
        let (client, url) = (client.clone(), url.clone());
        async move {
            client
                .post(url)
                .bearer_auth(secret(WRITE_KEY))
                .header("Content-Type", "application/json")
                .body(body)
                .send()
                .await
                .unwrap()
        }
    });
    // A request that arrives meanwhile prepares beside it, within the bytes of
    // the largest body, and may share its commit.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let small = writer
        .client
        .post(&url)
        .bearer_auth(secret(WRITE_KEY))
        .json(&json!({"upserts": [{"id": "s1", "text": "small text"}]}))
        .send()
        .await
        .unwrap();
    let large = large.await.unwrap();
    assert_eq!(large.status(), 200, "{}", large.text().await.unwrap());
    assert_eq!(small.status(), 200);
    let received = prepared.await.unwrap();
    let published = peak_memory(writer.child.id());
    eprintln!(
        "peak {} MiB until the rows are stored, {} MiB with its publication, of {} MiB",
        received >> 20,
        published >> 20,
        limit >> 20
    );
    // Kept with the fixture (`FYRR_CI_KEEP_FIXTURES=1`) for the record.
    std::fs::write(
        root.join("peak.txt"),
        format!("{received} bytes until the rows, {published} with their publication\n"),
    )
    .unwrap();
    assert!(received < limit, "peak {received} bytes");
}

/// Refused writes of the API are answered 409 each time, also after a restore; the
/// writes between them publish, and none leaves an envelope ID, a marker, a chain or
/// a data file.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_refused_writes_block_no_later_write_on_storage() {
    use super::hosts::publication;
    use fyrr_core::limits::write::MAX_FILTER_WRITE_DOCUMENTS as MAX;
    let (config, root, writer) = started("open = true").await;
    let namespace = "dense-fixture";
    let row = |n: usize, team: &str| {
        json!({"id": format!("d{n}"), "text": format!("text {n}"), "team": team,
            "vector": vector(0, 16)})
    };
    let post = async |body: &Value| writer.post(ADMIN_KEY, namespace, body).await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let rejected = (409, json!({"error": "rejected"}));
    let settings = json!({"embedding": {"dimensions": 16}, "attributes": {"team": "string"}});
    let first = json!({"settings": settings, "upserts": [row(0, "keep")]});
    assert_eq!(post(&first).await, one);
    let rows: Vec<_> = (1..=MAX + 1).map(|n| row(n, "big")).collect();
    assert_eq!(post(&json!({"upserts": rows})).await.0, 200);
    let big = json!({"field": "team", "op": "eq", "value": "big"});
    let refused = json!({"delete_where": big});
    let patch = json!({"patch_where": {"filter": big, "set": {"team": "moved"}}});
    let upsert = json!({"delete_where": big, "upserts": [row(0, "lost")]});
    let data = objects(&config, "dataset.lance/data");
    for body in [&refused, &refused, &patch, &upsert] {
        assert_eq!(post(body).await, rejected);
    }
    removed(&config, &data).await;
    let before = publication(&config).await.1;
    assert_eq!(post(&json!({"upserts": [row(0, "kept")]})).await, one);
    assert_eq!(post(&refused).await, rejected);
    let restored = run_when_free(&config, &["writer", "restore", &before.publication_id]).await;
    assert_eq!(restored["from_publication"], before.publication_id);
    assert_eq!(post(&refused).await, rejected);
    for n in 1..=3 {
        assert_eq!(
            post(&json!({"upserts": [row(MAX + 1 + n, "late")]})).await,
            one
        );
    }
    assert_eq!(stored(&config, "team = 'late'").await.num_rows(), 3);
    let manifest = publication(&config).await.1;
    assert!(manifest.chains.is_empty() && manifest.open_rejections.is_empty());
    assert_eq!(manifest.envelope_ids, [""; 0]);
    for prefix in ["envelopes", "rejections", "cursors"] {
        assert!(objects(&config, prefix).is_empty(), "{prefix}");
    }
    drop(writer);
    let status = success(&config, &["writer", "status"]);
    assert_eq!(status["blocked_sources"], json!([]), "{status}");
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Writers that come at once share publications, in the order they came, and no
/// write leaves an envelope or a cursor in storage.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_publishes_concurrent_writers_together_on_storage() {
    let _spill = crate::common::park("api-memory");
    use super::hosts::publication;
    const WRITERS: usize = 8;
    const REQUESTS: usize = 4;
    let (config, root, writer) = started("open = true").await;
    let one = (200, json!({"upserted": 2, "deleted": 0}));
    // Every request also writes `shared`.
    let request = |id: &str| {
        let row = |id: &str, text: &str| json!({"id": id, "text": text, "owner": text, "vector": vector(0, 1024)});
        json!({"upserts": [row(id, id), row("shared", id)]})
    };
    let first = json!({"settings": {"attributes": {"owner": "string"}},
        "upserts": request("first")["upserts"]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);

    // All eight wait for the lease: one publication takes them.
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data").len();
    let sequence = publication(&config).await.1.sequence;
    let posts = (0..WRITERS).map(|n| {
        let body = request(&format!("held-{n}"));
        let (config, writer) = (&config, &writer);
        async move {
            // After the request before it.
            staged(config, before, n).await;
            writer.post(WRITE_KEY, "dense-fixture", &body).await
        }
    });
    let (replies, ()) = tokio::join!(futures::future::join_all(posts), async {
        staged(&config, before, WRITERS).await;
        lease.release().await.unwrap();
    });
    assert_eq!(replies, vec![one.clone(); WRITERS]);
    assert_eq!(publication(&config).await.1.sequence, sequence + 1);
    assert_eq!(
        stored(&config, "root_id LIKE 'held-%'").await.num_rows(),
        WRITERS
    );
    let last = format!("root_id = 'shared' AND owner = 'held-{}'", WRITERS - 1);
    assert_eq!(stored(&config, &last).await.num_rows(), 1);

    // Eight clients, each with its next request as soon as the last is answered.
    futures::future::join_all((0..WRITERS).map(|n| {
        let (writer, one, request) = (&writer, &one, &request);
        async move {
            for m in 0..REQUESTS {
                let body = request(&format!("loop-{n}-{m}"));
                // Two uploads of `shared` can finish in reverse order.
                wait_until_async(
                    "publish shared",
                    Duration::from_secs(30),
                    Duration::from_secs(1),
                    async || {
                        let answer = writer.post(WRITE_KEY, "dense-fixture", &body).await;
                        if answer == (503, json!({"error":"busy"})) {
                            return Err(answer);
                        }
                        assert_eq!(&answer, one);
                        Ok(())
                    },
                )
                .await;
            }
        }
    }))
    .await;
    let published = publication(&config).await.1.sequence - sequence - 1;
    assert!(
        published < (WRITERS * REQUESTS) as u64,
        "{published} publications for {} requests",
        WRITERS * REQUESTS
    );
    assert_eq!(
        stored(&config, "root_id LIKE 'loop-%'").await.num_rows(),
        WRITERS * REQUESTS
    );
    drop(writer);
    for prefix in ["envelopes", "cursors"] {
        assert!(objects(&config, prefix).is_empty(), "{prefix}");
    }
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// Writes to distinct ids that one publication takes, including conditions
/// and patches by id, are one Lance commit:
/// eight of them add as many Lance versions as one write does.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_commits_disjoint_writes_of_a_publication_together_on_storage() {
    let _spill = crate::common::park("api-memory");
    use super::hosts::publication;
    use super::incremental_source::row_readers;
    const WRITERS: usize = 8;
    // A maintenance step between the writes would be a publication of its own.
    let (config, root, writer) = started("[writer.serve]\nmaintenance = false").await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let request = |id: &str| {
        json!({"upserts": [{
            "id": id, "text": id, "readers": ["usr:x", "usr:ann"], "vector": vector(0, 1024)
        }]})
    };
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &request("first"))
            .await,
        one
    );
    let (_, manifest) = publication(&config).await;
    assert_eq!(
        writer
            .post(WRITE_KEY, "dense-fixture", &request("second"))
            .await,
        one
    );
    let (_, after) = publication(&config).await;
    assert_eq!(after.sequence, manifest.sequence + 1);
    let one_write = after.lance_version - manifest.lance_version;

    // All eight wait for the lease: one publication takes them.
    let lease = held_lease(&config).await;
    let before = objects(&config, "dataset.lance/data").len();
    let posts = (0..WRITERS).map(|n| {
        let mut body = request(&format!("held-{n}"));
        if n == 1 {
            body["patches"] = json!([{"id": "first", "readers": ["usr:ann"]}]);
            body["conditions"] =
                json!({"first": {"field": "root_id", "op": "eq", "value": "first"}});
        } else if n == 3 {
            body["deletes"] = json!(["second"]);
            body["conditions"] =
                json!({"second": {"field": "root_id", "op": "eq", "value": "missing"}});
        }
        let (config, writer) = (&config, &writer);
        async move {
            staged(config, before, n).await;
            writer.post(ADMIN_KEY, "dense-fixture", &body).await
        }
    });
    let (replies, ()) = tokio::join!(futures::future::join_all(posts), async {
        staged(&config, before, WRITERS).await;
        lease.release().await.unwrap();
    });
    let mut expected = vec![one; WRITERS];
    expected[1] = (
        200,
        json!({"upserted": 1, "deleted": 0, "patched": 1, "skipped": 0}),
    );
    expected[3] = (200, json!({"upserted": 1, "deleted": 0, "skipped": 1}));
    assert_eq!(replies, expected);
    let persisted = stored(&config, "root_id IN ('first','second')").await;
    assert_eq!(row_readers(&persisted, "first").len(), 1);
    assert_eq!(row_readers(&persisted, "second").len(), 2);
    let (_, eight) = publication(&config).await;
    assert_eq!(eight.sequence, after.sequence + 1);
    assert_eq!(eight.lance_version - after.lance_version, one_write);
    assert_eq!(
        stored(&config, "root_id LIKE 'held-%'").await.num_rows(),
        WRITERS
    );
    drop(writer);
    for prefix in ["envelopes", "cursors"] {
        assert!(objects(&config, prefix).is_empty(), "{prefix}");
    }
    assert_eq!(success(&config, &["writer", "verify"])["verified"], true);
    std::fs::remove_dir_all(root).unwrap();
}

/// A write that brings its vectors is prepared and published while a larger
/// one waits for the provider to embed its texts.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_stages_a_small_write_while_a_large_one_waits_on_its_provider_on_storage()
 {
    let (_config, root, writer) = started("open = true").await;
    embed(&root, &["embedded text", "cached text"]);
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    assert_eq!(
        writer.post(WRITE_KEY, "dense-fixture", &row("first")).await,
        one
    );
    let cached = |id: &str| json!({"upserts": [{"id": id, "text": "cached text"}]});
    assert_eq!(writer.post(WRITE_KEY, "other", &cached("seed")).await, one);
    root.embedding.hold();
    let embedded = json!({"upserts": [{"id": "embedded", "text": "embedded text"}]});
    let (large, small) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &embedded), async {
        held(&root, "embedded text").await;
        // Well within the provider's timeout of 30 s, which would fail the
        // large write.
        let small = tokio::time::timeout(Duration::from_secs(15), async {
            // Creating a sibling needs an exclusive schema gate.
            assert_eq!(writer.post(WRITE_KEY, "shop-b", &row("other")).await, one);
            writer.post(WRITE_KEY, "dense-fixture", &row("small")).await
        })
        .await;
        // A cache hit in another namespace needs no provider turn.
        let hit = tokio::time::timeout(
            Duration::from_secs(5),
            writer.post(WRITE_KEY, "other", &cached("hit")),
        )
        .await;
        root.embedding.release();
        assert_eq!(hit.expect("unrelated cache blocked"), one);
        small.expect("the small write waited for the large one")
    });
    assert_eq!(small, one);
    assert_eq!(large, one);
    std::fs::remove_dir_all(root).unwrap();
}

/// Two requests that add attributes meanwhile both succeed: the second is
/// checked against the schema the first published, as if they came one after
/// the other. While another process holds the lease, the first waits to add
/// its attribute after its rows were checked.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_concurrent_requests_inferring_attributes_both_succeed_on_storage() {
    let (config, root, writer) = started("open = true").await;
    let one = (200, json!({"upserted": 1, "deleted": 0}));
    let row = |id: &str, extra: (&str, Value)| {
        let mut row = json!({"id": id, "text": id, "vector": vector(0, 1024)});
        row[extra.0] = extra.1;
        json!({"upserts": [row]})
    };
    let first = json!({"upserts": [{"id": "first", "text": "first", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await, one);
    let before = super::hosts::publication(&config).await.1;
    // Hold publication while a settings request adds a column. The earlier
    // request has already resolved its schema when it asks for the embedding.
    let parked = crate::common::park("maintenance");
    parked.reached().await;
    embed(&root, &["queued"]);
    root.embedding.hold();
    let queued = json!({"upserts": [{"id": "queued", "text": "queued"}]});
    let (answer, ()) = tokio::join!(
        tokio::time::timeout(
            Duration::from_secs(30),
            writer.post(WRITE_KEY, "dense-fixture", &queued)
        ),
        async {
            held(&root, "queued").await;
            root.embedding.release();
            let add = json!({"settings": {"attributes": {"z": "int"}}});
            assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &add).await.0, 200);
            drop(parked);
        },
    );
    assert_eq!(
        answer.expect("queued write publishes after schema change"),
        one
    );
    assert_eq!(
        stored(&config, "root_id = 'queued' AND z IS NULL")
            .await
            .num_rows(),
        1
    );

    // Restoring a version from before both columns were added must keep
    // their physical order for writes already prepared against this table.
    let add = json!({"settings": {"attributes": {"a": "int"}}});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &add).await.0, 200);
    embed(&root, &["restoring"]);
    root.embedding.hold();
    let pending = json!({"upserts": [{"id": "q", "text": "restoring", "z": 19, "a": 73}]});
    let (answer, ()) = tokio::join!(writer.post(WRITE_KEY, "dense-fixture", &pending), async {
        held(&root, "restoring").await;
        let restored = run_when_free(&config, &["writer", "restore", &before.publication_id]).await;
        root.embedding.release();
        assert_eq!(restored["from_publication"], before.publication_id);
    });
    assert_eq!(answer, one);
    assert_eq!(
        stored(&config, "root_id = 'q' AND z = 19 AND a = 73")
            .await
            .num_rows(),
        1
    );

    let (x, y) = (row("x", ("x", json!(1))), row("y", ("y", json!("v"))));
    // Both are checked while the lease is held, unless the second waits for
    // the first; the lease is released well within the 5 s they wait for it.
    let lease = held_lease(&config).await;
    let (x, y, ()) = tokio::join!(
        writer.post(WRITE_KEY, "dense-fixture", &x),
        async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            writer.post(WRITE_KEY, "dense-fixture", &y).await
        },
        async {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            lease.release().await.unwrap();
        },
    );
    assert_eq!((x, y), (one.clone(), one));
    assert_eq!(
        stored(&config, "root_id = 'x' AND x = 1").await.num_rows(),
        1
    );
    assert_eq!(
        stored(&config, "root_id = 'y' AND y = 'v'")
            .await
            .num_rows(),
        1
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// A request that arrives while an earlier one on the same documents waits for
/// its embeddings is published after it. Its replacement, delete and reader
/// change hold even if the earlier response is lost and retried after restart.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_later_request_on_the_same_documents_is_published_after_an_earlier_one_on_storage()
 {
    use super::super::http_reader::Reader;
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "[writer.serve]\nmaintenance=false");
    let text = std::fs::read_to_string(&config).unwrap().replace_exactly(
        "roles=['read','admin']\nreaders=['usr:x']",
        "roles=['read','admin']\nreaders=['usr:y']",
        1,
    );
    std::fs::write(&config, text).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let page = "x".repeat(16384);
    embed(&root, &["embedded text", &page]);
    let row = |id: &str, tag: &str| {
        json!({"id":id,"text":id,"vector":vector(0,1024),
        "tag":tag,"readers":["usr:x","usr:y"]})
    };
    let post = async |body: &Value| writer.post(ADMIN_KEY, "dense-fixture", body).await;
    let seed = json!({"settings":{"attributes":{"tag":"string"}},
        "upserts":[row("same","seed"),row("gone","seed"),row("private","seed"),
                   row("other","seed"),row("unrelated","seed")]});
    assert_eq!(post(&seed).await.0, 200);
    let sections = (0..64)
        .map(|i| json!({"text":page,"location":{"kind":"page","index":i}}))
        .collect::<Vec<_>>();
    let book = |id| json!({"id":id,"sections":sections,"readers":["usr:x","usr:y"]});
    let never = json!({"field":"tag","op":"eq","value":"missing"});
    let key = super::lost_answers::write_key(&writer).await;
    let pending = super::lost_answers::write_key(&writer).await;
    let calls = root.embedding.calls();
    let before = hosts::publication(&config).await.1.publication_id;
    let mut new_field = book("private");
    new_field["extra"] = json!(1);
    new_field["readers"] = json!(["usr:y"]);
    for body in [
        json!({"upserts":[new_field]}),
        json!({"upserts":[{"id":"small","text":"embedded text","extra":1},book("private")]}),
        json!({"settings":seed["settings"],"upserts":[book("private")]}),
        json!({"idempotency_key":key,"delete_where":never,"upserts":[book("private")]}),
        json!({"idempotency_key":key,"patch_where":{"filter":never,"set":{"tag":"updated"}},"upserts":[book("private")]}),
    ] {
        assert_eq!(post(&body).await, (413, json!({"error":"row_too_large"})));
    }
    assert_eq!(
        post(&json!({"idempotency_key":key,"upserts":[new_field]})).await,
        (409, json!({"error":"idempotency_schema_change"}))
    );
    assert_eq!(root.embedding.calls(), calls);
    assert_eq!(hosts::publication(&config).await.1.publication_id, before);

    let visible = async |reader: &Reader, id: &str, expected: [bool; 2]| {
        for (key, allowed) in [READ_KEY, RECALL_KEY].into_iter().zip(expected) {
            let (status, result) = reader
                .post(
                    secret(key),
                    "dense-fixture/fetch",
                    &json!({"source_id":"_api","root_id":id,"consistency":"strong"}),
                )
                .await;
            assert_eq!(status, 200, "{result}");
            assert_eq!(
                result["documents"].as_array().unwrap().len(),
                usize::from(allowed),
                "{id}"
            );
        }
    };
    let reader = Reader::start_http(&config, &root).await;
    visible(&reader, "private", [true, true]).await;
    root.embedding.hold();
    let earlier = json!({"idempotency_key":key,"upserts":[
        {"id":"same","text":"embedded text","tag":"earlier"}, book("gone"), book("private")
    ]});
    // Lose the response after the service has detached the write.
    tokio::select! {
        answer = post(&earlier) => panic!("write ended before embedding: {answer:?}"),
        () = held(&root, "embedded text") => {}
    }
    let revoke = |id| json!({"id":id,"readers":["usr:y"]});
    let independent = json!({"patches":[revoke("other")],"deletes":["unrelated"]});
    let answer = tokio::time::timeout(Duration::from_secs(10), post(&independent))
        .await
        .unwrap();
    assert_eq!(answer.0, 200, "{answer:?}");
    visible(&reader, "other", [false, true]).await;
    visible(&reader, "unrelated", [false, false]).await;
    let later =
        json!({"upserts":[row("same","later")],"deletes":["gone"],"patches":[revoke("private")]});
    {
        let answer = post(&later);
        tokio::pin!(answer);
        let early = tokio::time::timeout(Duration::from_secs(3), answer.as_mut()).await;
        root.embedding.release();
        assert!(early.is_err(), "overlapping write passed a held upsert");
        assert_eq!(
            answer.await,
            (
                200,
                json!({"upserted":1,"deleted":1,"patched":1,"skipped":0})
            )
        );
    }
    let check = async |reader: &Reader| {
        visible(reader, "private", [false, true]).await;
        visible(reader, "gone", [false, false]).await;
        visible(reader, "other", [false, true]).await;
    };
    check(&reader).await;
    drop(reader);
    drop(writer);
    let writer = Writer::start(&config, &root, address).await;
    let reader = Reader::start_http(&config, &root).await;
    check(&reader).await;
    let before = hosts::publication(&config).await.1.publication_id;
    let calls = root.embedding.calls();
    assert_eq!(
        writer.post(ADMIN_KEY, "dense-fixture", &earlier).await,
        (200, json!({"upserted":3,"deleted":0}))
    );
    assert_eq!(root.embedding.calls(), calls);
    assert_eq!(hosts::publication(&config).await.1.publication_id, before);
    check(&reader).await;
    assert_eq!(stored(&config, "root_id = 'gone'").await.num_rows(), 0);
    assert_eq!(
        stored(&config, "root_id = 'private'").await.num_rows(),
        sections.len()
    );
    assert_eq!(
        stored(&config, "root_id = 'same' AND tag = 'later'")
            .await
            .num_rows(),
        1
    );

    // Check issuance and use separately across a restart. A published
    // answer is still available with write permission alone.
    let keys = root.join("roles.toml");
    let original = std::fs::read_to_string(&config).unwrap();
    let post = async |body: &Value| writer.post(ADMIN_KEY, "dense-fixture", body).await;
    let large = |key: &Value| json!({"idempotency_key":key,"upserts":[book("gone")]});
    let too_large = (413, json!({"error":"row_too_large"}));
    for roles in [
        "roles=['write']",
        "roles=['write','admin']\nsources=['_api']",
    ] {
        std::fs::write(
            &keys,
            original.replace_exactly("roles=['write','admin']", roles, 1),
        )
        .unwrap();
        publish_keys(&keys);
        assert_eq!(
            post(&earlier).await,
            (200, json!({"upserted":3,"deleted":0}))
        );
        assert_eq!(post(&large(&pending)).await, too_large);
        let ordinary = super::lost_answers::write_key(&writer).await;
        assert_eq!(post(&large(&ordinary)).await, too_large);
        assert_eq!(root.embedding.calls(), calls);
        publish_keys(&config);
        assert_eq!(post(&large(&ordinary)).await, too_large);
        let small = json!({"idempotency_key":ordinary,"upserts":[row("small","ok")]});
        assert_eq!(post(&small).await.0, 200);
    }
    assert_eq!(
        post(&large(&pending)).await,
        (409, json!({"error":"idempotency_key_invalid"}))
    );
    // A second service can commit while this one is still embedding.
    let mut writer = writer;
    let other = another(&config, &root, address, "second").await;
    embed(&root, &["paused", "interrupted"]);
    let stale = (409, json!({"error":"idempotency_key_invalid"}));
    let upsert = |key: Value, text: &str| {
        json!({"idempotency_key":key,
        "upserts":[book("same"),{"id":"sibling","text":text}],
        "patches":[{"id":"private","tag":"old"}]})
    };
    let paused = upsert(super::lost_answers::write_key(&writer).await, "paused");
    root.embedding.hold();
    let (answer, before) = tokio::join!(writer.post(ADMIN_KEY, "dense-fixture", &paused), async {
        held(&root, "paused").await;
        let change = json!({"patches":[revoke("same")],"deletes":["other"]});
        assert_eq!(other.post(ADMIN_KEY, "dense-fixture", &change).await.0, 200);
        visible(&reader, "same", [false, true]).await;
        let before = hosts::publication(&config).await.1.publication_id;
        root.embedding.release();
        before
    });
    assert_eq!(answer, stale);
    assert_eq!(hosts::publication(&config).await.1.publication_id, before);

    // Lose the process before any receipt. Even a delete of an absent
    // sibling must fence the entire request on a fresh process.
    let interrupted = upsert(super::lost_answers::write_key(&writer).await, "interrupted");
    root.embedding.hold();
    tokio::select! {
        answer = writer.post(ADMIN_KEY, "dense-fixture", &interrupted) => panic!("{answer:?}"),
        () = held(&root, "interrupted") => {}
    }
    writer.child.kill().unwrap();
    drop(writer);
    root.embedding.release();
    let delete = json!({"deletes":["sibling"]});
    assert_eq!(other.post(ADMIN_KEY, "dense-fixture", &delete).await.0, 200);
    drop(other);
    let _spill = crate::common::park("api-memory");
    let writer = Writer::start(&config, &root, address).await;
    let before = hosts::publication(&config).await.1.publication_id;
    let data = objects(&config, "dataset.lance/data");
    assert_eq!(
        writer.post(ADMIN_KEY, "dense-fixture", &interrupted).await,
        stale
    );
    assert_eq!(hosts::publication(&config).await.1.publication_id, before);
    visible(&reader, "same", [false, true]).await;
    assert_eq!(stored(&config, "root_id = 'sibling'").await.num_rows(), 0);

    removed(&config, &data).await;
    // Both requests wait for one publication. A stale delete in the
    // second must refuse its upsert too, before any condition can skip it.
    let key = super::lost_answers::write_key(&writer).await;
    let second = json!({"idempotency_key":key,"upserts":[book("other")],
        "deletes":["same"],"conditions":{"same":never}});
    let first = json!({"upserts":[row("same","fresh")]});
    let post = async |body: &Value| writer.post(ADMIN_KEY, "dense-fixture", body).await;
    let lease = held_lease(&config).await;
    let files = objects(&config, "dataset.lance/data").len();
    let (a, b, ()) = tokio::join!(
        post(&first),
        async {
            staged(&config, files, 1).await;
            post(&second).await
        },
        async {
            enqueued(&writer, &config, files, 2).await;
            lease.release().await.unwrap();
        }
    );
    assert_eq!(a.0, 200);
    assert_eq!(b, stale);
    visible(&reader, "other", [false, false]).await;
    assert_eq!(stored(&config, "tag = 'fresh'").await.num_rows(), 1);
    drop(reader);
    drop(writer);
    std::fs::remove_dir_all(root).unwrap();
}

/// Wait for the writer to start reading before sending the next request.
async fn upload(writer: &Writer, namespace: &str, framing: &str) -> TcpStream {
    let host = writer.base.strip_prefix("http://").unwrap();
    let mut stream = TcpStream::connect(host).await.unwrap();
    let headers = format!(
        "POST /v1/namespaces/{namespace}/documents HTTP/1.1\r\nHost: {host}\r\n\
         Authorization: Bearer {}\r\nContent-Type: application/json\r\n\
         Expect: 100-continue\r\n{framing}\r\nConnection: close\r\n\r\n",
        secret(WRITE_KEY)
    );
    stream.write_all(headers.as_bytes()).await.unwrap();
    const READY: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
    let mut reply = [0; READY.len()];
    tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut reply))
        .await
        .expect("writer did not start reading the stream")
        .unwrap();
    assert_eq!(&reply, READY);
    stream
}

async fn finish(mut stream: TcpStream, rest: &str) -> String {
    stream.write_all(rest.as_bytes()).await.unwrap();
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.unwrap();
    answer
}

/// A complete request is checked before a pending schema change.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_checks_the_schema_without_an_unfinished_upload_on_storage() {
    let (_config, root, writer) = started("open = true").await;
    let first = json!({"upserts": [{"id": "first", "text": "first", "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let earlier = json!({"settings": {"attributes": {"r": "int"}}}).to_string();
    let stream = upload(
        &writer,
        "dense-fixture",
        &format!("Content-Length: {}", earlier.len()),
    )
    .await;
    let later = json!({"settings": {"attributes": {"r": "int"}},
        "upserts": [{"id": "x", "text": "x", "vector": vector(0, 1024), "r": 1}]});
    let answer = tokio::time::timeout(
        Duration::from_secs(5),
        writer.post(WRITE_KEY, "dense-fixture", &later),
    )
    .await;
    assert_eq!(
        answer.unwrap(),
        (400, json!({"error":"schema_change_with_rows"}))
    );
    let answer = finish(stream, &earlier).await;
    assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &later).await.0, 200);
    std::fs::remove_dir_all(root).unwrap();
}

/// A filter write is published after an earlier request that may write what
/// it matches, as it would be after the one slot: the document an earlier,
/// slower upsert writes is deleted by a later `delete_where`.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_a_later_filter_write_is_published_after_an_earlier_upsert_on_storage() {
    let (config, root, writer) = started("open = true").await;
    embed(&root, &["embedded text"]);
    let create = json!({"settings": {"attributes": {"team": "string"}},
        "upserts": [{"id": "d1", "text": "d1", "vector": vector(0, 1024), "team": "t1"}]});
    assert_eq!(
        writer.post(ADMIN_KEY, "dense-fixture", &create).await.0,
        200
    );
    root.embedding.hold();
    let earlier = json!({"upserts": [{"id": "d2", "text": "embedded text", "team": "t1"}]});
    let later = json!({"delete_where": {"field": "team", "op": "eq", "value": "t1"}});
    let (earlier, later) = tokio::join!(writer.post(ADMIN_KEY, "dense-fixture", &earlier), async {
        held(&root, "embedded text").await;
        let post = writer.post(ADMIN_KEY, "dense-fixture", &later);
        tokio::pin!(post);
        // Long enough for the later one to be published first if it could be.
        let early = tokio::time::timeout(Duration::from_secs(3), post.as_mut()).await;
        root.embedding.release();
        match early {
            Ok(answer) => answer,
            Err(_) => post.await,
        }
    });
    assert_eq!(earlier, (200, json!({"upserted": 1, "deleted": 0})));
    assert_eq!(later.0, 200, "{later:?}");
    assert_eq!(stored(&config, "team = 't1'").await.num_rows(), 0);
    std::fs::remove_dir_all(root).unwrap();
}

/// A slow upload must not occupy the slots or bytes needed by a complete write.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_completes_writes_during_uploads_on_storage() {
    let (config, root, writer) = started("open = true").await;
    let ns = "dense-fixture";
    let row = |id: &str| json!({"upserts": [{"id": id, "text": id, "vector": vector(0, 1024)}]});
    assert_eq!(writer.post(WRITE_KEY, ns, &row("gone")).await.0, 200);
    let mut results = Vec::new();
    for (count, length, same) in [
        (1, 4096, false),
        (1, 4096, true),
        (1, 256 << 20, false),
        (3, 256 << 20, false),
        (8, 4096, false),
    ] {
        let result = tokio::time::timeout(Duration::from_secs(5), async {
            let mut uploads = Vec::new();
            for i in 0..count {
                let other = format!("other-{i}");
                let mut stream = upload(
                    &writer,
                    if same { ns } else { &other },
                    &format!("Content-Length: {length}"),
                )
                .await;
                stream.write_all(b"{").await.unwrap();
                uploads.push(stream);
            }
            let status = writer.post(WRITE_KEY, ns, &row("small")).await.0;
            if same && status == 200 {
                let mut body = json!({"deletes":["disjoint"]}).to_string();
                body.push_str(&" ".repeat(length - body.len()));
                let answer = finish(uploads.pop().unwrap(), &body[1..]).await;
                assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
            }
            status
        })
        .await;
        results.push((count, length, result.ok()));
    }
    assert!(results.iter().all(|r| r.2 == Some(200)), "{results:?}");
    let late = row("gone").to_string();
    let mut stream = upload(&writer, ns, &format!("Content-Length: {}", late.len())).await;
    stream.write_all(&late.as_bytes()[..10]).await.unwrap();
    let deleted = tokio::time::timeout(
        Duration::from_secs(5),
        writer.post(WRITE_KEY, ns, &json!({"deletes":["gone"]})),
    )
    .await
    .unwrap();
    assert_eq!(deleted, (200, json!({"upserted":0,"deleted":1})));
    let answer = finish(stream, &late[10..]).await;
    assert!(
        answer.starts_with("HTTP/1.1 503")
            && answer.contains("retry-after: 1")
            && answer.ends_with(r#"{"error":"busy"}"#),
        "{answer}"
    );
    assert_eq!(stored(&config, "root_id = 'gone'").await.num_rows(), 0);

    let mut uploads = Vec::new();
    for _ in 0..16 {
        uploads.push(upload(&writer, ns, "Content-Length: 4096").await);
    }
    assert_eq!(
        writer.post(WRITE_KEY, ns, &row("extra")).await,
        (503, json!({"error":"busy"}))
    );
    std::fs::remove_dir_all(root).unwrap();
}

/// The bodies in preparation together stay within the largest body: one that
/// does not fit beside a body whose rows are still being embedded waits for
/// it, and one that fits does not.
#[tokio::test]
#[ignore = "real writer on local storage; scripts/ci"]
async fn identity_write_api_bodies_in_preparation_stay_within_the_largest_body_on_storage() {
    let (config, root) = setup_sized(Backend::Local, 0);
    let address = free_address();
    configure(&config, &address, "open = true");
    // A body of at most 256 KiB.
    let text = std::fs::read_to_string(&config).unwrap();
    let text = text
        .replace_exactly("threads=2", "threads=2\ndocument_max_bytes='64KiB'", 1)
        .replace_exactly(
            "coalescing_timer='10m'",
            "coalescing_timer='10m'\ngroup_max_bytes='256KiB'",
            1,
        );
    std::fs::write(&config, &text).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    embed(&root, &["embedded text"]);
    let row = |id: &str| json!({"id": id, "text": id, "vector": vector(0, 1024)});
    let first = json!({"upserts": [row("first")]});
    assert_eq!(writer.post(WRITE_KEY, "dense-fixture", &first).await.0, 200);
    let mut stream = upload(&writer, "dense-fixture", "Transfer-Encoding: chunked").await;
    let body = json!({"upserts": [row("streamed")]}).to_string();
    let start = format!("{:x}\r\n{body}\r\n", body.len());
    stream.write_all(start.as_bytes()).await.unwrap();

    let other = root.join("other.toml");
    std::fs::write(
        &other,
        text.replace_exactly("name = \"dense-fixture\"", "name = \"other\"", 1),
    )
    .unwrap();
    let small = json!({"upserts": [row("small")]});
    let answer = tokio::time::timeout(
        Duration::from_secs(10),
        writer.post(WRITE_KEY, "other", &small),
    )
    .await
    .expect("a streaming upload held back another namespace");
    assert_eq!(answer, (200, json!({"upserted": 1, "deleted": 0})));
    assert_eq!(stored(&other, "root_id = 'small'").await.num_rows(), 1);
    assert_eq!(stored(&config, "root_id = 'streamed'").await.num_rows(), 0);

    // A competing stream cannot take the whole budget while the first
    // stream holds even one unit. It releases its share without publishing.
    let limit = 256 << 10;
    let mut competing = json!({"upserts": [row("competing")]}).to_string();
    competing.push_str(&" ".repeat(limit - competing.len()));
    let chunks = futures::stream::iter([Ok::<_, std::io::Error>(competing)]);
    let refused = writer
        .documents("other")
        .bearer_auth(secret(WRITE_KEY))
        .header("Content-Type", "application/json")
        .body(reqwest::Body::wrap_stream(chunks))
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status(), 503);
    assert_eq!(refused.headers()["retry-after"], "1");
    assert_eq!(
        refused.json::<Value>().await.unwrap(),
        json!({"error":"busy"})
    );
    assert_eq!(stored(&other, "root_id = 'competing'").await.num_rows(), 0);

    // Once the other request is done, a single stream can use the whole limit.
    let padding = limit - body.len();
    let end = format!("{padding:x}\r\n{}\r\n0\r\n\r\n", " ".repeat(padding));
    let response = finish(stream, &end).await;
    assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    assert_eq!(stored(&config, "root_id = 'streamed'").await.num_rows(), 1);
    assert_eq!(stored(&other, "root_id = 'small'").await.num_rows(), 1);

    // Bodies whose length is mostly blanks: their rows are small. A row with
    // its vector takes about 20 KiB.
    let padded = |body: Value, kib: usize| {
        let body = body.to_string();
        format!("{}{}}}", &body[..body.len() - 1], " ".repeat(kib << 10))
    };
    let send = |body: String| {
        writer
            .documents("dense-fixture")
            .bearer_auth(secret(WRITE_KEY))
            .header("Content-Type", "application/json")
            .body(body)
            .send()
    };
    root.embedding.hold();
    let large = padded(
        json!({"upserts": [{"id": "large", "text": "embedded text"}]}),
        200,
    );
    // 201 + 40 units fit in 256, 201 + 120 do not.
    let fits = padded(json!({"upserts": [row("fits")]}), 20);
    let waits = padded(json!({"upserts": [row("waits")]}), 100);
    let (large, (fits, waits)) = tokio::join!(send(large), async {
        held(&root, "embedded text").await;
        let fits = tokio::time::timeout(Duration::from_secs(10), send(fits))
            .await
            .expect("a body that fits was held back")
            .unwrap();
        let post = send(waits);
        tokio::pin!(post);
        let early = tokio::time::timeout(Duration::from_secs(3), post.as_mut()).await;
        if let Ok(answer) = early {
            let answer = answer.unwrap();
            panic!(
                "a body over the bound was not held back: {} {}",
                answer.status(),
                answer.text().await.unwrap()
            );
        }
        root.embedding.release();
        (fits, post.await.unwrap())
    });
    for answer in [large.unwrap(), fits, waits] {
        assert_eq!(answer.status(), 200);
    }
    std::fs::remove_dir_all(root).unwrap();
}
