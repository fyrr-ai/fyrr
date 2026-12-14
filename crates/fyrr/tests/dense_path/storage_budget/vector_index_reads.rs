//! The storage requests of cold queries, counts and listings on a merged
//! vector index.
use super::*;

/// Rows per request, requests, and rows per partition of the merged-index
/// fixture below. Eight bits of a 1,024-dimension vector make a file of
/// partitions of 6,000 rows larger than the 2 MiB below which the mirror copies
/// a file whole, and partitions of 32 rows make it many of them, as 3,000,000
/// rows of 550 are.
const MERGED_REQUEST_ROWS: usize = 2000;
const MERGED_REQUESTS: usize = 3;
const MERGED_PARTITION_ROWS: usize = 32;
/// Storage requests to the files of the vector index by the first dense query
/// of a reader on an empty mirror, after `writer maintain` merged the index of
/// `MERGED_REQUESTS * MERGED_REQUEST_ROWS` rows. The two files come whole, a
/// request each, so the number does not grow with the partitions; paged, the
/// admission read every partition of the merged index in small ranged
/// requests (hundreds here, 26,000 at 3,000,000 rows). The requests for pages
/// of the data files, which vary with the order of concurrent reads, are not
/// counted.
const MERGED_COLD_DENSE_BUDGET: usize = 4;
/// The same of an HTTP reader process from its start, with its warming.
const MERGED_COLD_DENSE_HTTP_BUDGET: usize = 2;
/// The same at the start of an HTTP reader without a mirror, which its warming
/// finds out (4), and after a fetch, which opens the roots of the index.
const NO_MIRROR_START_BUDGET: usize = 20;
/// Without room for a whole copy, Lance reads contiguous windows into its
/// native cache. On local storage this took 79 requests, down from 404.
const NO_ROOM_INDEX_REQUESTS: usize = 128;

/// A row near one of eight directions, a little apart from its neighbors.
fn merged_vector(row: usize) -> Vec<f32> {
    (0..1024)
        .map(|d| {
            (((row % 8 + 1) * (d + 3)) as f32 * 0.37).sin()
                + 0.15 * (((row + 1) * (d + 11)) as f32 * 0.73).sin()
        })
        .collect()
}

#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn a_cold_dense_query_on_a_merged_vector_index_stays_within_its_storage_request_budget() {
    use super::write_service::{READ_KEY, WRITE_KEY, Writer, configure, secret};
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "");
    // The index files fit the mirror whole.
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &config,
        text.replace_exactly(
            "mirror_max_bytes = 16777216",
            "mirror_max_bytes = 268435456",
            1,
        ),
    )
    .unwrap();
    let writer = Writer::start(&config, &root, address).await;
    for request in 0..MERGED_REQUESTS {
        let rows: Vec<Value> = (0..MERGED_REQUEST_ROWS)
            .map(|n| {
                let row = request * MERGED_REQUEST_ROWS + n;
                json!({"id": format!("r{row}"), "text": format!("alpha{row}"),
                       "readers": ["grp:allow", "usr:x"], "vector": merged_vector(row)})
            })
            .collect();
        let mut body = json!({"upserts": rows});
        if request == 0 {
            body["settings"] = json!({
                "dense_partition_rows": MERGED_PARTITION_ROWS,
                "dense_rq_bits": 8,
            });
        }
        assert_eq!(
            writer.post(WRITE_KEY, "dense-fixture", &body).await,
            (200, json!({"upserted": MERGED_REQUEST_ROWS, "deleted": 0}))
        );
    }
    drop(writer);
    let segments = || async {
        super::hosts::publication(&config)
            .await
            .1
            .indexes
            .iter()
            .filter(|index| index.name == "vector_idx")
            .count()
    };
    assert_eq!(segments().await, MERGED_REQUESTS, "one segment per request");
    // With the key that the HTTP reader below is asked with: the identity it
    // publishes binds the keys it has.
    let maintained = super::hosts::worker_command(&config)
        .args(["writer", "maintain"])
        .env("FYRR_TEST_READ_KEY", secret(READ_KEY))
        .output()
        .unwrap();
    assert!(maintained.status.success(), "{}", report(&maintained));
    assert_eq!(segments().await, 1, "maintenance merged the segments");

    // A reader process that opens and answers one search runs no background
    // warming, so the files it reads are those of the query and its admission.
    root.embedding.insert_both("zzprobe", merged_vector(5));
    let (_, manifest) = super::hosts::publication(&config).await;
    let loaded = fyrr_core::config::load(&config).unwrap();
    let (store, namespace) = fyrr_reader::storage::namespace_store(&loaded.config).unwrap();
    let uuids: Vec<_> = manifest
        .indexes
        .iter()
        .filter(|index| index.name == "vector_idx")
        .map(|index| format!("/_indices/{}/", index.uuid))
        .collect();
    // The keys the object-store diagnostics log gives the files of the vector index,
    // in the dataset: a sidecar under `pages/` names the index too (#105).
    let index_keys: Vec<String> = {
        use futures::TryStreamExt;
        store
            .list(Some(&namespace.clone().join("dataset.lance")))
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .into_iter()
            .filter(|object| {
                uuids
                    .iter()
                    .any(|uuid| object.location.as_ref().contains(uuid))
            })
            .map(|object| {
                fyrr_core::limits::digest(object.location.as_ref().as_bytes())
                    .trim_start_matches("sha256:")
                    .to_owned()
            })
            .collect()
    };
    assert_eq!(index_keys.len(), 2, "an index file and an auxiliary file");
    // The requests of one cold search of `config` to each file of the vector index.
    let cold = |config: &Path, name: &str| -> Vec<usize> {
        let log = root.join(format!("{name}.jsonl"));
        let search = super::hosts::worker_command(config)
            .args(["reader", "search", "zzprobe", "--limit", "10"])
            .env("FYRR_OBJECT_STORE_DIAGNOSTICS", &log)
            .output()
            .unwrap();
        assert!(search.status.success(), "{}", report(&search));
        let answer: Value = serde_json::from_slice(&search.stdout).unwrap();
        assert_eq!(answer["hits"].as_array().unwrap().len(), 10, "{answer}");
        assert_eq!(answer["hits"][0]["root_id"], "r5", "{answer}");
        let text = std::fs::read_to_string(&log).unwrap();
        let records: Vec<Value> = text
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|record| index_keys.iter().any(|key| record["key_sha256"] == *key))
            .collect();
        assert!(
            records.iter().all(|record| record["method"] == "GET"),
            "a head of an index file: {records:?}"
        );
        index_keys
            .iter()
            .map(|key| {
                records
                    .iter()
                    .filter(|record| record["key_sha256"] == *key)
                    .count()
            })
            .collect()
    };

    let requests = cold(&config, "cold-query");
    eprintln!(
        "budget cold dense query on a merged vector index: {requests:?} requests to its files (budget {MERGED_COLD_DENSE_BUDGET})"
    );
    assert!(
        requests.iter().all(|count| *count >= 1),
        "each file of the index is read: {requests:?}"
    );
    assert!(
        requests.iter().sum::<usize>() <= MERGED_COLD_DENSE_BUDGET,
        "the first dense query made {requests:?} storage requests to the vector index, budget {MERGED_COLD_DENSE_BUDGET}"
    );

    // A mirror too small for the index files still benefits from windowed reads.
    let small = root.join("small.toml");
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(
        &small,
        text.replace_exactly(
            "mirror_max_bytes = 268435456",
            "mirror_max_bytes = 1000000",
            1,
        )
        .replace_exactly(
            &root.join("mirror").display().to_string(),
            &root.join("mirror-small").display().to_string(),
            1,
        ),
    )
    .unwrap();
    let requests = cold(&small, "cold-query-small");
    eprintln!(
        "budget cold dense query, mirror too small: {requests:?} requests to the vector index files (bound {NO_ROOM_INDEX_REQUESTS})"
    );
    assert!(
        requests.iter().sum::<usize>() <= NO_ROOM_INDEX_REQUESTS,
        "{requests:?} requests to the vector index files, at most {NO_ROOM_INDEX_REQUESTS}"
    );

    // An HTTP reader, whose warming reads the files whole too, by the time of
    // its first dense query: over a mirror it asks for each once, whether the
    // query comes at once or after the warming, and a fetch adds nothing.
    let text = std::fs::read_to_string(&config).unwrap();
    for (mirror, phase, start_budget) in [
        ("268435456", "at once", MERGED_COLD_DENSE_HTTP_BUDGET),
        ("268435456", "warm", MERGED_COLD_DENSE_HTTP_BUDGET),
        ("0", "no mirror", NO_MIRROR_START_BUDGET),
    ] {
        let seen = Seen::default();
        let text = text
            .replace_exactly("# fyrr-test-head-check = every", "", 1)
            .replace_exactly(
                "mirror_max_bytes = 268435456",
                &format!("mirror_max_bytes = {mirror}"),
                1,
            )
            .replace_exactly(
                &root.join("mirror").display().to_string(),
                &root
                    .join(format!("mirror-http-{}", phase.replace(' ', "-")))
                    .display()
                    .to_string(),
                1,
            );
        let (observed, stop, _observer) = behind(root.join("http.toml"), &text, seen.hook());
        let mut reader = super::http_reader::Reader::start_http(&observed, &root).await;
        let of_vector = || {
            seen.since(0)
                .1
                .iter()
                .filter(|read| uuids.iter().any(|uuid| read.contains(uuid)))
                .count()
        };
        let ask = async |name: &str, arguments: Value| {
            super::mcp::body(reader.call(&secret(READ_KEY), 1, name, arguments).await)
        };
        // Cold reads on a loaded host can outlast the default 10 s deadline.
        if phase != "at once" {
            let fetch = json!({"source_id": "_api", "root_id": "r5", "deadline_ms": 120_000});
            assert_eq!(ask("fetch", fetch).await["documents"][0]["root_id"], "r5");
            seen.settle();
            let requests = of_vector();
            eprintln!("budget cold HTTP start, {phase}: {requests} requests to the vector index");
            assert!(requests <= start_budget, "{phase}: {requests} at the start");
        }
        let dense = json!({"vector": merged_vector(5), "limit": 10, "deadline_ms": 120_000});
        let before = of_vector();
        let answer = ask("search", dense).await;
        assert_eq!(answer["hits"][0]["root_id"], "r5");
        seen.settle();
        let requests = of_vector();
        if mirror == "0" {
            let reads = requests - before;
            let stages = &answer["metadata"]["telemetry"]["stage_s3_requests"];
            assert!(
                reads > 0 && stages["admission"].as_u64().unwrap() >= reads as u64,
                "admission must account for {reads} vector reads: {stages}"
            );
        }
        eprintln!("budget cold HTTP dense query, {phase}: {requests} requests to the vector index");
        assert!(
            requests
                <= if mirror == "0" {
                    NO_ROOM_INDEX_REQUESTS
                } else {
                    start_budget
                },
            "{phase}: {requests} through the first dense query"
        );
        stop.store(true, std::sync::atomic::Ordering::SeqCst);
        reader.stop().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}

/// Storage requests, other than the version check's, of the first counts and
/// listings of a subject over `COUNTED_ROWS` rows, on an HTTP reader without a
/// mirror. They run in this order on one reader: the listings find the index
/// pages and the file metadata that the counts of the same subject left in
/// memory, but no row mask. The namespace is written through the API, so the
/// counts read no document key (#1063); the first listing reads the key pages
/// itself, one request more than when a count had read them.
const COUNT_BUDGETS: [(&str, usize); 9] = [
    ("a subject's first count", 2),
    ("its first filtered count", 3),
    ("its first list_filters", 2),
    ("its first count under a filter no index answers", 5),
    ("a subject's first listing page", 8),
    ("its second listing page", 4),
    ("its next page by document key", 10),
    ("an empty page by document key", 0),
    ("an empty page past the last document", 2),
];
const COUNTED_ROWS: usize = 2000;

/// `COUNTED_ROWS` rows, half of them readable, and the configuration of an
/// observed HTTP reader of them, without a mirror and without live embeddings.
struct Counted {
    config: PathBuf,
    root: FixtureRoot,
    /// The directories of the built-in vector index.
    vector: Vec<String>,
    seen: Seen,
    stop: Arc<AtomicBool>,
    _observer: super::boundary::ProxyGuard,
}

async fn counted() -> Counted {
    use super::write_service::{WRITE_KEY, Writer, configure};
    let (config, root) = setup_on(Backend::Local);
    let address = free_address();
    configure(&config, &address, "");
    let text = std::fs::read_to_string(&config)
        .unwrap()
        .replace_exactly("# fyrr-test-head-check = every", "", 1)
        .replace_exactly("mirror_max_bytes = 16777216", "mirror_max_bytes = 0", 1)
        // Text alone has no dense lane.
        .replace_exactly("reader_live = true", "reader_live = false", 1)
        // The longest interval of a reader: no check of its own during the test.
        .replace_exactly("[reader]", "[reader]\nversion_check_interval = '30s'", 1);
    std::fs::write(&config, &text).unwrap();
    let writer = Writer::start(&config, &root, address).await;
    let upserts: Vec<Value> = (0..COUNTED_ROWS)
        .map(|n| {
            json!({"id": format!("r{n}"), "text": format!("alpha{n}"), "n": n,
                   "note": format!("note{n}"), "readers": [if n % 2 == 0 {"usr:x"} else {"usr:nobody"}],
                   "vector": merged_vector(n), "image": merged_vector(n)[..8]})
        })
        .collect();
    let settings = json!({"dense_partition_rows": MERGED_PARTITION_ROWS,
                          "vectors": {"image": {"dimensions": 8}},
                          "attributes": {"n": "int", "note": "string"}});
    assert_eq!(
        writer
            .post(
                WRITE_KEY,
                "dense-fixture",
                &json!({"settings": settings, "upserts": upserts})
            )
            .await,
        (200, json!({"upserted": COUNTED_ROWS, "deleted": 0}))
    );
    drop(writer);
    let (_, manifest) = super::hosts::publication(&config).await;
    let vector: Vec<String> = manifest
        .indexes
        .iter()
        .filter(|index| index.name == "vector_idx")
        .map(|index| format!("/_indices/{}/", index.uuid))
        .collect();
    assert!(!vector.is_empty());

    let seen = Seen::default();
    let (config, stop, _observer) = behind(root.join("observed.toml"), &text, seen.hook());
    Counted {
        config,
        root,
        vector,
        seen,
        stop,
        _observer,
    }
}

impl Counted {
    /// A reader process that has answered nothing yet.
    async fn reader(&self) -> super::http_reader::Reader {
        let reader = super::http_reader::Reader::start_http(&self.config, &self.root).await;
        self.seen.settle();
        reader
    }
    /// How many of `requests` are to the built-in vector index.
    fn of_vector(&self, requests: &[String]) -> usize {
        requests
            .iter()
            .filter(|read| self.vector.iter().any(|index| read.contains(index)))
            .count()
    }
}

/// A count and a listing read under the permission predicate: they build no row
/// mask, which would scan the row ids of the subject and walk every partition of
/// the vector index.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
async fn a_count_and_a_listing_read_no_vector_index() {
    use super::write_service::{READ_KEY, secret};
    let counted = counted().await;
    let mut reader = counted.reader().await;
    let count = json!([{"op": "count"}]);
    let filter = json!({"field": "n", "op": "lt", "value": 10});
    let page = |offset: usize, after: &str| {
        json!({"order_by": [{"field": "source_id", "direction": "asc"},
                            {"field": "root_id", "direction": "asc"}],
               "filter": {"field": "root_id", "op": "gt", "value": after},
               "offset": offset, "limit": 100, "output": "metadata"})
    };
    let mut first = page(0, "");
    first.as_object_mut().unwrap().remove("filter");
    let mut second = first.clone();
    second["offset"] = json!(100);
    let counts = [
        (
            "aggregate",
            json!({"aggregations": count}),
            COUNTED_ROWS / 2,
        ),
        (
            "aggregate",
            json!({"aggregations": count, "filter": filter}),
            5,
        ),
        ("list_filters", json!({}), 0),
        (
            "aggregate",
            json!({"aggregations": count,
                   "filter": {"field": "note", "op": "contains", "value": "98"}}),
            (0..COUNTED_ROWS)
                .filter(|n| n % 2 == 0 && n.to_string().contains("98"))
                .count(),
        ),
        ("search", first, 100),
        ("search", second, 100),
        ("search", page(0, "r1178"), 100),
        ("search", page(0, "r999"), 0),
        ("search", page(100, "r99"), 0),
    ];
    for ((phase, budget), (name, arguments, expected)) in COUNT_BUDGETS.into_iter().zip(counts) {
        let mark = counted.seen.len();
        let answer = super::mcp::body(reader.call(&secret(READ_KEY), 1, name, arguments).await);
        if name == "aggregate" {
            assert_eq!(answer["groups"][0]["values"], json!([expected]), "{phase}");
        } else if name == "search" {
            assert_eq!(
                answer["hits"].as_array().unwrap().len(),
                expected,
                "{phase}"
            );
        }
        let (heads, others) = counted.seen.since(mark);
        let others: Vec<_> = others
            .into_iter()
            .filter(|read| !read.ends_with("/api-keys.json"))
            .collect();
        let of_vector = counted.of_vector(&others);
        within(phase, (heads, others), budget, 1);
        assert_eq!(of_vector, 0, "{phase} read the vector index");
    }
    counted
        .stop
        .store(true, std::sync::atomic::Ordering::SeqCst);
    reader.stop().await;
    std::fs::remove_dir_all(counted.root).unwrap();
}

/// The requests that open the roots of the vector index without a mirror, which
/// the first request of a generation that reads rows makes, as main does.
const ROOT_REQUESTS: usize = 6;

/// A fetch and a search that does not probe the index of the built-in vector
/// build the row mask of their subject and no partition maps, which would walk
/// every partition of that index; they open its roots only. Each is the first
/// request of a reader without a mirror, so nothing an earlier one left in
/// memory hides a read.
#[tokio::test]
#[ignore = "real writer and reader executables on local storage; scripts/ci"]
#[allow(clippy::print_stderr)]
async fn only_a_dense_search_walks_the_vector_index() {
    use super::write_service::{READ_KEY, secret};
    let counted = counted().await;
    let near = merged_vector(4);
    let named = json!({"vector": near[..8], "vector_attribute": "image"});
    let first = [
        ("fetch", json!({"source_id": "_api", "root_id": "r4"})),
        ("full-text search", json!({"query": "alpha4"})),
        ("named-vector search", named),
        ("exact search", json!({"vector": near, "exact": true})),
        ("dense search", json!({"vector": near})),
    ];
    for (phase, arguments) in first {
        let mut reader = counted.reader().await;
        let mark = counted.seen.len();
        let (name, rows) = match phase {
            "fetch" => ("fetch", "documents"),
            _ => ("search", "hits"),
        };
        let answer = super::mcp::body(reader.call(&secret(READ_KEY), 1, name, arguments).await);
        assert_eq!(answer[rows][0]["root_id"], "r4", "{phase}: {answer}");
        let (_, others) = counted.seen.since(mark);
        let of_vector = counted.of_vector(&others);
        eprintln!("budget a subject's first {phase}: {of_vector} requests to the vector index");
        if phase == "dense search" {
            assert!(of_vector > ROOT_REQUESTS, "{phase}: {others:#?}");
        } else {
            // The first binding opens the roots, as main's does.
            assert_eq!(of_vector, ROOT_REQUESTS, "{phase}: {others:#?}");
        }
        reader.stop().await;
    }
    counted
        .stop
        .store(true, std::sync::atomic::Ordering::SeqCst);
    std::fs::remove_dir_all(counted.root).unwrap();
}
