//! Process-wide metrics in the Prometheus text format, served on an opt-in
//! listener by the reader (`reader.http.metrics_listen`) and the writer
//! (`writer.serve.metrics_listen`).
//!
//! The endpoint has no authentication, so a label value is only ever a fixed
//! word or a number of the code: never a namespace, a principal, a document or
//! a query. Each label has a handful of values, which bounds the series.
use axum::{Router, http::header, routing::get};
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

/// Counters and histograms are kept in this many parts, each with its own
/// lock, and added up when rendered: concurrent requests updating one metric
/// do not wait for each other. A gauge, which `set` replaces, has one part.
const SHARDS: usize = 16;

/// The samples of one part: by the labels, written as in the exposition:
/// `route="mcp",code="200"`.
type Samples = BTreeMap<String, Value>;

/// One metric family: its name, help text and kind, and its samples.
#[derive(Debug)]
pub struct Metric {
    name: &'static str,
    help: &'static str,
    kind: Kind,
    shards: [Mutex<Samples>; SHARDS],
    /// Whether it is in the registry that `render` walks.
    registered: AtomicBool,
}
impl Metric {
    const fn new(name: &'static str, help: &'static str, kind: Kind) -> Self {
        Self {
            name,
            help,
            kind,
            shards: [const { Mutex::new(BTreeMap::new()) }; SHARDS],
            registered: AtomicBool::new(false),
        }
    }
    pub const fn counter(name: &'static str, help: &'static str) -> Self {
        Self::new(name, help, Kind::Counter)
    }
    pub const fn gauge(name: &'static str, help: &'static str) -> Self {
        Self::new(name, help, Kind::Gauge)
    }
    pub const fn histogram(name: &'static str, help: &'static str) -> Self {
        Self::new(name, help, Kind::Histogram)
    }
}

/// Upper bounds of every histogram, in seconds; one more slot counts the rest.
const BOUNDS: [f64; 13] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 120.0,
];

#[derive(Debug, Clone)]
enum Value {
    Number(i64),
    Histogram {
        counts: [u64; BOUNDS.len() + 1],
        sum: f64,
    },
}
impl Value {
    fn new(kind: Kind) -> Self {
        match kind {
            Kind::Histogram => Self::Histogram {
                counts: [0; BOUNDS.len() + 1],
                sum: 0.0,
            },
            Kind::Counter | Kind::Gauge => Self::Number(0),
        }
    }
    /// Adds the part `other` of the same sample.
    fn merge(&mut self, other: &Self) {
        match (self, other) {
            (Self::Number(number), Self::Number(more)) => *number = number.saturating_add(*more),
            (
                Self::Histogram { counts, sum },
                Self::Histogram {
                    counts: more,
                    sum: extra,
                },
            ) => {
                for (count, more) in counts.iter_mut().zip(more) {
                    *count += more;
                }
                *sum += extra;
            }
            _ => {}
        }
    }
}

/// The metrics updated at least once, for `render`; written once per metric.
static REGISTRY: Mutex<Vec<&'static Metric>> = Mutex::new(Vec::new());

thread_local! {
    /// The labels of the update in hand, written into a buffer of the thread:
    /// a sample that exists is updated without an allocation.
    static LABELS: RefCell<String> = const { RefCell::new(String::new()) };
    /// The part of the counters and histograms this thread updates.
    static SHARD: Cell<Option<usize>> = const { Cell::new(None) };
}

fn shard(metric: &Metric) -> &Mutex<Samples> {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    if matches!(metric.kind, Kind::Gauge) {
        return &metric.shards[0];
    }
    // A thread whose part is gone, as while its thread-locals are dropped,
    // writes into the first.
    let index = SHARD
        .try_with(|shard| {
            shard.get().unwrap_or_else(|| {
                let index = NEXT.fetch_add(1, Ordering::Relaxed) % SHARDS;
                shard.set(Some(index));
                index
            })
        })
        .unwrap_or(0);
    &metric.shards[index]
}

fn update(metric: &'static Metric, labels: &[(&str, &str)], change: impl FnOnce(&mut Value)) {
    // A metric's first sample is written under the registry's lock, with the
    // metric put into it: a scrape shows a family only with its samples, as
    // one lock over both did.
    let registering = (!metric.registered.load(Ordering::Acquire))
        .then(|| crate::sync::lock(&REGISTRY))
        .filter(|_| !metric.registered.load(Ordering::Acquire));
    with_key(labels, |key| {
        let mut samples = crate::sync::lock(shard(metric));
        if let Some(value) = samples.get_mut(key) {
            change(value);
        } else {
            let mut value = Value::new(metric.kind);
            change(&mut value);
            samples.insert(key.to_owned(), value);
        }
    });
    if let Some(mut registry) = registering {
        registry.push(metric);
        metric.registered.store(true, Ordering::Release);
    }
}

/// Runs `use_key` on `labels` written as in the exposition, in the thread's
/// buffer. A thread whose buffer is gone, as when a value of another
/// thread-local writes a metric as it is dropped, or in use, writes them into
/// a buffer of its own.
fn with_key<R>(labels: &[(&str, &str)], use_key: impl FnOnce(&str) -> R) -> R {
    fn write(key: &mut String, labels: &[(&str, &str)]) {
        key.clear();
        for (index, (name, value)) in labels.iter().enumerate() {
            if index > 0 {
                key.push(',');
            }
            let _ = write!(key, "{name}=\"{value}\"");
        }
    }
    let mut use_key = Some(use_key);
    let used = LABELS.try_with(|buffer| {
        let mut key = buffer.try_borrow_mut().ok()?;
        write(&mut key, labels);
        Some(use_key.take()?(&key))
    });
    if let Ok(Some(result)) = used {
        return result;
    }
    let mut key = String::new();
    write(&mut key, labels);
    let Some(use_key) = use_key else {
        unreachable!("the buffer was not used")
    };
    use_key(&key)
}

/// Adds to a counter, or to a gauge when `by` is negative.
pub fn add(metric: &'static Metric, labels: &[(&str, &str)], by: i64) {
    update(metric, labels, |value| {
        if let Value::Number(number) = value {
            *number = number.saturating_add(by);
        }
    });
}
pub fn set(metric: &'static Metric, labels: &[(&str, &str)], to: i64) {
    update(metric, labels, |value| {
        if let Value::Number(number) = value {
            *number = to;
        }
    });
}
pub fn observe(metric: &'static Metric, labels: &[(&str, &str)], elapsed: Duration) {
    let seconds = elapsed.as_secs_f64();
    update(metric, labels, |value| {
        if let Value::Histogram { counts, sum } = value {
            counts[BOUNDS.partition_point(|bound| *bound < seconds)] += 1;
            *sum += seconds;
        }
    });
}

pub(crate) fn render() -> String {
    let mut text = String::new();
    let mut metrics = crate::sync::lock(&REGISTRY).clone();
    metrics.sort_by_key(|metric| metric.name);
    metrics.dedup_by_key(|metric| metric.name);
    for metric in metrics {
        let kind = match metric.kind {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        };
        let name = metric.name;
        let _ = writeln!(text, "# HELP {name} {}\n# TYPE {name} {kind}", metric.help);
        let mut samples = Samples::new();
        for shard in &metric.shards {
            for (labels, value) in crate::sync::lock(shard).iter() {
                match samples.get_mut(labels) {
                    Some(sum) => sum.merge(value),
                    None => {
                        samples.insert(labels.clone(), value.clone());
                    }
                }
            }
        }
        for (labels, value) in &samples {
            let braces = |extra: &str| match (labels.is_empty(), extra.is_empty()) {
                (true, true) => String::new(),
                (true, false) => format!("{{{extra}}}"),
                (false, true) => format!("{{{labels}}}"),
                (false, false) => format!("{{{labels},{extra}}}"),
            };
            match value {
                Value::Number(number) => {
                    let _ = writeln!(text, "{name}{} {number}", braces(""));
                }
                Value::Histogram { counts, sum } => {
                    let mut total = 0;
                    for (index, count) in counts.iter().enumerate() {
                        total += count;
                        let bound = BOUNDS.get(index).map_or("+Inf".into(), f64::to_string);
                        let _ = writeln!(
                            text,
                            "{name}_bucket{} {total}",
                            braces(&format!("le=\"{bound}\""))
                        );
                    }
                    let _ = writeln!(text, "{name}_sum{} {sum}", braces(""));
                    let _ = writeln!(text, "{name}_count{} {total}", braces(""));
                }
            }
        }
    }
    text
}

/// Binds `address` and serves `GET /metrics` on it until the task is aborted.
pub async fn listen(address: &str, router: Router) -> std::io::Result<tokio::task::JoinHandle<()>> {
    let listener = tokio::net::TcpListener::bind(address).await?;
    Ok(tokio::spawn(crate::listener::serve(
        "metrics",
        listener,
        router,
        tokio_util::sync::CancellationToken::new(),
    )))
}

/// `GET /metrics`.
pub fn router() -> Router {
    Router::new().route(
        "/metrics",
        get(|| async {
            (
                [(
                    header::CONTENT_TYPE,
                    "text/plain; version=0.0.4; charset=utf-8",
                )],
                render(),
            )
        }),
    )
}

static TOOL_CALLS: Metric = Metric::counter(
    "fyrr_reader_tool_calls_total",
    "Reader tool calls by outcome, counting each query of a batch.",
);

pub(crate) const TOOLS: [&str; 4] = ["search", "fetch", "aggregate", "list_filters"];

/// Give Prometheus a zero sample before the first call of each kind.
pub(crate) fn init_tool_calls() {
    for tool in TOOLS {
        for outcome in [
            "with_hits",
            "without_hit",
            "incomplete",
            "refused",
            "failed",
        ] {
            add(&TOOL_CALLS, &[("tool", tool), ("outcome", outcome)], 0);
        }
    }
}

/// Only a complete answer can say that a query returned no hits.
#[derive(Clone, Copy, Default)]
pub(crate) enum ToolOutcome {
    /// Number of queries that found at least one match.
    Complete(u32),
    Incomplete,
    #[default]
    Refused,
    Failed,
}

impl ToolOutcome {
    pub(crate) fn error(code: fyrr_core::mcp::ErrorCode) -> Self {
        use fyrr_core::mcp::ErrorCode::*;
        match code {
            InvalidArgument
            | AuthorizationUnavailable
            | RateLimited
            | StaleCursor
            | ScanLimitExceeded
            | Busy => Self::Refused,
            StorageUnavailable
            | IncompatibleIndex
            | DeadlineExceeded
            | Cancelled
            | EmbeddingProviderRefused => Self::Failed,
        }
    }

    pub(crate) fn search(
        output: &fyrr_core::mcp::SearchOutput,
        ranked_hits: Option<u32>,
        reader_live: bool,
    ) -> Self {
        // Empty selections and text-only readers can report dense degradation
        // on the wire even though no embedding request was needed.
        let dense_expected = reader_live && ranked_hits.is_some();
        let degraded = output
            .metadata
            .degraded
            .iter()
            .any(|lane| *lane != fyrr_core::mcp::Lane::Dense || dense_expected);
        if output.truncated.is_some() || degraded {
            return Self::Incomplete;
        }
        Self::Complete(ranked_hits.unwrap_or_else(|| u32::from(!output.hits.is_empty())))
    }

    pub(crate) fn record(self, tool: &'static str, queries: usize) {
        let count = |outcome, n| {
            if n > 0 {
                add(&TOOL_CALLS, &[("tool", tool), ("outcome", outcome)], n);
            }
        };
        let total = queries as i64;
        match self {
            Self::Complete(hits) => {
                count("with_hits", i64::from(hits));
                count("without_hit", total - i64::from(hits));
            }
            Self::Incomplete => count("incomplete", total),
            Self::Refused => count("refused", total),
            Self::Failed => count("failed", total),
        }
    }
}

pub(crate) static HTTP_REQUESTS: Metric = Metric::histogram(
    "fyrr_reader_http_request_duration_seconds",
    "HTTP requests by route and status code, with their latency.",
);
pub(crate) static QUEUE_WAIT: Metric = Metric::histogram(
    "fyrr_reader_queue_wait_seconds",
    "Time from the arrival of a request to the start of its execution.",
);
pub(crate) static MIRROR_HITS: Metric = Metric::counter(
    "fyrr_reader_mirror_hits_total",
    "Reads answered from the local mirror.",
);
pub(crate) static OBJECT_STORE_REQUESTS: Metric = Metric::counter(
    "fyrr_reader_object_store_requests_total",
    "Reads the mirror sent to the object store.",
);
pub(crate) static OBJECT_STORE_BYTES: Metric = Metric::counter(
    "fyrr_reader_object_store_bytes_total",
    "Bytes the mirror read from the object store.",
);
pub(crate) static MIRROR_BYTES: Metric = Metric::gauge(
    "fyrr_reader_mirror_bytes",
    "Bytes of the local mirrors, as last measured.",
);
pub(crate) static MIRROR_EVICTIONS: Metric = Metric::counter(
    "fyrr_reader_mirror_evictions_total",
    "Mirror files removed to make room.",
);
pub(crate) static OPEN_NAMESPACES: Metric = Metric::gauge(
    "fyrr_reader_open_namespaces",
    "Namespaces the reader holds open.",
);
pub(crate) static ADMISSION_BUILD: Metric = Metric::histogram(
    "fyrr_reader_admission_build_seconds",
    "Row mask builds of a grant, by whether a source is retired (`retired`): the scan under \
     the permission predicate and the mask, without the reservation settled after it.",
);
pub(crate) static ADMISSION_ROWS: Metric = Metric::counter(
    "fyrr_reader_admission_rows_total",
    "Rows the row mask builds admitted, by whether a source is retired.",
);
pub(crate) static PARTITION_WALK: Metric = Metric::histogram(
    "fyrr_reader_partition_walk_seconds",
    "Walks of the vector index for the partition maps of a grant, by phase: `roots` takes \
     the roots the generation opened at its first binding (and their files' mirror copy), \
     `table` reads every partition once per generation, `count` counts a grant's rows from \
     that table, `partitions` reads and counts by row where the table cannot be used.",
);
pub(crate) static PARTITION_WALK_PARTITIONS: Metric = Metric::counter(
    "fyrr_reader_partition_walk_partitions_total",
    "Partitions the walks for the partition maps read.",
);
pub(crate) static PARTITION_WALK_ROWS: Metric = Metric::counter(
    "fyrr_reader_partition_walk_rows_total",
    "Row IDs of partition files the walks for the partition maps checked.",
);
pub(crate) static DENSE_PARTITIONS: Metric = Metric::counter(
    "fyrr_reader_dense_partitions_searched_total",
    "Vector index partitions that searches by partition map searched, over every segment.",
);
pub(crate) static FILTER_MASK: Metric = Metric::histogram(
    "fyrr_reader_filter_mask_seconds",
    "Row masks of a request, by kind: `filter` (the filter of a search), `contains` (its \
     `contains` and phrase conditions) and `fetch` (the rows a fetch locates).",
);
pub(crate) static FILTER_MASK_ROWS: Metric = Metric::counter(
    "fyrr_reader_filter_mask_rows_total",
    "Rows of the request row masks that the grant admits, by kind; a fetch counts no \
     located row outside the grant, and none when it falls back to the whole grant.",
);
pub(crate) static QUERY_EMBEDDING_CACHE: Metric = Metric::counter(
    "fyrr_reader_query_embedding_cache_total",
    "Query embedding cache lookups, by outcome: `hit` or `miss`.",
);
pub(crate) static QUERY_EMBEDDING_CALLS: Metric = Metric::counter(
    "fyrr_reader_query_embedding_calls_total",
    "Live query embedding HTTP calls sent to the provider, retries included.",
);
pub(crate) static QUERY_EMBEDDING_RETRIES: Metric = Metric::counter(
    "fyrr_reader_query_embedding_retries_total",
    "Live query embedding HTTP calls retried after a transient failure.",
);

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::Poll;

    static LATENCY: Metric = Metric::histogram("test_latency_seconds", "A test.");

    #[test]
    fn histogram_buckets_are_cumulative_and_end_at_infinity() {
        observe(&LATENCY, &[("route", "a")], Duration::from_millis(5));
        observe(&LATENCY, &[("route", "a")], Duration::from_secs(500));
        let text = render();
        for line in [
            "test_latency_seconds_bucket{route=\"a\",le=\"0.005\"} 1\n",
            "test_latency_seconds_bucket{route=\"a\",le=\"120\"} 1\n",
            "test_latency_seconds_bucket{route=\"a\",le=\"+Inf\"} 2\n",
            "test_latency_seconds_count{route=\"a\"} 2\n",
        ] {
            assert!(text.contains(line), "{line}\n{text}");
        }
    }

    /// A local measurement for #925, not a check: the time of one update with
    /// 64 threads updating at once, as the requests of a busy reader do. Run
    /// by `scripts/ci --row=units --case=<this case>`; it appends to
    /// `target/metrics-bench.txt`.
    #[test]
    #[ignore = "a measurement"]
    #[allow(clippy::print_stderr)]
    fn update_microbench() {
        static BENCH_LATENCY: Metric = Metric::histogram("bench_latency_seconds", "A bench.");
        static BENCH_COUNT: Metric = Metric::counter("bench_total", "A bench.");
        static BENCH_WAIT: Metric = Metric::histogram("bench_wait_seconds", "A bench.");
        static BENCH_GAUGE: Metric = Metric::gauge("bench_gauge", "A bench.");
        const THREADS: usize = 64;
        const UPDATES: u32 = 20_000;
        // One histogram, one counter, and four metrics in turn, as a request
        // updates several.
        for (name, mode) in [("histogram", 0), ("counter", 1), ("four metrics", 2)] {
            let started = std::time::Instant::now();
            std::thread::scope(|scope| {
                for thread in 0..THREADS {
                    scope.spawn(move || {
                        let code = if thread % 2 == 0 { "200" } else { "503" };
                        for update in 0..UPDATES {
                            let which = if mode == 2 { update % 4 } else { mode };
                            match which {
                                0 => observe(
                                    &BENCH_LATENCY,
                                    &[("route", "query"), ("code", code)],
                                    Duration::from_millis(3),
                                ),
                                1 => add(&BENCH_COUNT, &[("outcome", code)], 1),
                                2 => observe(&BENCH_WAIT, &[], Duration::from_micros(80)),
                                _ => set(&BENCH_GAUGE, &[], i64::from(update)),
                            }
                        }
                    });
                }
            });
            let total = started.elapsed();
            let updates = u32::try_from(THREADS).unwrap() * UPDATES;
            let line = format!(
                "{name}: {THREADS} threads, {:?} per update across them, {:?} of thread time each\n",
                total / updates,
                total * u32::try_from(THREADS).unwrap() / updates
            );
            eprint!("{line}");
            // The CI runner keeps no output of a passing case.
            let out = concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/../../target/metrics-bench.txt"
            );
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(out)
                .unwrap();
            std::io::Write::write_all(&mut file, line.as_bytes()).unwrap();
        }
    }

    /// Updates from many threads land in different parts of a counter and a
    /// histogram; the endpoint shows their sum.
    #[test]
    fn updates_of_many_threads_are_rendered_as_their_sum() {
        static MANY: Metric = Metric::counter("test_many_total", "A test.");
        static MANY_LATENCY: Metric = Metric::histogram("test_many_seconds", "A test.");
        std::thread::scope(|scope| {
            for _ in 0..40 {
                scope.spawn(|| {
                    for _ in 0..25 {
                        add(&MANY, &[("outcome", "ok")], 1);
                        observe(&MANY_LATENCY, &[], Duration::from_millis(1));
                    }
                });
            }
        });
        let text = render();
        assert!(
            text.contains("test_many_total{outcome=\"ok\"} 1000\n"),
            "{text}"
        );
        assert!(text.contains("test_many_seconds_count 1000\n"), "{text}");
        assert_eq!(text.matches("# TYPE test_many_total counter").count(), 1);
    }

    /// A metric written by a thread-local value as its thread drops it, after
    /// the thread's label buffer is gone, is counted: the update does not
    /// panic in the destructor, which would abort the process.
    #[test]
    fn a_metric_written_while_thread_locals_are_dropped_is_counted() {
        static LATE: Metric = Metric::counter("test_late_total", "A test.");
        struct WritesWhenDropped;
        impl Drop for WritesWhenDropped {
            fn drop(&mut self) {
                add(&LATE, &[("when", "dropped")], 1);
            }
        }
        thread_local!(static GUARD: WritesWhenDropped = const { WritesWhenDropped });
        std::thread::spawn(|| {
            // Its destructor is registered before the label buffer's, so it
            // runs after that one.
            GUARD.with(|_| {});
            add(&LATE, &[("when", "running")], 1);
        })
        .join()
        .unwrap();
        let text = render();
        assert!(
            text.contains("test_late_total{when=\"running\"} 1\n"),
            "{text}"
        );
        assert!(
            text.contains("test_late_total{when=\"dropped\"} 1\n"),
            "{text}"
        );
    }

    /// The metrics listener serves through the one accept loop: a scrape after
    /// an accept error is answered, and aborting the task closes the port.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_scrape_after_an_accept_error_is_answered() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/metrics", listener.local_addr().unwrap());
        let (fault, mut faults) = tokio::sync::mpsc::unbounded_channel::<std::io::Error>();
        let task = tokio::spawn(crate::listener::serve_from(
            "metrics",
            move |cx| match faults.poll_recv(cx) {
                Poll::Ready(Some(error)) => Poll::Ready(Err(error)),
                _ => listener.poll_accept(cx).map_ok(|(socket, _)| socket),
            },
            router(),
            tokio_util::sync::CancellationToken::new(),
        ));
        // No idle connection, so every scrape needs a new accept.
        let client = reqwest::Client::builder()
            .no_proxy()
            .pool_max_idle_per_host(0)
            .build()
            .unwrap();
        let scrape = || async { client.get(&url).send().await?.error_for_status() };
        scrape().await.unwrap();
        fault.send(std::io::Error::from_raw_os_error(24)).unwrap();
        scrape().await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(scrape().await.unwrap_err().is_connect());
    }
}
