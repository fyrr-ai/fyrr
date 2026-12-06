//! Process-wide metrics in the Prometheus text format, served on an opt-in
//! listener by the reader (`reader.http.metrics_listen`) and the writer
//! (`writer.serve.metrics_listen`).
//!
//! The endpoint has no authentication, so a label value is only ever a fixed
//! word or a number of the code: never a namespace, a principal, a document or
//! a query. Each label has a handful of values, which bounds the series.
use axum::{Router, http::header, routing::get};
use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Clone, Copy, Debug)]
enum Kind {
    Counter,
    Gauge,
    Histogram,
}

/// One metric family: its name, help text and kind.
#[derive(Debug)]
pub struct Metric {
    name: &'static str,
    help: &'static str,
    kind: Kind,
}
impl Metric {
    pub const fn counter(name: &'static str, help: &'static str) -> Self {
        Self {
            name,
            help,
            kind: Kind::Counter,
        }
    }
    pub const fn gauge(name: &'static str, help: &'static str) -> Self {
        Self {
            name,
            help,
            kind: Kind::Gauge,
        }
    }
    pub const fn histogram(name: &'static str, help: &'static str) -> Self {
        Self {
            name,
            help,
            kind: Kind::Histogram,
        }
    }
}

/// Upper bounds of every histogram, in seconds; one more slot counts the rest.
const BOUNDS: [f64; 13] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 120.0,
];

enum Value {
    Number(i64),
    Histogram {
        counts: [u64; BOUNDS.len() + 1],
        sum: f64,
    },
}
struct Family {
    metric: &'static Metric,
    /// By the labels, written as in the exposition: `route="mcp",code="200"`.
    samples: BTreeMap<String, Value>,
}
static REGISTRY: Mutex<BTreeMap<&'static str, Family>> = Mutex::new(BTreeMap::new());

fn update(metric: &'static Metric, labels: &[(&str, &str)], change: impl FnOnce(&mut Value)) {
    let labels = labels
        .iter()
        .map(|(name, value)| format!("{name}=\"{value}\""))
        .collect::<Vec<_>>()
        .join(",");
    let mut registry = crate::sync::lock(&REGISTRY);
    let family = registry.entry(metric.name).or_insert_with(|| Family {
        metric,
        samples: BTreeMap::new(),
    });
    change(
        family
            .samples
            .entry(labels)
            .or_insert_with(|| match metric.kind {
                Kind::Histogram => Value::Histogram {
                    counts: [0; BOUNDS.len() + 1],
                    sum: 0.0,
                },
                Kind::Counter | Kind::Gauge => Value::Number(0),
            }),
    );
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
    for family in crate::sync::lock(&REGISTRY).values() {
        let kind = match family.metric.kind {
            Kind::Counter => "counter",
            Kind::Gauge => "gauge",
            Kind::Histogram => "histogram",
        };
        let name = family.metric.name;
        let _ = writeln!(
            text,
            "# HELP {name} {}\n# TYPE {name} {kind}",
            family.metric.help
        );
        for (labels, value) in &family.samples {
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
pub async fn listen(address: &str) -> std::io::Result<tokio::task::JoinHandle<()>> {
    let listener = tokio::net::TcpListener::bind(address).await?;
    Ok(tokio::spawn(crate::listener::serve(
        "metrics",
        listener,
        router(),
        crate::listener::Connections::Reader,
        tokio_util::sync::CancellationToken::new(),
    )))
}

/// `GET /metrics`.
fn router() -> Router {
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
pub(crate) static RECALL_SAMPLES: Metric = Metric::counter(
    "fyrr_reader_recall_samples_total",
    "Background recall samples by outcome: completed or the reason it was skipped.",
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
            let out = concat!(env!("CARGO_MANIFEST_DIR"), "/../../target/metrics-bench.txt");
            let mut file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(out)
                .unwrap();
            std::io::Write::write_all(&mut file, line.as_bytes()).unwrap();
        }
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
            crate::listener::Connections::Reader,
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
