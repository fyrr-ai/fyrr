# Reader cache capacity at one million rows

We recommend keeping the current reader admission rule. The owner decides
whether the memory savings justify slower searches. With one quarter of the
native cache, vector and hybrid searches delivered less than a fifth of
stock throughput in all three runs over one million synthetic rows. Text
search missed the p95 target once and the throughput target twice. The
experiment kept the full memory reservation, so it cannot establish a safe
lower limit for opening a version.

## What changed

Stock is the unmodified reader. The cache settings in the tables are percentages
of the stock Lance index and metadata capacities in a local experiment.
The full-size experiment (100) controls for the instrumentation. All readers
had the same 6,144 MiB memory limit and a populated 20 GiB mirror.

| Cache | Index + metadata MiB | Peak RSS MiB | Timed disk bytes | Warm-up disk bytes | Startup GETs | Warm-up GETs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| stock | 560 + 320 | 1,254.8 | 335,872 | 1,937,408 | 21 | 579 |
| 100 | 560 + 320 | 1,283.9 | 0 | 0 | 21 | 579 |
| 50 | 280 + 160 | 1,173.8 | 0 | 0 | 18 | 579 |
| 25 | 140 + 80 | 1,063.7 | 0 | 0 | 18 | 582 |
| 10 | 56 + 32 | 922.4 | 0 | 0 | 18 | 582 |

Peak RSS is the highest Linux `VmHWM` across three processes per setting,
including startup. GETs and disk reads are totals across the three processes.
Disk columns sum Linux `read_bytes` after startup, with serial and concurrent
passes combined under timed reads. Only stock in the last block recorded physical
reads. The concurrent passes read 53,248 bytes for BM25 and 282,624 bytes
for hybrid. All warm-up reads from disk were for hybrid. We left the OS
page cache intact, so these counts tell us little about cold disks.

Only stock and 100 reached `warm_ready`. All smaller readers served queries
with `cache_budget` and `warm_ready=false`. That affects text and vector
prewarming, planning, early execution of strong queries and extra query
copies beyond the eight reserved slots. At a quarter, mirror warm-up ran
five times per process. Retries overlapped serial work. None overlapped
the throughput passes. We cannot isolate the cost of eviction.

## Search cost

Each row gives the median across blocks for each serial latency percentile
and for throughput with 16 clients. The last two columns give serial
then concurrent figures across all three blocks, excluding warm-up.
Logical reads are Linux `rchar` per reply, including cached and non-file
reads. GETs are totals. The [results](reader-cache-capacity/report.json)
include p50, p95 and queries per second in block order.

| Search | Cache | p50 ms | p95 ms | Queries/s | Logical MiB/query | GETs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| bm25 | stock | 16.82 | 27.30 | 270.31 | 0.201 / 0.181 | 1,500 / 956 |
| bm25 | 100 | 17.98 | 31.25 | 256.26 | 0.201 / 0.181 | 1,500 / 1,000 |
| bm25 | 50 | 19.02 | 27.11 | 296.45 | 1.474 / 0.437 | 1,500 / 1,115 |
| bm25 | 25 | 20.75 | 30.10 | 214.37 | 2.032 / 1.200 | 1,500 / 1,150 |
| bm25 | 10 | 21.09 | 27.76 | 211.54 | 2.241 / 1.381 | 1,500 / 1,201 |
| ann | stock | 915.99 | 1,012.40 | 60.94 | 225.768 / 3.567 | 1,515 / 1,138 |
| ann | 100 | 924.61 | 1,034.62 | 60.18 | 225.807 / 3.570 | 1,516 / 1,128 |
| ann | 50 | 114.24 | 193.51 | 29.60 | 159.765 / 22.196 | 1,512 / 1,046 |
| ann | 25 | 981.39 | 1,087.34 | 8.97 | 329.779 / 146.149 | 1,521 / 848 |
| ann | 10 | 1,062.37 | 1,143.88 | 8.26 | 410.640 / 171.678 | 1,526 / 895 |
| hybrid | stock | 64.76 | 78.48 | 41.16 | 116.218 / 4.858 | 1,509 / 1,118 |
| hybrid | 100 | 63.70 | 82.10 | 42.63 | 116.174 / 4.857 | 1,509 / 1,106 |
| hybrid | 50 | 243.28 | 336.19 | 14.43 | 183.632 / 55.345 | 1,514 / 915 |
| hybrid | 25 | 558.44 | 659.30 | 7.83 | 279.528 / 158.535 | 1,518 / 909 |
| hybrid | 10 | 1,009.78 | 1,270.65 | 6.89 | 374.722 / 188.430 | 1,526 / 899 |

The reader made 41,087 GETs. Startup accounted for 96 GETs and transferred
208,471 bytes per process. All 40,991 checks during search and warm-up
returned unchanged, with 21,078 API key checks and 19,913 namespace head
checks. Zero payload still costs a request. Totals include background key
refreshes. Concurrent checks can share a request. At a quarter of stock
capacity the concurrent passes made 194 more GETs for BM25, 290 fewer for
ANN and 209 fewer for hybrid. The full mirror did not prevent the BM25
increase.

## Compare within each block

Divide each measurement by its control in the same block. Each cell gives
the p95 ratio followed by the throughput ratio. The quarter-size reader
needed p95 at most 1.10 times stock and throughput at least 0.90 times
stock for every search in every block. No search passed across all three.

| Search | Cache / control | Block 1 | Block 2 | Block 3 |
| --- | --- | ---: | ---: | ---: |
| bm25 | 25 / stock | 1.049 / 1.158 | 1.008 / 0.854 | 1.118 / 0.793 |
| bm25 | 25 / 100 | 0.889 / 1.215 | 0.963 / 0.823 | 0.761 / 1.138 |
| bm25 | 100 / stock | 1.181 / 0.953 | 1.047 / 1.038 | 1.468 / 0.697 |
| ann | 25 / stock | 1.074 / 0.147 | 0.973 / 0.157 | 11.179 / 0.127 |
| ann | 25 / 100 | 1.051 / 0.150 | 0.996 / 0.153 | 5.933 / 0.145 |
| ann | 100 / stock | 1.022 / 0.980 | 0.976 / 1.025 | 1.884 / 0.874 |
| hybrid | 25 / stock | 9.163 / 0.184 | 8.195 / 0.190 | 1.167 / 0.190 |
| hybrid | 25 / 100 | 9.239 / 0.178 | 7.834 / 0.184 | 0.862 / 0.196 |
| hybrid | 100 / stock | 0.992 / 1.032 | 1.046 / 1.036 | 1.353 / 0.970 |

In block 3 the instrumented full-size reader took 1.884 times as long
as stock at ANN p95. Stock recorded 66,715, 66,751 and 682
mirror hits per serial ANN query in block order. Hybrid recorded 989,
1,133 and 67,058. The first search using vectors did most of the reads.
ANN and hybrid shared vectors, and concurrent clients repeated serial
queries. At half capacity, median serial ANN latency and concurrent
throughput were both lower than stock, but the changing order and reuse
prevent attributing the faster serial searches to cache size alone.

All 23,490 replies matched the first stock reply for each of 846 search
and query pairs, including warm-up. We compared 234,900 hits in order by
source, root, record, revision and the hexadecimal value of the parsed
floating-point score. Every reply had HTTP status 200, the expected
publication, current data and no degradation.

## Reproduce the comparison

Use commit `f1fa554992062195bfc17d92a2fb4ff8825ae789` for both binaries.
The run used Rust 1.100.1 and Lance 15.0.0 on Linux with an Intel Core
i9-12900H and 20 logical CPUs. Store and mirror shared one local ext4 device.
Run from the repository root with CPython 3.14.4 and NumPy 2.3.5 available
to `python3`. The measured build also used `--offline` with a populated
Cargo cache. The wrapper skips explicit maintenance and host metadata
lookup for this [bench-query](../../scripts/bench-query) load only.

```sh
set -e
CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16 \
  scripts/cargo build --locked --release -p fyrr --bin fyrr
trial="$(mktemp -d "$PWD/target/cache-trial.XXXXXXXX")"
stock="$trial/fyrr-stock"
cp target/release/fyrr "$stock"
new_dir="$trial/load"
python3 - load --dataset synthetic --work "$new_dir" --binary "$stock" \
  --rows 1000000 --dimensions 1024 --queries 250 --storage local \
  --write-rows 2000 --write-clients 4 --writer-threads 4 <<'PY'
import runpy

main = runpy.run_path("scripts/bench-query")["main"]
main.__globals__.update(MAINTAIN_RUNS=0, instance=lambda: None)
main()
PY
```

Seed 1729 generates 64 vector clusters and passages of 24 words from a
Zipf distribution over 2,000 words. Skip the two invalid inputs. Leave
automatic maintenance on. This load had 39 automatic compactions and left
154 fragments, 66 vector segments and 64 text segments. Freeze the publication
and compare backing object names and SHA-256 hashes before and after the trial.
Set `reader.mirror_max_bytes` as above. Run `reader prewarm` at the default
`reader.memory_max_bytes` and then at the test limit. Verify the row count
with a strong read. The default succeeded for this layout. Another load
can leave a different layout.

To reproduce the experimental build, use the same build command. The
calculation in [generation.rs](../../crates/fyrr-reader/src/generation.rs)
determines the stock capacities before the local change.

1. Sum manifest files under `_indices/` (413,259,948 bytes here). Multiply
   by 108/100 for index and 62/100 for metadata. Round each up to a multiple
   of 64 MiB with a 48 MiB metadata floor. This gives 448 and 256 MiB.
   With room to grow, `NativeSession::allocation` grants five quarters of
   each, reserving 880 MiB in total.
2. In `NativeSession::acquire_with`, keep the full permit. Just before
   `Session::new`, integer-divide each capacity in bytes by 1, 2, 4 or 10
   using one divisor per local reader process. Store the pair for `fits` and
   return its sum from `bytes`. Check both `backend.capacity_bytes` values via Lance
   `cache_diagnostics()` and the original sum against stock. Leave admission,
   authorization, warm-up and readiness checks intact.

In [open.rs](../../crates/fyrr-reader/src/search/open.rs), log the start of
mirror prewarming and its completion after authorization in `prewarm_files`.
Start a fresh reader for each setting. Wait for the same publication to be
ready. Require a completed mirror pass in the experimental build and check
the readiness states above before sending requests.

| Block | Reader order | Search order per reader |
| --- | --- | --- |
| 1 | stock, 100, 50, 25, 10 | BM25, ANN, hybrid |
| 2 | 10, 25, 50, 100, stock | ANN, hybrid, BM25 |
| 3 | 50, 25, 100, 10, stock | hybrid, BM25, ANN |

Use `Work` and `Reader` from the script to drive the passes. Generate
queries with seed 4242 and convert each NumPy vector to a list for JSON.

```python
import runpy

bench = runpy.run_path("scripts/bench-query")
queries = [
    [qid, text, vector.tolist()]
    for qid, text, vector in bench["Synthetic"](1024, 282).queries()
]
bodies = {
    lane: [bench["request_body"](lane, query, "strong") for query in queries]
    for lane in bench["LANES"]
}
```

Verify that `queries[:250]` matches the JSON in `$new_dir/queries.json.gz`.
Send each body with `Reader.query` over loopback HTTP for one subject.
The requests ask for ten metadata hits using two words for BM25, a supplied
vector for ANN and both for hybrid. For each search, run the following
passes in order.

1. Warm up serially with q250 through q281.
2. Time q0 through q249 serially. Start after connecting and stop after
   reading the body, before decoding JSON. Use nearest rank for p50 and p95.
3. Repeat q0 through q239 round-robin across 16 closed-loop clients
   starting together. Divide completions by elapsed wall time including
   connection setup and decoding.

Take process and storage counter deltas around each pass. Reconcile all
GETs by method and object with request diagnostics. Check every reply as
above. To test a smaller admission limit, repeat on fresh layouts before
maintenance, at ten million rows with 4 GiB, with cold disks and with an
undersized mirror. Check request counts, exact results and peak memory
under 16 clients, during a version switch and with several namespaces open.
