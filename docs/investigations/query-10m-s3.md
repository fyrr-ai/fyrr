# Query latency, throughput and memory at 10,000,000 rows on S3

This page publishes the results of
[#1658](https://github.com/fyrr-ai/fyrr/issues/1658): BM25, ANN and hybrid
search, top 10, over 10,000,000 MS MARCO passages on AWS S3, measured
twice on 2026-12-19. Both summary reports are committed in
[`query-10m-s3/trial-1/report.json`](query-10m-s3/trial-1/report.json) and
[`query-10m-s3/trial-2/report.json`](query-10m-s3/trial-2/report.json); the raw
samples, `run.json` metadata and exact reference archives are preserved in git
history at commit `12b32ee30` (see the recomputation command and SHA-256
checksums below), and `scripts/check-docs` compares every figure below with the
committed reports. The
sections after the results describe the harness, the result format and the
runbook the run followed.

## Setup

- **Instance.** One EC2 `i4i.4xlarge` Spot instance in `eu-west-1c`
  (Intel Xeon Platinum 8375C, 16 logical CPUs, 126,757 MiB of memory,
  Linux 7.0.0-1021-aws) ran the writer, the reader and the driver.
- **Storage.** An AWS S3 Standard bucket in `eu-west-1`, the instance's
  region. `run.json` records the prefix and leaves the bucket name out.
- **Build.** The release profile (fat LTO, one codegen unit) of `main` at
  `273272169209`, reported as `fyrr 0.1.1 (full build)`, with a clean tree.
  `run.json` records the binary's SHA-256.
- **Corpus.** 10,000,000 accepted rows of
  `CohereLabs/msmarco-v2.1-embed-english-v3` at revision
  `e78737fe92ac1b783211b705c12207ca75fcc9b7`, read from shards `00`–`05`,
  with their frozen 1,024-dimension `float16` vectors. 158 source rows were
  excluded: 87 contain a NUL (`text_nul`) and 71 are over 16 KiB
  (`text_over_16_kib`). The queries are all 1,677 of the dataset. The exact
  reference has a tie at the cutoff for 3 of them.
- **Load.** One load through the write API: 1,000 requests of 10,000 rows
  from 8 clients, a writer with 16 threads, then `writer maintain` until a
  run merged nothing. Both trials read this one namespace.
- **Reconcile.** Before timing, the `strong` `count` of each trial equalled
  the loaded rows: 10,000,000 in trial 1 and 10,000,000 in trial 2.
- **Reader settings that differ from the default.** `run.json` records them
  under `reader_settings`:

  | Setting | Run | Default |
  | --- | --- | --- |
  | `reader.memory_max_bytes` | `98304MiB` | `2304MiB` |
  | `reader.mirror_max_bytes` | `400000000000` | `8589934592` |
  | `reader.filter_count_max_rows` | `10000000` | `1000000` |
  | `reader.dedup_max_bytes` | `"4GiB"` | `128MiB` |
  | `reader.http.user_requests_per_minute`, `group_requests_per_minute` | `100000000` | |

  The mirror holds the whole namespace. The reconciling `count` inspects all
  10,000,000 rows, more than the default `filter_count_max_rows` allows.
  `scripts/bench-query` raises the two rate limits in every run so that they
  stay out of the ramp. Probes, candidate depth and every other reader
  setting are the defaults.
- **Driver.** 10 serial queries per lane in `first` and `restart`, then
  in `warm` all 1,677 queries per lane at 8 queries per second, then a ramp
  of 8, 16, 32, 64, 128, 256 and 512 queries per second with 60 s steps.
  The client timeout is 15 s and at most 256 requests are in flight. Trial 1
  holds 160,902 samples and trial 2 holds 137,862; trial 2 has fewer because
  its `strong` `ann` ramp stopped two steps earlier.

## Latency, storage requests and recall

Each row is one consistency, state and lane of one trial. `first` and
`restart` send the first 10 queries one at a time; `warm` sends all 1,677
at a fixed 8 queries per second, timed open loop. Latencies are in
milliseconds over the answered queries; with 10 samples, p90 and p99 are
the slowest answered query. Requests per query are object-store requests
the reader made while the query ran; in `first` they include the warming
that runs at the same time. recall@10 compares the `ann` lane's IDs with
the exact 10 nearest rows of the same queries.

| Consistency | State | Lane | Trial | n | Errors | p50 | p90 | p99 | Requests per query | recall@10 |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `cached` | `first` | `bm25` | 1 | 10 | 1 | 214.1 | 372.6 | 372.6 | 23.30 | – |
| `cached` | `first` | `bm25` | 2 | 10 | 1 | 194.6 | 353.3 | 353.3 | 23.30 | – |
| `cached` | `first` | `ann` | 1 | 10 | 1 | 402.3 | 715.3 | 715.3 | 267.70 | 94.44% |
| `cached` | `first` | `ann` | 2 | 10 | 1 | 365.4 | 704.6 | 704.6 | 313.30 | 94.44% |
| `cached` | `first` | `hybrid` | 1 | 10 | 0 | 333.6 | 613.3 | 3759.0 | 370.70 | – |
| `cached` | `first` | `hybrid` | 2 | 10 | 0 | 326.2 | 568.0 | 1218.9 | 326.60 | – |
| `cached` | `restart` | `bm25` | 1 | 10 | 0 | 28.0 | 108.9 | 6095.3 | 0.00 | – |
| `cached` | `restart` | `bm25` | 2 | 10 | 0 | 32.8 | 109.1 | 6089.2 | 0.00 | – |
| `cached` | `restart` | `ann` | 1 | 10 | 0 | 24.3 | 26.3 | 5734.8 | 0.00 | 94.00% |
| `cached` | `restart` | `ann` | 2 | 10 | 0 | 25.1 | 28.8 | 5722.1 | 0.00 | 94.00% |
| `cached` | `restart` | `hybrid` | 1 | 10 | 0 | 51.5 | 98.8 | 138.9 | 0.00 | – |
| `cached` | `restart` | `hybrid` | 2 | 10 | 0 | 52.5 | 91.5 | 138.3 | 0.00 | – |
| `cached` | `warm` | `bm25` | 1 | 1,677 | 0 | 11.7 | 32.0 | 63.5 | 0.01 | – |
| `cached` | `warm` | `bm25` | 2 | 1,677 | 0 | 10.0 | 29.0 | 56.2 | 0.01 | – |
| `cached` | `warm` | `ann` | 1 | 1,677 | 0 | 22.1 | 26.1 | 31.1 | 0.01 | 94.79% |
| `cached` | `warm` | `ann` | 2 | 1,677 | 0 | 20.1 | 21.9 | 25.0 | 0.01 | 94.79% |
| `cached` | `warm` | `hybrid` | 1 | 1,677 | 0 | 25.3 | 56.3 | 106.4 | 0.01 | – |
| `cached` | `warm` | `hybrid` | 2 | 1,677 | 0 | 23.9 | 54.7 | 101.2 | 0.01 | – |
| `strong` | `first` | `bm25` | 1 | 10 | 1 | 222.3 | 377.7 | 377.7 | 25.60 | – |
| `strong` | `first` | `bm25` | 2 | 10 | 1 | 235.3 | 372.7 | 372.7 | 25.40 | – |
| `strong` | `first` | `ann` | 1 | 10 | 1 | 433.9 | 744.5 | 744.5 | 273.30 | 94.44% |
| `strong` | `first` | `ann` | 2 | 10 | 1 | 408.7 | 766.7 | 766.7 | 273.40 | 94.44% |
| `strong` | `first` | `hybrid` | 1 | 10 | 0 | 378.9 | 635.7 | 4234.6 | 385.50 | – |
| `strong` | `first` | `hybrid` | 2 | 10 | 0 | 360.5 | 632.5 | 3480.1 | 385.70 | – |
| `strong` | `restart` | `bm25` | 1 | 10 | 0 | 47.5 | 148.9 | 6160.4 | 2.00 | – |
| `strong` | `restart` | `bm25` | 2 | 10 | 0 | 45.8 | 153.6 | 6123.2 | 2.00 | – |
| `strong` | `restart` | `ann` | 1 | 10 | 0 | 46.3 | 49.1 | 6878.6 | 2.00 | 94.00% |
| `strong` | `restart` | `ann` | 2 | 10 | 0 | 43.4 | 45.8 | 6018.2 | 2.00 | 94.00% |
| `strong` | `restart` | `hybrid` | 1 | 10 | 0 | 70.9 | 119.4 | 173.3 | 2.00 | – |
| `strong` | `restart` | `hybrid` | 2 | 10 | 0 | 60.8 | 109.6 | 158.0 | 2.00 | – |
| `strong` | `warm` | `bm25` | 1 | 1,677 | 0 | 32.6 | 54.0 | 86.8 | 2.00 | – |
| `strong` | `warm` | `bm25` | 2 | 1,677 | 0 | 31.6 | 52.7 | 85.9 | 2.00 | – |
| `strong` | `warm` | `ann` | 1 | 1,677 | 0 | 43.1 | 49.8 | 74.8 | 2.00 | 94.79% |
| `strong` | `warm` | `ann` | 2 | 1,677 | 0 | 42.4 | 48.4 | 60.9 | 2.00 | 94.79% |
| `strong` | `warm` | `hybrid` | 1 | 1,677 | 0 | 46.5 | 77.1 | 125.3 | 2.00 | – |
| `strong` | `warm` | `hybrid` | 2 | 1,677 | 0 | 47.2 | 79.1 | 130.3 | 2.00 | – |

In `warm`, the `ann` lane matched the same IDs in both trials and both
consistencies: 15,897 of 16,770 with `cached` in trial 1 and 15,897 of
16,770 with `strong` in trial 2. In each, 38 of the 1,677 queries matched
fewer than 5 of their 10, and 1 matched none. This is nearest-neighbor
agreement with the default probes and candidate depth, not relevance.

## Saturation

The ramp of each consistency and lane runs on the warm reader and stops at
the first step with an error, a timeout or less than 95% of its rate
answered. The table gives, per trial, the highest step that held, which is
the sustained rate at zero errors, and the first step that failed.
Latencies are in milliseconds and open loop, so they include queueing.
Every error of the ramps is `503 busy`; no request timed out, and no step
was `driver_bound`.

| Consistency | Lane | Trial | Step (queries/s) | Held | Answered (queries/s) | Errors | Timeouts | p50 | p99 |
| --- | --- | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| `cached` | `bm25` | 1 | 128 | yes | 127.9 | 0 | 0 | 9.0 | 61.2 |
| `cached` | `bm25` | 1 | 256 | no | 255.6 | 7 | 0 | 10.1 | 76.2 |
| `cached` | `bm25` | 2 | 128 | yes | 127.9 | 0 | 0 | 8.8 | 59.0 |
| `cached` | `bm25` | 2 | 256 | no | 255.6 | 10 | 0 | 10.4 | 78.0 |
| `cached` | `ann` | 1 | 128 | yes | 127.9 | 0 | 0 | 24.9 | 31.0 |
| `cached` | `ann` | 1 | 256 | no | 193.4 | 3,740 | 0 | 72.9 | 90.4 |
| `cached` | `ann` | 2 | 128 | yes | 127.9 | 0 | 0 | 25.2 | 31.3 |
| `cached` | `ann` | 2 | 256 | no | 193.3 | 3,746 | 0 | 73.4 | 91.0 |
| `cached` | `hybrid` | 1 | 64 | yes | 63.9 | 0 | 0 | 27.2 | 130.3 |
| `cached` | `hybrid` | 1 | 128 | no | 120.8 | 417 | 0 | 79.9 | 219.1 |
| `cached` | `hybrid` | 2 | 64 | yes | 63.9 | 0 | 0 | 27.2 | 130.3 |
| `cached` | `hybrid` | 2 | 128 | no | 120.9 | 410 | 0 | 77.6 | 216.3 |
| `strong` | `bm25` | 1 | 128 | yes | 127.8 | 0 | 0 | 33.4 | 92.3 |
| `strong` | `bm25` | 1 | 256 | no | 254.6 | 62 | 0 | 33.8 | 105.4 |
| `strong` | `bm25` | 2 | 128 | yes | 127.8 | 0 | 0 | 33.1 | 90.8 |
| `strong` | `bm25` | 2 | 256 | no | 253.6 | 123 | 0 | 36.3 | 113.9 |
| `strong` | `ann` | 1 | 128 | yes | 127.9 | 0 | 0 | 47.7 | 88.1 |
| `strong` | `ann` | 1 | 256 | no | 193.9 | 3,709 | 0 | 88.0 | 115.9 |
| `strong` | `ann` | 2 | 32 | yes | 32.0 | 0 | 0 | 40.2 | 57.3 |
| `strong` | `ann` | 2 | 64 | no | 63.9 | 2 | 0 | 41.5 | 92.7 |
| `strong` | `hybrid` | 1 | 64 | yes | 63.9 | 0 | 0 | 47.2 | 155.2 |
| `strong` | `hybrid` | 1 | 128 | no | 121.3 | 382 | 0 | 97.3 | 232.1 |
| `strong` | `hybrid` | 2 | 64 | yes | 63.9 | 0 | 0 | 47.0 | 150.2 |
| `strong` | `hybrid` | 2 | 128 | no | 121.2 | 390 | 0 | 95.5 | 236.5 |

## Readiness and peak memory

Each consistency starts two reader processes. `first` starts on an empty
mirror. `restart` starts on the mirror `first` filled, and the `warm` rows
above ran in the same `restart` process. Ready is the time to `/readyz`;
warm is the further wait for `warm_ready` after the serial queries, both
in seconds. Peak RSS is the process's `VmHWM` in MiB when it stopped, so
the `restart` rows include the whole `warm` phase and its ramp.

| Consistency | State | Trial | Ready | Warm | Peak RSS |
| --- | --- | ---: | ---: | ---: | ---: |
| `cached` | `first` | 1 | 0.6 | 40 | 2,762 |
| `cached` | `first` | 2 | 0.8 | 40 | 2,712 |
| `cached` | `restart` | 1 | 0.3 | 3 | 3,330 |
| `cached` | `restart` | 2 | 0.3 | 3 | 3,327 |
| `strong` | `first` | 1 | 0.8 | 39 | 2,727 |
| `strong` | `first` | 2 | 0.8 | 40 | 2,720 |
| `strong` | `restart` | 1 | 0.3 | 1 | 3,310 |
| `strong` | `restart` | 2 | 0.3 | 2 | 3,318 |

## What the two trials show

- **Empty mirror.** In both trials and both consistencies, the first `bm25`
  and the first `ann` query of the `first` process answered
  `408 deadline_exceeded` at the default 10 s request deadline, while the
  reader fetched its first files from S3. The queries after them answered
  and read from S3 the requests per query in the table.
- **Restart.** The first `bm25` and `ann` queries of the restarted process
  are its slowest; they are the `restart` p99 of those lanes. Later queries
  answer close to `warm` latency and, with `cached`, read nothing from S3.
- **Storage requests.** A warm `cached` query reads no object: its 0.01
  requests per query are the reader's periodic checks of the serving head
  and `api-keys.json`, spread over the queries. A
  `strong` query makes two `GET`s, the serving head and `api-keys.json`
  ([storage costs](../storage-costs.md#reader)). Under the ramp, concurrent
  `strong` queries share these reads, so the count per query falls as the
  rate rises.
- **Throughput.** In both trials and both consistencies, `bm25` and `ann`
  held one ramp step more than `hybrid`, except `strong` `ann` of trial 2.
  That ramp failed two steps lower than in trial 1, on 2 `503 busy`
  answers; the samples do not show the cause.
- **Memory.** Peak RSS stayed far below the 98,304 MiB budget the run set.

## Reproduce

The commands of each trial are in its `run.json` under `commands`. On an
instance prepared as in the [runbook](#runbook-for-the-10m-aws-run):

```sh
export FYRR_BENCH_S3_URI=s3://BUCKET/fyrr-bench FYRR_BENCH_S3_REGION=eu-west-1
PY="uv run --no-project --with numpy==2.3.5 python"
$PY scripts/bench-query load --work /data/bq --binary target/release/fyrr \
  --storage s3 --dataset msmarco --source /data/msmarco \
  --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 --rows 10000000 \
  --write-rows 10000 --write-clients 8 --writer-threads 16 --maintain-step 2h
for t in 1 2; do
  $PY scripts/bench-query measure --work /data/bq \
    --out docs/investigations/query-10m-s3/trial-$t --trial $t \
    --memory-max-mib 98304 --mirror-max-bytes 400000000000 \
    --reader-setting filter_count_max_rows=10000000 \
    --reader-setting 'dedup_max_bytes="4GiB"' \
    --first-queries 10 --rate 8 --ramp 8,16,32,64,128,256,512 --step-seconds 60
done
scripts/bench-query cleanup --work /data/bq > docs/investigations/query-10m-s3/cleanup.json
```

To recompute both reports from the raw trial archives stored in git history at
commit `12b32ee30` (SHA-256: `trial-1/run.json` `d574c639…`,
`trial-1/samples.jsonl.gz` `abb70268…`, `trial-1/reference.json.gz` `879baa5c…`,
`trial-2/run.json` `1f09b536…`, `trial-2/samples.jsonl.gz` `36be581b…`,
`trial-2/reference.json.gz` `9454c1fa…`, `cleanup.json` `d1ae942d…`), extract
them to a temporary directory and run `scripts/bench-query report`:

```sh
tmp=$(mktemp -d)
git archive 12b32ee30 docs/investigations/query-10m-s3 | tar -x -C "$tmp"
scripts/bench-query report \
  "$tmp/docs/investigations/query-10m-s3/trial-1" \
  "$tmp/docs/investigations/query-10m-s3/trial-2"
```

## Cleanup

- **Namespace.** `bench-query cleanup` exited 0 and left no namespace.
- **Bucket.** A follow-up check from the instance with `boto3` found 1
  object left under the bucket, deleted it, and listed `Total Objects: 0`.
- **Instance.** The instance was launched with
  `InstanceInitiatedShutdownBehavior=terminate`, shut down after the run,
  and stopped answering while AWS reported it terminating. It ran for about
  8 h 40 min, about $5.20 of Spot compute.
- **Left over.** The local AWS SSO session expired before the remaining
  cleanup ran. The empty bucket, the security group, the key pair and the
  IAM role with its instance profile cost nothing and still need one
  deletion after the next login.

## What `scripts/bench-query` measures

[`scripts/bench-query`](../../scripts/bench-query) drives the native
`fyrr writer serve`, `fyrr writer maintain` and `fyrr reader serve`.
Every timing comes from those processes over HTTP. Memory comes from
`/proc`, and storage reads come from the reader's `/metrics` and
`FYRR_OBJECT_STORE_DIAGNOSTICS`. The script's docstring defines each
measure. In short:

- **Load.** The script writes the first N accepted rows through
  `POST /v1/namespaces/{ns}/documents`. The native import stays held by
  [#133](https://github.com/fyrr-ai/fyrr/issues/133). It then runs
  `writer maintain` until a run merges nothing. A source row is excluded
  and recorded with its position, ID and reason when any of these holds:
  its text is over 16 KiB, it contains a NUL, its ID repeats, or its
  vector is not finite or is zero. The write API refuses the first two.
- **Reference.** In the same pass, the script finds the 11 nearest
  accepted rows of every query by cosine. Rows use their stored
  `float16` values normalized in `float32`, and queries are normalized
  `float32`. The 11th row shows a tie at the cutoff
  (`reference_ties_at_cutoff`).
- **Reconcile.** Before any timing, a strong `count` aggregate on a
  separate reader must equal the loaded rows. Otherwise the run stops.
- **States, per consistency (`cached`, `strong`).** Each state uses its
  own `reader serve` process:
  - `first` starts on an empty mirror.
  - `restart` starts on the mirror that `first` filled once it reported
    `warm_ready`.
  - `warm` is the restarted process after it reports `warm_ready`.

  `first` and `restart` time `/readyz` and then send `--first-queries`
  per lane, one at a time. Each sample records the storage reads made
  while it ran, including the warming that runs at the same time. `warm`
  runs `--queries` per lane at a fixed `--rate`, then a ramp. The ramp
  stops at the first step with an error, a timeout, or less than 95% of
  its rate answered.
- **Lanes.** All lanes return the top 10 with `output: metadata`.
  - `bm25`: `retrieval: lexical`.
  - `ann`: the supplied vector alone.
  - `hybrid`: the query text and the supplied vector. No embedding call
    is made.
- **Latency** of the fixed-rate and ramp phases is open loop: it counts
  from when a request was due. `send_lag_p99_ms` and `driver_busy` show
  when the Python driver itself was behind. The driver uses one core
  because of the GIL. A failing step whose driver used more than 0.8 of
  it is marked `driver_bound` and measures the driver, not the reader.
- **Recall@10.** For the `ann` lane, the script compares returned IDs
  with the exact reference for the same query IDs, and reports matched
  of total, queries below 5 and queries at 0. This is nearest-neighbor
  agreement, not relevance.
- **Peak RSS.** `VmHWM` of each reader process, read when the process
  stops and at the end of each phase.

## Result files (the form #1657 reads)

`measure --out DIR` writes the following files:

| File | Holds |
| --- | --- |
| `run.json` | The facts of the run: `date`, `commit`, `tree_clean`, `version`, `binary_sha256`, `hardware` (CPU, memory, kernel, EC2 instance type, region and AZ from IMDSv2), `storage` (kind, region and prefix, with the bucket name left out), `corpus` (dataset, revision, rows, dimensions and excluded rows by reason), the load, `reconcile`, every non-default reader setting, the query IDs, the phases with their storage counters and driver CPU, and the `load`, `measure` and `report` commands |
| `samples.jsonl.gz` | One line per request: state, consistency, lane, phase, ramp step, query ID, status and error code, `latency_ms`, `service_ms`, `send_lag_ms`, hit IDs (outside the ramp) and, for serial queries, their storage reads |
| `reference.json.gz` | The exact 11 nearest IDs and scores of each measured query |
| `report.json` | Computed from the three files above only: per state, consistency, lane and phase, `n`, errors, timeouts, p50/p90/p99/max, achieved QPS, peak RSS, storage requests, bytes and mirror hits per query, recall@10, and per lane the highest step that held (`sustained_zero_error_qps`) |

`scripts/bench-query report DIR...` recomputes `report.json` from the
raw samples. It exits 1 and names every value that differs, such as
`DIR: .results[3].p90_ms: report 8.3, samples 7.3`. The samples hold IDs
and timings only, with no passage text and no raw responses, as #1365
requires.

## Dry run on the RustFS fixture

A rehearsal run of the harness on the local RustFS fixture at commit `2057d1c34` used the **development** build (`fyrr 0.1.1 (full build)`). Storage was the RustFS container of `scripts/s3-fixture` on the same host (12th Gen Intel Core i9-12900H, 20 logical CPUs, Linux 7.0.0-44). Other checkouts were building on that host at the time.

The corpus was the first 3,990 passages of shard `00` of
`CohereLabs/msmarco-v2.1-embed-english-v3` at
`e78737fe92ac1b783211b705c12207ca75fcc9b7`, with their frozen 1,024-dimension
`float16` vectors. They were fetched with HTTP range requests and
truncated to 4,000 rows. The queries were the first 200 of the 1,677. The
count reconciled to 3,990, no row was excluded, and the reference had no
tie at the cutoff. There were 10,560 samples. `report` reproduces the
report. `cleanup.json` records the deletion of the namespace.

```sh
scripts/s3-fixture start; eval "$(scripts/s3-fixture env)"
uv run --no-project --with numpy==2.3.5 python scripts/bench-query load \
  --work target/bq-dry --binary target/debug/fyrr --storage fixture \
  --dataset msmarco --source target/msmarco-prefix \
  --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 --rows 3990 --write-rows 1000
uv run --no-project --with numpy==2.3.5 python scripts/bench-query measure \
  --work target/bq-dry --out docs/investigations/query-10m-s3/dry-run-fixture \
  --trial dry-run-fixture --queries 200 --first-queries 5 --rate 10 \
  --ramp 10,20,40,80,160 --step-seconds 5 --warm-limit 600
scripts/bench-query report docs/investigations/query-10m-s3/dry-run-fixture
scripts/bench-query cleanup --work target/bq-dry
```

The run reached every path of the harness: both consistencies, three
states, three lanes, the ramp, recall (2,000 of 2,000 in `warm`) and two
storage requests per `strong` query (`GET`). These are not performance
figures.

Two earlier fixture runs on the same corpus showed something the
10M run watched for. A few seconds into a `strong` ramp step, every
`strong` query waited for one common moment. Meanwhile the reader answered
`503 busy`, which the ramp counted as errors. Queries resumed once the wait
ended. The final run did not repeat it. `cached` queries never showed it.
Those runs committed no results, so the length of the wait and the error
counts are not yet measured. In the 10M run, the only `strong` ramp that
failed at a lower step than `cached` in the same lane and trial is
trial 2's `ann` ([saturation](#saturation)).

## Runbook for the 10M AWS run

The owner approves the account, the region (`eu-west-1`, as in #1652)
and the cost ceiling below before step 1. Every resource carries the tag
`fyrr-bench=1658`. The run of 2026-12-19 followed these steps on an
`i4i.4xlarge` Spot instance in `eu-west-1c` instead of an `r6id.4xlarge`,
and with the two `--reader-setting` flags of step 7.

1. **Budget.** Create an AWS Budgets cost budget for the tag, with
   alerts at 50% and 100% of the ceiling.
2. **Bucket.** Create an S3 Standard bucket in the region with SSE-S3,
   Block Public Access on and versioning off. Versioning off matters
   because `writer namespace delete` removes only current versions.
   Optionally, to cross-check request counts, add a CloudWatch request
   metrics filter on the prefix:
   `aws s3api put-bucket-metrics-configuration --bucket BUCKET --id fyrr-bench
   --metrics-configuration '{"Id":"fyrr-bench","Filter":{"Prefix":"fyrr-bench/"}}'`.
3. **Instance.** Launch one `r6id.4xlarge` (16 vCPU, 128 GiB, one
   950 GB NVMe) in the same region, on Ubuntu 24.04 with a 100 GiB gp3
   root volume. Use a public subnet that has an **S3 gateway endpoint**
   and no NAT gateway, so S3 traffic is free. Give it an instance profile
   limited to `s3:GetObject`, `PutObject`, `DeleteObject`, `ListBucket`
   and `AbortMultipartUpload` on `BUCKET` and `BUCKET/fyrr-bench/*`.
   Format and mount the NVMe at `/data`.
4. **Build.** Run the following on the instance at the commit to
   measure:
   `git clone … && cd fyrr && git checkout COMMIT && scripts/doctor --local
   && scripts/cargo build --release --locked -p fyrr`.
   Then run `scripts/bench-query --self-test`.
5. **Dataset.** Six shards hold 11,376,563 rows, at least 10,000,000
   accepted. The download is 26.0 GB:

   ```sh
   uvx --from 'huggingface_hub[cli]' hf download CohereLabs/msmarco-v2.1-embed-english-v3 \
     --repo-type dataset --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 \
     --local-dir /data/msmarco \
     --include 'passages_jsonl/msmarco_v2.1_doc_segmented_0[0-5].json.gz' \
     --include 'passages_npy/msmarco_v2.1_doc_segmented_0[0-5].npy' \
     --include 'queries_jsonl/queries.jsonl.gz'
   ```

6. **Load.** Run this once. It also builds the exact reference over all
   1,677 queries. Use numpy from PyPI: the reference scan runs on its
   OpenBLAS, which is faster than Ubuntu's reference BLAS.

   ```sh
   export FYRR_BENCH_S3_URI=s3://BUCKET/fyrr-bench FYRR_BENCH_S3_REGION=eu-west-1
   PY="uv run --no-project --with numpy==2.3.5 python"
   $PY scripts/bench-query load --work /data/bq --binary target/release/fyrr \
     --storage s3 --dataset msmarco --source /data/msmarco \
     --revision e78737fe92ac1b783211b705c12207ca75fcc9b7 --rows 10000000 \
     --write-rows 10000 --write-clients 8 --writer-threads 16 --maintain-step 2h
   ```

7. **Two trials.** Each trial reconciles the count first and then runs
   both consistencies through the three states. A trial takes about
   1.5 hours: about 10 minutes of fixed rate and 21 minutes of ramp per
   consistency, plus the warm-ups. If the reader exits with
   `preparation_budget_impossible` before `/readyz` answers, raise
   `--memory-max-mib`; `run.json` records the value.

   ```sh
   for t in 1 2; do
     $PY scripts/bench-query measure --work /data/bq \
       --out docs/investigations/query-10m-s3/trial-$t --trial $t \
       --memory-max-mib 98304 --mirror-max-bytes 400000000000 \
       --reader-setting filter_count_max_rows=10000000 \
       --reader-setting 'dedup_max_bytes="4GiB"' \
       --first-queries 10 --rate 8 --ramp 8,16,32,64,128,256,512 --step-seconds 60
   done
   scripts/bench-query report docs/investigations/query-10m-s3/trial-1 \
     docs/investigations/query-10m-s3/trial-2
   ```

8. **Cleanup.** Record each step in the trial directory.

   ```sh
   scripts/bench-query cleanup --work /data/bq > docs/investigations/query-10m-s3/cleanup.json
   aws s3 ls s3://BUCKET/fyrr-bench/ --recursive --summarize   # Total Objects: 0
   aws s3api delete-bucket-metrics-configuration --bucket BUCKET --id fyrr-bench
   aws s3 rb s3://BUCKET                                        # if it was made for this run
   aws ec2 terminate-instances --instance-ids ID
   aws ec2 describe-instances --instance-ids ID --query 'Reservations[].Instances[].State.Name'
   ```

   Delete the security group, key pair and budget afterwards. Commit the
   two trial directories and `cleanup.json`, fill in this page from each
   `report.json`, and add the per-query request cost to
   [storage costs](../storage-costs.md).

## Estimated AWS cost

This estimate was made before the run, for the planned `r6id.4xlarge`; the
run's Spot compute is in [cleanup](#cleanup). The estimate uses on-demand
prices in `eu-west-1`. The rate for
`r6id.4xlarge` is $1.344/h from third-party price lists. Check it
against the AWS price page on the day. S3 request prices are those of
[storage costs](../storage-costs.md). The duration is a guess: the time of
a load at this scale is not yet measured, so the table assumes 6–12 hours
for 10,000,000 × 1,024 on 16 threads, and the ceiling below covers more.

| Item | Basis | Estimate |
| --- | --- | ---: |
| EC2 `r6id.4xlarge` | 2 h setup, build and download; 6–12 h load and maintain; 3 h for two trials; 0.5 h cleanup: 12–18 h | $16–24 |
| EBS gp3 root, 100 GiB | $0.088 per GB-month for 1 day | $0.29 |
| S3 storage | Up to ~100 GB before cleanup (20.5 GB of `float16` vectors, text, indexes and old versions) for 2 days at $0.023 per GB-month | $0.15 |
| S3 writes | ~1,000 write requests at ~27 `PUT` and ~5 `LIST` each (#1652), with multipart parts and maintenance rewrites: ~100,000 at $0.005 per 1,000 | $0.50 |
| S3 reads | Load polling, 10 mirror fills, and two `GET`s per `strong` query (~400,000 per trial): ~1,000,000 at $0.0004 per 1,000 | $0.40 |
| Data transfer | S3 to EC2 in one region through the gateway endpoint, and inbound from Hugging Face | $0 |
| CloudWatch request metrics (optional) | 16 metrics for 2 days at $0.30 per metric-month | $0.32 |
| **Total** | | **~$18–26** |

We recommend a ceiling of **$100**. It covers a second load, a slower
merge, or a 3× overrun of instance time. A NAT gateway in the path would
add $0.048 per GB processed, $4.80 per 100 GB, so the runbook
uses a gateway endpoint. Two independent loads instead of two trials on
one load would add 6–12 instance hours, or $8–16.

## Not measured, and limits

- **Billed requests.** The request counts are Fyrr's own counters and
  diagnostics. Retries inside Lance's native transport, and pagination,
  can raise what AWS bills. The CloudWatch filter of step 2 would
  cross-check them; the run committed no CloudWatch count.
- **One load, one instance type.** Both trials read one load on one
  `i4i.4xlarge`. A second load, other instance types, other row counts and
  the time of the load are not measured here.
- **One host.** The driver runs on the reader's instance and takes up to
  one core. Read a step marked `driver_bound` as a limit of the driver.
- **Reader defaults.** Probes and candidate depth stay at their defaults
  unless `--reader-setting` changes them, and `run.json` records any
  change. The #1365 recall figures used 256 probes with a pool of 1,200.
