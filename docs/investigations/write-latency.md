# Write latency and write-to-searchable time

`scripts/bench-write` drives the real `fyrr writer serve` and `fyrr reader
serve` executables over HTTP on one storage. Python only sends the requests and
scores the timings; every number comes from those executables on the real path.

## Protocol

- Every row carries its own 128-dimension vector, so no embedding call is in the
  path. Rows have a short text and no attributes; the namespace is open.
- One fresh namespace per batch size, each created, and opened by the reader,
  before anything is timed. Rows are new on every write (no replacement).
- Batch sizes and writes per size: 1 row × 1,000 writes, 1,000 rows × 50 writes,
  50,000 rows × 5 writes. The p99 of fewer than 100 writes is their maximum.
- `write` is the time until the write is answered, which is when the served head
  holds it. `read` is a `strong` fetch of the batch's last row, sent when the
  answer arrives, until the row is returned; `total` is their sum. The fetch
  looks the row up by its key, so `read` is the cost of the strong version check
  and a key lookup, not of a ranked search.
- Object-store operations are those that the writer's and reader's storage
  wrappers record (`FYRR_OBJECT_STORE_DIAGNOSTICS`), counted by method per write
  and per read. On local storage they are calls of the storage layer, not
  network requests.
- `fragments` and `index_segments` come from `fyrr writer status` after the 1,000
  single-row writes.
- `receive` splits the 50,000-row write: the same body refused with `403` after
  it was read and scanned, and with `400 vector_invalid` after the 49,999 rows
  before the last were bound.
- Writer threads are 2 (`writer.threads`); the commit coalescing timer is its
  default, a write wakes the committer itself.

Run `scripts/bench-write --storage local|fixture|s3`; it prints one JSON
document with the machine, storage and versions.

## Result: local storage

Measured with the release build of this change (`fyrr 0.1.1`, full build) on **local storage** (`file://`, an XFS volume), on a 12th Gen Intel Core
i9-12900H (20 logical CPUs, 31 GiB), Linux 7.0.0-43. Two complete runs agree;
the table is the second. The RustFS and AWS measurements follow below.

| Rows per write | Writes | `write` p50 / p90 / p99 (ms) | `read` p50 / p90 / p99 (ms) | `total` p50 / p90 / p99 (ms) |
| ---: | ---: | --- | --- | --- |
| 1 | 1,000 | 438 / 696 / 29,785 | 110 / 210 / 351 | 549 / 912 / 29,944 |
| 1,000 | 50 | 560 / 778 / 880 | 85 / 143 / 163 | 645 / 925 / 1,043 |
| 50,000 | 5 | 47,462 / 50,431 / 50,431 | 57 / 120 / 120 | 47,519 / 50,517 / 50,517 |

The p99 of 50 and of 5 writes is their maximum. The first run gave 416 / 774 /
35,597 ms (`write`, 1 row), 602 / 792 / 966 ms (1,000 rows) and 57,263 / 80,402
ms (50,000 rows, p50 / maximum).

- **The tail of single-row writes is maintenance.** 16 of the 1,000 writes took
  over 10 s (maximum 43.7 s); `writer serve` ran maintenance 15 times in that
  phase, and a write waits for the committer's lease meanwhile. The 1,000- and
  50,000-row phases ran it 0 times, and the 50,000-row writes took 47–50 s
  without it.
- **Object-store operations per write**, as the writer's storage wrapper
  records them (local storage: calls of the storage layer, not network
  requests): 1 row: 1,831 `GET`, 53 `HEAD`, 28 `LIST`, 65 `PUT`; 1,000 rows:
  719 `GET`, 39 `HEAD`, 18 `LIST`, 36 `PUT`; 50,000 rows: 1,260 `GET`, 43
  `HEAD`, 19 `LIST`, 36 `PUT` and 2 multipart uploads. A strong fetch costs the
  reader 26–52 `GET`. These counts include the writer's maintenance work and
  its polling of the head while it waits for the answer.
- **After 1,000 single-row writes** the served version has 168 data files
  (fragments) and 41 segments in each of its 12 indexes.
- **Request intake is a small share of the write.** The 50,000-row body (about
  62 MB, 128 dimensions) was refused with `403` after it was received and
  scanned in 81 ms (p50 of 3) and with `400 vector_invalid` after its first
  49,999 rows were bound in 304 ms, against 47,462 ms for the write. The 304 ms
  is a diagnostic upper bound for request intake, not a measurement of JSON
  number parsing: it includes the transfer, authorization, state reads, parsing
  and row validation. Intake is under 1 % of the write, so no binary vector
  encoding issue is opened for now.
- `read` is a strong fetch by key after the answer: the head check and a key
  lookup, 85 ms at p50 for 1,000 rows. It is not the latency of a ranked search.

## Result: S3 fixture (RustFS on local disk)

**This is not real S3.** The fixture is one RustFS container (image
`rustfs/rustfs@sha256:8cc9801755448b71a786705ce76692c77e14936cccd87cf2fc31842e58f4d1ff`,
memory limit 4 GiB) on the same host as the writer and the reader, reached over
loopback HTTP, with its data on the same XFS volume. It has no network latency,
no S3 request pricing and none of S3's throttling, so these numbers show the
cost of the object-store *protocol* (many small requests) against a fast local
server, and not what a deployment on S3 will see.

Measured with the release build (`fyrr 0.1.1`, full build, commit `5ff777b5`
plus the script changes of this change) via `scripts/s3-fixture start` and
`scripts/bench-write --storage fixture`, on the same machine as the local run
(12th Gen Intel Core i9-12900H, 20 logical CPUs, 31 GiB, Linux 7.0.0-43). One
complete run; the whole run took about 5.5 hours.

| Rows per write | Writes | `write` p50 / p90 / p99 (ms) | `read` p50 / p90 / p99 (ms) | `total` p50 / p90 / p99 (ms) |
| ---: | ---: | --- | --- | --- |
| 1 | 1,000 | 8,403 / 15,795 / 445,413 | 156 / 291 / 418 | 8,692 / 15,986 / 445,507 |
| 1,000 | 50 | 3,592 / 4,415 / 6,524 | 122 / 188 / 204 | 3,732 / 4,595 / 6,646 |
| 50,000 | 5 | 53,983 / 57,397 / 57,397 | 85 / 149 / 149 | 54,068 / 57,545 / 57,545 |

The p99 of 50 and of 5 writes is their maximum.

**How the 1-row row was computed.** The run used a version of the script that
counted the 7 timed-out writes in `write` and `total` at their wait (about 600
s each) and left them out of `read`. So `write` is over 1,000 writes, `read` over
the 993 reads of the answered writes, and `total` over the 993 answered writes
(write plus read) and the 7 timed-out ones (their wait only, no read). The
reader's operations per read were divided by 1,000, not 993 (35.3 `GET`, about
35.5 over the 993 reads). The raw per-write timings were not kept, so the table
is **not recomputed**. The script now counts timed-out writes in
`timed_out_writes` and leaves them out of every percentile and of the per-read
counts; the percentiles of a new run are over answered writes only. The
1,000- and 50,000-row rows had no timeout and are unaffected.

- **A single-row write is about 19 times slower than on local storage** (p50
  8.4 s against 0.44 s) and **a 1,000-row write about 6 times slower** (3.6 s
  against 0.56 s). A 50,000-row write is 14 % slower (54 s against 47 s): its
  cost is the work on the rows, not the requests. A strong `read` costs
  1.4–1.5 times the local one.
- **Single-row writes did not stay inside the writer's answer deadline.** 7 of
  the 1,000 writes got no answer in 600 s (`503 outcome_unknown`, the writer's
  `ANSWER_DEADLINE`); they are counted at 600 s in the percentiles and have no
  read, so the p99 of 445 s is the 10th-longest write. 460 writes took over 10
  s. `writer serve` ran maintenance 16 times in that phase, and 14 of the writes
  over 10 s ended while a maintenance run had completed. The committer runs
  maintenance in its own loop, so a write waits for it. Two earlier attempts of
  this run stopped at the first such write (the second at the 576th) because
  the script then asserted `200`; the script now counts them and continues.
  The 1,000- and 50,000-row phases ran maintenance 0 times and had no timeout.
- **Object-store operations per write**, as the writer's storage wrapper records
  them: 1 row: 1,804 `GET`, 25 `HEAD`, 39 `LIST`, 61 `PUT`; 1,000 rows: 633
  `GET`, 13 `HEAD`, 22 `LIST`, 34 `PUT`; 50,000 rows: 1,223 `GET`, 12 `HEAD`, 23
  `LIST`, 34 `PUT` and 2 multipart uploads (8.2 parts). A strong fetch costs the
  reader 26–47 `GET`. Counts include maintenance and the writer's polling of the
  head while it waits for the answer. Each call is a request to the fixture; the
  hundreds of `GET`s per write are what separate 8.4 s from 0.44 s.
- **After 1,000 single-row writes** the served version has 162 data files and
  34 segments in each of its 12 indexes (local: 168 and 41).
- **Request intake** is again small: the 50,000-row body was refused with `403`
  after it was received and scanned in 113 ms and with `400 vector_invalid`
  after its first 49,999 rows were bound in 354 ms, against 53,983 ms for the
  write.

## Result on AWS S3

On December 19, 2026, we ran the full `scripts/bench-write --storage s3`
plan on one EC2 `m7i.xlarge` in `eu-west-1` with an S3 Standard bucket
in the same region (SSE-S3). The reader and writer ran on the same host
(Intel Xeon Platinum 8488C, 4 logical CPUs, 15,700 MiB RAM, Linux
7.0.0-1021-aws). We used the full development build of Fyrr 0.1.1 at
`1c11fac09`, with symbols stripped for transfer. The remote report's
commit field was empty. We verified the packaged scripts against that
revision and the executable against its stripped cached build.

All 1,055 timed writes returned the expected row count and all 1,055
strong fetches found the last row. There were no timed-out writes.
The benchmark used the default deadlines and supplied vectors. The
different builds, revisions and hardware limit comparisons with the
older runs above.

| Rows per write | Writes | Write p50 / p90 / p99 (ms) | Strong fetch p50 / p90 / p99 (ms) | Total p50 / p90 / p99 (ms) |
| ---: | ---: | --- | --- | --- |
| 1 | 1,000 | 1,616 / 1,935 / 7,678 | 456 / 566 / 627 | 2,080 / 2,463 / 8,076 |
| 1,000 | 50 | 1,563 / 1,714 / 2,013 | 453 / 547 / 567 | 2,015 / 2,228 / 2,540 |
| 50,000 | 5 | 13,550 / 13,826 / 13,826 | 544 / 575 / 575 | 14,110 / 14,369 / 14,369 |

Each percentile comes from its own samples. For 50 and 5 writes the
p99 is the maximum. All five 50,000-row writes took over 10 seconds.
The longest single-row write took 8.49 seconds. The writer reported
one maintenance run in the single-row phase and none in the other phases.

Mean object-store operations from Fyrr diagnostics follow. Writer counts
are per write and reader counts are per strong fetch.

| Rows | Writer GET | HEAD | LIST | PUT | Multipart create / part / complete | Reader GET |
| ---: | ---: | ---: | ---: | ---: | --- | ---: |
| 1 | 79.89 | 5.95 | 5.43 | 25.92 | 0 / 0 / 0 | 15.64 |
| 1,000 | 66.20 | 5.40 | 5.04 | 25.00 | 0 / 0 / 0 | 16.90 |
| 50,000 | 77.00 | 5.20 | 5.20 | 27.00 | 1 / 5 / 1 | 36.20 |

Using [S3 Standard prices](../storage-costs.md), the operations above
cost an estimated **$0.21** across the 1,055 timed writes and fetches.
This counts each GET or HEAD at $0.0004 per thousand and each PUT, LIST
or multipart operation at $0.005 per thousand. It excludes setup,
cleanup, compute, storage and transfer. Only part of the
[S3 access logs](https://docs.aws.amazon.com/AmazonS3/latest/userguide/ServerLogs.html)
arrived before cleanup. Pagination and retries can raise the actual
request count.

After 1,000 single-row writes the served version had 27 fragments,
26 vector index segments and 27 segments in each of the other nine indexes.
With a 50,000-row request, the two refusal probes took a median 1,380 ms
after scanning and 3,346 ms after binding (three samples each). Both
measurements include transport and authorization.

## Ready updates

If the caller already has multiple independent changes, submit them together.
Each request shares publication, lease and index work. This changes when the
rows become visible together. Keep ordered changes separate and send an
atomic change in one request. The [write API](../http-api.md#write-documents)
and its retry rules are unchanged.

Run with the Python client's dependencies installed. Use a fresh prefix per
run. The script creates one under `FYRR_BENCH_S3_URI` for `--storage s3`.
Remove the benchmark data afterwards.

```sh
export FYRR_FIXTURE_ID="ready-$$"
scripts/s3-fixture start
trap 'scripts/s3-fixture stop' EXIT
eval "$(scripts/s3-fixture env)"
for size in 1 10 20; do
  scripts/bench-write --storage fixture --ready-updates 140 --rows-per-post "$size"
done
scripts/bench-write --storage fixture --ready-updates 160 --rows-per-post 1 --in-flight 8
scripts/bench-write --storage fixture --ready-updates 160 --rows-per-post 80
for size in 10 20 80 160 700; do
  scripts/bench-write --storage fixture --ready-updates 700 --rows-per-post "$size"
done
```

The same full test binary (`440e688bc`, two writer threads) seeded 1,000
documents in each run. Each update replaced one distinct ID's text and
128-dimensional vector. The write timer includes Python SDK batching and
HTTP through the last response in each wave. A wave contains up to
`--in-flight` requests. Before the next wave, a strong fetch checked every
changed ID, text and revision. The revision covers the text, not the vector.
Setup and verification are outside the write timer. The script also checks
the final count of 1,000 outside the measurement window.

Operations count storage wrapper calls from after warm-up through the last
verification, including overlapping maintenance. Later background work is
excluded. A wrapper call can cover multiple HTTP requests. Costs depend on
request type, transfer and retries. The measurements describe this workload
on a shared host. Separate runs overlapped and network latency varied.

### RustFS

The 140-change rows show medians of three serial runs per setting in varying
order. All changed rows passed verification. GET, HEAD, LIST and PUT are writer
operations per changed row. The last column counts reader GETs per changed
row. Maintenance counts completed index merges and compactions.

| Changes | Rows/POST | Write s | POST p50 ms | Merges / compactions | GET | HEAD | LIST | PUT | Reader GET |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 140 | 1 | 91.70 | 617 | 6 / 2 | 80.83 | 5.81 | 5.36 | 26.89 | 17.54 |
| 140 | 10 | 2.46 | 170 | 0 / 0 | 4.68 | 0.50 | 0.50 | 2.60 | 3.55 |
| 140 | 20 | 1.09 | 153 | 0 / 0 | 2.17 | 0.25 | 0.25 | 1.30 | 2.80 |

With 160 updates, eight concurrent single-row requests per wave let the
writer group publications itself. Across three runs per setting in varying
order, the median write time was 10.55 s and the median writer count was
4,416 operations. Two serial requests of 80 took 0.28 s and 156 operations.
Including one strong fetch per change gave 13.87 s and 1.12 s respectively.
In a separate check we held both processes open for another 65 s after the
final count. Including that interval took the writer from 4,417 to 5,710
operations for single rows and from 372 to 454 for batches of 80. The writer
completed three index merges in each case and four vs one compaction.
Maintenance can fall on either side of the last response.

### Sustained updates on RustFS

We varied the request size and concurrency for the same 700 changes. Each
run verified 700 revisions and ended with 1,000 documents. The first two
runs both crossed the index merge threshold. The p50 is per wave in ms.

| Rows/POST | In flight | Write s | p50 | Merges / compactions | Writer ops | GET/row | HEAD/row | LIST/row | PUT/row | Reader GET/row |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 8 | 121.19 | 1,303 | 6 / 6 | 22,479 | 22.73 | 1.36 | 1.24 | 6.79 | 6.00 |
| 10 | 1 | 25.64 | 315 | 3 / 1 | 8,452 | 8.27 | 0.58 | 0.54 | 2.69 | 3.56 |
| 20 | 1 | 7.60 | 197 | 0 / 0 | 3,263 | 2.86 | 0.25 | 0.25 | 1.30 | 2.76 |
| 80 | 1 | 1.38 | 153 | 0 / 0 | 724 | 0.57 | 0.06 | 0.06 | 0.33 | 2.21 |
| 80 | 2 | 1.23 | 266 | 3 / 1 | 927 | 0.72 | 0.10 | 0.12 | 0.37 | 2.23 |
| 80 | 4 | 0.77 | 295 | 3 / 2 | 770 | 0.61 | 0.08 | 0.10 | 0.30 | 2.19 |
| 160 | 1 | 0.92 | 174 | 3 / 1 | 690 | 0.53 | 0.08 | 0.10 | 0.27 | 2.17 |
| 700 | 1 | 0.35 | 350 | 3 / 1 | 347 | 0.26 | 0.05 | 0.07 | 0.12 | 2.08 |

Prefer increasing the batch size first. Sending four requests of 80 at a
time was faster than sending one at a time but used more operations. The
SDK leaves concurrency to the caller. The concurrent runs used disjoint IDs.

In a separate payload check with 1,024-dimensional vectors and about 4.2 kB
of UTF-8 text per row, ten rows per POST took 27.93 s and 8,516 operations.
Increasing to 160 took 1.92 s and 683 operations with the same three merges
and one compaction. With 1,000 such rows the SDK's default 8 MiB bound
produced two requests. All 1,000 revisions matched.

### AWS S3

In `eu-west-1` we compared both serial requests and concurrent single-row
requests with batches. Each row is one run. All changed documents passed
verification. No run below completed an index merge or compaction.

| Changes | Rows/POST | In flight | Write s | With checks s | All writer ops | GET/row | HEAD/row | LIST/row | PUT/row | Reader GET/row |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 1 | 1 | 268.62 | 358.65 | 3,936 | 59.625 | 6.100 | 6.275 | 26.275 | 18.325 |
| 40 | 20 | 1 | 10.69 | 18.44 | 279 | 3.500 | 0.625 | 1.250 | 1.475 | 2.925 |
| 60 | 1 | 1 | 340.64 | 451.04 | 6,459 | 69.650 | 6.050 | 5.717 | 26.150 | 17.383 |
| 60 | 10 | 1 | 29.24 | 43.69 | 597 | 5.233 | 0.750 | 1.167 | 2.717 | 3.633 |
| 160 | 1 | 8 | 244.60 | 313.79 | 4,440 | 17.881 | 1.450 | 1.488 | 6.900 | 6.131 |
| 160 | 80 | 1 | 10.13 | 32.32 | 254 | 0.800 | 0.119 | 0.281 | 0.356 | 2.238 |
| 160 | 160 | 1 | 6.60 | 27.43 | 183 | 0.556 | 0.106 | 0.256 | 0.194 | 2.131 |

Totals include three DELETE_STREAM, one LIST_DELIMITER and one LIST_OFFSET
per run. At 40 changes the longest single-row POST took 33.1 s. The two
larger requests took 4.84 and 5.85 s. These small samples measure throughput
for ready changes. They cannot establish tail latency or a speedup for an
individual request.

The 40-change runs used the default 10 s read deadline. Two other trials
(60 serial and 160 concurrent changes) stopped on a verification read with
`408 deadline_exceeded`. We excluded those trials. The 60- and 160-change
comparisons used a fresh namespace per run, a 60 s read deadline and a final
strong count of 1,000 in each case.
