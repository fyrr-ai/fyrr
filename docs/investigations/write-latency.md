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

## Results

Not yet measured: earlier runs on local storage, on the RustFS fixture and on
AWS S3 committed no results file, so their latencies, operation counts, costs
and index shapes are not published here. Rerun with `scripts/bench-write
--storage local|fixture|s3`.

What a run should report, and why:

- **Maintenance sets the tail of single-row writes.** The committer runs
  maintenance in its own loop, so a write waits for the committer's lease while
  a maintenance run holds it. Report how many maintenance runs each phase saw.
- **Object-store operations per write and per read.** The writer's counts
  include its maintenance work and its polling of the head while it waits for
  the answer. On local storage they are calls of the storage layer; on the
  fixture and on S3 each is a request, so the same counts cost network round
  trips there.
- **Request intake is diagnosed separately.** The `403` and `400
  vector_invalid` probes bound the cost of receiving, scanning and binding the
  body (transfer, authorization, state reads, parsing and row validation), not
  of JSON number parsing alone. The earlier probes found intake a small share
  of the write, so no binary vector encoding issue is open.
- **A single-row write may outlast the writer's answer deadline.** The writer
  answers `503 outcome_unknown` after `ANSWER_DEADLINE` (600 s); the script
  counts these in `timed_out_writes` and leaves them out of every percentile
  and of the per-read counts.

S3 request costs follow from the operation counts and the
[S3 Standard prices](../storage-costs.md); a run's estimate excludes setup,
cleanup, compute, storage and transfer, and pagination and retries can raise
the actual request count.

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

Each run seeds 1,000 documents. Each update replaces one distinct ID's text
and 128-dimensional vector. The write timer includes Python SDK batching and
HTTP through the last response in each wave. A wave contains up to
`--in-flight` requests. Before the next wave, a strong fetch checks every
changed ID, text and revision. The revision covers the text, not the vector.
Setup and verification are outside the write timer. The script also checks
the final count of 1,000 outside the measurement window.

Operations count storage wrapper calls from after warm-up through the last
verification, including overlapping maintenance. Later background work is
excluded. A wrapper call can cover multiple HTTP requests. Costs depend on
request type, transfer and retries.

Results are not yet measured: the RustFS and AWS S3 runs of these commands
committed no results file. Rerun the commands above (or `--storage s3` with
`FYRR_BENCH_S3_URI`) and compare write time, operations per changed row and
completed index merges and compactions per setting.

Batching amortizes the publication, lease and index work of each request, so
increase the batch size before concurrency. The SDK leaves concurrency to the
caller, and concurrent requests need disjoint IDs. The SDK splits a batch at
its default 8 MiB request bound. Maintenance can fall on either side of the
last response, so a run's operation count depends on where it stops.
