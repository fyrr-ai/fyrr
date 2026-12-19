# Query latency and recall at 3,000,000 rows

`scripts/bench-scale` drives the real `fyrr writer serve`, `fyrr writer
maintain` and `fyrr reader serve` executables on one local storage. Python
generates the rows, sends the requests and scores the answers; every latency,
request count, byte count and memory figure comes from those executables or
from `/proc` and the reader's `/metrics`. This answers
[#110](https://github.com/fyrr-ai/fyrr/issues/110) for one corpus shape and
feeds [#106](https://github.com/fyrr-ai/fyrr/issues/106),
[#194](https://github.com/fyrr-ai/fyrr/issues/194) and the cold-read issues
[#103](https://github.com/fyrr-ai/fyrr/issues/103) and
[#104](https://github.com/fyrr-ai/fyrr/issues/104).

**Results: not yet measured.** Earlier runs of this protocol committed no
results file, so this page publishes none of their figures. The script prints
one JSON report on stdout, with the fyrr version, commit, machine and storage;
a rerun with the [commands](#commands) below whose report is committed is what
gives this page its numbers.

## What a run measures

- **Corpus.** 3,000,000 rows of 128 dimensions (`f16`, `cosine`, the defaults
  `dense_partition_rows = 550`, `dense_rq_bits = 1`), synthetic: 1,000 Gaussian
  clusters (noise 1.0 around centres of unit spread), and a text of 24 words
  per row drawn from a Zipf vocabulary of 100,000 words. Rows are written
  through `POST /v1/namespaces/{ns}/documents` in 60 requests of 50,000 rows,
  one after the other. No embedding call is in the path.
- **Subjects.** The namespace is not open. Every row is readable by `grp:all`,
  every 10th row also by `usr:p10`, every 100th also by `usr:p1`. Three API
  keys read as `grp:all` (**100%** of the rows), `usr:p10` (**10%**,
  300,000 rows) and `usr:p1` (**1%**, 30,000 rows). The restricted rows are an
  even sample of every cluster.
- **Queries.** Dense: a `vector` alone. Full-text: a `query` of 3 words (Zipf
  rank 10 or more), no embedding. Hybrid: both. `limit` 10, `output:
  metadata`, one client, one request at a time. 100 queries per lane and
  subject after the first. Query vectors are drawn from the corpus distribution
  and are not rows of it.
- **Recall.** Of the dense lane, against the exact 10 nearest rows the subject
  may read. The truth is a scan in numpy over the stored 16-bit values (the
  `exact` search is capped at 100,000 rows, `MAX_EXACT_ROWS`), 100 queries per
  subject. The reader's own `POST /recall` (10 samples, key with `admin`) is
  reported next to it for the 100% subject.
- **Cold.** A fresh `reader serve` process on an empty mirror, whose first
  query is measured with the reader's own request and byte counters. Storage
  is local, so a request has no network time: the request counts and bytes
  carry over to an object store, the seconds do not.
- **Writer.** `writer serve` and `writer maintain` run with `writer.threads =
  2` on cores 0-3 (`taskset -c 0-3`), because all-core vector index builds
  hard-reset a shared host. The reader is not pinned; its mirror is limited
  by `mirror_max_bytes = 8589934592`.
- **Memory arms.** `reader.memory_max_bytes` in three arms by default: the
  default **2304 MiB**, **6144 MiB** and **8192 MiB** (`--memory` takes the
  values in bytes).

## Commands

```sh
PATH=$HOME/.cargo/bin:$PATH fyrr-cargo build --release
# load, maintain, then the queries of every reader arm; keep the namespace
scripts/bench-scale --rows 3000000 --queries 100 --native-recall 10 --keep \
  --dir DIR > report.json
# the same namespace, queries only
scripts/bench-scale --reuse DIR --queries 100 --native-recall 10
# one more `writer maintain` with a longer step budget, then the queries
scripts/bench-scale --reuse DIR --maintain --maintain-step 1h \
  --queries 100 --native-recall 10
# only some reader budgets, in bytes
scripts/bench-scale --reuse DIR --queries 100 --native-recall 10 --memory 6442450944
```

`--keep` leaves the namespace under `--dir`; delete it when done.

## Write path and index build

The script records the answer time of every 50,000-row request, the writer's
peak RSS (`VmHWM`), the storage bytes and the index segments after the load.
Each request is its own publication, so each leaves one more segment of every
index (the vector index, the full-text index and the scalar ones), and a
request time includes the segment's vector and full-text build.

It then runs `writer maintain` with the default
`writer.maintenance.step_max_duration` (5 minutes, `--maintain-step` changes
it), again while a run fails or still merged something, at most 8 runs, and
records per run its time, peak RSS, merge steps and the segments and fragments
after it. A run that cannot finish a step within the step budget fails with
`maintenance_step_deadline`. The tiered vector merge of
[#319](https://github.com/fyrr-ai/fyrr/issues/319) (#323) joins a few segments
per step instead of merging every segment in one step; reaching one segment can take more runs or a larger step budget.

Two index states matter for the queries: as a namespace written in 50,000-row
requests is left (many vector segments), and after the vector merge (fewer
segments, down to one).

## Reader memory

`reader serve` exits with `preparation_budget_impossible`, before it answers
`/readyz`, when the admission rule of the accounting (two warm claims and the
native cache minima, [tuning](../tuning.md)) asks more than
`reader.memory_max_bytes`. `tuning.md` predicts that for 1,000,000 rows and
more at the default budget; the log of the refusal names the minimum. The
script records, per arm, whether the reader serves, and the reader's peak RSS
(`VmHWM`) at `/readyz`, after the queries and after `/recall`, next to the
storage requests and bytes of the start. The namespace is opened lazily: the
first query reads the index files (below).

Results: not yet measured.

## Latency, warm

p50 / p95 / p99 in milliseconds after the first query of each lane on the
process, 100 queries per lane and subject, on a reader whose `/readyz` reports
`warm_ready`. The p99 of 100 queries is the second slowest. A shared host adds
noise to every tail.

Results: not yet measured.

## Cold first query and admission (#106)

A fresh reader, empty mirror, one subject per reader process. Request and byte
counts are the deltas of `fyrr_reader_object_store_requests_total` and
`fyrr_reader_object_store_bytes_total` around that query; `/readyz` came before
and is not included. On an object store every request has a round trip (this
is where #103 and #104 apply); local storage does not show it.

**Admission is not isolated.** The first query of a subject builds that
subject's permission set, and the search response exposes no per-stage time
(`stage_us` is omitted), so no time is attributed to admission. The
telemetry's `admission` stage does not carry the storage requests either, so
those are not separable. The whole cold first query contains the admission, so
its time bounds the admission of one subject from above; it is not a measure
of admission.

`isolated_admission` is a diagnosis, not a bound and not an admission time: on
one cold reader the script runs the first query of one subject (which reads the
files) and then the first query of each other subject, and compares the latter
with the same subject's later queries on that reader. Later queries have a
latency of their own, and the first query reads other things too, so the
difference is not admission alone.

Results: not yet measured.

## Recall

Recall@10 of the dense lane against the exact 10 nearest rows the subject may
read, 100 queries per subject and arm, with the default `nprobes` and
candidates.

The reader's own `POST /recall` (10 samples taken from the stored rows, 100%
subject) reports `recall_at_10` and `approximate`. When it answers
`approximate: false`, at least one sample was answered by an exact scan, and
its figure measures no index (see the route's
[documentation](../http-api.md#recall)); the numpy scan is then the recall
figure.

Results: not yet measured.

## Findings

Earlier, unrecorded runs of this protocol led to these issues and changes; the
figures behind them were not committed and are not repeated here:

- The default `reader.memory_max_bytes` refusing a namespace of this size with
  `preparation_budget_impossible` ([#318](https://github.com/fyrr-ai/fyrr/issues/318)).
- `writer maintain` failing to merge a many-segment vector index within the
  default step budget ([#319](https://github.com/fyrr-ai/fyrr/issues/319)),
  answered by the tiered merge of #323.
- The merged vector index being read in many small requests on the first query
  ([#320](https://github.com/fyrr-ai/fyrr/issues/320)), answered by the
  whole-file download of the vector index files in #322.
- A subject that reads few rows being slower than one that reads all of them
  (next section), and the scoring of one segment across tasks
  ([#1055](https://github.com/fyrr-ai/fyrr/issues/1055)).

### Why a restricted subject is slower

The search probes partitions until they hold as many rows *of the subject* as
the `nprobes` partitions hold of all rows. An even sample of 10% needs ten
times the partitions, and one of 1% needs all of them, so the index search of
a restricted subject probes more partitions. An exact scan is not
the remedy for a subject of tens of thousands of rows.

So this is a limit of the probe rule ("Callers who read few rows" in
`docs/tuning.md`), not a fault. `reader.nprobes` is one value for all callers.
The rule stays: these restricted rows are an even sample of every cluster, and
rights that select whole clusters need the rows the rule asks for
([#313](https://github.com/fyrr-ai/fyrr/issues/313)). Since 2026-12-15
`reader.probe_widening` ends the search of a restricted subject earlier by
default; `probe_widening = 1` restores the rule described here.

The latency and recall of each subject at `nprobes` 16, 64, 256 and 1024 are
not yet measured; rerun the queries with `reader.nprobes` set per run.

### Scoring one segment across tasks ([#1055](https://github.com/fyrr-ai/fyrr/issues/1055))

fyrr installs no `RabitScanFactory` on its Lance session, so `native_rabit_scan`
is `None` and Lance 15.0.0's `IVFIndex::search_partitions` takes the global-heap
path, where `query.query_parallelism` caps the number of `spawn_cpu` scoring
tasks. On a merged, one-segment IVF-RQ index (`dense_rq_bits = 1`),
`PreparedReader::candidates` now shares the four-task budget
(`scoring_tasks = width / segments`, clamped to `1..=4`, and `1` for multi-bit
codes whose per-task heap pruning would drop different rows) instead of pinning
`query_parallelism = 1` ([#1131](https://github.com/fyrr-ai/fyrr/pull/1131)).

For 1-bit codes, distinct approximate distances return the same `k` nearest
rows as single-task scoring (`candidates` orders by `(distance, row_id)`).
However, Lance 15.0.0's `OrderedNode::cmp` and `merge_topk_heaps` compare
distance only (no tie-breaker by row id), so an exact approximate-distance tie
straddling the shortlist cut-off can keep a different tied row id across splits
or core counts than `query_parallelism = 1`.

The latency, CPU per query and recall of this change against
`query_parallelism = 1` are not yet measured: the comparison run committed no
results file. To rerun it, load a merged one-segment namespace and compare both
builds with `scripts/bench-scale --reuse DIR --queries 100 --native-recall 0`
for latency and recall and `--authorization` for process CPU time.

## Not measured

- **Other dimensions.** Only 128 dimensions. A 1,024-dimension vector is 8
  times the stored bytes and the cold bytes; the row-state memory formula does
  not depend on it.
- **Real data.** Synthetic clusters and a synthetic Zipf text. Recall on real
  embeddings and the cost of real query terms may differ.
- **Object stores.** Local storage only: no network latency in any cold figure,
  no S3 request cost; the request counts are storage-layer counts.
- **More rows.** 3,000,000 only. 10,000,000 MS MARCO passages on AWS S3
  are measured with another harness and corpus in
  [query-10m-s3](query-10m-s3.md); nothing above. One size of this protocol
  gives no slope and no size limit of a namespace (#194).
- **Writes of other shapes.** Only 60 requests of 50,000 rows, each its own
  publication; coalesced commit groups, `dense_partition_rows` or
  `dense_rq_bits` other than the defaults, and re-partitioning.
- **Load.** One client by default (`--clients` sends more at once), no rate
  limit.
- **The other lanes' recall.** Full-text and hybrid have no recall figure; the
  open-namespace fast path (`open = true`) is not covered.
- **Admission after a version change.** Only the first admission of a reader;
  the rebuild after a publication.
