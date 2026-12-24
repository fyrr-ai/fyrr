# Operations

> **In short**
>
> - How to watch a running deployment: `fyrr writer status`,
>   `fyrr reader check`, `/readyz` and the telemetry in every successful tool
>   response of the default format.
> - How readers pick up new versions, what `fyrr writer maintain` does, and
>   how to restore, retire or purge.
> - How an operator queries the served version with DuckDB, around every
>   permission check.
> - What a release keeps compatible, which changes need a fresh namespace, and
>   how to switch to one.

Setting a deployment up (topology, images, scheduling) is in
[deployment](deployment.md).

## Monitoring

- `fyrr writer status` prints the serving `content_sequence`, envelope and
  pending-envelope counts, quarantined entries per reason, the directory's
  identity generation, the age of the last permission and member read per
  source (`source_reads`; null for a read that never completed), the
  [blocked sources](#blocked-sources) (`blocked_sources`) and a `warnings` list with fixed codes (for example
  `physical_purge_deadline_at_risk`). It never names documents or users.
- `fyrr reader check` exits nonzero when the publication cannot be admitted;
  the HTTP server answers `/readyz` from the head the version check holds,
  with no storage request: not ready once a check fails or that head is two
  check intervals old, or when the scheduler has failed. A reader whose
  request scheduler of the configured namespace fails exits with a nonzero
  code, over stdio and over HTTP (after draining its requests), so that its
  supervisor restarts it; no liveness probe is needed. A failed scheduler of
  a namespace opened by path does not end the process: that namespace
  answers 503 until the reader restarts.
- [Metrics](#metrics) are served in the Prometheus text format when a
  `metrics_listen` address is configured.
- [Vector recall](#vector-recall) says how closely the vector index agrees with
  an exact search, measured on request.
- Every successful MCP tool response in the default `structured` format carries
  S3 request counts in `metadata.telemetry`. All tools but `search` report
  stage timings there, too.
- A tool call or JSON route answered under a code other than its internal one
  (most often `storage_unavailable` for a failed embedding of an exact search,
  a publication or a configuration fault) logs one line on stderr with both
  fixed names and the tool, for example
  `telemetry error=renamed internal=embedding_timeout client=storage_unavailable tool=search`.
  `tool` is `search`, `fetch`, `list_filters`, `aggregate`, `recall` or
  `report`. Many of these internal codes do not heal by retrying.
- `fyrr writer serve` logs a failed sync worker as
  `writer_service event=worker_failed at=TIME retry_at=TIME source=SOURCE_ID code=CODE`:
  `code` is the closed code the worker's report names, or `timed_out` or
  `worker_failure` when it has none it may name. When the worker's provider
  host did not start (`provider_invalid` before any kind ran,
  `provider_failure` for a kind), the line ends in `cause=CAUSE`:
  `python_unavailable` (no Python 3.11 or newer found), `sdk_unavailable` (the
  connector SDK or pyarrow cannot be imported), `protocol_mismatch` (the
  installed SDK speaks another host protocol) or `python_failure`. Run
  `fyrr config check` to diagnose the installation. The `writer sync`
  report does not include the service log's `cause` field.
- `fyrr writer serve` logs a failed maintenance turn as
  `writer_service event=maintenance_failed namespace=NAME code=CODE`: the
  namespace and the closed code of the error, never its text.
- A `storage_unavailable` the writer logs (`event=commit_failed`,
  `maintenance_failed`, `directory_pull_failed`, `sweep_failed` and
  `scim_failed`) carries
  `cause=CATEGORY` where the storage or dataset error behind it is known:
  `precondition`, `already_exists`, `not_found`, `permission_denied` or
  `unauthenticated`, the categories of `telemetry head_write=failed` but its
  generic `storage_unavailable`, which logs no `cause`. No path, object or library message is
  logged. The code sent to a client or printed by a command stays
  `storage_unavailable`. A commit that could not use the writer's local
  scratch space (`TMPDIR`) to verify staged files logs `cause=scratch`, and one
  whose conditional PUT of a new object the store does not implement
  `cause=not_implemented`.
- `writer_service event=directory_pull_failed code=directory_pull_failed` carries
  `cause=CATEGORY`: `client_unavailable`, `request_failed` (not retried: TLS, a
  redirect), `retries_exhausted` (every try timed out, lost its connection or
  got a 5xx or 429), `unauthorized` (401 or 403: check the credential and its
  roles), `status` (another answer that is not a success), `body_too_large`,
  `body_invalid` (not JSON), `shape_invalid`, `field_invalid`, `duplicate_id`,
  `group_limit`, `unknown_group` or `snapshot_invalid`. No URL, id or answer
  text is logged; `fyrr writer sync --directory` still prints
  `directory_pull_failed`.

## Metrics

`reader.http.metrics_listen` (reader) and `writer.serve.metrics_listen`
(`fyrr writer serve`) open an extra listener that serves `GET /metrics` in the
Prometheus text format. Without them there is no listener. It has no
authentication, so bind it to a loopback or private address. It is for
operators only: the walk and admission totals describe the whole namespace,
not one caller's grant. No label or
value carries a namespace name, an identity, a query or document text, and
every label has a few fixed values. The writer counters below cover events in the
`fyrr writer serve` process. Separate sync workers and CLI commands log
their own failures.

| Process | Metric | Meaning |
| --- | --- | --- |
| reader | `fyrr_reader_http_request_duration_seconds{route,code}` | Histogram of HTTP requests by route (`mcp`, `search`, `fetch`, `aggregate`, `recall`, `prewarm`, `report`, `list`, `readyz`, `refresh`, `metadata`, `other`) and HTTP status code; its `_count` is the request count. |
| reader | `fyrr_reader_queue_wait_seconds` | Histogram of the time from the arrival of a request to the start of its execution. |
| reader | `fyrr_reader_mirror_hits_total` | Reads answered from the local mirror. |
| reader | `fyrr_reader_object_store_requests_total`, `fyrr_reader_object_store_bytes_total` | Reads the mirror sent to the object store, and their bytes. |
| reader | `fyrr_reader_mirror_bytes` | Bytes of the local mirrors, as last measured. |
| reader | `fyrr_reader_mirror_evictions_total` | Mirror files removed to make room. |
| reader | `fyrr_reader_open_namespaces` | Namespaces held open: the configured one and those opened by request path. |
| reader | `fyrr_reader_query_embedding_cache_total{outcome}` | Query embedding cache lookups per query position in `prepare()` (`hit` or `miss`; duplicate queries in a batch count per position, and late hits resolved in `schedule()` remain counted as misses). |
| reader | `fyrr_reader_query_embedding_calls_total`, `fyrr_reader_query_embedding_retries_total` | Live query embedding HTTP request attempts made by the reader (including retries and attempts that fail during connect), and the retries among them. |
| reader | `fyrr_reader_admission_build_seconds{retired}`, `fyrr_reader_admission_rows_total{retired}` | Histogram of the row mask builds of a grant (once per subject and version), and the rows they admitted; `retired` is `1` when a source is retired. |
| reader | `fyrr_reader_partition_walk_seconds{phase}`, `fyrr_reader_partition_walk_partitions_total`, `fyrr_reader_partition_walk_rows_total` | Histogram of the walks of the vector index for a grant's partition maps: `roots` takes the roots the generation opened at its first binding, `table` reads every partition once per generation, `count` counts a grant's rows from that table, and `partitions` reads and counts by row where the table cannot be used. The counters are the partitions and row IDs read. |
| reader | `fyrr_reader_dense_partitions_searched_total` | Vector-index partitions that dense searches by the caller's partition maps searched. Each pass adds a segment's partitions once that segment's index search returns, so a search whose rescore pool grows counts every pass; a segment whose search fails adds nothing, and segments that returned before it stay counted; see [callers who read few rows](tuning.md#callers-who-read-few-rows). The native search, including the fallback to it, is not counted. |
| reader | `fyrr_reader_filter_mask_seconds{kind}`, `fyrr_reader_filter_mask_rows_total{kind}` | Histogram of the row masks of a request (`filter`, `contains`, `fetch`), and their rows that the caller's grant admits. |
| writer | `fyrr_writer_publications_total` | Content publications: each new manifest version, from a commit group or a maintenance run. A change of the head without one, such as a rejection before the first version, is not counted. |
| writer | `fyrr_writer_commit_rounds_total{outcome}` | Commit rounds: `published` (at least one publication), `idle`, `busy` or `failed`. An idle round can include [API writes](http-api.md#write-documents) that skipped every change. Count skipped changes from the responses. |
| writer | `fyrr_writer_commit_duration_seconds` | Histogram of the duration of the rounds that published; a round may publish several groups. |
| writer | `fyrr_writer_oldest_source_read_timestamp_seconds{kind}` | Oldest known successful upstream read in Unix seconds for `permissions` or `members`, zero when none is known. |
| writer | `fyrr_writer_missing_source_reads{kind}` | Number of active sources with no known successful read of that kind. |
| writer | `fyrr_writer_failed_sources` | Number of sources whose latest scheduled worker failed to start or finish successfully. Each counts once until a worker succeeds that reads every kind that is due, not only the permissions and members after a killed one. Starts at zero on restart. A successful worker can have changes still waiting for publication. |
| writer | `fyrr_writer_pending_envelopes` | Envelopes waiting, summed over the namespaces the writer committed, each as of its last read; an idle round does not read them again. |
| writer | `fyrr_writer_maintenance_steps_total{step}` | Maintenance steps done: `compaction` or `index_merge`. |
| writer | `fyrr_writer_rejected_envelopes_total` | Envelopes the committer rejected. |
| writer | `fyrr_writer_head_write_failures_total{stage,category}` | Failed head writes under a lease (`telemetry head_write=failed`). The stage is `publish`, `renew` or `release`. The storage category is `precondition`, `already_exists`, `not_found`, `permission_denied`, `unauthenticated` or `storage_unavailable`. The store may have applied the write, so a failure alone does not establish lease loss. Expiry before a write attempt does not increment this counter. |
| writer | `fyrr_writer_unreadable_envelope_reads_total` | Envelope reads that did not parse (`telemetry envelope=unreadable`). Each failed parse counts, including repeated reads of the same envelope. See [Blocked sources](#blocked-sources). |
| writer | `fyrr_writer_blocked_chain_observations_total{kind}` | Each walk that finds a blocked chain (`telemetry chain=blocked`) counts once. The kind is `content`, `permissions`, `members` or `reconcile`. Commit rounds and `/admin/status` can observe the same chain repeatedly. Check `blocked_sources` for the affected sources. |
| writer | `fyrr_writer_sidecars_total{outcome}` | [Sidecar](#sidecars) jobs that ended: `written`; `namespace_gone` (the namespace was deleted, is being deleted, or is another one now); `file_gone` (version cleanup removed the file first); `file_digest_mismatch`; `sidecar_too_large`; `retry_exhausted` (storage failed for 10 minutes); `stopped` (the process ended first). All but `written` leave the file to a later scan. |
| writer | `fyrr_writer_sidecar_queue_age_seconds` | Histogram of the time from a sidecar's job being queued to its sidecar being written. |
| writer | `fyrr_writer_file_read_backs_total` | Files a publication read back to take their digest (`FileRef.digest`): written by an earlier process that stopped, or copied by Lance on the server. A file this process wrote, or one a worker prepared, is never read back. |

Histogram buckets are 5 ms to 120 s. Counters reset on restart and stay
absent until their first update. For example, a fresh process does not serve
`fyrr_reader_mirror_evictions_total` or
`fyrr_writer_rejected_envelopes_total`.

### Alert on source reads

Scrape each `fyrr writer serve` instance. The two gauges cover the sources in
its startup configuration with `permissions = "sync"` and an interval for
the kind. Both start at zero for a kind with no such sources. Removing a
source or changing its mode takes effect on restart. A configured source
drops out of both gauges when its worker reports retirement. Until then
(even if provider startup fails) the service counts it conservatively.

After a restart every configured read starts as missing. A worker reports
the cursor timestamp after a complete read, including one that found no
changes. A worker that skips a read because it is not due reports the
existing cursor timestamp. A failed or partial read leaves the previous
observation in place, or the read missing if none was known. Each process
learns about other writers' reads only when its own workers observe them.
Keep the instance label. Summing counts can double count sources and taking
the newest timestamp across writers can hide a stalled writer. Scrapes
read only memory.

This example assumes five-minute intervals and allows ten minutes since
completion and two minutes for worker startup. Adjust the limits for the
slowest expected read of each kind. Keep the clocks synchronized. Set the
job name to your scrape job and monitor each expected target if discovery
can drop individual instances.

```yaml
groups:
  - name: fyrr-writer
    rules:
      - alert: FyrrWriterUnavailable
        expr: up{job="fyrr-writer"} == 0 or absent(up{job="fyrr-writer"})
        for: 2m
      - alert: FyrrSourceReadMissing
        expr: fyrr_writer_missing_source_reads{job="fyrr-writer"} > 0
        for: 2m
      - alert: FyrrSourceReadStale
        expr: time() - (fyrr_writer_oldest_source_read_timestamp_seconds{job="fyrr-writer"} > 0) > 600
```

1. **Source lag.** Run `fyrr writer status` with the affected writer's
   configuration. Find the alert's `kind` in `source_reads` and look for a
   null `last_read_at` or the highest `age_ms`. Match `source_id` to
   `event=worker_failed` and its retry time. Status reads storage, so it
   can show a read another writer completed. `unsynced_source_inputs` and
   `unsynced_sources` indicate configuration drift. A successful content
   sync says nothing about either rights read.
2. **Publication lag.** A completed read can still have unpublished changes.
   Check `pending_envelopes`, `blocked_sources`, rejections and commit
   failures on the committer. Check the published `content_sequence` and
   `directory.identity_generation`. An unchanged read needs no publication.
3. **Reader lag.** Once the change is published, check `/readyz` and retry
   the affected request with `consistency: "strong"`. This checks the
   serving head, never the upstream source. The
   [revocation bound](security.md#revocation) starts at publication and
   defaults to 60 seconds. If the source cannot be refreshed and access
   must end, retire the source.

## Vector recall

The vector index finds the nearest rows approximately. Its recall is the share
of the rows an exact search over the same rows would return that the index
returned too, at the 10 and at the 75 nearest (`recall_at_10`, `recall_at_75`).
The reader measures it on request, over the rows the caller may read, under
the same filter and with the namespace's distance.

At rank 10, equally distant rows can fill the places tied at the cutoff,
including rows outside the exact reference's 75 IDs. At rank 75 the metric
compares IDs, so ties at that cutoff can lower it even for exact searches.

`POST /v1/namespaces/{namespace}/recall` measures a number of stored vectors
at once, whatever the traffic. It needs the `admin` and the `read` role of an
[API key](identity.md#identityapi_keys), and the key reads only the rows its
`readers` bind it to: they are the rows it samples and searches. See
[Recall](http-api.md#recall) for the body and the answer. The request holds one
query slot, like a query, and its `deadline_ms` bounds the whole run: each
sampled vector costs one index search and one exact scan of every row the key
may read and the filter selects, so size `count` and the deadline to the
namespace. The answer holds counts and recall, never a document's key or text.

## Reader refresh

Readers check the serving head every `reader.version_check_interval` (30 s),
or on `SIGHUP`, or HTTP `POST /admin/refresh` when
`reader.http.operator_credential` is set (rate-limited to once per five seconds; it answers `503`
when the head or, on a reader that declares API keys, `api-keys.json` cannot be read). An HTTP
reader started before the namespace's first content publication answers `503
publication_unavailable` and tries to open the namespace at each of those intervals, or at once on
`SIGHUP`; its metrics listener is bound only once it serves. When the namespace is deleted while it
waits, it exits with `storage_unavailable`, as a reader started without a namespace does.

The reader prepares a new version in the background and activates it between
requests. If preparation fails, the reader retries. Until the switch, it can
serve the previous version only while the current permissions allow it and
the version is younger than `writer.purge_window`, measured from publication.

A version can stay current past that age. Once the reader sees a newer
version, the age limit applies immediately. For example, with the default
one-day window, replacing a two-day-old version can make a fetch return
`503 storage_unavailable` until the new version is ready. The writer keeps
the old files for at least an hour after replacement, but that does not
extend the reader's window.

When the namespace at the reader's
storage URI is deleted, a running reader refuses every request
(`storage_unavailable`) from its next version check on. When it is created again there, the reader refuses
with `authorization_unavailable` until it has prepared the new namespace's
first publication, then switches to it without a restart; it never serves the old namespace's rows.
Memory and disk are bounded by
`reader.memory_max_bytes` and `reader.mirror_max_bytes`, for all open
namespaces together. When the disk of the mirror is nearly full, the reader
keeps answering and reads from storage what it cannot keep. To open a new
version it still has to write a small file there. If something else has filled
the disk to the last byte, it logs `event=mirror_pin_failed` and stays on the
version it has, and requests with `consistency: "strong"` fail until there is
space.

A reader of an earlier release kept the mirrors of namespaces opened by
request path in `<reader.mirror_path>.paths`; after stopping those readers,
remove that directory (`rm -rf <reader.mirror_path>.paths`), because this
release neither reads nor sweeps it.

On S3, when an answer to the reader stays silent for 5 s, before its first byte or within its body,
the reader drops the connection and asks again for what is missing, the rest of a file or the whole
page of a listing, so one stalled connection need not use up the deadline of a query. The limit does
not touch an answer that keeps delivering. A service that needs longer than 5 s before every first
byte, such as a gateway that fetches a whole object before it answers, needs a higher limit: set
`AWS_READ_TIMEOUT` (for example `20s`) in the reader's environment. The writer has no such limit
unless that variable is set for it, too.

## Maintenance and retention

Maintenance keeps a version for at least `writer.purge_window` (one day)
from publication and at least one hour from the commit that replaces it.
That hour starts even if a reader is asleep. `fyrr writer
maintain` runs in lease-held steps: it publishes pending permission changes,
removes unreadable rows, compacts fragments, updates indexes and deletes
retired versions, old envelopes, the publication manifests that only older
versions named, the member, container grant and directory objects that no
head of the last hour names, and the [sidecars](#sidecars) older than an hour
that no kept publication lists, with one more `LIST` of `pages/` and no
further read of a manifest: it takes the files of each kept publication from
the manifests the run reads anyway. A run that cannot read every kept manifest
deletes no sidecar. A namespace without a publication, such as one created
again, keeps no old sidecar.
Whether a version that leaves the window while a run is under way is deleted by
that run or the next one depends on when the run reads its history.
Before it deletes from what a listing of publication manifests, policy or
identity objects has answered, a run reads the head in storage: if another
process holds the lease, it deletes none of them, and it never deletes the
manifest that head names. A process that takes the lease after that read does
not stop the deletion of what the run listed before it, as before; the manifest
it publishes is not in that listing. Hosts that share a namespace so
need no common clock to keep the served manifest; one whose clock runs behind
can still delete other old files until its next lease renewal fails, a third of
the lease time later.
`fyrr writer serve` runs it when
the served version has a vector index with more than 64 segments and two neighbors that fit one merge step (see `writer.maintenance.step_max_duration`), or, at most once
an hour, has fragments with deletions or has gone
`writer.purge_window` minus one hour (or three days, if shorter) without it; `writer.serve.maintenance =
false` turns that off; see also
[waiting writes](#maintenance-and-waiting-writes) and
[what a delete leaves](#what-a-delete-leaves-and-until-when). Both give the
vector index of a grown namespace a model of more partitions, in steps (see
[`dense_partition_rows`](tuning.md)). Physical purge
removes one revoked document root per bounded step and publishes that step
before continuing. A large revoke
therefore needs multiple publications; permission changes are drained
between steps.
A document has no readers until a permissions read names them when it is new,
returns after a delete or its own content took away the last of them.
Maintenance keeps its text until then. It removes the text of a document that
a permissions read left without readers. When a later one names readers again,
most connectors send the text again on their own. `google-drive` and `notion`
read only what changed: there it returns with
`fyrr writer sync SOURCE --kind content --full`, run once that permissions
read is committed.

### Sidecars

A file of a version larger than 1 MiB gets a sidecar,
`namespaces/<ns>/pages/<path>.<digest>`: the levels of the page tree whose
root is the file's digest in the manifest, about 1/256 of the file. The writer
that published the file writes it in the background once the head that
publishes the file is written, so it never delays a commit and is never
written for a publication that failed: from the tree it kept while the file
went to storage, or, when its 64 MiB of sidecar memory were taken, by reading
the file back. A read-back streams level 0 of the tree to storage as it is
built, in 5 MiB parts of a multipart upload once the sidecar is larger than
one part (files above about 1.25 GiB), and completes the upload only once the
file's length and digest are the manifest's; other bytes get no sidecar
(`file_digest_mismatch` in the log). It holds one part and the levels above 0
of the sidecar memory, about 5.3 MiB for a 20 GiB file. A tree kept for a
file that no publication takes within 10 minutes, as of a commit that failed
before its publication, gives its memory back to a read-back that waits for it,
and the file is read back if it is published later. A one-shot command such
as `writer commit` waits up to 30 s for its sidecars before it exits.

A sidecar can be missing: after a crash, a one-shot command that exited
first, a job that a delete stopped, or a file of more than about 3.7 TiB
(`sidecar_too_large`). Local storage has no multipart upload: there a sidecar
is one write, and a file of more than about 16 GiB has none. A writer that
takes the lease to publish content (`commit`, `serve`, `maintain`, the write
API) lists `pages/` in the background at most every 5 minutes per process and
namespace, and writes the missing ones. `writer restore` lists instead after
it publishes, under its lease, for the files it restored, within the same
5 minutes. `writer repair-sidecars` lists at once, reads every sidecar whole
to find one of the right length that does not hold, and waits until the
missing ones are written. Other commands that take the lease (sources,
secrets, SCIM, `read-only`, a delete) do not list. No reader reads a sidecar
yet.

A job that stops during a multipart upload leaves an incomplete upload, which
S3 bills as storage until it is aborted: give the bucket the lifecycle rule
`AbortIncompleteMultipartUpload` after 1 day for the prefix `namespaces/`
([deployment](deployment.md)). It removes no object.

Sidecars are derived. A sidecar job writes nothing once the head is gone, is
of another incarnation, or a delete holds its lease; a delete that failed does
not stop it. `writer namespace delete` removes sidecars without asking the
export for them, also one that lands while it runs, and `writer namespace
create` removes the sidecars a delete left behind before it creates the head.

### Maintenance and waiting writes

Maintenance runs in turns: between two steps it gives the namespace lease up,
also from time to time when no write waits, for another process that may wait
for it, and goes on later. In order, a run reads the history of publications,
builds the attribute indexes that are missing or have another kind or analyzer, merges
crowded indexes, compacts, merges the other indexes and cleans up, and its
last publication records the completion (`maintenance_completed_at` of the
manifest). A run whose version cleanup left something records none and goes
on. While writes follow each other without a pause, only one step comes after
a round of them: an index build, the merge of a crowded index, or a join that
those merges made possible. The rest waits for a pause, for a
`writer.commit.coalescing_timer` that finds no write waiting, or until the run
is late.

A write that `writer serve` can publish waits behind at most one maintenance
step of its namespace: the one in progress, or one that starts after a round
of writes. No further step starts before the write is published. The
exceptions: a run that is late (due for an hour) looks at no waiting write for
half a `step_max_duration` or 30 seconds, whichever is shorter, and gives way
to a write that waits at the first step boundary after that; and a namespace
maintained by another
process or an admin command keeps its lease until that ends.

An acknowledgment, even of one row, can therefore take one step, up to
`step_max_duration` (5 minutes by default,
[`[writer.maintenance]`](reader-writer.md#writermaintenance-writerserve)), plus
its own publication, and longer behind the work listed below as not bounded by
a step. A request that is ready to publish waits at most 10 minutes for its
turn: the server then answers `503 busy` and publishes none of its document
changes, or `503 outcome_unknown` once the publication had begun
([write errors](http-api.md#write-documents)). What comes before that wait is
not part of the 10 minutes: reading and checking the request, embedding its
texts, and publishing a namespace or attributes it adds. Set a client's write
timeout above 10 minutes with room for that, or treat its own timeout as an
unknown outcome; the
[Python](https://github.com/fyrr-ai/fyrr/blob/main/clients/python/README.md#connections-and-timeouts)
and [TypeScript](https://github.com/fyrr-ai/fyrr/blob/main/clients/typescript/README.md#connections-and-timeouts)
clients default to 30 seconds. A lower `step_max_duration`, such as `1m`,
shortens the wait: the same maintenance then takes more steps, each a
publication of its own, a vector model grows to fewer partitions, and a
full-text index keeps smaller segments.

A [SCIM](identity.md#other-directory-providers) change does not wait: while a
step, a write turn or another process holds the lease, it answers `503` with
`Retry-After: 1` and publishes nothing, and the provider sends it again.

Steps of the vector and full-text indexes and of compaction are sized to
`step_max_duration`, but a fragment is rewritten or encoded whole. The size of a
full-text step is an estimate from the bytes of the index files
([full-text partitions](tuning.md#full-text-partitions)). A merge of
any other index is one step over all its
segments, and the purge of the denied documents of a source, up to 256 of them,
is one step; both are ended after `step_max_duration`, without a result unless
the head was already accepted and only its answer is late. A purge step that is
ended is tried again with half as many documents, down to one. Not bounded by it: building attribute
indexes, for the first time or for another kind or analyzer, which is one step over
the whole table for all of them together; training a vector model once it
runs; permission changes that are published at a boundary and the recovery at
the start of a turn; and, each as a whole, the last publication, history,
cleanup passes, staging and retention.

Segments and fragments are bounded while two neighboring fragments fit one
step and the merges of the indexes end in theirs; a full-text index keeps about
one segment for each 300 MB of its files with the default `step_max_duration`. A late run goes first; a process that stops,
or whose steps fail, defers it.

### Namespaces nobody writes to

With the write API, committer and maintenance enabled, `writer serve` checks
idle namespaces at startup and once per hour of wall time, regardless of
`writer.commit.coalescing_timer`. The configured namespace has its own timer.
For each other namespace the writer reads a fresh head and reuses the served
manifest while its pointer and the incarnation match a cached entry. It
writes nothing where no maintenance is due.

Due namespaces take turns one at a time, when no write waits or when a turn
is late. If writes or schema changes take precedence for 10 seconds, the
namespace gives up its place until the next hourly check. Time spent on
other namespaces' turns does not count. A run ends if the namespace is
created again. A run that finds nothing to compact, merge or delete makes
one publication, once a day with the default `purge_window`.

Left to others are namespaces of connector sources, which only the process that
is configured with them maintains, and those of a newer release. A namespace
that is deleted or created again meanwhile, whose lease another process holds
or that a write waits for is skipped. So is one that cannot be read, and one with a
reranker where the process has no `[namespace.rerank]` to reach one with: a look
that skipped such ones logs `writer_service event=sweep_incomplete unread=N rerank=M`. All of them are looked at
again an hour later. Several `writer serve` of a deployment look at the same
namespaces; the first that takes the lease maintains, and the others find the
run complete. A run keeps the identity and the policy that the namespace has,
whatever the configuration of the process; `writer.purge_window` is that of the
process, so give every one of a deployment the same.

The writer lists only the immediate children of `namespaces/`. Local storage
keeps an open directory between batches of up to 10,000 names. S3 uses
`ListObjectsV2` with the delimiter `/` and follows continuation tokens even
on short pages. Neither backend walks the datasets. The writer sorts up to
10,000 names at a time plus the remainder of the last S3 page, and waits
for the committer to take due work before continuing when the queue is full.
Unpaged HTTP and CLI listings still allow at most 10,000 matching names.

The counts below are computed, not measured, for an hourly pass of one
configured namespace among the given names, the others empty: one LIST per
1,000 names on S3 (rounded up), one local directory batch per 10,000 names,
and one head `GET` of each other namespace, 404 when it has none. The cost
is that of 720 hourly passes of one writer at
[S3 Standard request prices](storage-costs.md). It excludes setup, the
primary namespace, retries and any work due. Request counts of a pass on
RustFS or AWS S3 are not yet measured: no run has committed a results file.

| Names | Local directory batches | S3 LISTs | Other head GETs | S3 discovery per 30 days |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 1 | 1 | 1 | $0.004 |
| 101 | 1 | 1 | 100 | $0.032 |
| 10,000 | 1 | 10 | 9,999 | $2.916 |
| 10,001 | 2 | 11 | 10,000 | $2.920 |

The first timer tick after the primary namespace is created publishes its
identity. Once it is published, a pass writes to no namespace. A writer
killed in the middle of a pass lists again on restart and checks every
other head, including those it had checked.

Add one `GET` per uncached served manifest and, when attributes or a changed
policy require it, one per uncached policy. The manifest cache holds at most
256 entries and 8 MiB. Short pages, loose objects and retries can increase
S3 request counts.

A listing failure logs `writer_service event=sweep_failed`. The next hourly
pass or a restart starts at the beginning, checking current heads again.
A persistent directory read error can keep the writer from reaching later
entries. Check the directory and its permissions if failures repeat.
Where a bucket policy limits `s3:ListBucket` to one namespace, the service
still maintains the configured namespace and those written through it.
Run `writer maintain` for each of the others, with a configuration that names it.

### What a delete leaves, and until when

A delete leaves the document's content in the files of the served version until
a maintenance rewrites them, and in the older versions until a maintenance
deletes those: the first one after a version is `writer.purge_window` old and
has not been served for an hour. In a
namespace that `writer serve` maintains the first is due an hour after the last
complete maintenance and begins within another hour. The next ones follow
within `purge_window` of each other (three days and an hour if that is shorter,
two hours if that is longer). Content that was deleted has so left every
retained version and its files within `purge_window`, that interval, two hours
and the time the runs take, about two days and two hours by default.

The write API passes prepared rows in memory where possible. When the queue
has no room for a batch, it writes a temporary file. The queue holds at most
512 MiB of arrays, a quarter of worker memory or half the maximum commit
group size, whichever is smallest. No version references that file. The
first maintenance after 7 days deletes it. Cleanup may take longer after a
process stops, while steps fail, while
storage cannot be read or listed, where the lease is held by others, and where
many namespaces wait for their turn. For a shorter one run `writer maintain`
after a delete and again when the versions are `purge_window` old.

### Working space

A sync worker keeps a disposable SQLite index per command. Provide a
writable `TMPDIR` or writable mirror parent; there is no working-directory
fallback. A sync worker that cannot use it (no space, an I/O, SQLite or
ownership failure, or a `fyrr-writer-<uid>` directory there that is not
[private to the writer's user](security.md#private-local-directories))
reports `scratch_unavailable`.
Cleanup preserves pending work, the envelope at the watermark of each source and
kind, and the parts of a listing whose last part is not taken yet, unless the listing
is refused or replaced or its source is retired. Repeat commands for further cleanup.

## Restore

```sh
fyrr writer restore PUBLICATION_ID      # new version from that point
```

The ID of the publication that is served now is the `publication_id` that
`fyrr writer commit` and `fyrr reader check` print, that the
[namespace report](http-api.md#namespace-report) answers and that the
[metadata](mcp-tools.md#response-metadata) of a reader response in the default
`structured` format carries. A document write, `fyrr writer serve` and `fyrr writer maintain` name no
publication: record the ID before a change that you may want to undo.

No command prints the ID of an older publication. Its manifest is the object
`<storage root>/namespaces/NAME/publications/PUBLICATION_ID.json`, and
`committed_at` and `sequence` in it tell when it was published. Each write,
settings change and maintenance step is a publication of its own, so the one
before the served one often has the same documents. On local storage:

```sh
jq -r '[.committed_at, .sequence, .publication_id] | @tsv' \
  "$STORAGE_ROOT"/namespaces/NAME/publications/pub-*.json | sort
```

A publication older than `writer.purge_window` fails with
`restore_horizon_expired`, also while its manifest is still there, and so does
one a file of which is gone: a data or deletion file of its version, or a file
of an index the restore keeps. That is checked before a version is written. The
files of an index the settings have switched off since are not needed.

Only a namespace written through the [write API](http-api.md) is restored.
It publishes the Lance version of the chosen publication again, as a new
version under the namespace lease: its documents come back as they were then,
**with the readers they had then**. The namespace's current settings, policy and
identity stay: an attribute index that the settings have switched off since is
dropped with the restore, and one switched on since is built by the next
maintenance. If the restored string index has a different kind, it serves
until maintenance publishes the requested kind. A write the API accepts during
the restore is applied after it. A namespace of connector sources is a derived index and fails with
`restore_unsupported`: sync it again, or copy a backup back (see below). A copy
of one fails the same way, and so does a namespace with a retired source, whose
purged rows a restore would bring back. `fyrr
writer verify` scans the whole pinned publication and needs only namespace
storage.

A head that names a publication manifest missing from storage stops every
command with `storage_unavailable`. `fyrr writer restore --missing-head`
publishes the head's version again, for a namespace of either kind, under the
namespace lease, after the newest publication still in storage whose chain is
whole and with a sequence above the missing one. It writes no version and goes
back to none: every write the version holds stays, those of the write API
included. What a connector wrote after that publication is taken again by the
next `writer commit`: a change the version holds is skipped, and a delete of a
document already gone is refused as `revision_conflict`, so the document stays
deleted. The longest list of a multi-vector attribute is not known after it, so
the reader sizes the memory of its searches as for a namespace an older release
wrote. It fails with
`head_unrecoverable` when no such publication is left, when a file of the
head's version is gone, when a version was written after it, or when a permission
or member read is pending after that publication: permission reads are applied by
revision, not in order, so the next commit could publish an older right over the
head's. It checks this before it takes the lease and writes nothing then; only a
state that changes between that check and the lease is refused under the lease,
which writes and releases the lease as other commands do.

## Backup and copy

```sh
fyrr --config prod.toml writer namespace copy --to-config backup.toml
```

copies the namespace of `prod.toml`, as the one version its head serves when the
command starts, into the `[storage]` of `backup.toml`: another bucket or region.
The source is only read and can be written meanwhile. The copy has the same name:
the keyed hashes in its rows are made with it, so a copy under another name, or
in the same storage, is not supported yet. A storage that contains the source's or
lies inside it is refused as well, since removing the outer one removes both
(`copy_same_storage`): put the copy beside it. `identity.hashing_key` must be the
same in both files; another key fails with `hashing_key_mismatch` and writes nothing.
The copy is a namespace of its own and writable: point a reader or writer at it
with the storage of `backup.toml`, and it finds the same documents with the same
access. It holds no history, so `writer restore` reaches nothing older than the
copied version, and its connector sources read again from their start. A namespace
whose rights are synchronized (`permissions = "sync"` sources or a directory) is
copied behind a recovery gate: its snapshots are carried, sealed with the
`identity.encryption_key` of `backup.toml`, and serve no one until the reads they
came from are made again; meanwhile only the readers that `backup.toml` names
literally are served (`copy_source_unsupported` when a source could not be read
again). A directory is read again by a Keycloak pull started after the copy,
on a writer's clock, or by a snapshot file whose own `built_at` is later than
the copy by more than `identity.directory.max_clock_skew` (10 minutes by
default), since another machine's clock wrote it. A file built before, such as
one restored with the backup, is published but opens nothing: `writer status`
names the directory `stale_snapshot`, with the file's `built_at` and the
instant it must be later than (`built_after`). Build the file again and pull
it. Status reads only a regular file, so it never takes what a pull of a FIFO
would read: for a FIFO, a missing file or one it cannot parse it says
`snapshot_unverified`, with the `cause`. The head is written last, so a copy
that was interrupted is no namespace at all; run the same command again and it
removes what is left and starts over. After a copy whose process was killed it
fails with `namespace_deleting` for up to a minute, until the claim of that copy
has expired. A copy that finished fails with
`namespace_exists` when run again; run one copy to a destination at a time.

A backup is a scheduled copy into a storage of its own, and its retention is
deleting the old storages. Give `backup.toml` a `uri` ending in `DAY` and the
namespace name of `prod.toml`:

```sh
# every night, from a host that has both files and the key
name=docs                      # the namespace of prod.toml
day=$(date -u +%Y%m%d)
sed "s/DAY/$day/" backup.toml > "backup-$day.toml"
if fyrr --config prod.toml writer namespace copy --to-config "backup-$day.toml"; then
  # Only after a copy succeeded, keep the seven newest completed copies: those
  # that a reader can open. A night that failed is neither counted nor pruned.
  for c in backup-*.toml; do
    fyrr --config "$c" reader check >/dev/null 2>&1 && echo "$c"
  done | sort | head -n -7 | while read -r old; do
    fyrr --config "$old" writer namespace delete --delete-data "$name" && rm "$old"
  done
fi
```

Do not give the bucket a lifecycle rule that expires objects by age: it would
remove files a namespace still names. To restore, copy a backup back with the
two files exchanged into a new storage (a new `uri`, as the nightly copies have),
or delete the namespace of the storage first with `writer namespace delete`:
a copy into a storage that holds the namespace fails with `namespace_exists`.
Check the result with `reader check` and `writer verify`, and
switch the readers and writers to it. A version stays for one hour
after a newer one serves, so a copy that takes longer than that while the source
is written and maintained can fail with `copy_incomplete` or
`storage_unavailable`; run it again and it copies the then-current version. Every
object is read once and written once, so a copy costs its requests and, across
regions, its transfer.

The throughput of a copy is not yet measured: no run has committed a results
file. Fixed costs of the command dominate a small copy, and on S3 the object
count and the round trip decide; measure a copy of your own namespace with
the `bytes` and `seconds` it prints.

### Recovering synchronized rights

A copy of a namespace whose rights are synchronized (`permissions = "sync"`
sources or a directory) holds the rights as the source last read them, as of
`rights_as_of`, and serves none of them until the reads they came from are made
again after the copy. A reader removed upstream after the backup therefore reads
nothing it lost, and the copy serves the current authority, not the backup's.
A backup is such a copy, and so is the copy made from it to recover: it keeps
the backup's `rights_as_of` and waits for the same reads.

What the recovery needs, besides the two configuration files:

- `identity.hashing_key`: the same in both files.
- `identity.encryption_key`, when the copy carries sealed snapshots (the
  members a source read, or a directory): the source's opens them and the
  destination's seals them again. So a copy is also the way to change the key: give
  the destination another one. Do not change it in place: a directory pull, a
  members read, `writer commit` or `writer maintain` can then fail with
  `encryption_key_rotated` when it opens an existing snapshot. A members read can
  still seal a new snapshot with the new key, and commits cannot go on with either
  key then.
  Grants alone need no key. Without a key,
  a destination configuration with a `permissions = "sync"` source, a snapshot
  or Keycloak directory, or `[writer.serve.admin]` is refused when it is
  loaded, with a configuration error naming `identity.encryption_key`. One
  that loads without a key fails the copy with `encryption_key_missing` when
  the copy carries sealed snapshots. Either way nothing is written.
- Each synchronized source's upstream access. No copy holds stored credentials:
  `credentials_not_copied` counts the ones a copy left, and a copy of a backup
  prints `0`, because the backup had none. Store every credential that
  `[writer.credentials]` of `restored.toml` maps, whatever the count, with
  `writer credential --name NAME --from-env VARIABLE`, before the first read.
- The directory: for Keycloak, the pull's client credentials; for a snapshot
  file, a file built more than `identity.directory.max_clock_skew` after the
  copy (see above); for SCIM, the identity
  provider provisioning the copy again, which
  [gives its groups new reader tokens](identity.md#other-directory-providers).

The sequence, with the backup's configuration `backup.toml` and the copy's
`restored.toml`:

1. `fyrr --config backup.toml writer namespace copy --to-config restored.toml`.
   Its `recovery` names the reads the gate requires. A copy that stopped leaves
   no namespace: run the same command again, a minute later if it was killed.
2. `fyrr --config restored.toml writer status` lists each read still pending
   under `recovery.pending`, with the reason it waits (table below).
3. Make each read from `restored.toml`:
   `writer sync SOURCE --kind permissions --kind reconcile` (and
   `--kind members` where the source reads members), and `writer sync
   --directory` for a Keycloak or snapshot directory. For SCIM, once the
   provider has provisioned the copy, run
   `writer namespace recovery confirm --directory`: it checks where the
   directory the identity holds came from before it clears the entry.
4. `writer commit`.
5. `writer status` again: the gate is open once its output has no `recovery`
   key (or, after `accept-backup-rights` below, a `recovery` with
   `accepted_at` and an empty `pending`). `reader check` passes while the gate
   is still closed, so it does not tell. Otherwise go back to step 2.
6. Check with `reader check`, then point readers and writers at the copy. Its
   writer builds the next identity generations from its own reads.

| Reason | What it waits for |
|---|---|
| `awaiting_read` | The read has not been made since the copy, or it has and the `writer commit` that publishes it has not run yet. |
| `awaiting_confirmation` | A SCIM directory: `writer namespace recovery confirm --directory` once the provider has provisioned it again. |
| `kind_not_configured` | `restored.toml` has no `members` interval for the source, so the read never runs: add it. |
| `not_configured`, `not_sync` | `restored.toml` lacks the source or the directory, or fixes the source's permissions: the read never comes. |
| `provider_unavailable`, `provider_lacks:KIND` | The source's provider is not installed on this host, or does not make that kind of read. |
| `stale_snapshot` | The snapshot file's `built_at` is not later than `built_after`: the latest of the copy, its `rights_as_of` and the directory it carried, plus `identity.directory.max_clock_skew`. A file built after the copy but within that skew is stale too; build it again after `built_after` and pull it. |
| `snapshot_unverified` | The snapshot file cannot be checked without reading it as a pull would; `cause` says why. |

While the gate is closed, only the readers that `restored.toml` names literally
to its stdio subject and API keys are served. The rows of a source the gate
withholds admit no reader until that source's permissions and reconcile reads
have cleared; a subject that only the carried rights knew is no subject of the
copy yet.

When a source's or the directory's reads will not come, as when the upstream
system is gone, `writer namespace recovery accept-backup-rights` opens the gate
with the rights the copy carried instead. It opens it for every read still
pending, not only for the one that will not come. Make every read that can
still come first; accept only for the rest. A read that followed the copy keeps
what it read. For every input not read since the copy, a reader whose access
was revoked upstream after `rights_as_of` keeps the access the copy carried
until that source's or the directory's next read; if the source or the
directory is gone for good, it keeps it for good. The gate keeps `rights_as_of` and `accepted_at`, and
`writer status` shows them under `recovery`, so the choice stays visible.

## Querying the served version with DuckDB

> **Administrators and operators only.** A direct read of the
> [Lance](architecture.md#terms) dataset goes around fyrr. It checks no
> document's readers, so it returns every row of every caller, also those of
> retired sources, and a revoked right changes nothing it returns. It reads the
> newest Lance version, not the version the serving head pins, so it can see
> rows that are not published yet, or never will be. It has no reader budget,
> limit or audit. Its columns
> include internal ones: `readers` and the `_fyrr` member of `metadata_json`
> hold the keyed hashes of reader tokens, `connector_map` holds connector
> metadata, and a deleted document leaves a state marker row. Give this access
> only to those who may already read the bucket: anyone who can read it can read
> every document ([trust boundaries](security.md#trust-boundaries)).

Ad-hoc SQL, corpus audits, training-data exports and offline evaluations can
read a namespace's rows with [DuckDB](https://duckdb.org) and its `lance`
extension. `writer status` prints the dataset (`lance_dataset`) and the Lance
version the serving head pins (`lance_version`, `null` before the first
publication) of the namespace `namespace.name` names; for another namespace of
the write API, run it with a copy of the file that names that one.

```sh
read -r dataset version < <(fyrr writer status | jq -r '[.lance_dataset, .lance_version] | @tsv')
```

The `lance` extension (DuckDB 1.5.5, `INSTALL lance` from the core repository)
cannot pin a version: `AT (VERSION => …)` fails with `Catalog type does not
support time travel`, and it always opens the newest version. That is the
served one unless a commit or a maintenance step is writing, or a commit was
interrupted: the newest version then holds rows the head does not serve, until
the next commit discards them. The query below checks the newest version, from
the names of the dataset's version manifests, before and after it reads, and
fails with `-bail` unless both are the served one:

```sh
duckdb -bail <<SQL
INSTALL lance;
LOAD lance;
-- Manifests are named N.manifest, or 18446744073709551615 - N.manifest.
CREATE TEMP MACRO newest_lance_version() AS (
  SELECT max(if(n > 9223372036854775807, 18446744073709551615 - n, n))
  FROM (SELECT regexp_extract(file, '(\d+)\.manifest$', 1)::UBIGINT AS n
        FROM glob('$dataset/_versions/*.manifest')));
SELECT if(newest_lance_version() = $version, 'served', error('not the served version')) AS version_check;
-- One row per published record: no state markers, no reader hashes.
CREATE TEMP TABLE documents AS
  SELECT * EXCLUDE (readers, metadata_json, connector_map)
  FROM '$dataset'
  WHERE NOT starts_with(source_id, '__fyrr_state_');
SELECT if(newest_lance_version() = $version, 'served', error('not the served version')) AS version_check;
SELECT category, count(*) AS documents, sum(stock) AS stock, round(avg(price), 2) AS avg_price
FROM documents WHERE active GROUP BY ALL ORDER BY category;
SELECT root_id, round(array_cosine_distance(vector, [1, 0, 0, 0, 0, 0, 0, 0]::FLOAT[8]), 4) AS distance
FROM documents ORDER BY distance LIMIT 3;
COPY documents TO 'documents.parquet' (FORMAT parquet);
SQL
```

Here the namespace has the typed attributes `category`, `stock`, `price` and
`active` and vectors of 8 dimensions; the table has one column per attribute,
with its type. Read the table once and query it as often as needed: each read
of `'$dataset'` opens the newest version again. A record is one row: an API
document is one record, a connector document can be several, under one
`source_id` and `root_id`.

On S3 the `lance` extension reads with its own AWS client, which takes the
standard `AWS_*` environment variables and ignores a DuckDB `CREATE SECRET`.
The `glob` of the check reads through DuckDB's `httpfs`, which takes only a
secret: build it from the same environment. For an S3-compatible service, add
its endpoint to both, and allow plain HTTP for a development endpoint only:

```sh
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… AWS_REGION=…
export AWS_ENDPOINT_URL=http://127.0.0.1:9000 AWS_ALLOW_HTTP=true   # S3-compatible only
```

and put this before the macro:

```sql
CREATE SECRET (TYPE s3, PROVIDER credential_chain, CHAIN env,
  ENDPOINT '127.0.0.1:9000', URL_STYLE 'path', USE_SSL false);  -- on AWS: CHAIN env alone
```

The recipe was tested with DuckDB 1.5.5 on local storage and on an
S3-compatible service; the `lance` extension read the files of fyrr's pinned
Lance release. Its `lance_vector_search` and `lance_fts` search fyrr's indexes
but return state markers too and score by the index alone, not as fyrr ranks;
use them, or `array_cosine_distance` as above, for offline comparisons, not as
a stand-in for fyrr's search. To query one version for as long as an export
or an evaluation takes, copy the namespace into a storage that no writer uses
([Backup and copy](#backup-and-copy)) and query the copy: nothing writes or
maintains it, so its newest version stays the one it copied.

## Retiring and purging sources

```sh
fyrr writer source retire SOURCE_ID
fyrr writer source purge SOURCE_ID            # prints the plan
fyrr writer source purge SOURCE_ID --confirm  # retires and deletes
```

Retirement is final: every reader denies the source from its next version
check on (`reader.version_check_interval`) and
the [committer](architecture.md#terms) rejects its envelopes. Purge also removes its rows, envelopes
and cursors; each step is idempotent, so an interrupted purge is run again.

Then delete the `[[sources]]` block of the source. While the file has it, every
`fyrr writer sync` that includes the source reports `source_retired` for it and
exits 1 (the other sources sync), and `fyrr writer status` warns
`retired_source_configured` and lists it in `retired_sources_configured`.
Retire or purge a source before you delete its block, and do not change a
source's `permissions` mode. If `fyrr writer status` warns
`unsynced_source_inputs`, check the sources listed in `unsynced_sources`.
Their stored reads stop granting access at the next commit that applies the
configuration or publication of a changed directory. A directory sync that
returns unchanged leaves published rights in effect ([sources](configuration.md#sources)).

### Blocked sources

The content, the permission reads, the members reads and the listings of a
source each form a chain: its cursor names the newest envelope, each envelope names the one
before, and the publication names the newest one it took, applied or refused, with
its sequence (`chains`): the watermark of that source and kind. An envelope ID
states its source, kind, sequence and rejection generation, so that the committer
tells from a listing which envelopes are at or below the watermark, or of an older
generation than an open rejection of their chain: none of those is ever published
again. One that a worker of a retired source confirms there has no
rejection of its own: retirement is final, and nothing of the source is published.
Of the rejections that no complete read of a newer
generation replaced, a publication names at most two of a source and kind, the
oldest and the newest of the newest generation (`open_rejections`): the worker
reads again from where the oldest started, and the content of a source with a
rejected permissions or members read waits until the replacement is published.
However many reads are rejected, a newer one takes the place of an older one there.
Before the first content the head holds them (`rejected_envelope_ids`), under the
same bound. An envelope that no cursor confirmed
(a read that failed, or whose worker died before it wrote its cursor) is not on
the chain and publishes none of its document changes, a members read none of
its removals or additions, and a listing deletes
nothing: the next read redoes it, with no operator. A listing or a members
snapshot in parts takes
them from its chain, so a part of a read that failed is none of them. The write
API stores no envelope and no cursor: a write whose process died before its
publication is gone, and its client gets no answer and repeats it. An attribute
that such a write added to the schema is published before its rows, and stays.
Any temporary files of its rows, which no version names, are removed by the first
maintenance once they are 7 days old; so are those that a commit of connector
envelopes wrote before it failed or its process died.

Cursor objects (`cursors/SOURCE_ID-KIND.json`) and envelopes
(`envelopes/ID.json`) are internal: never delete, copy, edit or restore them
by hand. When a chain from a cursor does not reach the one the publication
took (an envelope of it was deleted), when the cursor is missing while the
log holds envelopes it chained, or when the cursor does not parse, the
committer blocks the source, whether its configuration lists the source or
not: a broken content chain holds its content (its listings are read and
applied), a broken listing chain holds its listings, so that none deletes a
document; a broken permissions chain
holds its permissions, content and listings, so no revocation is skipped; a
broken members chain, while a members envelope of it waits or one does not parse,
holds everything of its source, so nothing is published past a removal. While
permissions wait, members are still published: whoever joins a group of the
source then reads what the group could read by the last published permissions,
also documents that it has lost since. The
other sources go on: the content that waits counts toward the bound of its own source
only (`content_backpressure`, [writer.commit](reader-writer.md#writercommit)).
`fyrr writer status` lists it in `blocked_sources`, and the committer logs
`telemetry chain=blocked source=SOURCE_ID kind=KIND`. `fyrr writer status`
also lists a source that the configuration does not list when a chain of it
is broken. A broken members or listing chain holds nothing, and is not listed,
until an envelope of it waits. Nor is a chain of which the publication took no
envelope, as of a new source or in a copied namespace: when its only waiting
envelope is deleted, the source is listed from the next sync that writes one on.

A lost content cursor heals itself: the next content read makes a new cursor,
under the namespace lease, that confirms what the publication took and nothing
after it, with a lease generation above the log's and a sequence above both. The envelopes written after
it and never published are not confirmed. The connector loses its position too
and reads the source again from the start; content reads are idempotent, so
nothing is lost but the time of the rescan. A connector that replays an old log
can bring a deleted document back; under `permissions = "sync"` it is hidden
until a permissions read names its readers
([Deletes and returns](connectors/authoring.md#deletes-and-returns)). Until the
next read, the source's content waits.

A lost listing cursor heals itself the same way, at the next listing: what the
lost cursor confirmed and no publication applied deletes nothing, and the new
listing reads every document again. When it was lost before any listing of the
source was applied, a read can meet an envelope of the lost cursor and fail
with `immutable_object_conflict`: once for each lease generation that left a
first envelope in the log. Each failed read takes the next generation, so the
reads go on with no operator. While a publication is in flight the read fails
with `committer_busy`; one that outlasts its lease does not land after it.

A lost members cursor heals itself too, at the next members read: every members
read is a whole snapshot of the source, so the one that follows holds each removal
that the lost cursor confirmed and no publication applied. While envelopes that
no publication applied are in the log, the source is held until a read has
completed under the new cursor, however many fail before: its content, permissions
and listings wait with it, and readers keep the members last published. A members
cursor that does not parse fails its reads with `cursor_invalid`, and holds the
source while a members envelope waits.

A lost permissions cursor does not heal: a worker does not make a new one for
a source whose chain is left, it fails the read with `permission_cursor_lost`
and writes nothing, so the block holds however often it tries. A chain of which a
publication took only refused reads counts as well. Only before the
first content, with nothing of the chain left above what was refused, is a new one made, which reads
the rights again from the start. Alert on a
non-empty `blocked_sources`.

Otherwise the only recovery from a broken chain is to purge the source (`fyrr writer source purge SOURCE_ID
--confirm`), which is final, and configure it again under a new source ID: it
reads its content and rights from the start. Putting back an older copy of a
cursor is not supported. Below the watermark it is refused: the read fails with
`cursor_behind` until the newer cursor is back or the source is purged, and the chain
is broken. It writes no envelope and moves no cursor; it only takes the lease of the
cursor and gives it back, two writes of the cursor object. One that is not below it is not detected: the reads
after the copy are lost, so their rights changes, revocations included, are published
only when the connector reports them again. A listing cursor put back
never deletes a document: the listings after the copy do not count, and a read
after it can fail with `immutable_object_conflict` for each lease generation
after the copy that left the next envelope.

An envelope in the log that does not parse (corrupted or truncated on
storage) blocks only the source whose chain names it, a members envelope
included: the committer and `fyrr writer status` walk every chain then, the walk that reaches it reports its
source in `blocked_sources`, and the other sources go on, as long as their
cursors are there: a cursor that is lost cannot be made while the log holds an
unreadable envelope of its source and kind, as their IDs state it, so that read fails
with `publication_invalid` until the envelope is put back or purged. A listing fails
the same way only once a publication took one of its source or while the namespace
lease is held. The committer logs
`telemetry envelope=unreadable id=ID`, and the worker of that source fails,
except at a members read or a listing, until the envelope is put back or the
source is purged; a purge deletes the unreadable envelopes of the source: those
its chains name, and those whose ID states the source, as an older one behind
another unreadable envelope of its chain. Retiring the source first is safe:
while an envelope of it is unreadable or its chain is lost, the other sources go
on. An unreadable envelope that no chain names lies behind a broken chain, if
there is one, of a blocked source or of a retired one not yet purged, and stops
no other source. With no
broken chain, no cursor confirmed it and it publishes nothing either way, but
`fyrr writer commit` and `fyrr writer status` fail with `publication_invalid` for
every source until it is put back or the source its ID states is purged.

## Compatibility

From v0.2.0 on, fyrr promises compatibility for what you build on and what
readers serve. Stored data of v0.1.x is not covered: recreate it.

| Promised | Described by | Its version |
| --- | --- | --- |
| HTTP API | [`schemas/openapi.json`](../schemas/openapi.json) | `info.version`, that of the MCP contract |
| MCP tools | [MCP tools](mcp-tools.md), `fixtures/mcp/tools-list.json` | `_meta["fyrr/schema_version"]` of each tool |
| Configuration file | `schemas/config.schema.json` | `x-fyrr-schema-version` |
| Command line | [CLI](cli.md) | none of its own |
| Connector SDK contract | [Writing a provider](connectors/authoring.md#compatibility) | the SDK series, and the connector and provider contracts |
| Published namespaces: the serving head, the policy and identity artifacts and what readers need of the content manifest | `schemas/` | `schema_version` in each document |
| The Lance table of a published namespace: its data and index files, as far as readers need them | `lance_version` and `files` of the content manifest | `schema_version` of that manifest: readers check no other |
| The API keys artifact of a deployment (`api-keys.json`) | `schemas/api-keys-artifact.schema.json` | `schema_version` in the document |

Within a major, a contract only grows: a new minor adds, for example, an
optional field, and a build reads what an older minor of its majors stored.
Any other change takes the next major, and the [changelog](../CHANGELOG.md)
records it. A major is raised only in a release `0.x.0`, never in a
patch `0.x.y`.

A reader reads a newer minor too and ignores what it does not know. A writer does
not write over one, since it would drop those fields: it fails with
`newer_release_required`. So of two builds in a rolling upgrade the older one can go
on until the newer one has written; then only the newer one, or a later release,
writes. This holds after a rollback of the binaries as well: readers of the older
release go on serving, and to write again you put the newer release back. Until then
nothing is published, so the rights are frozen too: a revoke, a removed member or a
user deactivated in the directory keeps its access.

**Upgrade all writers before using [retryable writes](http-api.md#retrying-a-write).**
A namespace keeps serving head 4.2 until its first successful keyed write,
including a write that skips every row. That write upgrades the head to 4.3.
A writer that only supports serving heads up to 4.2 then refuses every
write to that namespace, including ordinary writes after a rollback.
Restore and receipt expiry do not revert the upgrade.

The following table lists what an older build refuses for each newer minor.

| Document | Refused |
| --- | --- |
| The serving head, with the namespace lease in it | Everything that takes the lease, before any write: `writer commit` and `writer serve` (also when idle), `maintain`, `restore`, `source`, `credential`, `sync --directory`, SCIM changes, `namespace read-only`, `namespace delete`, and the same over HTTP. `writer sync` of a source without a cursor that has envelopes in the log, except of permissions: the new cursor is written under the namespace lease. `namespace copy` from it. A lease of the newer release still expires; only a build that knows its head takes it. |
| The policy, the identity, the content manifest | The same commands where they would write the document's next generation, and `namespace copy`. An idle `commit` takes no lease; the others may have taken and returned it. `namespace delete` goes on: it rewrites none of them. For an identity, also the sync of permissions and members, and all of SCIM, its reads included. |
| A stored cursor, with the lease of its source in it | `writer sync` of the source, and `namespace copy`. `commit`, `status` and `namespace delete` go on. |
| The published API keys | `writer keys`, also for a newer major. Damaged keys are replaced. |
| A directory snapshot, a snapshot of container grants, a stored credential | A snapshot: `commit`, a directory pull and SCIM, for the next identity is built from it. A credential: `writer credential`. |

SCIM answers all of it with `503` and no code. `history-cut.json` stays at 4.2 even when the serving head uses 4.3.
Commands that write nothing, such as `writer status`, go on.

**Metadata indexes.** The pinned content manifest can carry independent
guarantees in `stats.empty_metadata`. A `true` flag for `author`, `project`
or `updated_at` means the column is null on every live document row in
that Lance version. For `attributes` it means every connector label list
is a valid empty list. A null list does not qualify. State markers do not
count. Missing or false flags leave the column unknown.

Only a column with that guarantee can lack its index. A declared index
must still exist with its expected kind and full coverage. The reader
validates filters before using the guarantees. A comparison with a null
scalar matches neither directly nor under `not`, except for explicit null
checks. An empty list fails membership and matches its negation. The
guarantees never apply to typed API attributes or access checks.

A new Write API namespace can omit these four indexes at its first
publication. The writer checks each column in the existing verification
scan of changed rows. A deletion alone establishes no guarantee. Later
writes can keep a guarantee only if all changed live rows still satisfy
it. Copies and restores take the guarantees of the selected version.
The Write API cannot populate connector metadata, even in a version
whose manifest was lost. Connector namespaces keep the indexes from the
first publication so the first populated value is indexed on append.

Upgrade readers to a build that supports these guarantees, then upgrade
all writers before creating new Write API namespaces. Omission uses
content manifest 6.1. A writer supporting only 6.0 refuses to publish a
successor with `newer_release_required`. Rolling back that writer leaves
these namespaces without a compatible writer. Existing fully indexed
namespaces retain their inventory and manifest 6.0.

**Not promised**: what one writer keeps for itself in its namespace. Any
release may change it, and nothing else should read it:

- envelopes, the stored cursors of connectors and rejection markers;
- the fields of a content manifest that record which envelopes were taken or
  refused, such as `chains` and `open_rejections`;
- the `inputs` of an identity artifact, from which the writer builds the next one:
  readers do not look at them, and the digest of the artifact in the serving head
  tells whether it is damaged;
- the object keys under `members/`, `grants/` and `directory/`.

**Refused by name.** A build reads one major of each stored document. It
refuses another one before it reads the rest, and migrates nothing. The commands
of the CLI report the code:

| Error | What it means |
| --- | --- |
| `namespace_layout_old` | A serving head, policy, identity or content manifest is of an older major: neither readers nor the writer use the namespace. Or an envelope is: then readers go on serving and only the writer stops. |
| `storage_root_old` | The local storage root holds `.fyrr-storage.lock` or `.fyrr-storage.stage`, which v0.1.x and earlier builds wrote. |
| `newer_release_required` | A stored document is of a newer minor, or the `inputs` of an identity are absent or of a form this build does not know: a newer release wrote it, and this build leaves it as it is. A batch of a connector of a newer minor of the same major does not cause it: it is read, without the fields this build does not know. Readers go on serving; run the newer release. |
| `cursor_invalid` | A stored cursor is of another major, or damaged: the reads of its source fail, and readers go on serving. |
| `publication_invalid`, or `authorization_unavailable` for a policy or identity | The document is of a newer major, or damaged: for example, a process of the older release still runs after an upgrade. |

The [write API](http-api.md#write-documents) answers the first two codes with
`409`, `newer_release_required` with `503`, and the last row with `503 unavailable`. The callers of a reader get `storage_unavailable` or
`authorization_unavailable` instead.

An API keys artifact of another major stops no namespace, only the API keys:
HTTP readers answer them with `storage_unavailable`, and the write API as above,
until `fyrr writer keys` of the new release publishes them again.

At an upgrade:

1. Read the changelog for a new major. Without one, replace the binaries or
   images.
2. With one, [copy](#backup-and-copy) the namespace first, with the release
   that wrote it and where a copy is supported, to have a way back. A copy converts nothing of a namespace
   that readers refuse: a newer release refuses to copy it, too.
3. [Create the namespace again](#upgrades) under a new name next to the old
   one, or, for `storage_root_old`, in a new root. Sync its sources
   again. Documents that came through the write API are written again by their
   clients: fyrr has no source to read them from.
4. Delete the old namespace with the release that wrote it: a newer one can
   refuse to.

When only an envelope is refused, a copy made by the new release is enough in
place of steps 3 and 4: it takes no envelopes, and its sources are read again from the start.

## Upgrades

A contract major [needs a fresh namespace](#compatibility). So does any change
of the settings a namespace is created with: the embedding `model`,
`dimensions`, prefixes, `roles` and `send_dimensions`, the analyzer
(`namespace.analyzer`, `fts_positions`), the vector index, retrieval and the reranker's `model`,
`candidates`, `weight` and `text_chars`. `writer namespace create` records them from the
configuration file. A process whose file differs still serves the namespace
with the settings it was created with, and creating the namespace again with
other settings fails with `namespace_settings_fixed`.
Publish the new namespace next to the old one, verify it, then switch
readers:

```sh
# fyrr-next.toml: the old file with a new namespace.name or storage.uri and the new settings
fyrr --config fyrr-next.toml writer namespace create
fyrr --config fyrr-next.toml writer keys               # API keys only
fyrr --config fyrr-next.toml writer sync --directory   # Keycloak or snapshot directory only
fyrr --config fyrr-next.toml writer sync --full
fyrr --config fyrr-next.toml writer commit
fyrr --config fyrr-next.toml writer verify
fyrr --config fyrr-next.toml reader check
```

[API keys](identity.md#identityapi_keys) are published once for a storage root.
A new root has none, and until `writer keys` has run there, readers answer every
key with `503`. The new name must start with the `namespace_prefix` of the keys
that use it.

With a SCIM directory, provision users and groups into the new namespace
through `writer serve` with its administration listener before
`reader check`. Its groups have
[new reader tokens](identity.md#other-directory-providers) there.

Then point writers and readers at the new file. Keep the old file for
cleanup: first copy every namespace object byte-for-byte into an export
directory, preserving paths relative to the namespace root. The delete
command checks each saved object against storage before it deletes anything.
[Sidecars](#sidecars) are the exception: they are derived, need no export entry,
and are removed with the namespace whether the export holds them or not. One
that a writer's job writes after the deletion settled is removed by the same
run; one that lands after `namespace create` listed the prefix again is
removed by the first maintenance that finds it an hour later, or by the next
delete.


`fyrr --config fyrr-old.toml writer namespace delete --export EXPORT_DIR`
unpublishes the old namespace and then deletes every object under its prefix.
Without an export, `--delete-data NAME` with the namespace name does the same.
Deletion cannot be undone. Run at most one `namespace create` or `delete` for a
namespace at a time; concurrent administration commands are not supported.
Stop every writer of the namespace first: the
command waits one minute for leases to expire, twice. A `DELETE` request of
`fyrr writer maintain` that outlives both waits, and that storage carries out only after
the namespace was created again, can delete a new object with the same key, as
generations and epochs start at 1 again; the writer then fails with
`storage_unavailable`. The command removes
current objects only, so a versioned S3 bucket needs a lifecycle rule for
noncurrent versions. If it stops part way, run the same command again
([CLI](cli.md)).

On S3, deletion first probes whether the server honors `If-Match` on DELETE.
If it does not, `conditional_delete_unsupported` leaves the serving head
in place. Use a backend supporting conditional deletion before retrying.

If a commit reports `head_cas_failed`, the publication may still have become
visible. `fyrr writer commit --receipt ENVELOPE_ID` checks without writing,
and a normal commit retry resumes the pending work.

If a sync reports `sync_lease_lost`, it can no longer prove ownership of its
source cursor lease, so the run stops using that lease rather than advancing
the cursor without ownership.


## Object-store diagnostics

Set `FYRR_OBJECT_STORE_DIAGNOSTICS` to an absolute JSONL file path before starting
any reader or writer process. It is off by default. The parent directory must
already exist; use a private operator-owned directory. A new file is mode 0600.
Existing files must be regular, owned by the process user, have no group/other
permissions, and have one hard link; symlinks are refused. Invalid destinations
emit only `object_store_diagnostics=unavailable` and leave storage behavior
unchanged. Workers inherit the destination, so source sync diagnostics survive
the suppression of provider stdout/stderr. Logs append across processes and
restarts. Arrange rotation and retention outside fyrr; restart processes after
renaming the active log.

```sh
install -d -m 700 /var/log/fyrr
FYRR_OBJECT_STORE_DIAGNOSTICS=/var/log/fyrr/objects.jsonl fyrr writer sync --directory
```

Each completed boundary operation records `method`, `key_sha256`,
`http_status`, `error_code`, `retry_count` and `latency_us`. Only the SHA-256 of
the object key or operation prefix is retained: no full keys or raw prefixes,
URLs, query strings, headers, bodies, credentials, backend error strings or
provider messages. Error codes are a fixed vocabulary (`not_found`,
`permission_denied`, `precondition`, `transport_timeout`, `storage_error`, etc.),
not arbitrary service error text. The hash supports correlating repeated access;
it is not encryption and may allow guessing predictable keys.

Control-store S3 operations report the actual last observed HTTP status and
repeated HTTP request count, including retries that eventually succeed. List
operations count repeated requests per page, not page count as retries. Request
identity accounting is bounded to 1024 distinct requests per operation; beyond
that, retry count is null.
Local operations have `http_status: null` and `retry_count: 0`. Native Lance
stores own their transport and do not expose retry/status facts at the wrapper;
those fields remain `null`, including successful operations. `DELETE_STREAM`
preserves backend batching and logs the hashed namespace/native-root prefix;
its retry count is null for remote stores because repeated bulk requests cannot
be separated from retries without inspecting bodies. `null` means
unavailable, never zero retries or an inferred HTTP success code. A transport
failure before a response also has a null status.

Streamed GETs and lists log completion, errors, or `cancelled` when dropped
early, including body consumption in latency and retry accounting. They remain
streaming without buffering. HEAD and file-handle payloads complete when the
underlying ObjectStore method returns. Multipart creation, parts, completion and abort are separate
operations. Latency covers the named boundary phase, including retries, rather
than an invented per-attempt duration. Diagnostics do not enable additional
retries. Failure to write the diagnostic destination does not change a storage
operation's result.
