# Operations

> **In short**
>
> - Ask `fyrr writer status` how the writer is doing, and `fyrr reader check` or
>   `GET /readyz` whether a reader can serve.
> - Watch the age of permission and member reads. fyrr never ends a right because it is
>   old, so a source that stops syncing keeps granting access.
> - `fyrr writer serve` runs maintenance on its own. By default, deleted text leaves all
>   versions after about two days and two hours. Temporary files can hold it for
>   [a little over 7 days](#temporary-files) after it was written.
> - To set a deployment up, see [deployment](deployment.md).

| You want to | Read |
| --- | --- |
| Set up alerts | [What to alert on](#what-to-alert-on) |
| Diagnose a failure from an MCP client | [Writer diagnostics](cli.md#writer-diagnostics) (needs v0.3.0) |
| Know whether fyrr is healthy | [Monitoring](#monitoring) |
| Understand a log line | [Log lines](#log-lines) |
| Look up a metric | [Reader metrics](#reader-metrics), [Writer metrics](#writer-metrics) |
| Catch sources that stopped syncing | [Alert on source reads](#alert-on-source-reads) |
| Find out why searches are slow | [First find where the time goes](performance.md#first-find-where-the-time-goes) |
| Measure search quality | [Vector recall](#vector-recall) |
| Know when readers see a new version | [Reader refresh](#reader-refresh) |
| Know why storage grew | [Why storage grows](#why-storage-grows) |
| Know why a write waits | [Maintenance and waiting writes](#maintenance-and-waiting-writes) |
| Record every storage request | [Object-store diagnostics](#object-store-diagnostics) |
| Restore, back up or copy | [Backup and restore](backup.md) |
| Upgrade | [Compatibility and upgrades](upgrades.md) |
| Stop serving a source, or repair a blocked one | [Retired and blocked sources](blocked-sources.md) |
| Query the data with SQL | [DuckDB](duckdb.md) |

## What to alert on

Start with the first five. They tell you that readers are down or that rights are out of
date.

| Alert | How to see it | What to do |
| --- | --- | --- |
| A reader cannot serve | `GET /readyz` is not `200`, or `fyrr reader check` exits nonzero | Read the code in the answer and the reader's stderr. Check its access to storage |
| The writer is down | `up` of the Prometheus job that scrapes its [metrics](#metrics) is 0 or absent | Restart it. Until then no new content and no revoked right is published |
| Rights of a source are old | `fyrr_writer_missing_source_reads`, `fyrr_writer_oldest_source_read_timestamp_seconds` | Follow [Alert on source reads](#alert-on-source-reads) |
| A source is blocked | `blocked_sources` in `writer status` is not empty | [Recover the source](blocked-sources.md#recover-a-blocked-source) |
| Commits fail | `fyrr_writer_commit_rounds_total{outcome="failed"}` grows | Find `event=commit_failed` in the log and look up its [cause](#causes-of-a-storage-failure) |
| Requests fail | `fyrr_reader_http_request_duration_seconds_count{code="503",route!~"readyz\|refresh"}` grows | Read the code in the answer. For `busy`, see [when the reader is busy](http-api.md#when-the-reader-is-busy) |
| A reader stays on an old version | `event=mirror_pin_failed` in its log | [Free space](#when-the-disk-of-the-mirror-is-full) on the disk of its [mirror](architecture.md#terms) |
| Requests wait | `rate(fyrr_reader_queue_wait_seconds_sum[5m]) / rate(fyrr_reader_queue_wait_seconds_count[5m])`, the average wait in seconds, grows | [Find where the time goes](performance.md#first-find-where-the-time-goes) |
| A source stopped syncing | [`GET /healthz`](#check-source-reads-with-an-uptime-checker) returns `503` or `fyrr_writer_failed_sources` is above 0 | Check `writer status --sources` and look for `event=worker_failed` in the log |
| Prepared changes pile up | `fyrr_writer_pending_envelopes`, or `pending_envelopes` in `writer status`, keeps growing | Check that a [committer](architecture.md#terms) runs and that no source is blocked |
| Changes are refused | `fyrr_writer_rejected_envelopes_total` grows | The worker reads them again. If it repeats, run `fyrr writer sync SOURCE` and read its report |
| Deleted text stays too long | `physical_purge_deadline_at_risk` in the `warnings` of `writer status` | Check for `event=maintenance_failed`, then run `fyrr writer maintain` |
| Configuration drift | `unsynced_source_inputs`, `fixed_readers_kept` or `retired_source_configured` in `warnings` | See [Retiring and purging sources](blocked-sources.md#retiring-and-purging-sources) |
| A setting without effect | `fixed_settings_differ` in `warnings` | See [What is fixed](tuning.md#what-is-fixed) |

## Monitoring

### Is the writer healthy?

Run `fyrr writer status --json` on a terminal (needs v0.3.0). On earlier versions, run
`fyrr writer status`. In this shortened output, one quarantine entry needs attention.

```json
{
  "warnings": [],
  "content_sequence": 9,
  "pending_envelopes": 0,
  "blocked_sources": [],
  "quarantine": {"document_invalid": 1},
  "source_reads": []
}
```

| Field | Fine when | If not |
| --- | --- | --- |
| `warnings` | Empty | For `physical_purge_deadline_at_risk`, see below. For `fixed_settings_differ`, see [What is fixed](tuning.md#what-is-fixed). For the others, see [Retiring and purging sources](blocked-sources.md#retiring-and-purging-sources) |
| `blocked_sources` | Empty | [Recover the source](blocked-sources.md#recover-a-blocked-source) |
| `pending_envelopes` | It does not keep growing | Check that a committer runs |
| `source_reads` | No `age_ms` is much over the interval of that read, and none is null | Follow [Alert on source reads](#alert-on-source-reads) |
| `quarantine` | Empty | Look at the source for invalid text, damaged files and texts over `writer.document_max_bytes`. Count entries by source with [`writer status --sources`](cli.md#status) (needs v0.3.0) |
| `content_sequence` | It grows after a change is committed | Look for `event=commit_failed` in the [log](#log-lines) |
| `directory.identity_generation` | It grows after a change of users or groups | Look for `event=directory_pull_failed` in the log |

The [CLI page](cli.md#status) explains every field. For the last failure of each source,
run [`writer status --sources`](cli.md#status) on the writer host (needs v0.3.0).
You can also check `event=worker_failed` in the log or the metric `fyrr_writer_failed_sources`.

`physical_purge_deadline_at_risk` means that fyrr cannot confirm that deleted text and old
versions leave storage within `writer.purge_window`. The usual reason is that no maintenance
has completed in time. It can also appear when there is too much to check: 64 rows that nobody
may read, more than 64 older versions, or a check that takes too long.

### Is the reader healthy?

Run `fyrr reader check`. It opens the published version as a new reader would, and exits
nonzero when that fails. It says nothing about a reader that already runs.

To ask a running HTTP reader, call `GET /readyz`. It makes no storage request and answers
`503` when

- the last version check failed,
- the last good check is more than two `reader.version_check_interval` old,
- the reader's request scheduler has failed, or
- the published identity, or the keys that verify callers, are not usable.

You need no liveness probe. When the request scheduler of the configured namespace fails,
the reader finishes its running HTTP requests and exits with a nonzero code, so that its
supervisor restarts it.

An HTTP reader also opens other namespaces that a request names in its
[path](http-api.md#routes). When the scheduler of such a namespace fails, only that namespace
answers `503`, until you restart the reader.

### Log lines

fyrr logs to stderr. Lines carry fixed codes, never a document, a query, a URL or a
library message. What a single request cost is in the [telemetry](mcp-tools.md#telemetry)
of its response.

| Line | What it means | What to do |
| --- | --- | --- |
| `writer_service event=worker_failed at=TIME retry_at=TIME source=SOURCE_ID code=CODE cause=CAUSE` | The sync of one source failed. The writer tries again at `retry_at` | Look up the [code and the cause](#codes-of-a-failed-worker), if the line has one |
| `writer_service event=commit_failed code=CODE` | A commit round failed. What it published before the failure stays | Look up the [cause](#causes-of-a-storage-failure), if the line has one |
| `writer_service event=maintenance_failed namespace=NAME code=CODE` | A maintenance run failed. Storage grows until one succeeds | Look up the [cause](#causes-of-a-storage-failure), if the line has one |
| `writer_service event=directory_pull_failed code=CODE cause=CAUSE` | Users and groups could not be read | Look up the [cause](#causes-of-a-failed-directory-pull) |
| `writer_service event=scim_failed status=STATUS code=CODE` | A SCIM request failed | Look up the [cause](#causes-of-a-storage-failure), if the line has one |
| `writer_service event=sweep_failed code=CODE` | The writer could not list the namespaces | Check the storage and its permissions. The next hourly check starts again |
| `writer_service event=sweep_incomplete unread=N rerank=M` | The hourly check skipped namespaces | See [Namespaces nobody writes to](#namespaces-nobody-writes-to) |
| `telemetry chain=blocked source=SOURCE_ID kind=KIND` | A source is blocked | [Recover the source](blocked-sources.md#recover-a-blocked-source) |
| `telemetry envelope=unreadable id=ID` | A stored batch is damaged | See [A damaged envelope](blocked-sources.md#a-damaged-envelope) |
| `telemetry head_write=failed stage=STAGE category=CATEGORY` | Storage did not confirm the write that publishes a version or holds the lease | Look up the [category](#causes-of-a-storage-failure). Storage may still have applied the write |
| `telemetry index_merge=skipped index=INDEX` | An index merge did not fit its time limit | None at first. If it repeats, raise [`step_max_duration`](reader-writer.md#writermaintenance-writerserve) |
| `telemetry event=mirror_pin_failed kind=KIND os_error=CODE` | The disk of the mirror refused a file, so the reader stays on its version | [Free space](#when-the-disk-of-the-mirror-is-full) |
| `telemetry error=renamed internal=CODE client=CODE tool=TOOL` | The reader sent the client a more general code than the real one | Act on [`internal`](#renamed-errors) |

#### Codes of a failed worker

`code` is the code in the worker's report. It is `timed_out` or `worker_failure` when the
report has none. An error inside a connector is always `provider_failure`. When fyrr knows
the connector's own code, the line ends in it, for example `cause=github_rate_wait_budget`.
The page of the connector explains the common ones. Without a cause, follow
[When a connector fails](connectors/README.md#when-a-connector-fails).

The line also ends in a cause when the connector's Python process did not start. The code is
`provider_failure` when this happened for one kind of read (`content`, `permissions`, `members`
or `reconcile`), and `provider_invalid` when it happened before the first one. Run
`fyrr config check` to diagnose the installation. The report of `fyrr writer sync` does not
show this cause.

| Cause | What it means |
| --- | --- |
| `python_unavailable` | No Python 3.11 or newer was found |
| `sdk_unavailable` | The connector SDK or pyarrow cannot be imported |
| `protocol_mismatch` | The installed SDK does not match this fyrr |
| `python_failure` | Python failed in another way |

#### Causes of a storage failure

The lines `commit_failed`, `maintenance_failed`, `directory_pull_failed`, `sweep_failed` and
`scim_failed` add `cause=CATEGORY` to `storage_unavailable` when the reason is known. What a
client or a command sees stays `storage_unavailable`.

| Cause | What it means |
| --- | --- |
| `precondition`, `already_exists` | Another process changed or created the object first |
| `not_found` | The object or the bucket is not there |
| `permission_denied` | The credentials may not do this |
| `unauthenticated` | Storage does not accept the credentials |
| `scratch` | A commit could not use the writer's local [working space](#working-space) (`TMPDIR`) |
| `not_implemented` | A commit wrote a new object, and the storage does not know the [conditional PUT](configuration.md#storage) for it |

`telemetry head_write=failed` uses the same categories, except the last two. It adds
`storage_unavailable` for everything else.

#### Causes of a failed directory pull

For `directory_links_invalid`, check the [links file](identity.md#link-source-accounts-to-people). Users and groups can still change (needs v0.3.0).

For a Keycloak read error, `fyrr writer sync --directory` prints `directory_pull_failed`. The log of
`fyrr writer serve` adds the cause:

| Cause | What it means |
| --- | --- |
| `unauthorized` | The answer was 401 or 403. Check the credential and its roles |
| `retries_exhausted` | Every try timed out, lost its connection, or got a 5xx or 429 |
| `request_failed` | A problem that is not retried, such as TLS or a redirect |
| `status` | Another answer that is not a success |
| `body_too_large`, `body_invalid` | The answer is too large, or is not JSON |
| `shape_invalid`, `field_invalid` | The JSON has another shape, or a field is missing or not valid |
| `duplicate_id` | An ID appears twice, or groups contain each other in a circle |
| `unknown_group` | A person belongs to a group that was not read |
| `group_limit` | The directory has more groups than fyrr reads |
| `snapshot_invalid` | The users and groups that were read are not consistent |
| `client_unavailable` | The HTTP client could not be created |

#### Renamed errors

The reader hides some internal codes from clients. The log line has both names, for example:

```text
telemetry error=renamed internal=embedding_timeout client=storage_unavailable tool=search
```

`tool` is `search`, `fetch`, `list_filters`, `aggregate`, `recall` or `report`. The client
most often sees `storage_unavailable`. The real reason can be the embedding server, the
reranker, a damaged publication, the configuration, or a memory or mirror limit. Many of these
do not go away when the client tries again.

## HTTP audit log

**Needs v0.3.0.** [Enable auditing](configuration.md#http-audit-log) on each
HTTP reader. Each JSONL line describes one JSON query or fetch, including a
batch, or one MCP search or fetch. The fixed `client` value identifies the
interface (`json`, `mcp`, `chatgpt`). The reader never copies client headers.
A refusal before reading an MCP body has `tool: "unknown"`.

- `time` is UTC at response creation. `duration_ms` includes admission and queuing.
  `status` is the HTTP code. Check `result` too, since MCP errors can return 200.
- `principal` is the published login or API key hash, null for anonymous or
  unrecognized callers. Use [writer audit](cli.md#audit-lookup) for names.
- `hits` counts returned hits or fetched documents. `documents` lists their
  `source_id` and `root_id` pairs in order. `sources` lists distinct returned
  sources. Empty and refused results carry no IDs. Only the optional `queries`
  array carries search text. The reader never copies document text or credentials.

The reader queues up to 32 lines in memory. A separate thread opens the file
for each append, creating it with mode `0600`. Use a regular file owned by the reader
without links or group or other permissions. Rotate by renaming it. The next
append creates a new file. Give the reader exclusive use of the destination.
Keep stdout separate from ordinary logs. The audit worker warns once at startup
if it cannot open or validate the file. It tries again on every line.

Alert on any increase in `fyrr_reader_audit_dropped_total`. A full or disconnected
queue drops the incoming line. An open or write failure loses that line without
retry. Neither delays or fails the search. Bursts of refused requests (401 or
403) share the same queue and can cause drops. Check permissions, free space
and the collector. After a failed append the worker tries to truncate the file
to its previous size. Failed recovery or a partial stdout write can leave a
broken line. Process exit can lose queued lines without a count. The audit
stream makes no object-store requests.

## Metrics

fyrr serves Prometheus metrics at `GET /metrics` on an extra listener. It is off until you
give it an address:

- **Reader:** `reader.http.metrics_listen`
- **Writer:** `writer.serve.metrics_listen`, for `fyrr writer serve`

**The listener has no authentication. Bind it to a loopback or private address.** The
numbers describe the whole namespace, not what one caller may read. No label or value holds
a namespace name, an identity, a query or document text, and every label has a few fixed
values.

- Histogram buckets are 5 ms to 120 s.
- Counters start again at zero when the process restarts. Except for tool calls and enabled auditing,
  counters appear on their first update. A fresh process does not serve
  `fyrr_reader_mirror_evictions_total` or `fyrr_writer_rejected_envelopes_total`.
- The writer metrics cover only the `fyrr writer serve` process. Separate sync workers and
  CLI commands log their own failures.

### Check source reads with an uptime checker

To get an alert when a source stops updating, set `metrics_listen = "127.0.0.1:9091"`
under `[writer.serve]` and run `fyrr writer serve` (needs v0.3.0). Have a checker on
the same host request `http://127.0.0.1:9091/healthz` every minute and alert on
anything other than `200`. **Keep this address on loopback or a private network.
It has no authentication.**

The writer answers from memory with an empty body. It returns `200` while reads
are current and `503` if any source goes three intervals without a complete read.
Each kind the source uses (`content`, `permissions`, `members`, `reconcile`) has
its own interval. A restart grants the same three intervals. A worker reads content
before permissions, so a long first content read can delay permissions. With
`permissions = "5m"`, the alarm starts after 15 minutes even if content still arrives.

During a long first read, each batch handed over by the provider restarts the timer
for that kind. If the worker stops, only content progress saved in the cursor counts
toward the next attempt. An incomplete `reconcile` listing can trigger `503` without
`event=worker_failed`. Freezing a namespace with `fyrr writer namespace read-only true`
stops content reads and listings, so expect an alarm after three intervals.

`writer serve` notices reads completed by another writer on its next check of
that source, so a stalled worker can miss them until it resumes or restarts.
For `reconcile` to count, the other writer must run v0.3.0 or later.

Use `fyrr writer status --sources` and look for `event=worker_failed` in the
writer log to find the source. A successful read can still be waiting for publication.

### Reader metrics

| Metric | Meaning |
| --- | --- |
| `fyrr_reader_http_request_duration_seconds{route,code}` | Histogram of HTTP requests by [route](#labels-of-the-reader-metrics) and status code. Its `_count` is the number of requests |
| `fyrr_reader_audit_dropped_total` | [Audit lines lost](#http-audit-log) while auditing is enabled (needs v0.3.0) |
| `fyrr_reader_tool_calls_total{tool,outcome}` | [Tool calls by outcome](#how-often-do-searches-find-nothing) over MCP and the HTTP API (needs v0.3.0) |
| `fyrr_reader_queue_wait_seconds` | Histogram of the time from the arrival of a request to its start |
| `fyrr_reader_open_namespaces` | Open namespaces: the configured one and those opened by request path |
| `fyrr_reader_mirror_hits_total` | Reads answered from the local [mirror](architecture.md#terms) |
| `fyrr_reader_object_store_requests_total` | Reads that the mirror sent to the object store |
| `fyrr_reader_object_store_bytes_total` | Bytes of those reads |
| `fyrr_reader_mirror_bytes` | Bytes of the local mirrors, as last measured |
| `fyrr_reader_mirror_evictions_total` | Mirror files removed to make room |
| `fyrr_reader_query_embedding_calls_total` | HTTP requests to the embedding server, with retries and failed connections |
| `fyrr_reader_query_embedding_retries_total` | The retries among them |
| `fyrr_reader_query_embedding_cache_total{outcome}` | Lookups in the cache of query embeddings: `hit` or `miss`. Each query of a batch counts, duplicates too |
| `fyrr_reader_admission_build_seconds{retired}` | Histogram of the time to find the rows that a caller may read. The reader keeps the result, but can need it again for the same caller. `retired` is `1` when a source is retired |
| `fyrr_reader_admission_rows_total{retired}` | Rows found readable by those builds |
| `fyrr_reader_filter_mask_seconds{kind}` | Histogram of the time to find the rows that a request selects: `filter`, `contains` or `fetch` |
| `fyrr_reader_filter_mask_rows_total{kind}` | Rows it selected that the caller may read |
| `fyrr_reader_partition_walk_seconds{phase}` | Histogram of reads of the vector index that find where a caller's rows are. See the [phases](#labels-of-the-reader-metrics) |
| `fyrr_reader_partition_walk_partitions_total` | Index partitions read by them |
| `fyrr_reader_partition_walk_rows_total` | Row IDs read by them |
| `fyrr_reader_dense_partitions_searched_total` | Index partitions searched for [callers who read few rows](performance.md#callers-who-read-few-rows) |

#### Labels of the reader metrics

- **`route`** is `mcp`, `search`, `fetch`, `aggregate`, `recall`, `prewarm`, `report`,
  `list`, `readyz`, `refresh`, `metadata` or `other`.
- **`phase`** says how the vector index was read. `roots` opens its entry files and copies them
  to the mirror. `table` reads every partition, once per version. `count` counts a
  caller's rows from that table. `partitions` reads and counts row by row when the table
  cannot be used.
- **`outcome`** of the embedding cache: a query that is found only later, while the request
  is scheduled, still counts as `miss`.

`fyrr_reader_dense_partitions_searched_total` counts every pass of a search, but no segment
whose search failed. The normal search of the whole index is not counted.

#### How often do searches find nothing?

The reader counts `search` (including HTTP `query`), `fetch`, `aggregate` and
`list_filters` (MCP only). It skips MCP setup, tool lists and unknown names.
Each query in a validated `queries` or `sub_queries` batch counts once.
All 20 tool and outcome combinations start at zero so Prometheus can observe
the first increase after its initial scrape.

For searches per day across all readers, including unsuccessful attempts, use
this PromQL query with a one-day step (needs v0.3.0).

```promql
sum(increase(fyrr_reader_tool_calls_total{tool="search"}[1d]))
```

For the share of complete searches that found no matches, use the same step.

```promql
sum(increase(fyrr_reader_tool_calls_total{tool="search",outcome="without_hit"}[1d]))
/
sum(increase(fyrr_reader_tool_calls_total{tool="search",outcome=~"with_hits|without_hit"}[1d]))
```

A search can rightly find nothing. The filters or the caller's permissions may
exclude every match. In a batch, each query that found a document counts as
`with_hits`, even when merging the rankings removes a duplicate.

- `with_hits` and `without_hit` count complete searches with and without matches.
  For other tools the results are documents, groups or filter values.
- `incomplete` covers a failed search lane, a truncated search, a changed fetch
  window or a filter list with too many values. A degraded batch counts every
  query as incomplete. With `embedding.reader_live = false`, text search is complete
  even if the response reports `degraded: ["dense"]`. During an embedding outage
  with `reader_live = true`, fallback hits count as `incomplete`, but an empty
  selection still counts as `without_hit` even with the same flag.
- `refused` includes invalid arguments, denied access and rate limits. In the
  ChatGPT format, this includes a fetch that returns an unknown ID error. A refusal
  before the reader reads the body counts once for a known HTTP route. At that
  point the reader cannot tell which MCP tool was requested.
- `failed` includes timeouts, cancellations, disconnects and storage or embedding failures
  that prevented an answer.

### Writer metrics

| Metric | Meaning |
| --- | --- |
| `fyrr_writer_commit_rounds_total{outcome}` | Commit rounds: `published`, `idle`, `busy` or `failed` |
| `fyrr_writer_commit_duration_seconds` | Histogram of the rounds that published. A round can publish several groups |
| `fyrr_writer_publications_total` | New published versions, from commits and from maintenance |
| `fyrr_writer_pending_envelopes` | Batches that wait, over all namespaces this writer committed. An idle round does not read them again |
| `fyrr_writer_rejected_envelopes_total` | Batches that the committer refused |
| `fyrr_writer_failed_sources` | Sources whose last sync worker failed. Starts at zero on restart |
| `fyrr_writer_missing_source_reads{kind}` | Active sources with no known successful read of `permissions` or `members` |
| `fyrr_writer_oldest_source_read_timestamp_seconds{kind}` | The oldest last successful read of `permissions` or `members`, in Unix seconds. Zero when none is known |
| `fyrr_writer_blocked_chain_observations_total{kind}` | How often the writer found a [blocked source](blocked-sources.md#blocked-sources): `content`, `permissions`, `members` or `reconcile` |
| `fyrr_writer_unreadable_envelope_reads_total` | Reads of a [damaged envelope](blocked-sources.md#a-damaged-envelope). Repeated reads of the same one count again |
| `fyrr_writer_head_write_failures_total{stage,category}` | Failed writes of the object that names the published version: `publish`, `renew` or `release` |
| `fyrr_writer_maintenance_steps_total{step}` | Maintenance steps done: `compaction` or `index_merge` |
| `fyrr_writer_sidecars_total{outcome}` | [Sidecar](#sidecars) jobs that ended. See the [outcomes](#sidecar-outcomes) |
| `fyrr_writer_sidecar_queue_age_seconds` | Histogram of the time from queuing a sidecar job to its written sidecar |
| `fyrr_writer_file_read_backs_total` | Files that a publication read back to compute their digest |

Some of them need more words:

- **`fyrr_writer_commit_rounds_total`**: an `idle` round can include
  [API writes](http-write.md) that skipped every change.
- **`fyrr_writer_publications_total`** does not count a change without a new content
  version, such as a rejection before the first version.
- **`fyrr_writer_failed_sources`** counts a source until a worker succeeds that reads every
  kind that is due.
- **`fyrr_writer_blocked_chain_observations_total`** grows with every commit round and every
  `/admin/status` that meets the same blocked source. To see which sources are affected, use
  `blocked_sources`.
- **`fyrr_writer_head_write_failures_total`**: `category` is one of the
  [storage causes](#causes-of-a-storage-failure). Storage may have applied the write, so a
  failure alone does not mean that the lease is lost. A lease that expired before the write
  is not counted.
- **`fyrr_writer_file_read_backs_total`** counts only files that a stopped process left and
  files that storage copied itself.

#### Sidecar outcomes

| Outcome | What it means |
| --- | --- |
| `written` | The sidecar is stored |
| `namespace_gone` | The namespace was deleted, is being deleted, or was created again |
| `file_gone` | Maintenance deleted the file first |
| `file_digest_mismatch` | The file does not have the published digest |
| `sidecar_too_large` | The file is too large to get a sidecar |
| `retry_exhausted` | Storage failed for 10 minutes |
| `stopped` | The process ended first |

After every outcome except `written`, a later scan looks at the file again.

### Alert on source reads

A source whose permissions or members are no longer read keeps granting the last published
access. Two gauges show it for each kind:

- `fyrr_writer_missing_source_reads` counts sources with no known read.
- `fyrr_writer_oldest_source_read_timestamp_seconds` is the time of the oldest last read.

They cover the sources with `permissions = "sync"` and an interval for that kind. A scrape
reads only memory.

#### Alert rules

This example assumes five-minute intervals. It allows ten minutes since the last completed
read and two minutes for the workers to start. Set the limits to the slowest read you
expect, and the job name to your scrape job.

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

- **Scrape every `fyrr writer serve` instance and keep the instance label.** Each process
  knows only the reads of its own workers. A sum can count a source twice, and the newest
  time over all writers can hide one that stalled.
- Keep the clocks of the hosts synchronized.
- If your service discovery can drop an instance, monitor each expected target too.

#### When an alert fires

Find out where the change is stuck:

1. **At the source.** Run `fyrr writer status` with the configuration of the affected
   writer. In `source_reads`, find the `kind` of the alert and look for a null
   `last_read_at` or the highest `age_ms`. Then find the same `source_id` in the
   `event=worker_failed` lines. A successful content sync says nothing about permissions or
   members.
2. **Before the commit.** A completed read can still wait to be published. Check
   `pending_envelopes`, `blocked_sources`, rejections and `event=commit_failed` on the
   committer. A read that found no change needs no publication.
3. **At the reader.** Check `/readyz` and repeat the request with `consistency: "strong"`.
   This checks the published version, never the source. The
   [revocation bound](security.md#revocation) starts at the publication and is 60 seconds by
   default.

If the source cannot be read and access must end,
[retire the source](blocked-sources.md#retiring-and-purging-sources). This is final.

#### What the gauges count

- **After a restart** every configured read is missing until a worker reports it. A worker
  that skips a read because it is not due reports the time of the last one.
- **A failed or partial read** changes nothing. A read that found no changes counts as
  successful.
- **A new, removed or switched source** takes effect when you restart the service.
- **A retired source** counts until its worker reports the retirement, even if its connector
  cannot start.
- **Without any such source** both gauges are zero.

## Vector recall

The vector index finds the nearest rows approximately. Its recall is the share of the rows of
an exact search that the index returns too, for the 10 and for the 75 nearest rows
(`recall_at_10`, `recall_at_75`).

Ask for it with [`POST /v1/namespaces/{namespace}/recall`](http-search.md#recall). The reader
samples stored vectors and searches for each of them, so you need no live traffic.

- **Key.** The request needs an [API key](identity.md#identityapi_keys) with the `admin` and
  the `read` role. It samples and searches only the rows that the `readers` of the key may
  read.
- **Cost.** Each sampled vector costs one index search and one exact scan of every row that
  the key may read and the filter selects. Choose `count` and `deadline_ms` to fit the
  namespace. `deadline_ms` limits the whole run, which holds one query slot.
- **Privacy.** The answer holds counts and recall, never a document's key or text.
- **Same distance.** For `recall_at_10`, a row that is as far away as the tenth one counts as
  found. For `recall_at_75`, only the exact 75 rows count. Rows with equal distances can
  therefore lower that value, even for an exact search.

## Reader refresh

Readers find a new version on their own, every `reader.version_check_interval` (30 s). To
make a reader check at once:

- send it `SIGHUP`, or
- call `POST /admin/refresh` with `Authorization: Bearer TOKEN`, the value of
  `reader.http.operator_credential`. Without that setting the route does not exist.

| Answer of `/admin/refresh` | What it means |
| --- | --- |
| `401` | The token is wrong or missing |
| `429` | The last call was less than five seconds ago |
| `503` | The reader cannot read the published version, or the published API keys if it uses them |

The reader prepares the new version in the background and switches between requests. If the
preparation fails, it tries again. All open namespaces share `reader.memory_max_bytes` and
`reader.mirror_max_bytes`. The process needs
[more memory](performance.md#size-the-memory-of-a-reader) than the first of them.

### While a new version is being prepared

The reader can go on with the previous version while the current permissions allow it and
that version is younger than `writer.purge_window`, counted from its publication.

**A quiet namespace can show an error here.** The current version has no age limit, but
gets one as soon as the reader sees a newer version. With the default of one day,
replacing a two-day-old version can make requests answer `503 storage_unavailable`, or
`503 authorization_unavailable` for OIDC callers, until the new version is ready.

### When the disk of the mirror is full

The reader keeps answering. What it cannot keep on the disk, it reads from storage, so
searches are slower and the answers are the same.

To open a new version, the reader still has to write a small file there. If something else
has filled the disk to the last byte, the reader logs `event=mirror_pin_failed` and stays on
the version it has. Requests with `consistency: "strong"` then fail until there is space.

**Free the space soon.** Otherwise every request answers `503 storage_unavailable` once the
version is [too old](#while-a-new-version-is-being-prepared), which can be at once.

### When S3 goes silent

The reader waits up to 5 s for the next bytes of an answer from S3. If nothing comes, it drops
the connection and asks again for what is missing. The limit does not touch an answer that
keeps delivering.

**Is your service slower than that?** A gateway that fetches a whole object before it answers
can need more than 5 s before each first byte. Set a higher limit in the environment of the
reader, for example `AWS_READ_TIMEOUT=20s`. The writer has no such limit, unless you set the
variable for it too.

### When there is no namespace yet, or it is deleted

| What happens | What the reader does |
| --- | --- |
| A reader starts before the namespace is created | Exits with `namespace_unavailable` (needs v0.3.0; earlier versions print `storage_unavailable`). Start it again after `writer namespace create`. The reader-only build does not create a local storage root: while that directory is missing, it exits with `storage_unavailable` and names the directory |
| An HTTP reader starts before the first content is published | Answers every request with `503 publication_unavailable`, also for other namespaces. It tries again at each check interval, or at once on `SIGHUP` |
| The namespace is deleted while that reader waits | Exits with `namespace_unavailable` (before v0.3.0 `storage_unavailable`) |
| The namespace is deleted while the reader serves | From its next version check on, refuses requests with `storage_unavailable`, or `authorization_unavailable` for OIDC callers |
| It is created again with the same name in the same storage | Refuses with `authorization_unavailable` until the first new version is ready, then serves it without a restart |

A reader never serves rows of the old namespace after the new one exists. The metrics
listener of a waiting reader opens only once the reader serves.

## Maintenance and retention

Maintenance keeps searches fast and removes what nobody may read. `fyrr writer serve` runs it
for you. To run it yourself:

```sh
fyrr writer maintain
```

A run works in steps, and each step holds the namespace lease. It

- publishes waiting permission changes,
- removes the text of [documents without readers](#documents-without-readers),
- joins small data files and updates the indexes, and
- deletes old versions, old envelopes and other files that no kept version needs.

`fyrr writer serve` starts a run when the published version

- has never had maintenance, or
- lacks an attribute index that the settings ask for, or has it with another kind or
  analyzer, or
- has a vector index with more than 64 segments, two neighbors of which fit one step
  ([`step_max_duration`](reader-writer.md#writermaintenance-writerserve)), or
- has data files with deleted rows, at most once an hour, or
- has gone without maintenance for `writer.purge_window` minus one hour, or for three days
  if that is shorter, also at most once an hour.

Set `writer.serve.maintenance = false` to turn this off. As a namespace grows, maintenance
also gives its vector index more partitions, in steps
([`dense_partition_rows`](tuning.md#the-size-of-partitions)).

### Why storage grows

| What takes the space | When it goes |
| --- | --- |
| Old versions | At the first maintenance after a version is `writer.purge_window` old (one day) and was replaced at least one hour ago |
| Text of deleted documents | See [What a delete leaves](#what-a-delete-leaves-and-until-when) |
| Text of documents without readers | See [Documents without readers](#documents-without-readers) |
| [Sidecars](#sidecars) | At a maintenance, once no kept version lists the file and the sidecar is over an hour old |
| [Temporary files](#temporary-files) of syncs and writes, also of successful ones | At the first maintenance after they are 7 days old |
| Incomplete multipart uploads on S3 | Only with a [lifecycle rule](#sidecars) of the bucket |

If storage keeps growing, look for `event=maintenance_failed` and for
`physical_purge_deadline_at_risk`, then run `fyrr writer maintain`.

- A reader that was suspended for more than an hour can find the files of its version gone.
- A version that becomes old during a run may be deleted by that run or by the next one.
- **Several hosts.** Before a run deletes old versions, it checks that no other process holds
  the lease. It never deletes the version that readers are served. A host whose clock runs
  behind can still delete other old files for about 20 seconds, so keep the clocks in step.
- A run that cannot read the list of files of every kept version deletes no sidecar.

### Documents without readers

What happens to the text of a document that nobody may read depends on where it came from:

| Document | Its text |
| --- | --- |
| From a source with `permissions = "sync"`, and a permissions read says that nobody may read it | Maintenance removes it |
| From such a source, and it waits for a permissions read: it is new, came back after a delete, or its new content needs one | Stays while it waits |
| Written through the write API | **Stays until you delete the document**. A later [patch](http-write.md) can name readers again without sending the text |
| From a source that is not in the configuration of the writer | Stays until you [purge the source](blocked-sources.md#retiring-and-purging-sources), which is final |

If a later permissions read names readers again, most connectors send the text again on their
own. `google-drive` and `notion` do not. For them, commit that permissions read and then run:

```sh
fyrr writer sync SOURCE --kind content --full
fyrr writer commit
```

### Sidecars

A sidecar is a small extra object from which single pages of a large file can be checked. It
never holds the only copy of anything, and no reader uses it yet.

- Every file over 1 MiB of a published version gets one, at
  `namespaces/<ns>/pages/<path>.<digest>`. It is about 1/256 of the size of the file.
- It never delays a publication. A one-shot command such as `fyrr writer commit` waits up to
  30 s for its sidecars before it exits.
- `fyrr writer namespace delete` removes sidecars too, and an `--export` directory does not
  need to include them ([delete a namespace](cli.md#delete-a-namespace)).
  `fyrr writer namespace create` removes those that a delete left behind.

**Set this lifecycle rule on an S3 bucket:** `AbortIncompleteMultipartUpload` after 1 day for
the prefix `namespaces/` ([deployment](deployment.md#minimal-production-setup)). A writer that
stops during an upload leaves an incomplete one, and S3 bills it until it is aborted. The
rule removes no object.

#### Missing sidecars

A sidecar can be missing, for example after a crash. To write the missing ones now, run:

```sh
fyrr writer repair-sidecars
```

It also replaces those that are wrong, and waits until all are written. Otherwise the writer
looks for missing sidecars by itself:

| Command | When it looks |
| --- | --- |
| `commit`, `serve`, `maintain` and the write API | When they take the lease to publish content, at most every 5 minutes per process and namespace |
| `restore` | After it publishes, for the files it restored, within the same 5 minutes |
| Source, secret, SCIM and `read-only` commands, and a delete | Never |

- **Very large files have no sidecar:** over about 3.7 TiB on S3 (`sidecar_too_large`) and
  over about 16 GiB on local storage.
- **Memory:** the writer builds sidecars within 64 MiB. A job that comes later needs little,
  for example about 5.3 MiB for a 20 GiB file.

### Maintenance and waiting writes

A write to a namespace that `fyrr writer serve` maintains waits for **at most one
maintenance step**, then for its own publication. A step takes up to `step_max_duration`, 5
minutes by default ([`[writer.maintenance]`](reader-writer.md#writermaintenance-writerserve)).
So even the acknowledgment of a single row can take that long.

There are exceptions:

- **A late run.** A run that has been due for an hour ignores waiting writes for half a
  `step_max_duration` or 30 seconds, whichever is shorter. After that it lets a waiting
  write through at the end of the current step.
- **Another process.** When another process or an admin command maintains the namespace, the
  write waits until that one gives up the lease.
- **Work that is not limited** by `step_max_duration`, listed [below](#how-long-a-step-takes).

#### Set client timeouts

A request that is ready to publish first waits for earlier requests that change the same
documents or the schema. Then it waits at most 10 minutes for its publication. After that the
server answers

- `503 busy`: none of its document changes is published, or
- `503 outcome_unknown`: the publication had begun
  ([write errors](http-write.md#writer-errors)).

The 10 minutes do not include that first wait, reading and checking the request, embedding
its texts, or publishing a namespace or attributes that it adds. Give the client a timeout
above 10 minutes with room for that, or treat its own timeout as an unknown outcome. The
[Python](https://github.com/fyrr-ai/fyrr/blob/main/clients/python/README.md#connections-and-timeouts)
and
[TypeScript](https://github.com/fyrr-ai/fyrr/blob/main/clients/typescript/README.md#connections-and-timeouts)
clients default to 30 seconds.

Set the directory provider's HTTP timeout above 30 seconds. With v0.3.0, a
[SCIM](identity.md#scim) change can spend that long waiting for the namespace
lease. If the lease stays busy, the writer publishes nothing and answers `503`
with `Retry-After: 1`.

#### Shorten the wait

Lower `step_max_duration`, for example to `1m`. The price is more publications, fewer
partitions in the vector index, and smaller segments in a full-text index.

#### How long a step takes

Most steps are planned to fit `step_max_duration`, and are stopped without a result when they
do not. [What a maintenance step does](reader-writer.md#what-a-maintenance-step-does) lists
them, and what happens when one runs out of time.

Documents without readers are removed up to 256 at a time, for one source. If that takes too
long, the writer tries half as many, down to one. If one takes too long, the run fails.

**Not limited by `step_max_duration`:**

- building attribute indexes, for the first time or for another kind or analyzer. It is one
  step over the whole table for all of them.
- training a vector model, once it runs
- permission changes published between steps, and the recovery at the start of a run
- a batch of file deletions that has begun, and the last publication

#### The order of a run

A run builds attribute indexes that are missing or changed, merges indexes with more than 64
segments, removes text and joins data files, merges the other indexes and cleans up. When
nothing is left to clean up, it records `maintenance_completed_at`. Between steps it gives up
the lease, so that writes and other processes can go on.

When writes follow each other without a pause, one step runs after each round of writes. That
keeps the number of segments and data files bounded. The rest waits for a pause, or until the
run is late. A process that stops, or whose steps fail, delays this.

### Namespaces nobody writes to

`fyrr writer serve` also maintains idle namespaces, when the write API, the committer and
maintenance are on. It looks at startup and then once per hour. The configured namespace has
its own timer. Where nothing is due, the check writes nothing.

Namespaces that are due take turns, one at a time, when no write waits or when a run is late.
If writes or schema changes take precedence for 10 seconds, the namespace waits for the next
hourly check. A run that finds nothing to do makes one publication, once a day with the default
`purge_window`.

#### What the check skips

| Skipped | What to do |
| --- | --- |
| A namespace of connector sources | Only a process that is configured with it maintains it |
| A namespace of a newer release | Upgrade this writer |
| A namespace that cannot be read (`unread=N` in `event=sweep_incomplete`) | Check the storage and its permissions |
| A namespace with a reranker, if this process has no `[namespace.rerank]` (`rerank=M` in the same line) | Run a writer that has it |
| A namespace that was just deleted or created again, whose lease is held, or that a write waits for | Nothing |

All of them are looked at again an hour later. A run ends if its namespace is created again.

- **Several writers** look at the same namespaces, and the first one that takes the lease does
  the work. Use the same `writer.purge_window` in all of them. The other settings come from the
  namespace.
- **Restricted buckets.** If the bucket policy limits `s3:ListBucket` to one namespace, the
  writer maintains only the configured namespace and those written through it. Run
  `fyrr writer maintain` for each of the others, with a configuration that names it.
- **Failed listing.** It logs `event=sweep_failed`, and the next check begins at the first
  namespace again. An error that stays can keep the writer from reaching later namespaces.

#### What the check costs

Every hour the writer lists the names of the namespaces, 1,000 in one S3 request, and reads one
small object of each. With 10,000 namespaces, this costs about $2.92 in 30 days at
[S3 Standard request prices](storage-costs.md). The number is computed, not measured. Retries,
files that are not cached and work that is due come on top. The writer never lists the data in
the namespaces.

HTTP and CLI listings without pages allow at most 10,000 matching names.

### What a delete leaves, and until when

A deleted document disappears from searches when the delete is published and readers have
[switched](#reader-refresh). Its text stays in storage for longer:

1. **In the files of the current version**, until maintenance rewrites them.
2. **In older versions**, until maintenance deletes those. A version goes at the first
   maintenance after it is `writer.purge_window` old and has not been served for an hour.

**Copies outside the namespace keep the text.** A [backup or copy](backup.md#backup-and-copy)
keeps it until you delete that copy. A versioned S3 bucket keeps removed objects as noncurrent
versions until a lifecycle rule expires them.

**By default the text is gone from all versions after about two days and two hours**, in a
namespace that `fyrr writer serve` maintains. The sum is:

| Part, in this order | Length |
| --- | --- |
| The wait for the first maintenance after the delete | Up to two hours: it is due an hour after the last complete one, and begins within another hour |
| Until the version with the text is old enough | `writer.purge_window`, one day by default |
| The longest wait for the maintenance that deletes it | `writer.purge_window`, but at least two hours, and at most three days and an hour |
| The runs themselves | As long as they take |

This is not a guarantee. It takes longer while no writer runs, steps or storage fail, others
hold the lease, or many namespaces wait for their turn.

**To be faster**, run `fyrr writer maintain` after the delete, and again when the older
versions are `purge_window` old. This does not shorten the time of the temporary files.

#### Verify removal of a task finding (needs v0.3.0)

In the [memory administration example](../examples/software-factory/memory_admin/README.md),
use `inspect` to trace a finding while access is still valid. When a contributing
source is deleted, call `admin.control(token, "delete", "source", ref)` to
block dependent findings. Have the review owner close affected reviews.
Run `admin.audit(token, retry=True)` as the project operator. Check
`outstanding` for each ID. Retry `unknown` and `failed` stores and follow up
on `retained` copies with their owners. Only a verified zero counts as
`purged` for that store.

#### Temporary files

**A temporary file can hold deleted text longer than any version does.** A sync first
stores the rows it prepared in files of its own. The commit usually copies them into the
new version. The first maintenance after the files are 7 days old deletes them. You cannot
delete them earlier.

The write API stores such a file only when its queue in memory is full. The queue holds
the smallest of 512 MiB, a quarter of `writer.worker_memory_max_bytes` and half of
`writer.commit.group_max_bytes`. If the write is refused or was a repeated one, the writer
deletes the file soon after the answer. After a successful write, an `outcome_unknown` or
a crash, the file stays for the 7 days.

A write whose process died before the publication is gone, and its client must send it
again. An attribute that the write added to the schema was published first, and stays.

Cleanup keeps everything that waiting work or an unfinished listing still needs. If much is
left, run `fyrr writer maintain` again.

### Working space

Each sync command keeps a temporary SQLite index on local disk. Give it a writable `TMPDIR`,
or a writable parent directory of the mirror. It never uses the working directory.

A worker that cannot use this space reports `scratch_unavailable`. Check

- the free space and I/O errors of the disk, and
- the `fyrr-writer-<uid>` directory in it. It must be
  [private to the writer's user](security.md#private-local-directories).

## Object-store diagnostics

To see every storage request that fyrr makes, set `FYRR_OBJECT_STORE_DIAGNOSTICS` to an
absolute file path before you start a reader or a writer. It is off by default. fyrr appends
one JSON object per line:

```sh
install -d -m 700 /var/log/fyrr
FYRR_OBJECT_STORE_DIAGNOSTICS=/var/log/fyrr/objects.jsonl fyrr writer sync --directory
```

### The file

- **Directory:** it must exist already. Use a private one that belongs to the operator.
- **New file:** fyrr creates it with mode 0600.
- **Existing file:** it must be a regular file with one hard link, belong to the process user
  and give no permission to group or others. Symlinks are refused.
- **Path not usable:** fyrr logs only `telemetry object_store_diagnostics=unavailable` and
  works as usual. So it does when a write to the file fails.
- **Workers** write to the same file, so you also see the requests of source syncs.
- **Rotation** is up to you. Restart the processes after you rename the file.

### The fields

| Field | Meaning |
| --- | --- |
| `method` | The operation. The steps of a multipart upload (create, part, complete, abort) are separate operations |
| `key_sha256` | SHA-256 of the object key or of the prefix |
| `http_status` | The last HTTP status that was seen. Null when there was no answer |
| `error_code` | A fixed code, such as `not_found`, `permission_denied`, `precondition`, `transport_timeout` or `storage_error` |
| `retry_count` | Repeated HTTP requests, also when the operation succeeded in the end |
| `latency_us` | Time of the whole operation in microseconds, retries included |

**Null means unknown**, never zero retries or a success.

- **Privacy.** The file holds no full key or prefix, URL, query string, header, body,
  credential or error text. The hash lets you match requests for the same object. It is not
  encryption: somebody can guess a predictable key and compare its hash.
- **Local storage** always has `http_status: null` and `retry_count: 0`.
- **Requests that Lance makes** for the table data have null in both fields, also when they
  succeed.
- **`retry_count` is null** too for `DELETE_STREAM` on remote storage, and when one operation
  makes more than 1024 distinct requests. The pages of a list are not retries.
- **`DELETE_STREAM`** deletes many objects in batches. Its hash is that of the prefix.
- **Streamed reads and lists** are logged when they end, with the time to read the body. One
  that is dropped early has the code `cancelled`.

Diagnostics cause no extra retries.
