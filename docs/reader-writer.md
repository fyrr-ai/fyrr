# Reader and writer settings

> **In short**
>
> - `[reader]` bounds concurrency, the local mirror, version checks and
>   response size; `[reader.http]` turns on Streamable HTTP MCP.
> - `[writer]` sets retention windows, document and envelope limits, commit
>   groups, maintenance, backpressure and `writer serve`.
> - Keys have defaults or may stay absent, except `listen` and `public_url`
>   in `[reader.http]` and `listen` and `operator_token` in `[writer.serve.admin]`.

Durations and byte sizes are written as described under
[secrets](configuration.md#secrets). The `[reader]` keys for search depth
and memory are under [advanced tuning](tuning.md#advanced-tuning).

## `[reader]`

| Key | Default | Meaning |
| --- | --- | --- |
| `concurrency` | absent (one per CPU thread, at least 8 and at most 32; 8 with `embedding.reader_live`) | 1–64 requests doing native work at once per namespace. Absent, only [single searches of a warm version](#searches-beyond-eight) run beyond eight. Each namespace admits up to twice this many requests into its scheduler; on HTTP, up to `clamp(concurrency * 4, 48, 64)` further requests wait up to 800 ms (capped by `deadline_ms`) for a slot before getting `busy`. Stdio refuses beyond twice `concurrency` immediately. |
| `filter_count_max_rows` | `1000000` | 1–10,000,000 authorized rows one `list_filters` or [`aggregate`](http-api.md#aggregate) call may inspect; over it, `scan_limit_exceeded`. |
| `mirror_path` | absent (`$XDG_CACHE_HOME/fyrr/<namespace>`, else `~/.cache/fyrr/<namespace>`) | Private local directory of immutable read-through files (mode 0700, files 0600, owned by the process, not a symlink), created on first use. The default does not depend on the working directory; a relative `mirror_path` resolves against it. Without the setting and without an absolute `XDG_CACHE_HOME` or `HOME`, the reader refuses to start (`storage_configuration_invalid`). |
| `mirror_max_bytes` | `8589934592` | Disk limit of the mirror in bytes (8 GiB). An integer; unit suffixes are refused. A data file read in pages counts at its full length plus a page map of about 1/256 of it from its first page; an object that does not fit is read from storage without being kept. The mirror also leaves a sixteenth of its disk free, at least 1 MiB and at most 16 MiB: when the disk is fuller than that, it evicts and reads past the mirror as at its limit. |
| `version_check_interval` | `30s` | How often the reader reads the serving head; the background scheduler caps the effective interval at 30 s. The read finds new publications and is what requests check their grants against, so a published revocation or membership change takes effect with the next check, at the latest two intervals after it was published. `SIGHUP`, `POST /admin/refresh` and an HTTP JSON request with [`consistency: "strong"`](http-api.md#consistency) start a check at once. A reader that did not run for a second or more (an environment frozen between requests, a suspended host) and finds a check due starts it at once; requests wait up to 2 s for that check (at most half of their deadline), then are answered from the version the reader holds, flagged `stale_version` when a newer one is published. A namespace opened by [request path](http-api.md#routes) stops its checks after one interval without a request, and its next request waits for a check and is answered from it. |
| `max_response_bytes` | absent | 4096–16777216: budget for a serialized search result as it is sent: the whole MCP tool result (the JSON answer and its text copy in `structured` mode, or the plain-text reply in `compact` mode), or the JSON body of an HTTP route. Over it, whole hits are dropped from the end of the rank order (each query keeps at least four), then the lowest-ranked hits lose their excerpt or content; `truncated` and `omitted_bytes` report what was removed. In `chatgpt` mode it also bounds a `fetch` result, whose text is cut to fit. |
| `mcp_format` | `structured` | Wire format of MCP tool replies on stdio and HTTP: `structured` sends `outputSchema` in `tools/list` and both `structuredContent` and its JSON text copy in `tools/call`; `compact` omits `outputSchema` and `structuredContent` and returns concise plain text in `content[0].text` to cut token use for LLM agents (see [MCP tools](mcp-tools.md#transport)); `chatgpt` offers only the `search` and `fetch` that [ChatGPT connectors](mcp-tools.md#chatgpt-connectors) call. HTTP JSON routes are unchanged. |
| `instructions` | absent (built-in text) | 0–4096 characters sent to MCP clients as `instructions` in the `initialize` result, on stdio and HTTP. Absent sends the [built-in text](mcp-tools.md#transport); a non-empty string replaces it; an empty string `""` sends no `instructions`. Not a secret. |
| `http` | absent | Streamable HTTP MCP, see below. |

A reader gives up preparing a version to serve after 15 minutes.

The default supports eight simultaneous clients even on two-core hosts, where
embedding and storage waits can overlap, and more
[searches](#searches-beyond-eight) where there are more CPU threads. Set
`concurrency` explicitly (1–64) for your workload. Each request uses an
independent prepared reader; shared native caches are not multiplied by
concurrency. Its accounted private row-state cost is **3 bytes per physical
Lance row and 1 KiB per data file per prepared reader**: 20,000 rows in one
file cost 61,024 bytes (0.06 MiB). Documents can span many rows. Each open
namespace has its own queue and reserves memory for `concurrency` request
copies of its template, eight without the setting. With
`embedding.reader_live = true` a request can keep its copy while waiting
for a provider and let another request use its execution slot. This doubles
the allowance for copies. At eight and 20,000 rows, that is 0.52 MiB
(0.99 MiB with live embeddings) per namespace, plus its 32 MiB
base reservation. These are derived preparation allowances, not measured total
RSS or a ceiling on per-request scan and response allocations. See
[memory sizing](tuning.md#reader-search-and-memory) before raising concurrency.
The idle resident memory each prepared reader adds is not yet measured: no
run has committed a results file. Active requests and handover require
additional space.

### Searches beyond eight

Without `concurrency`, a namespace reserves memory for eight requests on every
host, so more CPU threads never keep one from opening. A further search starts
while all of these hold:

- Fewer requests run than the process may use CPU threads, and fewer than 32.
- The served version is warm, and the reader knows of no newer one. Opening a
  version competes with no more than eight requests. A new version is warmed
  in a moment without requests, 30 seconds later at the earliest unless a
  [prewarm](http-api.md#prewarm) is in progress. A namespace that always has a
  request running keeps to eight until there is such a moment.
- It is one search, not a listing, without `queries`, `sub_queries`,
  `contains`, `phrase`, `fields`, `exact` or a reranker. Live embeddings rule
  out all of them.
- The [memory it may hold](tuning.md#reader-search-and-memory) fits.

It can start before an older request that needs one of the eight. Filters,
exact fallbacks and long unindexed tails are still scanned by at most eight
requests at once. While only eight can run, the others admitted wait for them
up to their deadline. Set `concurrency` to let every kind of request use the
same number, with memory reserved for each.

These searches can keep every CPU thread busy, which slows down a writer or
another service on the same host. Set `concurrency = 8` there to leave CPU time
for it.

### `[reader.http]`

| Key | Default | Meaning |
| --- | --- | --- |
| `listen` | required | IP socket address (`IP:port`). The listener speaks plain HTTP; see [HTTP boundary](http-users.md#http-boundary). |
| `public_url` | required | 1–2048 characters: the `https://…/mcp` URL clients use (the path must be `/mcp`; plain HTTP only on loopback); the `Host` header must match its authority on every route except `/readyz`. |
| `public_read` | `false` | Allow anonymous `POST /v1/namespaces/{namespace}/query` only for the configured namespace. Both policy and data must describe an open API-only publication (`write_api.open = true`). Public queries share one `user_requests_per_minute` allowance. |
| `operator_credential` | absent | `{ env = "VAR" }` for `POST /admin/refresh`; separate from OIDC access tokens and API keys. Absent, the route is not served (404); readers still pick up new versions with their version check. |
| `user_requests_per_minute` | `120` | At least 1, per [canonical user](architecture.md#terms); linked subjects share it. Each API key is counted as one user, with one allowance for `/mcp` and the `/v1/` routes of every namespace; cancellations do not spend it. |
| `group_requests_per_minute` | `120` | At least 1, per published group membership. |
| `metrics_listen` | absent | IP socket address (`IP:port`) of an extra listener that serves `GET /metrics` in the Prometheus text format; absent, there is none. It has no authentication: bind it to a loopback or private address. See [Metrics](operations.md#metrics). |

With `public_read = true`, the reader can start without OIDC or API keys.
It refuses namespace listing and requests for other namespaces. Requests
with an `Authorization` header, diagnostics, and all other protected routes
still use their usual authentication. Both `cached` and `strong` check the
live head before and after the search. A closed or replaced publication
returns 503. During a publication change, cached queries can return 503
until the reader catches up.

## `[writer]`

| Key | Default | Meaning |
| --- | --- | --- |
| `purge_window` | `1d` | Maximum age of a previous version the reader may still [serve during a refresh](operations.md#reader-refresh), measured from publication. A current version has no age limit. Maintenance can delete a version only once it reaches this age and at least an hour has passed since its replacement. See [what a delete leaves](operations.md#what-a-delete-leaves-and-until-when). Must exceed 1 hour. Use the same value in every `writer serve` of a deployment, since each maintains all namespaces written through the API. |
| `document_max_bytes` | `8MiB` | Larger documents are quarantined, of every source, and those whose records take more than 1.5 GiB of one column: each holds the readers and containers of the document, its metadata and revisions, and counts 512 bytes besides. A delete is never quarantined for its size. Must be below 256 MiB and `commit.group_max_bytes`: a document never spans connector batches or [envelopes](architecture.md#terms). |
| `threads` | absent | At least 1. Bounds the CPU threads of each writer process: its async runtime, [Lance](architecture.md#terms)'s compute runtime, the parallel-iterator pool used by vector index builds, and the full-text build (`threads / 2` workers, at least 1, each holding up to 2 GiB while building). Absent uses every CPU. `fyrr writer sync` and `serve` run up to `--jobs` provider workers, each with the same bound. On a small host start with half its cores, for example `threads = 2` on 4 CPUs and 8 GiB. |
| `worker_memory_max_bytes` | `2GiB` | Committed-memory ceiling (`RLIMIT_DATA`) of one [provider](architecture.md#terms) worker and, separately, of the Python host that worker starts: each process may commit this much, so a worker with its host may use up to twice it. |
| `credentials` | `{}` | Maps a provider's environment reference to a stored credential name (`fyrr writer credential`). |

### `[writer.commit]`

| Key | Default | Meaning |
| --- | --- | --- |
| `group_max_bytes` | `4GiB` | Bytes per publication group, which also collects at most 1,000,000 rows and 1,000 envelopes, but for [what is published whole](limits.md); a page of content holds no more than a group. Below 256 MiB it also bounds a connector batch, a part of a permission read and the body of a write request. A listing or members envelope is measured as the batch that it came from, and one a little under a small bound can be stored over it and is then refused. Must hold the envelope that ends a permission read with the largest cursors (about 193 KiB; the error names the exact bytes). Below 256 MiB it must also leave room in a batch for the readers of each fixed `local-files` source, which every row of it holds: their bytes, 4 more for each reader, and 5 KiB for the rest of a quarantine marker. |
| `coalescing_timer` | `1m` | `writer serve` closes a group after this long. |

While 1,000 content envelopes of a source, or 16 GiB of its content, wait for a
publication, a content sync of that source is refused (`content_backpressure`), except
`--full`; its permissions and members, and the other sources, still publish. A sync that
started below these bounds finishes.

A pending [envelope](architecture.md#terms) older than 3 days is rejected, which forces a
re-scan; a listing of which a part is applied is finished, unless one of its parts is
gone or of another read, which rejects the rest. The lease of a namespace and
of a source's cursor expires one minute after its last renewal.

### `[writer.maintenance]`, `[writer.serve]`

Each namespace publishes changes in sequence. While `writer serve` reads
Keycloak, its own document queue can publish using the same namespace
lease. When the read finishes, the directory goes next, after any group
already in progress. Other processes, writes that need a schema change,
and maintenance still wait for the lease.
Across namespaces, the write API can publish in two other namespaces alongside
the configured namespace. Up to two namespaces can run maintenance at once.
With one runtime worker, each limit falls to one. The oldest eligible writes
start first, but different namespaces can finish in either order. Concurrent
work can increase peak memory and storage traffic.

| Key | Default | Meaning |
| --- | --- | --- |
| `maintenance.step_max_duration` | `5m` | Time budget of one lease-held maintenance step. The work of a step is sized to half of it at the slowest rate measured on 2 writer threads; the other half covers opening segments and publishing. A step of a vector index publishes a valid version and is one of three kinds. **Train**: when the vectors of the index ask for twice the partitions of the newest model, or for the most whose training fits, a step trains a model of that many partitions on a sample of the whole table and encodes the smallest segment with it. Training fits up to 4,096 partitions of 128 dimensions and about 1,720 of 1,024 by default; when the vectors ask for more than that, the step trains as many as fit, and near that limit a model grows only for a quarter more partitions or more. **Encode**: while a segment has an older model, a step encodes the oldest such segments again against the newest one: about 215,000 rows against 4,096 partitions of 128 dimensions by default, and fewer as partitions or dimensions grow. Of a larger segment it encodes the first fragments that fit, and the segment keeps serving the others until a later step reaches them. **Copy**: once every segment has the newest model, a step copies neighboring segments into one, of at most 11,250,000 rows of 128 dimensions by default, and, for an index larger than an encode step, of at most twice the rows outside the largest segment, so that a large segment is copied again only when the others together reach half its size. Encode and copy steps count vectors, not rows: a row of a multi-vector attribute counts as many as the data files of its fragment have room for, and a copy step joins neighboring segments by their vectors. A compaction step rewrites fragments and adds their rows again to every index, so it takes at most half the rows one step encodes against the largest models of all vector indexes at once: 107,000 for one column of 128 dimensions by default, and fewer where the data files have many bytes, for the other indexes, or room for many vectors of a multi-vector attribute. It takes the fragments with deletions first, at most 64 a step and the first of them always, whatever its size; then it joins runs of neighboring fragments, at most 128 a step. After a compaction step that ran out of time, the run goes on with one fragment with deletions or two neighbors a step. If two neighbors do not fit the time either, the run joins no more and goes on to the merges and the cleanup; a fragment with deletions that does not fit it fails the run. Lance joins neighbors only if the same segments of every index answer for them, so the fragments of single publications join after a merge of their segments: in the run after it, or in the same one if the merge came first, as that of a crowded index does. If every row of the one segment a model was trained into is deleted before another step encodes against it, Lance drops that segment and the model with it; later writes follow the older model until a step trains it again. An index whose step runs out of time, or a crowded index (above 64 segments) that no step can merge, is skipped by that writer process for the rest of the run and until the next content publication, the first with a `telemetry index_merge=skipped` line on stderr; the other indexes and the later steps of the run still go ahead. A full-text index whose files fit a step, 300 MB by default, merges in one; a larger one merges neighboring segments into one of at most that, one a step, and rewrites the segments that hold documents of fragments that are gone, one a step, if reading one fits the whole step ([full-text partitions](tuning.md#full-text-partitions)). The other indexes merge all their segments in one step, and several of them together in one step while their rows times their number take at most 1 s at the slowest rate measured, 3,000,000 rows of one index in 28.1 s: at most 10,676 rows for ten indexes. |
| `serve.committer` | `true` | Run the [committer](architecture.md#terms) role in `writer serve`; off keeps polling and leaves publication to batch `commit` jobs. |
| `serve.maintenance` | `true` | Run [`writer maintain`](cli.md) from `writer serve` when the served version has work for it, of the configured namespace, of those written through it and, with the write API on, of [those nobody writes to](operations.md#namespaces-nobody-writes-to); off leaves maintenance to you. Needs `serve.committer`. |
| `serve.metrics_listen` | absent | IP socket address (`IP:port`) of an extra listener that serves `GET /metrics` in the Prometheus text format; absent, there is none. It has no authentication: bind it to a loopback or private address. See [Metrics](operations.md#metrics). |
| `serve.admin` | absent | Writer administration listener: `listen`, `operator_token = { env = "VAR" }`, `tls_terminated` (required for a non-loopback listener). Needs `identity.encryption_key`. |
