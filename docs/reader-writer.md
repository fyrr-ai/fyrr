# Reader and writer settings

> **In short**
>
> - This page lists the `[reader…]` and `[writer…]` settings of `fyrr.toml`. The defaults
>   suit most deployments, so change a setting only for one of the goals below.
> - Only four keys are required: `listen` and `public_url` in `[reader.http]`, and
>   `listen` and `operator_token` in `[writer.serve.admin]`. You need them only when you use
>   those tables.
> - Search depth and reader memory are on
>   [Search performance and memory](performance.md).

For example, an HTTP reader and a small writer host:

```toml
[reader.http]
listen = "127.0.0.1:8080"
public_url = "https://fyrr.example.com/mcp"

[writer]
threads = 2
```

## Find the setting for your goal

| Goal | Setting |
| --- | --- |
| Run more searches at once | [`reader.concurrency`](#concurrency-and-memory) |
| Leave CPU time for other services on the host | [`writer.threads`](#writer), and on more than 8 CPUs [`reader.concurrency = 8`](#searches-beyond-eight) |
| Use less memory in the reader | Lower `reader.concurrency`, and [`reader.memory_max_bytes`](performance.md#reader-search-and-memory) |
| Use less memory in the writer | [`writer.threads`](#writer), `writer.worker_memory_max_bytes`, and fewer [`--jobs`](cli.md#serve) |
| Use less disk in the reader | [`reader.mirror_max_bytes`](#the-local-mirror) |
| See changes sooner | Shorter [`reader.version_check_interval`](#fresh-results), [`writer.commit.coalescing_timer`](#writercommit) and source [intervals](configuration.md#sources) |
| Index larger documents | [`writer.document_max_bytes`](#document-size) |
| Make an idle writer cheaper | Longer `writer.commit.coalescing_timer`: each tick [reads storage](storage-costs.md), also when nothing changed |
| Make writes wait less for maintenance | Shorter [`writer.maintenance.step_max_duration`](#what-a-maintenance-step-does) |
| Send shorter answers to an agent | [`reader.mcp_format`](#mcp-replies) and [`reader.max_response_bytes`](#response-size) |

[Secrets](configuration.md#secrets) explains how to write durations, byte sizes and
secrets.

## `[reader]`

| Key | Default | Meaning |
| --- | --- | --- |
| `concurrency` | absent (one per CPU thread, at least 8 and at most 32; 8 with `embedding.reader_live`) | 1–64 requests that search at once in each namespace. See [concurrency and memory](#concurrency-and-memory). |
| `filter_count_max_rows` | `1000000` | 1–10,000,000 authorized rows that one `list_filters` or [`aggregate`](http-search.md#aggregate) call may inspect. A call that needs more fails with `scan_limit_exceeded`. |
| `mirror_path` | absent (`$XDG_CACHE_HOME/fyrr/<namespace>`, else `~/.cache/fyrr/<namespace>`) | Private directory for the local copies of published files. See [the local mirror](#the-local-mirror). |
| `mirror_max_bytes` | `8589934592` | Disk limit of the mirror in bytes (8 GiB). Write an integer without a unit. |
| `version_check_interval` | `30s` | How often the reader looks for a new publication and for changed access. A value above 30 s only delays the start of an HTTP reader that waits for the first publication. A reader that already serves never waits longer than that. See [fresh results](#fresh-results). |
| `max_response_bytes` | absent | 4096–16777216: the most bytes that one search result may have. Absent, there is no such limit. See [response size](#response-size). |
| `mcp_format` | `structured` | Format of MCP tool replies: `structured`, `compact` or `chatgpt`. See [MCP replies](#mcp-replies). |
| `instructions` | absent (built-in text) | 0–4096 characters that the reader sends to MCP clients as `instructions`. See [MCP replies](#mcp-replies). |
| `http` | absent | Serves MCP over Streamable HTTP. See [`[reader.http]`](#readerhttp). |

The memory limit of the reader, `reader.memory_max_bytes`, is one of the keys in
[Reader search and memory](performance.md#reader-search-and-memory).

### Concurrency and memory

The default serves eight clients at once, even on a host with two cores, because requests
also wait for embeddings and storage. With more CPU threads it runs
[more searches](#searches-beyond-eight).

**When all slots are taken**, more requests wait:

1. Up to `concurrency` more requests wait for a slot until their deadline.
2. Over HTTP, 48 to 64 further requests wait up to 800 ms for a place in that queue. Then
   they get `busy`, or `deadline_exceeded` if `deadline_ms` ends first.
3. Every other request gets `busy` at once. Over stdio, that is each one that does not fit
   into the first queue.

**Memory grows with `concurrency`.** Each open namespace has its own queue and reserves
memory for `concurrency` requests, or for eight without the setting. Read
[memory sizing](performance.md#size-the-memory-of-a-reader) before you raise it.

The memory for one request grows with the rows and the data files of the namespace, and
`embedding.reader_live = true` almost doubles the total.
[Row state of prepared readers](performance.md#row-state-of-prepared-readers) has the formula
and examples.

### Searches beyond eight

Without `concurrency`, a namespace reserves memory for eight requests on every host. A
further search starts while all of these hold:

- **A CPU thread is free.** Fewer requests run than the process may use CPU threads, and
  fewer than 32.
- **The served version is warm**, and the reader knows of no newer one. The reader warms a
  new version in a moment without requests, 30 seconds later at the earliest unless a
  [prewarm](http-api.md#prewarm) is in progress. A namespace that always has a request
  running stays at eight until such a moment comes.
- **It is one plain search.** It is not a listing and has no `queries`, `sub_queries`,
  `contains`, `phrase`, `fields`, `exact` or reranker. `embedding.reader_live` is off.
- **Its memory fits** into the [reader's budget](performance.md#size-the-memory-of-a-reader).

Such a search can start before an older request that needs one of the eight slots. At most
eight requests at once scan rows for filters, exact fallbacks and long unindexed tails. All
other admitted requests wait up to their deadline.

- **To let every kind of request use the same number**, set `concurrency`. The reader then
  reserves memory for each.
- **To leave CPU time** for a writer or another service on the same host, set
  `concurrency = 8`. Otherwise these searches can keep every CPU thread busy.

### The local mirror

The mirror keeps copies of published files, so that a warm search does not read storage.

- **Location:** the reader creates the directory on first use. A relative `mirror_path`
  starts at the working directory. The default does not depend on it.
- **Access:** the directory must belong to the user of the process, have mode 0700 and not
  be a symlink. Its files have mode 0600.
- **No home directory?** Without `mirror_path` and without an absolute `XDG_CACHE_HOME` or
  `HOME`, the reader does not start (`storage_configuration_invalid`). Set `mirror_path`.
- **Size:** a file that is read in pages counts with its full length from the first page on,
  plus about 1/256 for a page map. A file that does not fit is read from storage each time.
- **Free space:** the mirror leaves a sixteenth of its disk free, at least 1 MiB and at
  most 16 MiB. On a fuller disk, the reader removes old files and reads from storage what
  does not fit, as at the limit. It goes on answering [when the disk is
  full](operations.md#when-the-disk-of-the-mirror-is-full).

### Fresh results

At each version check the reader finds new publications and changed access. A published
revocation or change of membership takes effect with the next check, at the latest two
intervals after it was published.

- **Check at once:** send `SIGHUP`, call `POST /admin/refresh`, or send an HTTP JSON request
  with [`consistency: "strong"`](http-search.md#consistency).
- **After a pause:** a reader that did not run for a second or more, for example on a
  suspended host, starts a check that is due at once. Requests wait up to 2 s for that check,
  and at most half of their deadline. Then the reader answers from the version it holds. It
  adds `stale_version` when a newer one is published.
- **Namespaces opened by [request path](http-api.md#routes):** their checks stop after one
  interval without a request. The next request waits for a check and is answered from it.
- **Preparing a new version** may take up to 15 minutes. After that the reader gives up.

### Response size

`max_response_bytes` counts the bytes as they are sent: the whole MCP tool result, or the JSON
body of an HTTP route. In `structured` mode that includes both the JSON and its text copy.

When a result is larger, the reader shortens it in this order:

1. It drops the lowest-ranked hits, but leaves four for each query.
2. It removes the excerpt or content of the lowest-ranked hits.
3. It drops more hits. If none would be left, the request fails with `busy`.

`truncated` and `omitted_bytes` report what was removed. In `chatgpt` mode the limit also
applies to `fetch`, whose text is cut to fit.

### MCP replies

These settings apply over stdio and HTTP. The HTTP JSON routes do not change.

| `mcp_format` | What the client gets |
| --- | --- |
| `structured` | `outputSchema` in `tools/list`. Each `tools/call` returns `structuredContent` and the same JSON as text. |
| `compact` | Short plain text in `content[0].text`, without `outputSchema` and `structuredContent`. It [saves tokens](mcp-tools.md#transport) for LLM agents. |
| `chatgpt` | Only the `search` and `fetch` tools that [ChatGPT connectors](mcp-tools.md#chatgpt-connectors) call. |

`instructions` appears in the `initialize` result and, with MCP `2026-07-28`, in the
`server/discover` result (needs v0.3.0). If the key is absent, the reader sends the
[built-in text](mcp-tools.md#transport). Your own text replaces it, and an empty string `""`
sends none. Clients see the text, so do not put a secret into it.

### `[reader.http]`

| Key | Default | Meaning |
| --- | --- | --- |
| `listen` | required | Socket address (`IP:port`). The listener speaks plain HTTP: put a TLS proxy before it, see [HTTP boundary](http-users.md#http-boundary). |
| `public_url` | required | 1–2048 bytes: the `https://…/mcp` URL that clients use. See [the public URL](#the-public-url). |
| `connect_page` | `false` | Serve a public [setup page](connect.md#the-team-setup-page) at `GET /` with the MCP address and client instructions (needs v0.3.0). |
| `oauth_client_id` | absent | Public OAuth client ID for company login, 1–2048 bytes. Anyone can read it on the setup page and, as `fyrr_oauth_client_id`, in `/.well-known/oauth-protected-resource/mcp`. Never put a secret here (needs v0.3.0). |
| `public_read` | `false` | Lets anybody query the configured namespace without signing in. See [public queries](#public-queries). |
| `operator_credential` | absent | `{ env = "VAR" }`: the credential for `POST /admin/refresh`. Absent, the route answers 404, and the reader still finds new versions with its version check. |
| `user_requests_per_minute` | `120` | At least 1 request a minute for each user. See [request limits](#request-limits). |
| `group_requests_per_minute` | absent | Optional shared allowance for each published group, at least 1 request a minute (needs v0.3.0 for the new default). |
| `audit_log` | absent | Append [HTTP audit records](configuration.md#http-audit-log) to a file or `"stdout"` (needs v0.3.0). |
| `audit_queries` | `false` | Include search text in that stream only (needs v0.3.0). |
| `metrics_listen` | absent | Socket address (`IP:port`) of an extra listener for `GET /metrics`, see [metrics](operations.md#metrics). **It has no authentication:** bind it to a loopback or private address. |

`operator_credential` is separate from OIDC access tokens and API keys.

#### The public URL

- The path must be `/mcp`, without a query, fragment or credentials.
- Plain `http://` is allowed only for a loopback address.
- The `Host` header of each request must match the host and port of this URL. Only `/readyz`
  accepts any `Host`.

#### Public queries

**With `public_read = true`, everybody who reaches the reader can search the configured
namespace.** It opens one route, `POST /v1/namespaces/{namespace}/query`. The published policy
and data must both belong to an open namespace that only the write API fills
(`write_api.open = true`).

- The reader can start without OIDC or API keys.
- All public queries share one `user_requests_per_minute` allowance.
- The reader refuses to list namespaces and refuses requests for other namespaces.
- Requests with an `Authorization` header, diagnostics and all other protected routes still
  need the usual authentication.
- `cached` and `strong` queries both check the serving head in storage before and after the
  search. If the namespace was closed or replaced, the answer is 503. During a new
  publication, `cached` queries can answer 503 until the reader has caught up.

#### Request limits

- **A user** is a [canonical user](architecture.md#terms). All accounts linked to one person
  share one allowance.
- **An API key** counts as one user. It has one allowance for `/mcp` and the `/v1/` routes of
  every namespace.
- **A group** shares an allowance only if you set `group_requests_per_minute`
  (needs v0.3.0). Each request by a member counts against every published group
  they belong to. This includes groups from sources, such as a whole Slack
  workspace or Google Drive domain. A higher group default would still make
  everyone in the company share one quota as the company grows. Earlier
  versions default to 120 per group.
- **One reader process** admits up to 1,200 requests per minute across all
  namespaces, including public queries, namespace listings and MCP (needs v0.3.0).
  Raising either configured limit above 1,200 raises this ceiling to the larger
  value so a single user, key or group can still use its allowance.
- Cancellations and operator refreshes have separate limits. Probes and metadata
  requests do not spend a search allowance.

Each counter starts a fixed 60-second window on its first request. The reader
can accept the whole allowance in a burst. Across a reset, up to 2,399 requests
can fall in a single minute at the defaults, one less than twice the ceiling.
Restarting the process clears its counters. A request to a named namespace
spends the reader and caller allowances before opening it, even if a later
group check refuses it.

On `429 rate_limited`, check stderr for `telemetry rate_limited limit=`
(needs v0.3.0). The value is `user`, `key`, `group` or `reader`, or `control`
for a cancellation and `refresh` for an operator refresh. The reader logs
no caller or group name.

## `[writer]`

| Key | Default | Meaning |
| --- | --- | --- |
| `delete_version_retention` | absent | How long to keep a [versioned delete](http-write.md#versioned-deletes-needs-v030) from the write API, for example `7d` (needs v0.3.0). |
| `purge_window` | `1d` | How long old versions stay in use and in storage. Must exceed 1 hour. See [the purge window](#the-purge-window). |
| `document_max_bytes` | `8MiB` | Larger documents are [quarantined](architecture.md#terms). See [document size](#document-size). |
| `threads` | absent | At least 1: the CPU threads of each writer process. Absent, it uses every CPU. See [CPU threads](#cpu-threads). |
| `worker_memory_max_bytes` | `2GiB` | Memory that one [provider](architecture.md#terms) worker may commit on Linux (`RLIMIT_DATA`). On [macOS](security.md#worker-limits-on-apple-silicon-needs-v030) the writer checks resident memory (needs v0.3.0). The Python host that it starts has the same limit of its own, so plan for twice the value. |
| `credentials` | `{}` | Maps the environment reference of a provider to the name of a [stored credential](cli.md#store-a-credential). |

### The purge window

`purge_window` is the greatest age, measured from publication, at which the reader may still
[serve a previous version](operations.md#reader-refresh) while it prepares a new one. The
current version has no age limit.

Maintenance deletes a version only when it has reached this age and was replaced at least an
hour ago. So the window also decides
[how long deleted text stays in storage](operations.md#what-a-delete-leaves-and-until-when)
and how far back [`writer restore`](backup.md#restore) reaches. It does not shorten the time of
[temporary files](operations.md#temporary-files), which can hold deleted text for over 7 days.

Use the same value in every `writer serve` of a deployment, because each one maintains all
namespaces that are written through the API.

### Document size

`document_max_bytes` applies to the documents of every source. It must be below 256 MiB and
below `commit.group_max_bytes`, because a document is never split between batches or
[envelopes](architecture.md#terms).

- **Metadata counts too.** fyrr splits a document into chunks, and every chunk repeats its
  readers and metadata. A document whose chunks need more than 1.5 GiB for one field is also
  quarantined. This happens to long documents with very many readers or much metadata.
- **A delete** is never quarantined for its size.

### CPU threads

`threads` bounds the async runtime, the compute threads of [Lance](architecture.md#terms), the
build of vector indexes and the build of full-text indexes.

- **Memory:** a full-text build runs `threads / 2` workers, at least 1. Each holds up to 2 GiB
  while it builds.
- **Workers:** `writer sync` and `writer serve` run up to `--jobs` provider workers at once.
  Each has the same bound of its own.
- **On a small host**, start with half its cores, for example `threads = 2` on 4 CPUs and
  8 GiB.

### `[writer.commit]`

| Key | Default | Meaning |
| --- | --- | --- |
| `group_max_bytes` | `4GiB` | The most bytes that one publication collects. See [the size of a group](#the-size-of-a-group). |
| `coalescing_timer` | `1m` | How often `writer serve` publishes what waits. |

#### The size of a group

A group also collects at most 1,000,000 rows and 1,000 envelopes. Some work is [published
whole](limits.md#publication-groups) and may exceed these limits. One page of content that
a connector returns holds no more than a group.

**Change `group_max_bytes` only with a reason.** Below 256 MiB it has more effects:

- It also bounds a connector batch, a part of a permissions read and the body of a write
  request.
- It must hold the envelope that ends a permissions read, about 193 KiB. The error names the
  exact number of bytes.
- For each fixed `local-files` source it must leave room for the readers, because every row
  holds them. That takes their bytes, 4 more for each reader, and 5 KiB for the rest of a
  quarantine marker.
- If you lower it, waiting envelopes above the new limit are rejected, and their source is
  read again.

#### When too much waits

- **Too much content:** while 1,000 content envelopes of a source, or 16 GiB of its content,
  wait for a publication, a new content sync of that source fails with
  `content_backpressure`. Run `writer commit`. A sync that is already running finishes, and
  `--full` is allowed. Permissions, members and all other sources go on.
- **Too old:** an [envelope](architecture.md#terms) that has waited for more than 3 days
  is rejected, and its source is read again. A `reconcile` listing that is already applied
  in part is finished. If one of its parts is gone or belongs to another read, the rest is
  rejected.
- **Lost process:** the lease of a namespace, and that of a source's cursor, expires one
  minute after its last renewal. Another process can then take over.

### `[writer.maintenance]`, `[writer.serve]`

| Key | Default | Meaning |
| --- | --- | --- |
| `maintenance.step_max_duration` | `5m` | Time limit of most maintenance steps. A write can wait that long, and longer for [a few kinds of work](operations.md#how-long-a-step-takes). See [what a maintenance step does](#what-a-maintenance-step-does). |
| `serve.committer` | `true` | `writer serve` publishes what the syncs prepared. With `false` you run [`writer commit`](cli.md#commit) yourself. The write API and SCIM need `true`. |
| `serve.maintenance` | `true` | `writer serve` runs [maintenance](cli.md#maintain) when it is due. With `false` you run `writer maintain` yourself. Needs `serve.committer`. |
| `serve.metrics_listen` | absent | Socket address (`IP:port`) for [`GET /metrics`](operations.md#metrics) and [`GET /healthz`](operations.md#check-source-reads-with-an-uptime-checker) (needs v0.3.0). **It has no authentication.** Bind it to a loopback or private address. |
| `serve.notes` | absent | Enable [private notes](configuration.md#private-notes) on the writer with `max_bytes` and `max_notes` (needs v0.3.0). |
| `serve.admin` | absent | The administration listener: `listen`, `operator_token = { env = "VAR" }` and `tls_terminated`. See [the administration listener](#the-administration-listener). |

`serve.maintenance` covers the configured namespace, those written through it and, with the
write API on, [those nobody writes to](operations.md#namespaces-nobody-writes-to).

#### The administration listener

The [write API](http-write.md) and
[SCIM](identity.md#other-directory-providers) use this listener.

- **`listen`** is its socket address, and **`operator_token`** the secret of the operator,
  16 to 8192 bytes. Both are required. SCIM has a secret of its own
  (`identity.directory.credentials`), which must be another one.
- **`tls_terminated = true`** is required when the address is not a loopback address. Set it
  only when a TLS proxy stands before the listener.
- It needs `identity.encryption_key`.

#### What a maintenance step does

A maintenance run is a series of steps. Each step publishes a valid version and can be
followed by [waiting writes](operations.md#maintenance-and-waiting-writes).

- **Shorter `step_max_duration`**, such as `1m`: writes wait less. The same work takes more
  steps and publications, and the indexes keep more and smaller parts.
- **Longer:** larger indexes can be merged further, and writes can wait longer.

fyrr plans the work of a step for half the time. The other half is for opening files and
publishing. A vector index consists of parts called *segments*, and groups its vectors into
*partitions*. With the default of `5m`:

| Step | What it does | Largest amount in one step |
| --- | --- | --- |
| Train | Gives a grown vector index a model with more partitions | 4,096 partitions of 128 dimensions, or about 1,720 of 1,024 |
| Encode | Moves the rows of a vector index to the newest model | About 215,000 rows against 4,096 partitions of 128 dimensions |
| Copy | Joins neighboring parts (segments) of a vector index | 11,250,000 rows of 128 dimensions |
| Compact | Removes deleted rows and joins small data files (fragments) | 107,000 rows with one vector column of 128 dimensions |
| Merge text | Joins segments of a full-text index | 300 MB of index files |
| Merge other indexes | Joins all segments of an index | No limit by size. The step is ended after `step_max_duration` |

More dimensions, partitions, vector columns or bytes in a row lower these amounts. For a
multi-vector attribute, count its vectors and not its rows.

**When a step runs out of time,** raise `step_max_duration`, or `writer.threads` if you have
limited it. Until then:

| What does not fit | What happens |
| --- | --- |
| A merge of an index | This process skips the index for the rest of the run, and until the next content publication. The first time, stderr shows `telemetry index_merge=skipped`. |
| Any two neighbors of an index with more than 64 segments | The index is skipped without that line. Look at `index_segments` in `fyrr writer status`. |
| Two neighboring data files | The run stops joining files and goes on with the indexes and the cleanup. |
| One data file with deleted rows | **The run fails.** |
| One segment of a full-text index with deleted documents | It is not rewritten, and its scores [still count the deleted documents](performance.md#scores-after-updates-and-deletions). |

Two things look odd in the status but are normal. A full-text index that is larger than
one step keeps [several segments](performance.md#merging-of-text-indexes). And after many
small writes, data files can sometimes be joined only in the next run, when their indexes
are merged.

#### What runs at the same time

In one namespace, changes are published one after another. While `writer serve` reads a
directory from Keycloak or a snapshot, it can still publish documents of the configured
namespace. The directory goes next when its read is complete. Other processes, writes that
[change the schema](http-write.md#changing-the-schema), and maintenance wait.

Across namespaces, `writer serve` can

- publish API writes in two other namespaces beside the configured one, and
- maintain two namespaces.

With `writer.threads = 1`, or on a host with one CPU, each of these limits is one. The
oldest waiting writes start first, but namespaces can finish in any order. Parallel work
raises peak memory and storage traffic.
