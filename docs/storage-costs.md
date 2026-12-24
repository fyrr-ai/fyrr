# Storage request costs

> **In short**
>
> - An object store bills every request. This page says how many requests fyrr makes, so
>   that you can price a deployment before you run it.
> - A quiet deployment costs less than one dollar a month in requests, a busy team a few
>   dollars. [Two examples](#two-examples) show the parts.
> - Publishing new versions costs the most. [Lower the cost](#lower-the-cost) names the
>   settings that matter.
> - Storage itself and transfer out of the region are not covered. Transfer between S3 and
>   compute in the same region is not billed.

| You want to | Go to |
| --- | --- |
| See what a typical deployment costs | [Two examples](#two-examples) |
| Calculate your own | [Estimate your deployment](#estimate-your-deployment) |
| Pay less | [Lower the cost](#lower-the-cost) |
| Look up the requests of a reader | [Reader](#reader) |
| Look up the requests of a writer | [Writer service](#writer-service), [New versions](#new-versions) |
| Know what other actions cost | [Document writes over HTTP](#document-writes-over-http), [Namespace listings](#namespace-listings), [Probes and monitoring](#probes-and-monitoring) |

## Two examples

What one month of requests costs:

| Deployment | Readers | Writer idle | New versions | Sync workers | Per month |
| --- | --- | --- | --- | --- | --- |
| Quiet: 1 reader, 1 source, one change a day | $0.03 | $0.27 | $0.02 | about $0.07 | about $0.39 |
| Team: 2 readers, 3 sources, changes every 15 min | $0.07 | $0.27 | $1.67 | about $0.23 | about $2.24 |

Both examples use the default settings and `permissions = "fixed"`. Each source is read
every 15 min and listed completely once a day. The figures assume 100 requests for each
[new version](#new-versions) on each side, and that maintenance removes old
[envelopes](architecture.md#terms). The sync figures are estimates.

**With `permissions = "sync"`**, a source also reads its permissions, and its members if you
set `intervals.members`. At an interval of 15 min, each of the two adds about $0.07 a month
for each source.

In the team example most of the cost is the new versions. The sync workers cost $0.20 for
8,640 reads of the sources, and about $0.03 because every publication makes each source
[look for work](#sync-workers).

**Old versions do not make the next one dearer.** What can grow is the number of pieces of
the indexes, until [maintenance merges them](#merges-of-the-vector-index).

## Estimate your deployment

Add up four parts for a month. `R` is the number of reader processes:

1. **Readers:** `R` × $0.03 for the version check at 30 s, or `R` × $0.07 with API keys.
2. **Writer service:** about $0.27 for the idle committer at 60 s with sources, $0.25
   without.
3. **New versions:** from the table in [New versions](#new-versions), the column of the
   writer once, and `R` × the column of a reader.
4. **Sync workers:** the due passes of each source, from the table in
   [Sync workers](#sync-workers), and a wake of every source by each publication.

Then add what applies to you:

- **More processes.** Counts are per namespace and per process. A second `writer serve` on
  the same namespace pays the idle cost again. `writer sync` and `writer commit` from cron
  pay a worker's requests at every run.
- **Directory pulls.** A Keycloak or snapshot directory is pulled every
  `identity.directory.sync_interval` (15 min). A pull takes the namespace lease, so it
  writes at least the lease twice (5,760 `PUT` a month, $0.03, an estimate). The
  directory's own requests come on top.
- **Maintenance.** `writer maintain` lists and reads the envelopes and data files that it
  cleans up. In return, it keeps the listings of envelopes short.
- **Namespaces nobody writes to.** With the write API, `writer serve` checks each of them
  at startup and once an hour, which costs 720 `GET` a month for each, or a little more. Each
  also gets regular maintenance, by default about once a day, and every run publishes a
  version. See [discovery costs](operations.md#namespaces-nobody-writes-to).
- **Lambda and other hosts without a lasting disk.** Every cold start reads the files of
  the publication once, because each environment fills its own mirror. A frozen
  environment makes no version check.

### Prices

All amounts use the list prices of Amazon S3 Standard and a month of 30 days. Other stores
and regions differ.

| Request | Price per 1,000 |
| --- | --- |
| `GET`, `HEAD` | $0.0004 |
| `PUT`, `COPY`, `POST`, `LIST` | $0.005 |
| `DELETE`, multipart upload cancel | free |

Counts are measured on local storage, unless the text names another source or calls them an
estimate. **With one document** marks a count from a namespace that holds a single document.
A larger namespace has more files and needs more requests.

## Lower the cost

| What costs | What to do | What you give up |
| --- | --- | --- |
| New versions | Send changes that belong together in [one request](http-write.md) | They succeed or fail together |
| New versions and sync workers | Raise `sources.intervals`, first for `content` | Changes arrive later. With `permissions`, lost access also ends later |
| Idle writer | Raise `writer.commit.coalescing_timer` | What the connectors read is published later, also changed rights. Writes over HTTP and reads of the directory do not wait for this timer |
| A second `writer serve` | Set `writer.serve.committer = false` in it. Not possible with the write API or SCIM | Another process must commit what it syncs |
| Cold starts of readers | Keep `reader.mirror_path` on a disk that survives restarts | Disk space |
| Searches that read storage | Raise `reader.mirror_max_bytes` until the whole publication fits | Disk space |
| Vector index in many pieces | Leave maintenance on, and watch `index_segments` in `fyrr writer status` | A merge costs requests too |

A longer `reader.version_check_interval` than 30 s saves nothing, because a reader checks
at least that often. Do not hold back changes that must be visible at once.
[Ready updates](investigations/write-latency.md#ready-updates) shows the requests for each
changed row, with one sender and with several.

## Reader

A reader answers searches from its [mirror](architecture.md#terms), a copy of the
published files on its own disk. So a search on a warm reader costs nothing, except with
[`public_read`](reader-writer.md#public-queries), which checks the head at every query.

| State | Requests |
| --- | --- |
| Searching with a warm mirror | None (0 measured) |
| Running, nothing new published | One `GET` per `reader.version_check_interval` (30 s by default) |
| Start with an empty mirror | With one document, up to 32 and the version checks. Each index and data file is read once |
| Start with a warm mirror | The small control files. No index is downloaded; cached files are checked locally |
| Switch to a new version | With one document, up to 30 and three reads of the head. Each new file is read once |
| Request with `consistency: "strong"` | One `GET`, or the requests of a switch when there is a new version |
| Probe of `/readyz` | None |

An HTTP reader makes a few requests more:

- **With API keys** it reads `api-keys.json` as often as it checks for a new version, and
  also at start, on `SIGHUP` and after its host was frozen. A `strong` request with an API
  key adds one `GET` of this file, shared by requests that arrive together.
- **Published identities** cost one `GET` when the reader opens, and one when a version
  check finds them changed.

### The version check

The version check is what a reader costs while it runs: 86,400 `GET` a month at the
default interval, about $0.03 per reader process. A reader with published API keys makes
twice as many checks of storage ($0.07).

| `version_check_interval` | `GET` per month | Cost per month |
| --- | --- | --- |
| `1s` | 2,592,000 | $1.04 |
| `10s` | 259,200 | $0.10 |
| `30s` (default) | 86,400 | $0.03 |

### How files reach the mirror

- **Small files are read once.** A data file of up to 2 MiB is downloaded whole on its
  first read when it fits the mirror.
- **Larger files are read in parts first,** and then once more as a whole while the mirror
  warms. A cold read of such a file costs both.
- **Files that do not fit** the mirror are read from storage by every search that needs
  them.
- **Equal index files are shared.** Within a publication, index files up to 4 KiB with the
  same size and digest use one local copy. That saves at least five downloads when a
  one-document namespace opens with an empty mirror.
- **The vector index** costs one `GET` for each of its two files, when `writer maintain`
  has merged it and the mirror has room. Without room it is read in parts. The first
  vector search of each user then adds the parts of the data files that it needs.

The number of requests for a start or a switch grows with the number of files in the
publication.

### Cold and warm reads on AWS S3

The [query benchmark at 10M rows](investigations/query-10m-s3.md) counted requests over
10,000,000 rows on AWS S3:

- **Empty mirror:** a search made from 23.30 (text search) to 370.70 (hybrid search) requests
  on average. That includes the download of the mirror, which ran beside it.
- **Full mirror:** a search made no request itself. The version checks add 0.01 for each
  search.
- **Strong reads:** A warm `strong` search made 2 `GET`s, about $0.80 per million
  searches.

The bytes of a cold read are not measured, and neither are listings and writes on AWS S3.

## New versions

Every publication costs requests twice: once when the writer writes it, and once in each
reader that switches to it. A sync that finds no change publishes nothing. A maintenance run
always publishes a version, by default about once a day.

| Publications | Per month | Writer (assumed) | Each reader (assumed) |
| --- | --- | --- | --- |
| one a day | 30 | $0.02 | $0.001 |
| every 15 min | 2,880 | $1.44 | $0.12 |
| every minute | 43,200 | $21.60 | $1.73 |

The table assumes 100 requests per publication on each side, all `PUT` for the writer and
all `GET` for a reader. This is an assumption, not a limit. The real number depends on the
change:

- **The writer** writes the envelopes of the syncs, the data and index files of the
  change, the manifest and the head. The number grows with the changed documents, and with
  changes that rewrite more index files.
- **A new piece of the vector index** makes the writer check every existing piece. A small
  one, up to 64 KiB, costs one `GET`. Counting the partitions of the new piece costs one
  more.
- **A reader** reads the new head, manifest and policy, and then each new file once.

### Sidecars

A [sidecar](operations.md#sidecars) is a small file with checksums that the writer adds
for each data or index file above 1 MiB. These counts come from the code and are not
measured, except where it says so:

| Action | Requests |
| --- | --- |
| Write the sidecar of a new file | one `PUT` and two `GET`s per new file above 1 MiB, again for each retry |
| The same, when the writer no longer has the file in memory | One more `GET`, to read the file |
| The same, for a file above about 1.25 GiB | A multipart upload instead of the one `PUT`: two `POST`s and one `PUT` for each 5 MiB of the sidecar |
| Look for missing sidecars | One `LIST` per 1,000 sidecars, at most every 5 minutes per process and namespace |
| `writer maintain` | One more `GET` of a manifest (measured). Each cleanup adds one `LIST` and one free `DELETE` for each old sidecar |
| `writer repair-sidecars` | One `GET` for each sidecar of the served version |
| `writer namespace copy` | One `GET` for each sidecar, then the requests to write it |

A writer looks for missing sidecars when it takes the lease to publish content, and
`writer restore` does so after it publishes. An idle writer does not look. A scan of a
publication without a file above 1 MiB lists nothing.

## Writer service

`fyrr writer serve` reads storage also when nothing changes. **An idle writer writes
nothing**, as long as no sync is due.

### The idle committer

The committer wakes every `writer.commit.coalescing_timer` (60 s by default) and looks for
work:

| Request for each idle wake | Count |
| --- | --- |
| `GET` of the head | 2 with sources, 1 without |
| `HEAD` of the next version's manifest, to find an interrupted commit | 1 |
| `LIST` of envelopes | 1, and one more for each 1,000 envelopes kept |
| `GET` of policy, identity and manifest | 0. The writer keeps them in memory, except a manifest that is too large for it |
| `PUT` | 0 |

| `coalescing_timer` | Ticks per month | Cost per month, with sources |
| --- | --- | --- |
| `10s` | 259,200 | $1.61 |
| `60s` (default) | 43,200 | $0.27 |
| `5m` | 8,640 | $0.05 |

At the default timer the 129,600 `GET` or `HEAD` cost $0.05 and the 43,200 `LIST` $0.22;
without sources, 86,400 `GET` or `HEAD` and 43,200 `LIST` cost $0.25.

The second read of the head looks for a new version, so that the sources can look for work
after it. With `writer.serve.committer = false` only this read remains: 43,200 `GET` a month,
$0.017. Without sources it does not run either, and the service reads nothing.

### Sync workers

Each source has up to four kinds of sync: `content` (every 15 min by default), `reconcile`
(a complete listing, once a day), and with `permissions = "sync"` also `permissions` and
`members`. `members` runs only when `intervals.members` is set. A due kind costs about
$0.0000236 per pass. This is an estimate for a pass that finds no change:

| Kind interval | Passes per month | Cost per month |
| --- | --- | --- |
| `15m` (default content) | 2,880 | $0.07 |
| `5m` | 8,640 | $0.20 |
| `1m` | 43,200 | $1.02 |

A worker starts when a kind of its source is due, when the service starts, and when the
head changes. Its requests, estimated from the code:

| Part of a run | Requests |
| --- | --- |
| Each due kind, nothing changed | At least 3 `PUT` (take the lease, write the cursor, release the lease), 1 `LIST` and about 9 `GET`. `members` and `reconcile` make no `LIST` |
| Each due kind, with changes | The same, and the envelopes it writes |
| Each kind that is not due | 3 `GET`, and one `GET` of the policy for the whole worker |
| Batches of this source that wait for a commit | 1 `GET` for each |
| Manifest of the served version | At most 4 `GET` for each `writer sync` run (measured) |

- **A new version wakes every source** that is not waiting after an error. A wake whose
  kinds are not due costs about 8 `GET` for two kinds (3 per kind, the policy and the
  manifest), $0.0000032. Versions published shortly after each other can share a wake.
- **The first read of a source** also makes 1 `LIST` for each kind, and 1 `GET` for each
  envelope kept of that source and kind. The same happens when its cursor is lost, and
  twice when a damaged one is replaced. A `reconcile` run can often skip this.
- **Old versions cost nothing.** A worker reads only the served one.

### Merges of the vector index

Each publication can add a piece, a *segment*, to the vector index. When there are more
than 64, `writer serve` schedules a [merge](operations.md#maintenance-and-retention),
if two neighbors fit into one step. The number can stay above 64 when none do. A merge
costs requests itself. When the cost of writing rises, look at `index_segments` in
`fyrr writer status`.

## Document writes over HTTP

A document write, and `PATCH` or `DELETE` of a namespace, costs its publication and a
check of the caller's [API key](security.md#api-keys):

- **Published keys.** The writer reads `api-keys.json` once at a time. Requests that
  arrive together share a read. Requests sent one after the other with a known key
  cost one `GET` each, $0.0004 per 1,000 requests.
- **Unknown keys (needs v0.3.0).** All unknown keys together can start at most one
  `GET` per second per writer process. That is at most 86,400 `GET` a day, about $0.03.
  Up to 32 requests can wait for the next read, including one started by a known key.
  Further requests with unknown keys get `503 busy` with `Retry-After: 1`.
- **A `Bearer` token that does not look like an API key** is refused without a read.
- **Batches are cheaper.** Changes in [one request](http-write.md) share the
  lease, the publication and the index update.
- **Skipped changes are cheaper.** With [conditions](http-write.md#conditions) you can
  skip changes that no longer apply. When all waiting changes are skipped, the writer
  publishes nothing and saves two `PUT`s. Readers keep the version they have.

## Namespace listings

A [listing of namespaces](http-api.md#namespace-pages) costs one S3 `LIST` for each page.
With `page_size=1000`, N matching names take N / 1,000 pages, rounded up, and at least
one. These counts follow from the page size and are not measured:

| Matches | HTTP requests | S3 LIST requests |
| ---: | ---: | ---: |
| 0 | 1 | 1 |
| 10,000 | 10 | 10 |
| 10,001 | 11 | 11 |

- **Not included:** retries, checks of the API key and version checks.
- **No `LIST` at all** is needed when the caller's grant and the requested prefix cannot
  match the same name.
- **On local storage** a page looks at 1,001 directory entries, also those outside the
  prefix. So a listing can take more pages there.
- **In the clients,** use the page iterator to limit memory. The iterator that sorts the
  names holds all of them.
- **Reader metrics** count one listing, however many pages it reads.

## Probes and monitoring

| Check | Storage requests |
| --- | --- |
| `GET /readyz` on the reader | None. Use it for health checks |
| `GET /metrics` on the reader or the writer | None |
| `fyrr reader check` | Those of a reader's start, because it is a process of its own |
| `GET /admin/status` on the writer | Reads the head and lists the envelopes at every call |

**Keep `/admin/status` out of frequent health checks.** It can also read envelopes,
cursors, data and up to 64 older manifests, even when the namespace is idle.
