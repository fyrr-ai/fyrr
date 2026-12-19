# Storage request costs

> - An object store bills every request. This page counts the requests fyrr
>   makes in each state, so a deployment can be priced before it runs.
> - Prices are Amazon S3 Standard list prices; other stores and regions
>   differ. Transfer between S3 and compute in the same region is not billed.
>   Storage (GB-months) and transfer out of the region are not covered.
> - Counts are per namespace and per process. They are measured on the local
>   store of the CI tests unless another backend or an estimate is specified.
>   A month is 30 days.

| Request | Price per 1,000 |
| --- | --- |
| `GET`, `HEAD` | $0.0004 |
| `PUT`, `COPY`, `POST`, `LIST` | $0.005 |
| `DELETE`, multipart upload cancel | free |

## Reader

A reader serves searches from its mirror, a local copy of the files of the
publication it serves (`reader.mirror_path`). A warm search can use this
copy until the next version check.

| State | Requests |
| --- | --- |
| Searching, mirror warm | none (0 measured) |
| Idle or busy, nothing published | one `GET` of the serving head per `reader.version_check_interval` (30 s by default) |
| Start on an empty mirror | at most 32 for a one-document connector namespace (CI bound, head reads not counted): the control artifacts, then each index and data file once |
| Switch to a new publication | at most 30 for a one-document connector change (CI bound, head reads not counted): the new manifest and each file the publication adds or rewrites, plus three more reads of the head |
| First dense query of a subject on a vector index merged by `writer maintain`, empty mirror | the two index files, one `GET` each, however many partitions the index has, when the mirror has free room for them (otherwise pages, as before); the query adds the data-file pages it reads (94 in all for a 6,000-row namespace, CI bound) |
| Restart on a warm mirror | the control artifacts and local verification of cached files (0 index downloads in the CI fixture) |
| HTTP reader that declares API keys | one more `GET`, of `api-keys.json` in the storage root, at start, per `reader.version_check_interval`, on `SIGHUP`, and on a coalesced wakeup when the held copy goes stale (e.g. after a host freeze); none per default request while it is readable (CI bound) |
| HTTP JSON request with `consistency: "strong"` | one `GET` of the serving head when it has not moved (CI bound), plus one coalesced `GET` of `api-keys.json` for an admitted API-key caller; the requests of a switch when the head has moved |
| HTTP readiness probe | none: `/readyz` answers from the head the version check holds (0 per probe, CI bound); one `GET` of the identity artifact when the reader opens and when a version check finds it changed, which requests then use |

Within a publication, index files up to 4 KiB with the same size and digest
share one verified local copy. In the one-document fixture this saves at least five
downloads on a cold open. A warm mirror still checks the copy locally.

A data file of up to 2 MiB is downloaded whole on its first read when it
fits the mirror, so it is read once. A larger file, or one that does not fit,
is read in pages first and copied whole while the mirror warms. Open and
switch counts grow with the files of a publication.

The version check is what a reader costs while it runs: 86,400 `GET` a month
at the default interval, about $0.03 per reader process. A reader with
published API keys makes twice as many checks of storage ($0.07). A longer interval does not cost less, because the
reader checks at least every 30 s:

| `version_check_interval` | `GET` per month | Cost per month |
| --- | --- | --- |
| `1s` | 2,592,000 | $1.04 |
| `10s` | 259,200 | $0.10 |
| `30s` (default) | 86,400 | $0.03 |

### Cold and warm reads on AWS S3

On December 19, 2026, we ran the full development binary at `1c11fac09`
against S3 Standard in `eu-west-1` with SSE-S3. We wrote one batch per
namespace using the 128-dimensional vectors and text from
[`bench-write`](../scripts/bench-write), opened a reader with an empty
1 GiB mirror and fetched the last row with `consistency: "strong"`. A
loopback proxy forwarded the reader's requests to S3 over HTTPS and
counted response bodies, including background warming. Each file below
exceeded the default 2 MiB threshold without changing the reader.

| Rows | File | Object bytes | Range GETs (206) | Range sizes in bytes | Total bytes including one full GET |
| ---: | --- | ---: | ---: | --- | ---: |
| 12,000 | Lance data | 4,759,341 | 4 | 2 × 4,096, 8,192, 69,421 | 4,845,146 |
| 50,000 | Lance data | 19,829,530 | 7 | 4,096, 4 × 8,192, 66,330, 196,608 | 20,129,332 |
| 50,000 | Inverted index | 2,287,232 | 1 | 67,200 | 2,354,432 |

From startup through `warm_ready`, the reader downloaded each of these
files in full once in addition to the ranges. The ranges added 1.5–2.9%
of the object size. Warming overlapped the first fetch, so the table
cannot attribute all of that traffic to the query. In each namespace,
ten more strong fetches returned the same row with zero further data or
index GETs. They still made 20 conditional GETs (304, zero body bytes)
for the head and API keys. These are counts from one run per size.

A mirror smaller than the publication (`reader.mirror_max_bytes`) cannot keep
every file, and searches that reach a file it does not hold read it from
storage. Size the mirror to the namespace when searches are frequent.

## Namespace listings

The [listing API](http-api.md#namespace-pages) counts one logical listing
in reader metrics. Each S3 page costs one LIST. With `page_size=1000`,
each HTTP request reads one such page, including empty pages. Retries can
add requests. A disjoint grant and query prefix needs no LIST. These counts
exclude key checks and background version checks.

On RustFS, the Python client exported exactly the following names. Each
fixture used either one initial (`a`) or names spread evenly across 26
initials. A missing prefix in a populated bucket returned no names.

| Matches | HTTP requests | S3 LIST requests |
| ---: | ---: | ---: |
| 0 | 1 | 1 |
| 10,000 | 10 | 10 |
| 10,001 | 11 | 11 |

On local storage the same runs took 11 requests each. A page inspects at
most 1,000 directory entries plus one lookahead, including entries outside
the prefix. Use the SDK page iterator to bound client memory. The sorted
name iterator buffers all matching names.

The previous client split oversized listings by initial. With 10,000
names under `a` and one under `b`, that took 37 HTTP requests and 407 LISTs
before S3 prefix filtering, or 56 LISTs with filtering. With 10,001 names
under `a`, the split still failed. Cursors handle both distributions.

On AWS S3 in `eu-west-1`, both 10,001-name exports took 11 HTTP
requests and 11 LISTs. A counting proxy verified ten pages of 1,000
prefixes followed by one page of one. In separate direct runs without
the proxy, the Python client took 0.88 s for the single initial and
0.91 s for the two initials. These are individual runs, not percentiles.
The fixture used one published namespace and one placeholder object
under each other name. Setup and cleanup are outside the counts.

## Probes and monitoring

Use `GET /readyz` for reader readiness. Neither it nor a scrape of the
reader's or writer's `/metrics` adds a storage request. Periodic version
checks still run. A separate `fyrr reader check` process opens storage.

`GET /admin/status` runs the writer's diagnostic report. It reads the live
head and lists envelopes on every call, even on an idle namespace. It can
also read envelope bodies, cursors, data and up to 64 older manifests for
purge warnings. A running writer can reuse the current manifest when the
head still names it. Keep this report out of frequent health checks.

## Writer service

`fyrr writer serve` runs three things that read storage while nothing
changes. **An idle writer makes no writes:** no lease, no head, no cursor.
The CI test checks this over a window with the service running.

**The committer** wakes every `writer.commit.coalescing_timer` (60 s by
default). An idle tick reads and lists; it takes no lease and publishes
nothing:

| Request, per idle tick | Count |
| --- | --- |
| `GET` head | 2 (the committer's, and the watch task's when sources are configured) |
| `GET` policy | 0 (once per policy generation) |
| `GET` identity, and the inputs it names | 0 (once per identity generation) |
| `GET` publication manifest | 0 (once per publication) |
| `HEAD` of the manifest of the version after the served one | 1 |
| `LIST` envelopes | 1 |
| `PUT` | 0 |

That is 3 `GET` or `HEAD` and 1 `LIST` per tick with sources (2 and 1
without; measured on local storage over 20 idle ticks: 40 head `GET`, 20
`HEAD` and 20 `LIST` with sources, 20, 20 and 20 without). The `HEAD` asks whether a commit
was interrupted after it wrote a version the head never published. A
service keeps the dataset it opened for the served version, so a tick under
an unchanged head opens none and lists no versions. A process keeps the policy, identity and manifest it
read, by namespace incarnation and digest, so a tick reads them again only
after a publication changed them. It does not grow with the number of
publications; the envelope `LIST` grows by one per 1,000 envelopes kept
(`writer maintenance` removes applied ones). Both parts scale with the
timer:

| `coalescing_timer` | Ticks per month | Cost per month, with sources |
| --- | --- | --- |
| `10s` | 259,200 | $1.61 |
| `60s` (default) | 43,200 | $0.27 |
| `5m` | 8,640 | $0.05 |

At the default timer the 129,600 `GET` or `HEAD` cost $0.05 and the 43,200
`LIST` $0.22; without sources, 86,400 `GET` or `HEAD` and 43,200 `LIST` cost
$0.25. With `writer.serve.committer = false` only the watch
task remains: one head `GET` per timer, 43,200 a month, $0.017. A service
without sources starts no watch task, so it then reads nothing.

**The head watch** is a task that reads the head once per timer (the second
head read above). A changed head, which carries rejections, wakes every
source. A service without sources does not start it.

**Sync workers** are started per source, and each source sleeps until a
kind of it is due (`sources.intervals`: content 15 min and reconcile 1 day
by default; a source with `permissions = "sync"` also runs the permissions
and members kinds its provider supports, members only when
`intervals.members` is set). A worker also runs at the start of the service
and whenever the head changes. A kind that is not due costs no lease and no
envelope listing.

| Per worker, estimated from the code | Requests |
| --- | --- |
| Each kind not due | 3 `GET` outside the history: the cursor, and the head before and after it; the policy once per worker (measured: 4 kinds, 14 `GET` with the manifest) |
| Each kind due, nothing changed | at least 3 `PUT` (lease take, cursor write, lease release), 1 `LIST`, about 9 `GET`; a members read and a listing (`reconcile`) make no `LIST`, read no retained envelope, and read the content cursor and the content that waits |
| Publication manifests | the served one only, never an older one (measured: at most 4 manifest `GET`s per `writer sync` run at 4 and at 12 publications, CI bound) |
| Envelopes of the source that wait | also 1 `GET` each, once by the content and permissions kinds of a pass; none of another source |
| Each kind with changes | the above, plus the envelopes it writes |

A permissions or members kind that replaces a rejected read takes the lease
until a complete read has ended the replacement. The first read of a kind of
a source, and one whose cursor is lost, also makes 1 `LIST` and 1 `GET` per
retained envelope of that source and kind, twice to replace a cursor, but for
a listing, or a refused permissions read, that the head alone decides.

A due kind costs about $0.0000236 per pass. A due pass writes cursor
objects, so the "no writes" rule holds while no kind is due:

| Kind interval | Passes per month | Cost per month |
| --- | --- | --- |
| `15m` (default content) | 2,880 | $0.07 |
| `5m` | 8,640 | $0.20 |
| `1m` | 43,200 | $1.02 |

A worker reads no older publication: the served manifest names the newest
envelope taken of each source and kind, so its requests do not grow with the
history. A process keeps the manifest it read, within the limits of its
cache, until a publication replaces it. A changed head wakes the worker of
every source that is not backing off; publications that the head watch sees in
one read share a wake. A wake whose kinds are not due costs the rows above,
about 8 `GET` for two kinds (3 per kind, the policy and the manifest),
$0.0000032.

A sync or commit with work writes envelopes, Lance data and index files, a
manifest and the head. A commit that appends a vector segment checks the
format, metric and type of every live segment. The two opens share a single
`GET` when Lance reads the whole immutable `index.idx` up to 64 KiB.
When the writer opens a new segment to count its partitions for publication,
the three reads of that same small file share one separate `GET`. The bytes
are discarded after that open. Larger files and ranges keep their original
reads. The writer reuses the
manifest it just published for the receipt when the manifest fits its cache.

When a vector index exceeds 64 live segments, `writer serve` schedules a
[merge](operations.md#maintenance-and-waiting-writes) if two neighbors fit
one step. The count can temporarily exceed 64 or stay higher if no pair
fits. A merge itself costs requests. Check `index_segments` in
`fyrr writer status` when diagnosing rising write costs.

**Sidecars** (from the code, not measured): each file above 1 MiB that a
publication adds gets one `PUT` of its [sidecar](operations.md#sidecars),
after 2 `GET` (the deletion fence and the head); a retry repeats them. When
the writer did not keep the file's tree, it also reads the file back, one
`GET`. A sidecar above 5 MiB that is read back (a file above about 1.25 GiB)
is a multipart upload instead of the `PUT`: one `POST` to start it, one `PUT`
per 5 MiB part, one `POST` to complete it, and an abort (free) when it fails;
a retry starts again. A writer that takes the lease to publish content also
lists `pages/`, 1 `LIST` per 1,000 sidecars, at most every 5 minutes per
process and namespace, and reads the served manifest when it does not hold it
(measured: one more manifest `GET` per `writer maintain`, CI bound); an idle
tick takes no lease and lists nothing. `writer restore` lists the same way
after it publishes, and not when it takes the lease. `writer repair-sidecars`
adds one `GET` per sidecar of the served publication. A copy reads each
sidecar of its source once, one `GET`, and writes it as above. Each history
cleanup of `writer maintain` adds 1 `LIST` of `pages/` and a `DELETE` per
sidecar no kept publication lists, and no `GET`: it takes the files of the
kept publications from the manifests the run reads anyway (CI bound, with an
old sidecar and an orphan in the namespace). A scan of a publication without a
file above 1 MiB lists nothing.

**Document writes of the HTTP API**, and `PATCH` and `DELETE` of a
namespace, read `api-keys.json` in the storage root, with a published key or
without, and never without a request; a bearer that is not shaped like an API
key reads nothing ([API keys](security.md#api-keys)). A process has at most one
such read in flight and one waiting (CI bound), however many requests it holds:
those that arrive during a read share the next one. Requests that reach that
read one after the other cost one `GET` each, $0.0004 per 1,000 requests.

When a caller already has several changes that can be published together,
send them in [one request](http-api.md#write-documents). A batch shares the
lease, publication and index updates. Its changes succeed or fail together.
Avoid adding a wait for more rows when a change must be visible immediately.
See [ready updates](investigations/write-latency.md#ready-updates) for
requests per changed row with serial and concurrent senders.

For retries of older revisions, use [conditions](http-api.md#write-documents)
to skip changes that no longer apply. When every change in a group is skipped
and the served namespace needs no other updates, the writer saves two `PUT`s
(the manifest and the head that would point to it). It still takes and
releases the lease and checks the stored rows. Readers keep the same publication.

## New versions

Every publication costs requests twice: once when the writer writes it, and
once in every reader that switches to it.

| Side | Requests per publication |
| --- | --- |
| Writer | the envelopes the syncs wrote, the Lance data and index files of the change, the manifest and the head: growing with the changed documents, and one validation `GET` per small vector segment on append; one `PUT` and two `GET`s per new file above 1 MiB, for its sidecar |
| Each reader | the new head, manifest and policy, then each file the publication adds or rewrites, once (at most 30 non-head requests for a one-document connector change, the CI bound, plus reads of the head) |

Changes that rewrite more index files cost more. The estimates below assume
100 requests per publication on each side; that is an assumption, not a
bound.

| Publications | Per month | Writer (assumed) | Each reader (assumed) |
| --- | --- | --- | --- |
| one a day | 30 | $0.02 | under $0.01 |
| every 15 min | 2,880 | $1.44 | $0.12 |
| every minute | 43,200 | $21.60 | $1.73 |

The writer figures price all 100 requests as `PUT`, the reader figures as
`GET`. Nothing is published when nothing changed: a sync that finds no
changes writes no envelope, and an idle commit publishes nothing.

## Estimating a deployment

A month of a deployment adds up from four parts:

1. **Readers:** `R` × $0.03 for the version check at 30 s.
2. **Writer service:** about $0.27 for the idle committer at 60 s with
   sources, $0.25 without.
3. **New versions:** the table above, for the writer and for each reader.
4. **Sync workers:** the due passes of each kind of each source, plus the
   wake of every source by each publication. Neither grows with the history.
   The examples assume that maintenance removes applied envelopes.

Examples for a month; all sources have `permissions = "fixed"`, so two kinds
each, content every 15 min and reconcile daily. The sync figures are
estimates:

| Deployment | Readers | Writer idle | New versions | Sync workers | Per month |
| --- | --- | --- | --- | --- | --- |
| Quiet: 1 reader, 1 source, one change a day | $0.03 | $0.27 | $0.02 | about $0.07 | about $0.39 |
| Team: 2 readers, 3 sources, changes every 15 min | $0.07 | $0.27 | $1.67 | about $0.23 | about $2.24 |

In the team example most of the cost is the new versions, at the assumed
100 requests per publication. Of the sync workers, the 8,640 due content
passes cost $0.20 and the 8,640 wakes by the 2,880 publications about $0.03,
counting one wake of every source for each publication. At the same rate of
changes a later month costs the same as the first: no part grows with the
number of publications kept.

Other costs to add when they apply:

- **Each process pays its own:** a second `writer serve` on the same
  namespace pays its idle costs again (`writer.serve.committer = false`
  turns its committer off); `writer sync` and `writer commit` run from a
  scheduler pay a worker's requests at every run.
- **Directory pulls:** Keycloak and snapshot directories are pulled every
  `identity.directory.sync_interval` (15 min). A pull holds the namespace
  lease, so it writes at least the lease twice (about 5,800 `PUT` a month,
  $0.03, an estimate), plus the provider's own requests.
- **Maintenance:** `writer maintenance` lists and reads the envelopes and
  dataset files it cleans up, and keeps the envelope listings short.
- **Idle namespaces** are checked by `writer serve` with the write API at
  startup and once an hour. Each check of another namespace reads its head
  (about 730 `GET` a month) and any uncached manifest or required policy.
  See [discovery costs](operations.md#namespaces-nobody-writes-to) for local
  directory batches and S3 pagination. Once per `writer.purge_window` minus
  an hour (or three days, if shorter) a maintenance run of each publishes.
- **Lambda and other environments without a disk that outlives them:** each
  execution environment fills its own mirror, so every cold start reads the
  publication's files once; a frozen environment makes no version check.

The request counts of a running reader and an idle writer service are
checked in CI (`crates/fyrr/tests/dense_path/storage_budget/`): a change
that adds requests, or an idle write, fails there before it reaches a
deployment.
