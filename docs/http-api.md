# HTTP JSON API

> **In short**
>
> - A reader with `[reader.http]` also serves `search` and `fetch` as plain
>   JSON: `POST /v1/namespaces/{namespace}/query` and
>   `POST /v1/namespaces/{namespace}/fetch`.
> - They take the arguments of the [MCP tools](mcp-tools.md) and return their
>   structured results. Authentication, permissions, deadlines, rate limits
>   and the scheduler are those of `/mcp`.
> - `GET /v1/namespaces/{namespace}` [reports](#namespace-report) a
>   namespace's settings with its attributes, size and index state to an API key with the
>   `admin` or `list` role.
> - `GET /v1/namespaces` [lists](#listing-namespaces) the namespaces the key
>   may act in, to the same roles.
> - [API errors](#errors) carry an HTTP status and `{"error":"<code>"}`.
>   `429` and `503` carry `Retry-After`. The body is empty for a route the
>   reader does not have (`404`), a method its route does not take (`405`) and
>   a `431` of the HTTP parser.

## Routes

[`schemas/openapi.json`](../schemas/openapi.json) describes these routes and the
[write route](#write-documents) as OpenAPI 3.1; it ships in the release as
`fyrr-openapi-<version>.json`. A string bound of a request body is enforced
in UTF-8 bytes: the `x-maxUtf8Bytes` beside each `maxLength`.

The [API reference](api-reference.md) lists every route with the process that
serves it, the role it needs, and its body and answer. This page describes the
reader's `/v1/` routes and the write route.

`GET /metrics` is none of these: only the optional
[metrics listener](operations.md#metrics) serves it, on its own address and
without a credential. The OpenAPI file describes it too.

`{namespace}` names the namespace to read: any namespace under
`<storage root>/namespaces/`, not only `namespace.name`. The reader opens it
on the first request, with the settings it is published with, and keeps it
open for later ones. It keeps at most 8 namespaces open besides the
configured one, and each holds a place until its scheduler has stopped; a
request that finds none waits up to 5 seconds, then answers `503 busy`. When
another namespace needs a place, the one used least recently that is serving no
request is closed, and if every one is serving, the request answers `503 busy`.
All of them keep their files in the mirror of the configured namespace, under
`reader.mirror_path` (`$XDG_CACHE_HOME/fyrr/<namespace.name>`, or
`$HOME/.cache/fyrr/<namespace.name>` when that is unset, if the setting is
absent), so the open namespaces together stay inside `reader.mirror_max_bytes`.
Only files that no open namespace serves from are evicted, oldest first. A
namespace whose files would fit the mirror alone, but find no room, asks the
reader to close the least recently used other one that serves no request, and
warms again once a namespace has ended or 5 seconds have passed: if the files of
the one that was closed are then still in use, it may ask for one more. With no such namespace it is read from storage
without keeping the files, which is slower and as correct. The 8 share the
reader's `reader.memory_max_bytes` with
the configured namespace. If a namespace cannot open with its full budget, the
reader closes the least recently used idle namespace and retries. With no idle
namespace left, the reader serves with the available memory if it can open a
cold generation. Otherwise it answers `503 busy` while the memory is in use.
Each gets an eighth of the 128 MiB
subject cache the configured namespace has, so together they add one more cache
budget of the configured size; a reader with API keys takes the memory of those
caches from `reader.memory_max_bytes` too. One that has served no request for
`reader.version_check_interval` makes no storage request until the next one,
which reads the head first and is answered from that read. Embedding and rerank
spend limits are per process: every namespace charges the same counters.
`/mcp`, `/readyz` and `/admin/refresh` keep serving the configured namespace
alone. `list_filters` has no JSON route.

`query`, `fetch`, `aggregate` and [`prewarm`](#prewarm), like `/mcp`, need the `read` role of an
[API key](identity.md#identityapi_keys). [`recall`](#recall) and
[search diagnostics](#executed-search-path) need `admin` and `read`.
Users signed in through OIDC hold `read` only. Other namespaces than the configured one are for API keys: an OIDC
user reads the configured namespace through the path and answers `503
authorization_unavailable` for any other. An API key opens a namespace where
its role and `namespace_prefix` in the published keys allow it, and reads there
what that namespace's identity binds it to (declare the key in the
configuration of every namespace where it reads). A key without the role, or
limited by `namespace_prefix` to other namespaces, answers `403 forbidden`.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"backup","limit":5}'
```

The body is one JSON object, at most 1 MiB, with the arguments of the tool
and no wrapper. Arguments outside the tool's schema or limits, and bodies
that are not such an object, answer `400 invalid_argument`; nothing is
clamped. So does a body in which an object, at any depth, names a member
twice, such as `{"limit": 1, "limit": 1000}`. A `200` body is the tool's
`structuredContent`, with the same `metadata` as over MCP. A request that
the caller drops before the answer is cancelled like a cancelled MCP call.

A request is checked in this order: `Host` and `Origin`, an early check
of the bearer using in-memory keys before reading the body
([which](http-users.md#http-boundary)), the [limits](#limits), then admission
once the body has arrived: the bearer token, the
role and `namespace_prefix` of an
API key, the caller's rate (counted by the key's or the user's own ID, not per
namespace), the shape of the namespace name, the namespace, the arguments, then the scheduler and the permission checks that every
tool call passes ([how](architecture.md#authorization)). Nothing of the
namespace is read, and none is opened, before the key's role and prefix and
the caller's rate have admitted the caller, so a caller that may not read it
is answered alike whether it exists or not. `deadline_ms` counts from arrival,
as for MCP.

A namespace that does not exist, or has no content yet, is answered as one
whose identity does not bind the caller: `401 unauthorized` to an API key and
`503 authorization_unavailable` to an OIDC user. Finding that out costs one
read of `head.json`; nothing is kept for the name. A key whose prefix allows a
namespace can tell by the time the answer takes whether it exists. A name that is not a namespace name (lowercase letters,
digits and `-`, at most 63 characters, not starting with `-`) answers `404
invalid_argument`.

## Prewarm

`POST /v1/namespaces/{namespace}/prewarm` gets a namespace ready before its first
query. It takes no arguments (no body, or `{}`) and answers `202` with an empty
body at once; the reader then opens the namespace and copies its published files
to the mirror in the background. It needs the `read` role and refuses as
[`query`](#errors) does: a namespace that does not exist and one whose identity does not
bind the caller are both `401 unauthorized`, nothing is opened for a caller that is
refused, and each request counts against the caller's rate.

```sh
curl -X POST https://fyrr.example.com/v1/namespaces/main/prewarm \
  -H "Authorization: Bearer $FYRR_KEY"
```

`202` says that the work has started, not that it will succeed. Queries are answered
meanwhile, as they would be without it, and their `cache` in the
[response metadata](mcp-tools.md#response-metadata) is no longer `cold` once they
read nothing from object storage.

- **Again.** A request for a namespace that a prewarm is getting ready changes
  nothing and is authorized as any other: from the head and the identity the reader
  holds, which makes no object-store request until the head is two
  [`version_check_interval`](reader-writer.md#reader)s old (one minute by default), and
  from a read of the head after that. An identity published meanwhile is read once. A
  published revocation so binds these requests as it binds a query. When
  overlapping prewarm requests share a pending namespace open, the reader
  uses the newer snapshot. If the reads see different incarnations, the reader
  checks again. If it still cannot establish the current version, it returns
  `503 storage_unavailable`.
  While the namespace is open its version checks keep the head young. One for a namespace
  that is warm does nothing, or reads the head if the namespace was idle.
- **Room.** It opens the namespace as a first query does, with a read of the head and the
  identity before that: one of the 8 places, the memory budget
  and the mirror budget of the [routes](#routes), and it closes only a namespace that serves
  no request. When every place is taken it answers `503 busy`. When the memory or the mirror has
  no room, or the open fails, that shows only in the log
  (`telemetry namespace=prewarm_failed`, or `generation_preparation=degraded`):
  the next query opens the namespace again, or reads from storage what the mirror does not
  hold. A prewarmed namespace holds its place no
  longer than any other that is idle, and can be closed before its first query.
- **Idle.** A namespace with a prewarm in progress keeps checking its version and goes on
  until it is warm or its warming fails. The prewarm stops waiting 15 minutes after the
  request, but an open or a warming that has started then goes on to its end, as when a
  client of a query disconnects; after that the namespace makes no request until the next
  one, as any idle namespace.
- **Changes.** A version published meanwhile is warmed instead of the one before. A
  namespace created in place of a deleted one is opened and warmed like any open one; the
  prewarm returns no row, and every later request is authorized by itself.

## Namespace report

`GET /v1/namespaces/{namespace}` answers what the reader holds of the
namespace's published version, with no storage request of its own:

| Field | Meaning |
| --- | --- |
| `namespace`, `publication_id` | The namespace and the content publication the answer describes. |
| `settings` | The namespace's [settings](configuration.md), as its policy records them. |
| `settings.dense_metric`, `settings.dense_element` | The distance (`cosine`, `squared_l2` or `dot`) and the element type (`f16` or `f32`) of the namespace's vectors, fixed when it was created. |
| `settings.attributes` | The typed [attributes](tuning.md#namespaceattributes) of the version, name to type; absent when it has none. |
| `string_indexes` | For each string attribute, `requested` is the policy's `index` setting, `actual` is `"bitmap"`, `"btree"` or `null` for a scan, and `pending` says whether the requested index still needs building. |
| `settings.vectors` | The namespace's named [vector attributes](tuning.md#namespacevectors); absent when it has none. |
| `read_only` | Whether the namespace is [frozen](#freezing-a-namespace). Unlike the rest, it is read from the current head (the one the reader's authorization checks share), because a switch is published without a new version. |
| `rows` | Approximate live rows (a document is one or more rows). |
| `logical_bytes` | Approximate bytes of the data files of those rows, without indexes. |
| `first_published_at` | When the namespace's first content publication was committed. |
| `last_write_at` | When the version was published. |
| `unindexed` | Both `rows` and `logical_bytes` are `0` because all required scalar and full-text indexes cover every row of the served version. |

A vector index can still leave rows uncovered. Search telemetry counts the
selected rows scanned outside the vector index in `unindexed_rows_scanned`.
A zero for one search says nothing about coverage of other rows.

The reader holds all of it for the namespace it has open, so the report reads
nothing from storage; a request for a namespace that is not open yet pays its
open first, like any first request (see above).

`rows` and `logical_bytes` are as of the publication the reader serves, so
they follow a write when the reader checks its version. The numbers are not
filtered by row permissions, so the route needs an API key with the `admin` or
`list` role; a key that holds `read` only, and users signed in through OIDC,
answer `403 forbidden`. Like the other routes it is for a namespace the key's
`namespace_prefix` allows. A key with these roles alone is not bound to any
reader tokens and reads no rows.

```sh
curl -H "Authorization: Bearer $FYRR_KEY" \
  https://fyrr.example.com/v1/namespaces/acme
```

## Freezing a namespace

`PATCH /v1/namespaces/{namespace}` on the writer's administration listener
takes `{"read_only": true}` to freeze the namespace and `{"read_only": false}`
to thaw it, and answers `{"namespace","read_only","changed"}`; `changed` is
`false` when the namespace was already so. It needs an API key with the `admin`
role whose `namespace_prefix` allows the namespace. The CLI does the same:
`fyrr writer namespace read-only true` (or `false`).

While the namespace is frozen it stays readable, and:

- a document write is `409 namespace_read_only`;
- a connector sync of content or a listing fails with `namespace_read_only`;
- a connector sync of permissions or members still runs and is committed, so
  a revoke is published while the namespace is frozen;
- maintenance, retiring and purging a source, a restore and the switch itself
  still work.

The switch is a new policy generation published under the namespace lease. A
document write is judged under that lease, as it is published: one that was
accepted before the switch and not published is refused too, and once the switch
is answered no document write is published. The committer holds the namespace
lease while it publishes, so a switch made then answers `503 busy` and is
repeated. `PATCH` and `DELETE` of a namespace answer errors as the
[write route](#write-documents) does, `{"error":"<code>"}`.

A connector sync is judged against the published head when its envelope is about
to become durable, not only when it started. An envelope that was durable before
the switch is still committed, also after it. The check and the write of an
envelope are not atomic with the switch: a sync whose check ran before the switch
was published can still write its envelope after it, and the committer publishes
it. So the answer of the switch does not mean that the namespace of a connector
is quiet, and freezing makes no namespace so: permission and member syncs and
maintenance go on publishing.

A copy does not need it to be: [`fyrr writer namespace copy`](operations.md#backup-and-copy)
copies the one published version that the head names when it starts, whatever
is published meanwhile. For that version to hold all content that connectors
read before the switch, wait until one minute has passed (the longest
a writer holds its cursor lease without renewing it) and then until `fyrr
writer status` shows no pending envelopes, and copy. To stop every change, stop
the writers too.

## Deleting a namespace

`DELETE /v1/namespaces/{namespace}` on the writer's administration listener
takes `{"namespace":"NAME"}`, the name repeated, and answers `{"deleted":true}`.
It needs an API key with the `admin` role whose `namespace_prefix` allows the
namespace. While the committer holds the namespace lease, as right after a write,
it answers `503 busy` at once, with nothing deleted: send it again. Otherwise it
is answered when every object is gone. Deletion waits twice for a one-minute
lease to expire. Set the client timeout above two minutes.

**A client timeout does not cancel deletion.** A second delete of the same
namespace, also from the CLI, takes the deletion over and waits the two
minutes again; the first one then stops with `namespace_deleting` or
`storage_unavailable` and removes nothing more. See
[`fyrr writer namespace delete`](cli.md#fyrr-writer) for what it removes.

## Listing namespaces

`GET /v1/namespaces` answers `{"namespaces":["acme","acme-eu"]}`: the names
under `<storage root>/namespaces/`, in name order. `prefix` (lowercase letters,
digits and `-`, at most 63 characters) keeps the names that start with it. Unknown
or repeated query members answer `400 invalid_argument`. The
route needs an API key with the `admin` or `list` role. A key limited by
`namespace_prefix` lists the names that start with that prefix and no others,
whatever `prefix` asks for. It reads no rows and opens no namespace, and it is
the same list as `fyrr writer namespace list [--prefix P]`, which has no key
and lists every name.

A name is listed while any object exists under it, so a namespace whose
[deletion](cli.md#namespace-deletion-failures) has not finished is listed, and
so is one that was never created but holds a stray object. On
[local storage](configuration.md#local-storage) the directory of a deleted
namespace can remain, empty, and its name is then still listed. Disjoint key
and query prefixes return an empty list without a storage listing. Otherwise
one call makes one delimited listing. S3 receives the longer prefix appended
directly to `namespaces/`, so `acme` matches both `acme` and `acme-west`.
Each S3 page costs one LIST, even for an empty result. A page contains up to
1,000 matching names and loose objects combined. No namespace data is fetched.
If you restrict `s3:ListBucket` by [`s3:prefix`](https://docs.aws.amazon.com/AmazonS3/latest/userguide/amazon-s3-policy-keys.html),
allow the partial prefixes you intend to list. A policy matching only the
exact directory prefix can reject a narrower listing.

Without `page_size`, more than 10,000 matching names answer
`400 too_many_namespaces` (`error: too_many_namespaces` on the command line).
Narrow `prefix` or request pages.

### Namespace pages

Start with `GET /v1/namespaces?prefix=acme&page_size=1000`. A page contains
at most `page_size` valid namespace names (1–1,000). If the response includes
`next_cursor`, append `&cursor=<next_cursor>` to the **original** URL and
repeat, even when `namespaces` is empty. Stop when `next_cursor` is absent.
A cursor without a page size is invalid. The CLI equivalents are
`--page-size` and `--cursor`. CLI and HTTP cursors are separate.

A cursor is opaque and signed. Its lifetime is 15 minutes from the first
page, including across reader restarts. Keep the same storage URI,
hashing key, API key, granted prefix, requested prefix and page
size. Authorization is checked on every page. An expired or mismatched
cursor returns `409 stale_cursor`. Restart the export and discard partial
results. A failed storage request returns `503 storage_unavailable` without
advancing the cursor. Retry the same URL while the cursor is valid. If the
backend keeps refusing a continuation, restart from the first page.

Pages follow storage order. The server holds no listing session and opens
no dataset. Pages do not form a snapshot.

- S3 returns one delimited page per call. A loose object can occupy a slot.
  Prefixes include the trailing slash, so `acme-west/` can precede `acme/`.
  Concurrent creates and deletes can change later pages. A recreated name
  carries no indication of which incarnation it represents.
- Local storage reads up to 1,000 directory entries and one lookahead per
  call in filesystem order. A selective prefix can give an empty intermediate
  page. A changed directory identity or change time invalidates the cursor.
  Use an unchanged directory for a complete export.

Python and TypeScript page iterators stream in storage order. Their name
iterators buffer the export and sort it. For a stable export, keep names
unchanged until all pages have arrived.

```sh
curl -H "Authorization: Bearer $FYRR_KEY" \
  "https://fyrr.example.com/v1/namespaces?prefix=acme"
```

## Consistency

`query`, `fetch` and `aggregate` take one more member besides the arguments of the tool,
`consistency`. It is no argument of the tool and `/mcp` has no such member. As for
every optional member at the top level of these routes, `null` means the default; a
member that is required stays required.

| Value | Answer |
| --- | --- |
| `cached` (default) | From the version the reader holds, found by its latest [version check](reader-writer.md#reader). A write acknowledged a moment ago may not show yet. |
| `strong` | After a version check that started once the request arrived: the answer includes every write acknowledged before the request began. |

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"backup","consistency":"strong"}'
```

A `strong` request costs one `GET` of the serving head when the head has not
moved, plus one coalesced `GET` of `api-keys.json` when the caller
authenticates with an admitted API key. If overlapping reads of the keys
disagree, the reader discards both copies and makes one more `GET`.
When the head has moved, the request
waits for the reader to switch to the new version, within its deadline. The
check is the reader's own version check, so
the request is still answered through the caller's permission filter and
admission, as any other. If the check fails, the request answers `503
storage_unavailable` with `Retry-After`; it is never answered from the held
version, and retrying it is safe. Any other value than the two answers `400
invalid_argument`.

## Returned fields

The `query` route takes one more member, `fields`, that chooses what a hit
returns besides its document fields. It is no argument of the tool: `fetch`
and `/mcp` refuse it, and their output does not change. A request without it
returns what it returned before.

| Member | Effect |
| --- | --- |
| `include` | The typed [attributes](tuning.md#namespaceattributes) to return: one or more names. `vector` names the row's vector, returned as an array of numbers. A name the namespace does not declare is `400 invalid_argument`. |
| `exclude` | Returns every typed attribute except these; `[]` returns all of them. A name the namespace does not declare is ignored. The vector is never returned by `exclude`. |
| `scores` | `true` adds `lexical_score`, the raw lexical score, and `distance`, the raw vector distance, next to the final `score`. A hit the lexical lane did not find has no `lexical_score`; one the dense lane did not find has no `distance`. |
| `highlights` | `true` adds `highlights` to the excerpt of each hit: the `[start, end)` ranges of its tokens that match the query, in the same Unicode codepoints of the record as the excerpt's `start` and `end`. A token matches when the namespace's full-text analyzer (`[namespace.analyzer]`) reduces it to a token of the query, so a stemmed match is marked. An excerpt marks at most 100 ranges; one with no match has `[]`. Only the excerpt output has them. The excerpt itself is chosen with the same tokens, so a passage with a stemmed or folded match can be the one returned. |

`include` and `exclude` are exclusive. The attributes of a hit are the
object `attributes`, with the JSON type of each attribute (`datetime` as an
RFC 3339 string, `uint` as a number, `uuid` as 8-4-4-4-12 hexadecimal digits,
`bytes` as base64 and an array as a JSON array of its elements); an attribute the document does not set is `null`. Only the
columns asked for are read, in the same read as the hit's other fields, and
only for rows the caller may read.

The reader reserves memory for the requested columns based on the number of
selected hits. It checks array sizes after reading the columns and before
converting them to JSON. Each hit counts, even when two queries return the
same row. Batches use their existing response reservation first. If the
reader cannot reserve enough memory, it answers `503 busy`. Request fewer
hits or fields to reduce the memory needed.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"backup","fields":{"include":["price","vector"],"scores":true}}'
```

## Retrieval

On the HTTP `query` route, set `retrieval` once for `query` or all texts in
`queries`, or separately inside each [sub-query](#sub-queries). Omit it or
send `null` for the default. A text then searches both lanes, with a supplied
vector replacing the embedding. A vector alone searches by distance.

| `retrieval` | Ranking | Incompatible members |
| --- | --- | --- |
| `lexical` | BM25 on the query text. No query embedding, vector search or dense degradation. | `vector`, `vectors`, `vector_attribute`, `exact` (even `false`) |
| `vector` | Distance to the supplied vector or the embedding of each text. A supplied `vector` or `vectors` skips embedding even with text. Supports `exact` on the request. | `query_match`, `query_attributes`, `query_fuzziness` (even `0`) |

Conflicts, unknown values and a top-level choice on a listing or beside
`sub_queries` return `400 invalid_argument`. As usual, `queries` cannot take
supplied vectors. Each search still applies permissions and hard filters,
including `contains` and `phrase` where supported. Neither choice uses the
namespace's `dense_weight`. A weight of zero alone still runs both lanes.
Before boosts, reranking or fusion, `score` is the BM25 score for `lexical`
and the negative distance for `vector`.

With `vector`, failure to embed any required text fails the whole request,
including a batch or fusion. Provider refusal returns `424 embedding_provider_refused`.
An unavailable embedding returns `503 storage_unavailable`. If
`embedding.reader_live` is disabled, retrying the same text on that reader
cannot help. Supply a vector for a single query or enable live embedding
before retrying. Empty selections need no embedding.
Text still guides excerpts and optional [reranking](#fusion-and-reranking).
Send `"rerank":{"enabled":false}` to disable the configured reranker.
These choices affect reads only. Stored rows still need vectors.

### Executed search path

Set `"diagnostics":true` on a single ranked HTTP `query` with an API key
that has both `admin` and `read`. The usual row permissions apply. An OIDC
user or a key missing either role gets `403 forbidden`. Listings, `queries`
and `sub_queries` reject the opt-in. MCP has no such argument.

Read `metadata.publication_id` for the publication searched and
`metadata.degraded` for lanes lost to failures. With hits,
`metadata.telemetry.diagnostics` describes the executed path of that same
request. Only the lexical and dense lanes that ran appear. A lexical lane can retain
zero rows while dense search returns hits. An empty answer suppresses all
diagnostics. The extra bytes count toward the response budget.

| Field in diagnostics | Meaning |
| --- | --- |
| `lexical.candidate_limit`, `dense.candidate_limit` | Maximum rows before boosts and grouping: 200 and 75 by default, or `clamp(max(limit, rerank.candidates), 50, 200)` / `clamp(max(limit, rerank.candidates), 50, 75)` for single-record hybrid RRF without `boosts` or `caps`. |
| `retained` | Rows kept by that lane. A vector-only query for up to ten results can retain ten rows after [refinement](tuning.md#refinement). Hybrid pages retain up to 75 dense rows for L2 fusion (50–75 for single-record uncapped RRF) even when the reader rescores only 300 (or 200) candidates. When `lexical.direct_page` is true the lane returned the ranked page directly, already limited to the requested size. |
| `filter` | How the reader constrained the lane, including authorization. `row_mask`, `sql` or `sql_and_row_mask` for a scan or native index prefilter, `selected_rows` for scoring selected row IDs and `partition_routing` for the partition walk. |
| `dense.route` | `indexed` for an index search (which can include a flat tail), `exact_requested` for explicit `exact: true`, or `exact_fallback` for an automatic flat search, including a selective filter or a short index answer. |
| `widened` | A wider lexical window or dense candidate pool was used. A filtered vector search can choose the larger pool on its first pass. |
| `rerank` | Whether reranking ran, including attempts that degraded. |
| `dense.probes_widened`, `dense.probes_cut_short` | A reader partition walk exceeded `nprobes` in a segment, or stopped early at the configured widening bound, respectively. Both are false without such a walk. |

The neighboring `lexical_candidates_fetched` and `dense_candidates_fetched`
counters include work such as lookahead, refinement and repeated fetches.
A missing counter means zero. Counts are per lane, so a row may appear in
both. The response includes no predicate text, provider times or embedding
cache status.

#### Filter versus boost

From the repository root with `fyrr` on `PATH`, run this in Bash. The
[guide setup](../examples/guides/start) creates a private local deployment.
Each short document matches both the word and the supplied unit vector.
The long guide has a weaker text match and an orthogonal vector.

```sh
(
  set -euo pipefail
  source examples/guides/start
  trap fyrr_stop EXIT

  write_rows() {
    curl -fsS "$WRITER/v1/namespaces/restore-demo/documents" \
      -H "Authorization: Bearer $WRITE_KEY" -H 'Content-Type: application/json' --data-binary @-
  }
  jq -n '
    def unit($i): [range(1024) | if . == $i then 1 else 0 end];
    {settings:{attributes:{authority:"int"}}, upserts:
      [{id:"guide", text:("restore" + (" notes" * 60)), vector:unit(1), authority:100}] +
      [range(199) | {id:("short-" + tostring), text:"restore", vector:unit(0), authority:0}]}
  ' | write_rows

  search_rows() {
    jq -n --argjson extra "$1" '
      {query:"restore", vector:([1] + [range(1023) | 0]), limit:75,
       output:"metadata", consistency:"strong", diagnostics:true} + $extra' |
    curl -fsS "$READER/v1/namespaces/restore-demo/query" \
      -H "Authorization: Bearer $ADMIN_KEY" -H 'Content-Type: application/json' --data-binary @- |
    jq '{first:.hits[0].root_id, guide_rank:([.hits[].root_id] | index("guide") | if . then .+1 else null end),
         publication:.metadata.publication_id, work:.metadata.telemetry}'
  }
  boost='{"boosts":[{"function":"attribute","attribute":"authority","weight":100,"midpoint":1}]}'
  search_rows "$boost"
  jq -n '{upserts:[{id:"short-199", text:"restore", vector:([1]+[range(1023)|0]), authority:0}]}' | write_rows
  search_rows "$boost"
  search_rows '{"filter":{"field":"authority","op":"eq","value":100}}'
)
```

With 199 short documents, the guide survives as lexical candidate 200
and the boost puts it first. With 200 short documents, the guide misses
both cutoffs. Even a fetch of 201 rows leaves only 200 lexical and 75 dense
candidates for ranking. The hard filter selects the guide before either
cutoff, so it wins without a boost.

## Sub-queries

The `query` route takes one more member, `sub_queries`, that searches several
ways in one request: 1 to 16 searches, each with its own filter, ranking and
limit, instead of `query`, `queries` and `vector`. It is no argument of the
tool: `fetch` and `/mcp` refuse it, and their output does not change. A request
without it is answered as before.

| Member of a sub-query | Effect |
| --- | --- |
| `query` | The text to search, 1 to 4096 bytes. |
| `retrieval` | [Choose one lane](#retrieval) for this search. By default a text searches both. |
| `vector` | The query vector, of the namespace's dimensions, instead of an embedding of `query`. Alone it searches the dense lane only. A sub-query needs `query`, `vector` or both. |
| `vector_attribute` | The named [vector attribute](tuning.md#namespacevectors) this sub-query searches, as for [`search`](mcp-tools.md#search); default the built-in `vector`. |
| `vectors` | The query vectors of a `multi` `vector_attribute`, as for [`search`](mcp-tools.md#search), instead of `vector`. |
| `filter` | A [filter tree](mcp-tools.md#filters) for this sub-query. |
| `limit` | Required: 1 to 75 hits. |

The request's own filters (`sources`, `projects`, `filter` and the others)
apply to every sub-query as well, joined with the sub-query's `filter` by
`and`. Every sub-query reads the same published version, and its documents
are admitted by the caller's permissions and then by its own filter, as those
of any other request are: a filter cannot reach a document the caller may not
read. Such a document is no hit, and no error.

Without `fusion` the hits of the sub-queries follow one another in request
order, each in its own order, and a hit's `query_index` names its sub-query. A
document that several sub-queries find is a hit of each. The `limit`s add up
to at most the namespace's `max_documents` (75 by default), else the request
is `400 invalid_argument`. With [`fusion`](#fusion-and-reranking), the answer
is one ranking of the documents of all sub-queries, and the request's `limit`
(default 20, at most `max_documents`) is its length; the `limit` of a
sub-query is then how many documents it gives to the ranking. `weights` has
one number per sub-query.

`output`, `text_hits`, `excerpt_chars`, `fields`, `rerank`, `deadline_ms` and
`consistency` apply to the whole request, and the deadline to the sum of
the sub-queries. `text_hits` counts per sub-query, or with `fusion` over the
fused ranking, and no `limit` bounds it. A sub-query without text is
reranked only when `rerank.query` names the text. `query`, `queries`,
`vector`, `vectors`, `vector_attribute`, `exact`, `order`, `order_by` and `offset` are refused with
`sub_queries`, and so is a request `limit` without `fusion`.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sub_queries":[
         {"query":"backup policy","limit":5,
          "filter":{"field":"project","op":"eq","value":"ops"}},
         {"vector":[0.12,-0.40],"limit":3}]}'
```

## Fusion and reranking

The `query` route takes two more members that choose, for one request, what
the namespace's settings otherwise decide. Neither is an argument of the tool:
`fetch` and `/mcp` refuse them, and their output does not change. A request
without them is answered as before.

`fusion` applies to a request with `queries`, [`sub_queries`](#sub-queries), or
a single hybrid `query` (without a `retrieval` override).

- With `queries` or `sub_queries`, `method` must be `rrf`. Without `fusion`,
  the hits of `queries` are merged round-robin and `limit` counts the hits of
  each sub-query; with it, the answer is one ranking of the documents of all
  sub-queries, at most `limit` hits and at most `max_documents` documents long.
  A hit's `score` is its fused score, and its `query_index` names the sub-query
  that gave it most. For fused `sub_queries` on single-record layouts,
  single-lane lexical and vector arms fetch `clamp(max(sub.limit, rerank.candidates), 50, 200)`
  and `clamp(max(sub.limit, rerank.candidates), 50, 75)` candidates respectively,
  and lexical-only arms overlap dense/hybrid arms.
- With a single hybrid `query`, `fusion` overrides the namespace's configured
  hybrid fusion for that request (`l2` or `rrf`). `rrf` scores each lane as
  `(rank_constant + 1) / (rank_constant + rank)` (1-based rank, scaled into
  `(0, 1]`) and blends them with `namespace.retrieval.dense_weight`, so `boosts`
  and `caps` keep working on the same `0–1` scale. `weights` is refused on a
  single `query`, and `rank_constant` is refused with `l2`. Without `boosts` or
  `caps` on single-record layouts, hybrid RRF fetches `clamp(depth, 50, 75)`
  dense and `clamp(depth, 50, 200)` lexical candidates (`depth = max(limit, rerank.candidates)`);
  increasing `limit` past 50 or adding `boosts`, `caps` or `rerank` widens the
  lane windows and can change RRF scores for items that enter past rank 50.

| Member | Effect |
| --- | --- |
| `method` | Required: `rrf` (reciprocal rank fusion) or `l2` (unit-L2 normalized weighted sum, single hybrid `query` only). For `queries` / `sub_queries`, a document scores the sum of `weight / (rank_constant + rank)` over the sub-queries that return it, with `rank` counted from 1 in the sub-query's own order, after the reranker. |
| `rank_constant` | A positive integer; default 60 (or `namespace.retrieval.rrf_rank_constant` for a single hybrid `query`). Valid only with `rrf`. |
| `weights` | One number from 0 to 1,000,000 per sub-query, in request order; default 1 each. Valid only with `queries` or `sub_queries`. |

By default, when embedding fails for one text in `queries`, the reader can still use the
other texts' vectors. The response reports `degraded: ["dense"]`. A request
that gives its execution slot up while it waits for the embedding provider
answers `408 deadline_exceeded` when it cannot take a slot back before its
deadline. Both `exact: true` and `retrieval: "vector"` require every query vector.

`rerank` acts on the reranker the namespace is configured with. The namespace's
candidate count, deadline and spend limit apply as they do to any request. With
zero weight the ranking and scores match `enabled: false`, including for RRF. Only
`query` can add a call: without it a search by `vector` alone makes none. A
namespace without a reranker answers `400 invalid_argument` to a `rerank` that does
not switch it off, and so does a listing, which has no ranking to rerank.

| Member | Effect |
| --- | --- |
| `enabled` | `false` makes no reranker call for this request; default `true`. |
| `attribute` | The value each candidate is scored by: a typed `string` attribute, or the namespace's text attribute. Default the text of the record. Any other name is `400 invalid_argument`. |
| `query` | The text candidates are scored against, for every sub-query. Default the text of each sub-query. A search by `vector` alone is reranked only when this is set. |

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"queries":["backup policy","restore runbook"],
       "fusion":{"method":"rrf","weights":[2,1]},
       "rerank":{"query":"how do we restore a backup"}}'
```

## Matching tokens

The `query` route takes five more members that decide which documents a text
or a vector ranking may return, and by which text it scores them. `phrase` is
also an argument of the MCP `search` tool. The other four are not: `fetch` and
`/mcp` refuse them, and their output does not change. A request without them is
answered as before. None is taken together
with `sub_queries`, which have filters and rankings of their own: that is
`400 invalid_argument`.

`query_match` applies to the text of `query` or `queries`. `any`, the default,
ranks the documents that hold at least one term; `all` ranks only the documents
that hold every term. It narrows the text lane only: when the request also has
a vector, a document the vector finds can come back without every term, as it
can without any term. It is `invalid_argument` without a text query. The
excerpt of a hit follows the terms of the text query.

`query_fuzziness` lets a term of `query` or `queries` match words that differ
from it by a few edits: `0`, the default, none; `1` or `2`; or `"auto"`, which is no
edit for a term of up to 2 characters, 1 for one of up to 5 and 2 above. An edit
inserts, deletes or substitutes one character, so two swapped characters are two
edits: `retreival` finds `retrieval` at 2 and under `"auto"`, not at 1.

- The terms are those the analyzer of the index cuts and reduces (lower case, and
  its folding and stemming), and their length counts for `"auto"`.
- The first character of a term is never edited, and a term of more than 24
  characters matches exactly.
- A term always finds its own spelling, and at most 50 nearby words of the index: those
  one edit away first, then those two edits away, in alphabetical order. When 50 such
  words fill the places, none in a document the caller is granted but some in a
  document it is not, they give their places to the next ones: up to three times for a
  term, and up to 8 such checks in a request. The caller's request filter does not
  count. A word that no live document holds keeps its place only while the
  index still lists it. Deleting the last document in a segment or rebuilding
  the index can remove the word and make room for another match.
- The nearby words are those of every document of the index, also those the caller is
  not granted, so which granted documents a query finds can show that a word occurs in
  the namespace ([score statistics](security.md#score-statistics)). Only granted
  documents are returned.
- A term scores the sum of the BM25 scores of its spelling and its nearby words, each
  scored as a word of its own, so a rare misspelling in a document can outrank a
  common word that the query spells right. A word near two terms counts for each,
  and a repeated term counts again, as in Lance's own fuzzy match.
- A word the analyzer would change again is not a nearby word and takes none of
  the 50 places: with a `language`, a stem that stemmer would shorten again;
  with `ascii_folding` or the `icu` tokenizer, a word of a few rare characters,
  such as `ℂ` or `⑴`.
- A query may hold at most 32 terms that take edits, a repeated one each time,
  counted over all `query_attributes`.

It applies to the text ranking only: `contains`, `phrase` and `filter` stay exact,
and so do the excerpt and its highlights, which follow the words of the query. The
excerpt of a hit found by a nearby word alone is the start of the text, and
no range is marked. A reranker gets the query as it is sent. It is
`invalid_argument` without a text query, with `query_match: "all"`, for another value,
for more terms, and for an attribute whose index has the `ngram` tokenizer; `0` is
refused where another value is, as `query_match: "any"` is.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"retreival polcy","query_fuzziness":"auto"}'
```

`query_attributes` names the full-text attributes a text query scores, 1–8 of
them, each with a `weight` from 0.000001 to 100 (default 1). Without
it the query scores `searchable_text`, the text of the document, as before. A
document scores the sum of the weighted BM25 scores of the attributes it
matches, and the best ten of that sum are the true best ten of every match.
`searchable_text` may be one of the attributes. With `query_match: "all"` each
attribute needs every term on its own: a document that holds half of them in
one attribute and half in another does not match. Only the scale of the
weights between attributes counts: the lane's scores are normalized before they
are fused with the vector lane. Each attribute is a `string` or an array of
strings whose [index options](tuning.md#namespaceattributes) include `full_text`;
any other, or one without the index, is `400 invalid_argument`, as is a repeated
attribute or a weight out of range. It is `invalid_argument` without a text query. A hit's excerpt still
comes from the text of the document.

| Member | Meaning |
| --- | --- |
| `attribute` | `searchable_text`, or an attribute with a full-text index. |
| `weight` | How much the attribute's score counts. |

An array is indexed with one document per element: a query that needs every
term finds an array only if one element holds them all, never across two, and
an array scores by its best element. An array stands alone in `query_attributes`:
Lance takes no query over such an index and one of a whole value together, so
an array next to another attribute is `invalid_argument` until a newer Lance
allows it.

If one array fills the first fetch, the next fetch skips that row and keeps
its best score. The text lane makes at most four fetches for its candidate
window, scaling with the window size (up to 4,096 entries for 200 candidates,
or 1,024 entries when hybrid RRF or fused `sub_queries` use a 50-candidate
window), including the rows already kept.
If several large arrays or equal scores exhaust all four fetches, some
matches may still be missing. The response reports this in
`telemetry.lexical_tie_bound_hits`.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"waterproof boots",
       "query_attributes":[{"attribute":"title","weight":3},
                           {"attribute":"description"}]}'
```

`contains` is a list of 1–16 conditions on string and string array attributes
whose [index options](tuning.md#namespaceattributes) include `full_text`. A hit meets
every condition and also the `filter` and the caller's permissions, as with
`filter`; it works with a text ranking and with a `vector`. It is
`invalid_argument` for a listing, which has no ranking to narrow.

| Member | Meaning |
| --- | --- |
| `attribute` | The string or string array attribute to match; it must have a full-text index. |
| `all` | The value, or one element of an array, holds every token of this text, cut as the attribute's index cuts a text. |
| `any` | The value, or one element of an array, holds at least one token of this text. Exactly one of `all` and `any`. |

An attribute that does not exist or has no full-text index is `400
invalid_argument`, and so is a condition with both or neither of `all` and
`any`.

The tokens of an index with the `ngram` tokenizer are n-grams, so `all` asks for
every n-gram of the text that the analyzer keeps, in any order. It keeps those of
`ngram_min_length` to `ngram_max_length` characters and, as of any token, fewer
than `max_token_length` bytes, and with `prefix_only` only the starts of the text.
So `all` is no substring or prefix match: the analyzer may keep the n-grams of a
part of the text only, and `red shoes` then finds `red fox`. A text of which it
keeps none finds nothing.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"waterproof","query_match":"all",
       "contains":[{"attribute":"title","all":"red shoes"}]}'
```

`phrase` requires the tokens of its `text` to occur in the text of a hit in this
order: `{"text":"restore a backup"}` finds the documents that hold those tokens
next to one another. A hit meets the phrase and also the `filter`, `contains`
and the caller's permissions, as with `filter`; it works with a text ranking
and with a `vector`, and it narrows the lexical and the dense lane alike. The
text is cut as the index of `searchable_text` cuts it, so with a
`[namespace.analyzer]` with a language `restoring` and `restore` are one token. It is `invalid_argument` for a
listing, which has no ranking to narrow, and with `sub_queries`.

| Member | Meaning |
| --- | --- |
| `text` | The phrase, 1–4096 UTF-8 bytes. |
| `slop` | Tokens allowed between two tokens of the phrase. Only 0, the default (adjacent tokens), is accepted: Lance loses matches for a larger slop, so it is `400 invalid_argument`. |

A phrase needs the positions of the tokens, which a namespace stores only when
it is created with `fts_positions = true` in `[namespace]` (see
[tuning](tuning.md#namespace)). A phrase on a namespace without them is `400
invalid_argument`. Positions make the full-text index larger; see
[the size of the positions](tuning.md#the-size-of-the-positions) in the tuning guide.
The phrase reads `searchable_text` only; an attribute's index has no positions.

A stop word that the analyzer removes keeps its place, so it stands for any one
token: with the stop words of `english`, `alpha the beta` finds `alpha the beta`
and `alpha gamma beta`, and `alpha beta` finds neither; at the start of
a phrase it requires nothing. A phrase of which the analyzer leaves no token
(only stop words, or only punctuation) is accepted and finds no document.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"backup","phrase":{"text":"restore a backup"}}'
```

## Boosts

The `query` route takes `boosts`, 1–8 terms that add to the relevance score of
a text ranking (`query` or `queries`), a vector ranking, or both fused. It is
no argument of the tool: `fetch` and `/mcp` refuse it, and their output does
not change. A request without it is answered as before. It is
`400 invalid_argument` for a listing, which has no ranking, and with
`sub_queries` or cross-query `fusion` on `queries`, which rank by their own rules.

The fused score of a text or hybrid ranking lies between 0 and 1. A ranking by
vector alone is scored by distance, so when a boost adds anything to it, the
distances are normalized to that range first, and its `score` reads as that sum. Each
term adds its `weight` times a function that lies between 0 and 1, so a weight
of 0.2 moves a document at most 0.2 up the scale, and a weight of 1 lets a
boost outweigh relevance.

| `function` | Other members | Adds |
| --- | --- | --- |
| `attribute` | `attribute`, `weight`, `midpoint` | `weight × x / (x + midpoint)` for a numeric attribute `x`: half the weight at the midpoint, the whole of it as `x` grows. A negative `x` counts as 0. |
| `recency` | `attribute`, `weight`, `midpoint`, `origin` | `weight × midpoint / (midpoint + d)`, where `d` is the distance of a `datetime` attribute from `origin`, before it or after it: the whole weight at the origin, half of it a midpoint away. |

`attribute` names an `int`, `uint` or `float` attribute of the namespace for
`attribute`, and a `datetime` attribute or `updated_at` for `recency`. A
document without a value of it gets 0 from the term. `weight` is a number from
0 to 1000000; `midpoint` is a number above 0, or for `recency` a duration above
0 such as `12h` or `30d` (an integer followed by `ms`, `s`, `m`, `h` or `d`);
`origin` is an RFC 3339 time. The reader has no clock and never takes the
current time as the origin: send the time of the request. An attribute that is
not declared or has another type, a weight or midpoint out of range and a
missing `origin` are `400 invalid_argument`.

Boosts apply to the candidates the lanes retrieve, up to 200 from the text
lane and 75 from the vector lane. See [tuning](tuning.md#namespaceretrieval).
They are the rows the caller may read and the request's filters select, so a
boost never reads an attribute of a document the caller cannot read. The boost
is added to a candidate's fused score before the hits are picked, so
`source_cap` still applies. A zero boost leaves the candidates' scores
unchanged. Supplying `boosts` disables [vector page refinement](tuning.md#refinement),
so an approximate search can find different candidates even with a zero boost.
A document among the candidates
can reach the first rank through a boost whatever its relevance rank; one
outside them cannot. A reranker blends its score with the boosted one; with a
reranker weight of 1 the reranker alone decides the order.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"restore a backup","limit":10,
       "boosts":[
         {"function":"attribute","attribute":"views","weight":0.2,"midpoint":1000},
         {"function":"recency","attribute":"modified","weight":0.3,"midpoint":"30d",
          "origin":"2026-11-23T09:00:00Z"}]}'
```

## Grouping and caps

A document holds one or more records (chunks), and the lanes rank records. By
default a search answers with one hit per document: the record that ranks best,
whichever lane found it. A search by vector alone keeps the first record of
each document in the order of distance. `source_cap` counts these
hits. The `query` route changes two things about that. Both are no argument of
the tool: `fetch` and `/mcp` refuse them, and a request without them is
answered exactly as before.

| Member | Meaning |
| --- | --- |
| `group_documents` | `false` makes every record a hit of its own, so a document that matches with several records is returned with each of them. Default `true`; sending `true` changes nothing. `source_cap` and `limit` then count records, not documents: a source that holds many records of one document reaches its `source_cap` sooner, and the soft cap gives back the records it skipped after the others, so the answer is not strictly best first across sources. |
| `caps` | 1–4 caps `{"attribute": ..., "max": ...}`: at most `max` hits (1–75) for each value of the attribute, taken in rank order. `author`, `project`, `source_type` and the declared `string` attributes can be capped, each once; any other name or type is `400 invalid_argument`. A hit that has no value of the attribute is not capped. The hits of every cap count together: a hit is dropped when any value of it is at its cap. |

Both work for a text ranking, a vector ranking and the two fused, and for the
text-only answer given when the embedding provider fails. They are
`400 invalid_argument` for a listing, which has no ranking, and with `queries`
or `sub_queries`, which merge rankings: a cap or a record per hit would
count over the merge, or over each list, and the request does not say which.
`group_documents: true`
is the default and is never refused.

The request's `limit` still bounds the answer. A cap is hard, unlike
`source_cap`: a hit over it is dropped, and the next candidate takes its place,
but there may be no next one. The caps and the records apply to the candidates
the lanes retrieve (200 of the text lane and 75 of the vector lane), so an answer can be
shorter than `limit` when the candidates run out. Before a reranker reorders
them, the caps and the records are applied to the composed candidates; the
reranker never adds a hit. The values of a capped attribute are read only for
candidates the caller may read, so a cap never reveals a value of a document
the caller cannot read. A request with both `boosts` and `caps` boosts the
candidates first, and then caps the boosted ranking.

```sh
curl https://fyrr.example.com/v1/namespaces/main/query \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"query":"quarterly report","limit":20,
       "group_documents":false,
       "caps":[{"attribute":"author","max":3}]}'
```

## Aggregate

`POST /v1/namespaces/{namespace}/aggregate` computes aggregates over the
documents the caller may read and `filter` selects, optionally per group. The
MCP [`aggregate`](mcp-tools.md#aggregate) tool takes the same arguments,
except `consistency`, and answers the same.

| Member | Meaning |
| --- | --- |
| `aggregations` | 1–16 aggregates `{ "op": ..., "field": ... }`. `op` is `count`, `sum`, `avg`, `min` or `max`. `count` without `field` counts documents; with one it counts the documents that have a value; an empty array is a value, and `null` is none. The others need a `field`: `sum` and `avg` of an `int`, `uint` or `float`, `min` and `max` of any scalar. |
| `group_by` | 1–4 scalar fields (built-in or declared attributes, not the labels, an array or `bytes`). Without it the whole selection is one group, present even over no document. |
| `filter` | A [filter](mcp-tools.md#filters) tree, as for `search`. |
| `deadline_ms` | 1–300000; default 10 s. |

```sh
curl https://fyrr.example.com/v1/namespaces/main/aggregate \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"group_by":["status"],"aggregations":[{"op":"count"},{"op":"avg","field":"price"}]}'
```

The answer is `{"groups": [{"key": [...], "values": [...]}], "metadata": {...}}`.
A group's `key` holds its value of each `group_by` field and `values` its
aggregates, both in request order; the groups come in key order, numbers as
numbers, text bytewise and `datetime` by time. A document with no value in a
`group_by` field is in no group. Every count is of documents, not rows: a
document that has several records counts once and gives one value, the one of
its first row. A `null` value is skipped, so the `sum`, `avg`, `min` or `max`
of no value is `null`. A `sum` of whole numbers is exact while it fits 64 bits
(a signed integer, or an unsigned one when it is above the signed range) and an
approximate float beyond; an `avg` is a float, and so is the `sum` of floats
(`null` when not finite). `-0.0` is `0.0`.
`datetime` and `uuid` values are written as in a hit's attributes.

Only documents the caller may read are counted. The scan counts readable
rows matching the filter against `reader.filter_count_max_rows` before
deduplicating documents. Exceeding it returns `400 scan_limit_exceeded`.
Narrow the filter or raise the row limit. [`list_filters`](mcp-tools.md#list_filters)
has no filter, so the same limit applies to all readable rows. More than
1000 groups returns `400 invalid_argument`. Narrow the filter or group by
fewer fields.

For publications that can hold several records per document, `aggregate`
and `list_filters` share `reader.dedup_max_bytes` (default `128MiB`) across
all namespaces in the reader process. A scan that runs out of space returns
`503 busy` and no partial counts. Scans reserve space as they go, so two
concurrent scans can both return `busy` even when each fits on its own.
Retry them one at a time. If a scan alone still exceeds the budget, narrow
the `aggregate` filter or raise `reader.dedup_max_bytes`. Publications known to have
one record per document use no deduplication space.

The reader sets aside the greater of 128 MiB and `dedup_max_bytes` from
`reader.memory_max_bytes` at startup. Lowering the limit keeps the remaining
headroom for other requests and allocator overhead. Raising it leaves less
room for two publications during a switch. For example, when increasing
`dedup_max_bytes` from `128MiB` to `256MiB`, increase `memory_max_bytes` by
128 MiB to keep the same preparation capacity.

All namespaces in a reader share a separate 256 MiB limit for in-flight
`aggregate` results. It covers group keys, measures and encoding buffers
through send or disconnect. A result that cannot fit returns `503 busy`
with no partial groups. Retry after other responses finish. If one request
exceeds the limit on its own, narrow the filter or request fewer fields or
measures. Long strings and JSON escaping can make two requests with the
same number of groups differ greatly in size.

[Searches beyond eight](reader-writer.md#searches-beyond-eight) in a namespace
can take up to half of the limit.

This limit caps [response memory](tuning.md) outside `reader.memory_max_bytes`.
It takes no space from publication preparation or document deduplication.

## Recall

`POST /v1/namespaces/{namespace}/recall` measures how closely the vector index
agrees with an exact search (see [Vector recall](operations.md#vector-recall)),
for the number of stored vectors it is asked. It needs both the `admin`
and the `read` role of an API key: `read` binds the key to the rows it samples,
which `readers` name, and `admin` keeps the route to operators, since a filter
and `samples` would tell any caller something of values it may not see. A key
with only one of the two, and an OIDC user, answers `403 forbidden`. It is a JSON route only: no MCP tool takes it.

| Member | Meaning |
| --- | --- |
| `count` | 1–100 stored vectors to measure. They are the first rows, in storage order, that the key may read and `filter` selects. |
| `filter` | A [filter](mcp-tools.md#filters) tree, as for `search`, which every search of the run uses; the rows the key may read always apply on top of it. |
| `deadline_ms` | 1–300000; default 10 s. |
| `consistency` | As for [`query`](#consistency). |

```sh
curl https://fyrr.example.com/v1/namespaces/main/recall \
  -H "Authorization: Bearer $ADMIN_KEY" \
  -H "Content-Type: application/json" \
  -d '{"count":20,"filter":{"field":"status","op":"eq","value":"open"},"deadline_ms":60000}'
```

The answer is `{"samples": 20, "rows": 41873, "approximate": true,
"recall_at_10": 0.97, "recall_at_75": 0.94}`. For each vector the reader
searches the namespace by that vector (75 nearest, the namespace's distance)
the way a query does, and exactly, over the rows the key may read and `filter`
selects, and compares the two answers; `recall_at_10` and `recall_at_75` are
the means over `samples`. `samples` is `count`, or fewer when the selection
holds fewer rows, and `rows` is the size of that selection, the rows each exact
scan reads. Every sample is the vector of a row of the selection and usually finds
itself, which lifts the recall above that of query vectors that no row holds. The whole run uses one selection: a change of the key's permissions
while it runs fails it with `503 authorization_unavailable`. Without a sample
both recalls are `null`.

It samples the built-in `vector` only; a [vector attribute](tuning.md#namespacevectors) has no recall report.

A query can use an exact scan when the namespace has no vector index, the
key can read only unindexed rows, or the request has a selective `filter`.
A warm reader can also scan a [small grant](tuning.md#callers-who-read-few-rows)
without a request filter. When `approximate: false`, at least one sample used
an exact scan. Its recall compares two exact answers and measures no index.
The answer names no document and returns no text or vector.

The run holds one query slot and stops at the deadline with `408
deadline_exceeded` and no partial answer. Each sample scans every selected
row, so a large `count` over a large namespace needs a long `deadline_ms`; the
other errors are those of [`query`](#errors).

## Errors

The ten tool error codes of [MCP tools](mcp-tools.md#errors) map to these
statuses, and the boundary adds `forbidden`. The body is `{"error":"<code>"}` and nothing else,
except that a `400 invalid_argument` to a JSON body of `query`, `fetch`, `aggregate` or
`recall` carries `member` when the failed member can be named, as the
[MCP tool error](mcp-tools.md#errors) does: its path in the route's request schema, such as
`{"error":"invalid_argument","member":"caps[1].max"}`. It is never a value of the body.
When several members fail, the first check that fails determines the member.
The reader checks array and object placement before decoding field types,
then validates the decoded request. For example, `{"limit":"x","offset":[]}`
names `offset`, while `{"limit":"x","offset":"x"}` names `limit`.
A query checks the search text before the result limit, so
`{"limit":0,"query":" "}` names `query` regardless of key order.
When a `boosts` term does not decode, only the term, such as `boosts[0]`, its unknown
`function`, as `boosts[0].function`, or a member its `function` lacks, such as
`boosts[0].origin`, is named. A term that decodes but holds a value
out of range names that member, such as `boosts[0].weight` or `boosts[0].midpoint`, and a
wrong number of terms names `boosts`. A body that is not JSON names nothing.

| Code | Status | When |
| --- | --- | --- |
| `invalid_argument` | `400` | The body or its arguments are invalid. `404` when `{namespace}` is not a namespace name. |
| `authorization_unavailable` | `503` | The caller's identity or policy cannot be decided. |
| `storage_unavailable` | `503` | Storage could not be read, the head check of a [`strong`](#consistency) request failed, the reader could not order overlapping reads, or another internal failure that no code here names, such as an embedding provider or a publication fault. The reader's log names that failure ([Monitoring](operations.md#monitoring)). |
| `incompatible_index` | `503` | The published index does not match this reader. |
| `deadline_exceeded` | `408` | The deadline passed, in the queue or while executing. |
| `cancelled` | `499` | The request was cancelled; the caller has normally gone. |
| `stale_cursor` | `409` | A [namespace cursor](#namespace-pages) expired or no longer matches the request or directory. A `fetch` cursor expired, belongs to another subject or reader release, or refers to a different content version. |
| `busy` | `503` | The reader reached a limit on concurrency, queue size, cancellations in flight or memory, or has no room for a new rate counter. If a single [aggregate](#aggregate) exceeds its memory allowance, narrow the request. |
| `rate_limited` | `429` | A user, group or API key reached its request limit, or the rate limit for cancellation notices was reached. |
| `scan_limit_exceeded` | `400` | An `aggregate` matches more than `reader.filter_count_max_rows` readable rows. The same request fails again: narrow its filter. |
| `embedding_provider_refused` | `424` | An `exact` or `retrieval: "vector"` query whose text the embedding provider refused (`400`, `401`, `403`, `404` or `422`): its endpoint, model or key in `[embedding]` is wrong, and the same request fails again until it is fixed. A default hybrid query answers from the lexical lane, with `degraded: ["dense"]`. |
| `forbidden` | `403` | An API key lacks the role the route needs or may not act in this namespace. This code is not a tool error: only the HTTP boundary answers it. |
| `too_many_namespaces` | `400` | The unpaged [namespace list](#listing-namespaces) matches more than 10,000 names. Only the HTTP boundary answers it. |

Retry `503 busy` after temporary pressure subsides. The reader also returns
`busy` when even one hit exceeds `reader.max_response_bytes` or a scan
runs out of deduplication memory. If the request fails on its own, reduce
[query output](#export-a-namespace) or [counting work](#aggregate), or
raise the corresponding configured limit.

`429` and `503` answers carry `Retry-After` in seconds: 60 for `429` (the
rate window) and 1 for `503`. These routes also answer the refusals of the
[HTTP boundary](http-users.md#http-boundary), for example `401
unauthorized` with a `WWW-Authenticate` header, `403 host_mismatch`, `413`
for an oversized body and `504` when a request outlasts 301 seconds.

## Limits

The listener bounds every route, `/mcp` included:

| Limit | Value | Beyond it |
| --- | --- | --- |
| Open connections, each serving one request at a time (HTTP/1) | 256 on the reader listener (64 on admin and metrics listeners) | `503 busy` with `Retry-After: 1`; excess sockets are closed without a response if the client sends no complete method prefix within 200 ms or the same number of rejection responses are already in flight. |
| Cancellation notices to `/mcp` in flight | 8 | `503 busy`. |
| Requests per open namespace | [`reader.concurrency`](reader-writer.md#reader) (by default one per CPU thread, from 8 to 32) executing native work, up to twice that many admitted into the scheduler, plus up to `clamp(concurrency * 4, 48, 64)` HTTP requests waiting up to 800 ms (capped by `deadline_ms`) for a slot | `503 busy` (or `408 deadline_exceeded` if `deadline_ms` elapses first). |
| Body | 1 MiB | `413 invalid_argument`. |
| Headers | 64 fields, 32 KiB | `431` (see below). |
| Header read, and each write of the response | 5 s without progress | The connection is closed; a client that stops reading its response loses it. |
| The rest of a body, once its request is answered | 30 s in all, 5 s without data | The answer is sent at once, and what the server did not need of the body is read and dropped, so that a client that is still sending gets the answer. For a body announced with `Expect: 100-continue` that the server did not ask for, it neither sends `100 Continue` nor waits for the rest: such a client has to wait for the answer before it sends. Beyond the limit the connection is closed, and a client that still sends can see a reset. |
| Requests per user and per group | `user_requests_per_minute`, `group_requests_per_minute` (default 120) | `429 rate_limited`. |
| Deadline | `deadline_ms`, default 10 s, at most 300 s | `408 deadline_exceeded`. |

When a rate counter table is full, requests that use only existing counters
can still proceed within their limits. An exhausted quota takes precedence
over the need for a new counter in the same table.

When the HTTP parser rejects a request for exceeding a header limit, it
returns `431` with an empty body. If the API detects oversized headers
after parsing, it returns `431` with `{"error":"invalid_argument"}`.

## Export a namespace

A scan by the document key lists every document the token may read once, in
pages of at most 1000 ([how it works](mcp-tools.md#paging-and-scanning)). The
script needs `curl`, `jq` and `mktemp`. A completed scan replaces
`export.jsonl` with one hit per line. If a request fails, any previous export
stays in place. Read the text of a document with [`fetch`](mcp-tools.md#fetch).

```sh
url=https://fyrr.example.com/v1/namespaces/main/query
output=$(mktemp ./export.jsonl.XXXXXX) || exit 1
trap 'rm -f "$output"' EXIT
last=null
while :; do
  body=$(jq -n --argjson last "$last" '
    {order_by: [{field: "source_id", direction: "asc"}, {field: "root_id", direction: "asc"}],
     output: "metadata", limit: 1000}
    + ($last | if . == null then {} else {filter: {or: [
        {field: "source_id", op: "gt", value: .source_id},
        {and: [{field: "source_id", op: "eq", value: .source_id},
               {field: "root_id", op: "gt", value: .root_id}]}]}} end)') || exit 1
  page=$(curl -sf "$url" -H "Authorization: Bearer $ACCESS_TOKEN" \
    -H "Content-Type: application/json" -d "$body") || exit 1
  count=$(printf '%s\n' "$page" | jq -e '.hits | arrays | length') || exit 1
  [ "$count" -gt 0 ] || break
  printf '%s\n' "$page" | jq -c '.hits[]' || exit 1
  last=$(printf '%s\n' "$page" | jq -c '.hits[-1] | {source_id, root_id}') || exit 1
done > "$output" || exit 1
mv -f "$output" export.jsonl
```

With `reader.max_response_bytes` set, a page can hold fewer hits than `limit`;
the script goes on from the last hit it got, so nothing is skipped. If not even
one hit fits after trimming text, the answer is `503 busy` and the script
stops. An empty page would signal the end of the export or, for a search,
no matches. Retrying unchanged or lowering `limit` cannot make a single
oversized hit fit. Request fewer [fields](#returned-fields) or raise
`reader.max_response_bytes`. The script already requests metadata only.

## Write documents

> **In short**
>
> - `fyrr writer serve` with `[namespace.write_api]`, `[writer.serve.admin]`
>   and the committer serves `POST /v1/namespaces/{namespace}/documents` on
>   the writer listener.
> - `{namespace}` is any namespace name: the first request for a name creates
>   the namespace, and each namespace has its own lease and its own head.
> - A request upserts rows, patches rows and deletes ids. The writer answers
>   once all applied changes are visible, all changes were skipped, or it
>   refused the request.
> - It needs an [API key](identity.md#identityapi_keys) with the `write` role,
>   published with `fyrr writer keys`.

```sh
curl https://writer.example.com/v1/namespaces/main/documents \
  -H "Authorization: Bearer $FYRR_KEY" \
  -H "Content-Type: application/json" \
  -d '{"settings":{"attributes":{"price":"float"}},
       "upserts":[{"id":"a1","text":"Blue shirt","price":12.5,"readers":["usr:ann"]}],
       "deletes":["a0"]}'
```

The body is one JSON object (`application/json`, no `Content-Encoding`).
A body in which an object, at any depth, names a member twice, such as a row
`{"id": "a", "text": "t", "text": "u"}`, answers `400 body_invalid`; no
value of the two is written.

| Key | Meaning |
| --- | --- |
| `idempotency_key` | Optional string from [the writer](#retrying-a-write), for a request without settings or schema changes in an already published namespace. |
| `upserts` | Rows. A row is an object with an `id` (string, its key in the namespace), its text under the key `text_attribute`, `readers` (`usr:<id>` or `grp:<id>`; an [open](tuning.md#namespacewrite_api) namespace refuses them: `400 readers_not_enforced`), optionally its `vector` (a list of numbers; `null` is as if it was not given), a value for any [attribute](tuning.md#namespaceattributes), declared or [inferred](tuning.md#inferred-attributes) from the value, and a list of numbers, or `null`, for any declared [vector attribute](tuning.md#namespacevectors) (a list of such lists for a `multi` one). A row replaces the document with that `id`, readers included. |
| `patches` | Rows that change a document without replacing it. A row is an object with an `id`, and the attributes to write: an [attribute](tuning.md#namespaceattributes), declared or [inferred](tuning.md#inferred-attributes) (`null` clears a declared one), `readers` (as for an upsert), or the text under the key `text_attribute` with its `vector`. Everything a patch does not name stays as stored, the vector included, and nothing is embedded. A patch of an `id` that does not exist when the request is published is skipped and never creates a document. |
| `deletes` | IDs to delete. An ID that does not exist is a delete of nothing. |
| `delete_where` | A [filter](mcp-tools.md#filters): every document that matches it is deleted. The deletes by filter apply before everything else in the request, so that one request can replace the documents of a group. |
| `patch_where` | `{"filter": …, "set": {…}}`: every document that matches the filter is patched with `set`, a patch row of at most 1 MiB without its `id` (declared attributes and, as for an upsert, `readers`, never a text; an undeclared attribute is `400 attribute_undeclared`, as it is not [inferred](tuning.md#inferred-attributes) here). The patches by filter apply after `delete_where` and before the rest of the request. |
| `conditions` | An object from an `id` of the request, in `upserts`, `patches` or `deletes`, to a [filter](mcp-tools.md#filters) that the stored document with that `id` must meet for the change to apply. A comparison's `value` may be `{"row": "<attribute>"}`, which is what the change's own row holds of that declared attribute (`null` when it holds none); a delete has no row. See [Conditions](#conditions). |
| `settings` | The [settings](tuning.md#namespace) of a namespace that does not exist yet, laid over the process defaults. For an existing namespace they may add `attributes` and set `attribute_indexes` ([Changing the schema](#changing-the-schema)) and must change no other setting: `409 namespace_settings_fixed`. |

A row that carries a `vector` is stored with it, and its text is not
embedded. The vector has the dimension of the namespace, finite float32
elements and a length above zero, or the request is `400 vector_invalid`. A
row without a vector is embedded by the [`[embedding]`](configuration.md#embedding)
provider; without one it is `400 embedding_not_configured`. A creating request
declares the vectors of the namespace in `settings.embedding` (`model` and
`dimensions`, which default to the process's; the dimension is a multiple of 8 or the request is `400 settings_invalid`); a request whose rows all carry
their vectors, also those of the vector attributes with `from`, makes 0 embedding calls and needs no `[embedding]` table. The profile `settings.embedding.fingerprint` is derived from them unless the request sends it; a fingerprint that does not match is `400 settings_invalid` for a new namespace and `409 namespace_settings_fixed` for an existing one.

`{namespace}` names the namespace to write: any namespace under
`<storage root>/namespaces/` that the key may write, not only
`namespace.name`. The settings of the file are the defaults of a namespace
that is created. The committer looks at a namespace besides the configured one
only while a request for it waits for its publication, so the namespaces that a
process has written cost an idle process nothing; the configured namespace is
looked at on every coalescing period.

For a finite set of ready changes that can commit independently, Python's
`upsert_batches` and TypeScript's `upsertBatches` build requests in input order.
The defaults are 1,000 rows and 8 MiB per body. A repeated ID starts a new
request. Send each request with `write` and check its result before continuing.
Earlier requests stay committed if a later request fails. Keep changes that
must appear together in a single `write`.

A writer process takes at most 8 requests for `/documents` and `/write-key` at
once and answers a ninth `503 busy` immediately, with nothing written. A write
whose client went away counts until it is finished.

The process that takes a request publishes it. The requests for a namespace that
wait at once share one publication, in the order they came to the committer, up
to 1,000,000 rows and `writer.commit.group_max_bytes`. While another process
holds the lease of the namespace (its maintenance, a restore, another writer), a
request waits up to 10 minutes for it and is then `503 busy`, with nothing
written. Two processes that write one namespace through the API take turns on the
lease: one whose clients never pause publishes for about 10 seconds and then
leaves the lease for half a second, also when no other waits for it. A process
with writes for several namespaces publishes one group of one, then of the next.
It asks for a lease that another process holds every half second, and more often
once it waits for longer than a turn, whatever it publishes meanwhile, so a write waits for about 10 seconds for each process that
has the namespace before it, besides a publication or maintenance in progress.

The namespace is created by the first request, with its settings, and a
request with only `settings` creates it. A row is one record: its text is at
most 16 KiB, and it is not chunked. The same `id` twice in one request is
`400 duplicate_id`, across `upserts`, `patches` and `deletes`. An `id` of 0 or
more than 512 bytes, or with surrounding whitespace or a control character, a
reader token of more than 600 bytes or with either, and a text with a NUL
character are `400 document_invalid`. The answer is
`{"upserted":n,"deleted":m}`, for explicit IDs. A request with `patches`
adds `"patched":p`, the patches of documents that exist, and `"skipped":q`, the
patches of those that do not (and the changes whose [condition](#conditions) is
not met), as the committer applied the request in the order of publication. A patch is weighed against `writer.commit.group_max_bytes` by the largest record it can write, capped at what is left of that limit, so no request is refused for the estimate alone; the committer refuses (`409 rejected`) a request only when the stored records its patches load exceed it; rewritten records that grow past it are written in steps within it, in one publication. The explicit patch count is best effort: a patch of a document that a later
request of the same publication replaces or deletes counts as skipped.

### Changing the schema

A request whose `settings` hold `attributes` and `attribute_indexes` changes
the schema of a namespace that exists; the request may carry nothing else: with
rows, deletes or conditions it is `400 schema_change_with_rows` and changes
nothing. A row that carries an attribute the schema does not declare is not a schema
change: its type is [inferred](tuning.md#inferred-attributes). The settings are laid over the namespace's: an attribute named again with its type
and an index option named again change nothing.

```json
{"settings": {"attributes": {"stock": "int", "note": "string"},
              "attribute_indexes": {"price": {"index": false}, "note": {"ngram": true}}}}
```

The answer is `{"upserted":0,"deleted":0}` once the head that readers serve
holds the new schema; readers keep the version they serve until then. The
settings are laid over the ones the namespace has when the change is made, so
two changes at once both apply. A request for a namespace that was replaced
meanwhile is `409 namespace_changed`. A namespace that has no publication yet
(created with `settings` alone) keeps its schema until its first rows are
published: `409 namespace_not_published`.

- A new attribute is a nullable column: it reads `null` for every document
  written before it, and a filter with `{"op": "eq", "value": null}` finds them.
  Its index is built by the next maintenance, like every index that is switched
  on; until then a filter or a sort on the attribute is answered by a scan of
  the table, bounded by the request deadline ([filters](mcp-tools.md#filters)).
  `fyrr writer serve` runs the maintenance when a manifest lacks an index that
  the settings ask for; `fyrr writer maintain` runs it by hand.
- An index switched off (`"index": false`) is dropped by the publication of the
  schema, and the attribute is scanned from then on. `"index": true` switches it
  on again and clears any manual choice. An omitted setting keeps its value.
  `full_text` and `ngram` ask for the text indexes of a `string`, and `full_text` for an array of strings.
- For a `string`, send
  `{"settings":{"attribute_indexes":{"status":{"index":"bitmap"}}}}`
  to pin a bitmap for a few repeated values. Use `"btree"` for many distinct
  values or `true` for automatic selection (currently a B-tree). Unknown names
  and pins on other types return `400 settings_invalid`. Queries keep their
  usual filters. The old index serves until maintenance publishes the new one.
  During the switch the [namespace report](#namespace-report) can show
  `"status":{"requested":"bitmap","actual":"btree","pending":true}`.
- A change of the `analyzer` of a full-text index is published at once; the index
  is built again by the next maintenance, which publishes it, and the index it
  replaces serves until then ([analyzer](tuning.md#analyzer-of-a-full-text-index)).
  `"full_text": false` drops the index and keeps its analyzer, unused, for when
  the index is switched on again.
- A type is never changed and an attribute is never removed, as that would change
  what the values already stored mean: another type, also an array of another
  element type, is `409 attribute_type_change_refused`, and `null` for an
  attribute is `409 attribute_removal_refused`. Any other setting, a name that
  is not declared or an option the type cannot have is refused as it is for a
  namespace that is created (`409 namespace_settings_fixed`, `400 settings_invalid`).
  A schema change waits up to 10 minutes for the same writer's maintenance turn
  in that namespace to yield. This normally happens after the current step.
  Overdue maintenance keeps its usual priority. For other lease holders the
  writer retries for about 5 s.
  If the lease remains busy, retry the request after `503 busy`.

### Conditions

Setting conditions needs an [API key](identity.md#identityapi_keys) with the
`admin` role besides `write`: whether a condition holds tells something about
a document that the key may not be allowed to read. `conditions` must be an
object. Any other value, including `null`, returns `400 body_invalid` for every
key. An empty object is equivalent to omitting it. A key without `admin` gets
`403 forbidden` for a non-empty object, whatever its values hold.
Invalid JSON, repeated members, excessive nesting and numbers outside the
JSON parser's range return `400 body_invalid` before the role check.
Without `admin`, nesting is counted from the request root. With `admin`,
the parser counts nesting separately for each condition before checking
the filter itself.

The committer tests a condition against the stored document with that `id` when
it applies the change, in the order of publication, so it sees what every
request published before it left, also those it publishes in the same round.
Nothing is decided when the request is accepted. A condition that is not met
skips the change: it writes nothing, and the other changes of the request apply
as they would have. A document that is not there (never written, or deleted)
meets the condition of an upsert, which creates it; a patch or a delete of it is
skipped. A document meets a condition when one of its records does, which for a
row of this API is the row. A stored attribute that is missing is `null`, and
every comparison but `eq` with `null` is false for it
([how](mcp-tools.md#filters)).

An upsert that writes only when the stored `modified` is older than its own:

```json
{"upserts": [{"id": "a1", "text": "Blue shirt", "modified": "2026-02-01T00:00:00Z"}],
 "conditions": {"a1": {"field": "modified", "op": "lt", "value": {"row": "modified"}}}}
```

The answer of a request with a patch or a condition adds `"skipped":q`, the
changes that were skipped, and `upserted`, `deleted` and `patched` count the
changes that applied. The filter is checked as the request arrives: a field,
operator or value it does not allow (a `datetime` whose year in UTC is not
0000–9999 included), a reference to an attribute the namespace does not
declare, a condition for an `id` that is not in the request or a reference to
a row in the condition of a delete is `400 condition_invalid`.
If the writer skips every change in a group of requests and has nothing
else to publish, it checks that it still holds the lease and returns the
counts without advancing the publication sequence. If any change applies,
the counts are those of the publication that holds the request, whatever a
later one writes. Like the counts of patches, these are best effort: a change that a later
request of the same publication replaces or deletes counts as skipped.

`delete_where` and `patch_where` use the same [datetime range comparisons](mcp-tools.md#filters)
as reads. A bound between stored microseconds can select a different document
set than a bound rounded to a whole microsecond.

`delete_where` and `patch_where` need an [API key](identity.md#identityapi_keys)
with the `admin` role besides `write`: how many documents a filter matches, and
whether it matches more than the bound below, tells something about documents
that the key may not be allowed to read. `null` is equivalent to omitting
either member. A key without `admin` gets `403 forbidden` for any other value.
Invalid JSON, repeated members, excessive nesting and numbers outside the
JSON parser's range return `400 body_invalid` before the role check.
As with [conditions](#conditions), the parser counts nesting in
`patch_where.set` separately only for a key with `admin`.

The filters match the documents of this namespace
that the API wrote, whatever their `readers`: the roles are the authorization,
not the row permissions. The committer evaluates each filter once, against the
documents the request is applied to, that is, after every request published
before it, so the last request wins as it does for ids. Each filter must match at most
10,000 documents (`MAX_FILTER_WRITE_DOCUMENTS`) before resolving overlaps.
Even if the deletes would leave fewer patch matches, exceeding either limit
rejects the whole request (`409 rejected`) and changes no document. An attribute
that the request [inferred](tuning.md#inferred-attributes) stays declared.

For each supplied filter the answer includes a document count, even when
zero. An omitted or `null` filter has no count. The answer includes no matched IDs.

- `delete_where_matched` counts all documents matching `delete_where`.
- `patch_where_matched` counts documents matching `patch_where` after excluding
  every match of `delete_where`.

These counts describe matches before changes by ID. They stay with the
request even if a later write in the same publication changes the same IDs.
An explicit upsert or delete wins and still counts separately. For example,
deleting a group and reinserting one of its IDs counts that document both
in `delete_where_matched` and in `upserted`. A patch by ID overrides the
fields it supplies in a filter patch. If the delete filter matched that ID,
the explicit patch is skipped. A failed condition skips only the change by
ID, leaving both filters in effect.

The request is `400 filter_invalid` when a filter
names a field or a value that the namespace's schema does not allow, a
`datetime` whose year in UTC is not 0000–9999 included. The filters of
`query` take the same values ([filters](mcp-tools.md#filters)).

A patch changes the text only together with the `vector` of the new text, which
replaces the stored one; nothing is embedded. A `null` `vector` is as if it was
not given: the stored vector stays. A `vector` without the text is
`400 vector_not_patchable`. A text without a `vector` would keep the embedding of
the old text: it is `400 text_not_patchable` where an
[`[embedding]`](configuration.md#embedding) provider is configured and
`400 embedding_not_configured` where none is. A patch keeps the stored vectors of the vector attributes, and brings none: a vector attribute in a patch is `400 vector_not_patchable`, and the `string` attribute a vector attribute is embedded from is `400 text_not_patchable`, because the stored vector would then disagree with it. Replace the document with an upsert instead.

**Request limits.** A body holds at most 256 MiB (`writer.commit.group_max_bytes` where
that is less; `413 body_too_large`, the body is counted as it arrives) and at most
50,000 rows: upserts, patches and deletes together (`413 too_many_rows`). Its records
must fit `writer.commit.group_max_bytes`, and the stored readers and metadata of its rows, with 512 bytes for each, 1.5 GiB (`413 request_too_large`).

The writer shares one body limit across all namespaces. A small write to
one namespace can finish while another namespace is still uploading.
Send `Content-Length` when you know the size. The writer reserves that much
space before reading the body. Without a length it starts with 1 KiB and
reserves more as chunks arrive. Each reservation rounds up to the next
KiB and takes at least 1 KiB.

New requests wait in order for their initial reservation. A request takes its
place in its namespace's write order when it gets that space, so a slow upload
can delay later writes to the same namespace. If a stream needs more space
than remains free, the writer releases its reservation and returns `503 busy`
with `Retry-After: 1`. Nothing was written. Retry the whole request.

Once the writer starts reading the body, it waits up to 30 seconds each
time it asks for the next chunk or the end of the body. The whole read must
finish within 5 minutes. Exceeding either limit returns `408 request_timeout`
before anything is written.

While a large request waits for embeddings, a small one can proceed. The writer
checks each request against the schema left by earlier requests. A request that
creates a namespace or changes its schema, by its settings or by the attributes
its rows add, is prepared alone, after the ones before it.

A request's applied changes are published together. The writer removes the
data files of a refused request when it answers. For a request with changes
to publish, the answer comes after the publication that holds it is the
served head. A crash before publication leaves the request unapplied.
An answer `503 outcome_unknown` or
`503 unavailable`, a client timeout or a lost connection says nothing about the outcome:
the request was published whole, or it was not and will not be, except that one
whose publication was under way can still appear. `503 busy` says that nothing
was written.

If the writer confirms publication after losing the storage acknowledgment,
it returns the original filter counts. If the namespace is deleted before
the writer can confirm publication, it returns `503 outcome_unknown` even
if the name has already been reused. The write may have reached the old
namespace. Repeating it without an `idempotency_key` can write to the new one.

If the client loses the HTTP response
and sends the request again without an `idempotency_key`, the writer treats it
as a new write. It can overwrite later changes to the same IDs and evaluates
`delete_where` and `patch_where` again, including against newly added documents. Use
[conditions](#conditions) to guard changes by ID. Conditions do not guard
filter writes. The shipped clients never retry a write with an unknown outcome.

Requests are applied in publication order. The last one wins. The writer
publishes requests on the same documents of a namespace, or with a filter
write or settings, in the order it took them in. It may publish others as
each is ready. A request answered `200` is never refused later. A key revoked after a
request was accepted does not cancel it.

### Retrying a write

For a write that must be safe to repeat, obtain a fresh key from the writer
before sending any rows. Use the same API key throughout. The namespace must
already have a content publication. Create it and declare new attributes
separately. A keyed write refuses `settings` and inferred schema changes.

```sh
set -eu
base=https://writer.example.com/v1/namespaces/main
auth="Authorization: Bearer $FYRR_KEY"
key=$(curl -fsS -X POST -H "$auth" "$base/write-key" | jq -er .idempotency_key)
jq -n --arg key "$key" '{
  idempotency_key: $key,
  delete_where: {field: "price", op: "lt", value: 5}
}' > write.json
curl --fail-with-body -sS -H "$auth" -H "Content-Type: application/json" \
  --data-binary @write.json "$base/documents"
```

After a timeout, lost reply, `503 outcome_unknown` or `503 unavailable`, repeat
only the last command with the **same file bytes**. Issuing another key starts
a new operation. Each attempt needs the current `write` grant and namespace
scope, plus `admin` for filters and conditions. A committed retry returns the
original counts even after a restart, a later edit, a content restore or a
freeze. A frozen namespace still refuses new writes. A retry of a committed
write does not run filters or publish again. Concurrent attempts may both prepare
rows and pay for embeddings. Only one can apply. Use conditions as well when
the first application must depend on the current state of a known ID.

Only successful requests get a receipt. A `200` with zero matches or
skipped changes counts as a success. A `409 rejected` leaves the key unused.
If that rejection is lost and the data changes, retrying the same request
can succeed. For example, a filter that matched 10,001 documents can run
after another writer removes one of them.

All callers in a namespace share one window. When the writer groups
requests for publication, it checks every unused key against the same
starting state. A key is valid if at most 16 successful keyed requests
have committed since the writer issued it. The writer records successes
in publication order. A receipt expires after 16 more keyed successes,
including any later in the same group. Unkeyed writes, maintenance,
history cleanup and elapsed time do not consume slots.

Obtain the key just before sending the request. Under load it can expire in
the queue or during a restart. If a key expires or the namespace is deleted
and recreated, the writer refuses the retry. Reconcile against application
state before considering a new write. An expired key cannot tell you whether
the original succeeded.

Issuing a key checks the grant, head and policy without writing storage.
The first keyed success upgrades the serving head from 4.2 to 4.3. Upgrade
all writers first, as older writers refuse that head. The 16 receipts
and generation add at most 8,338 bytes to the serialized head, with no
separate storage objects or history reads. The head CAS publishes counts
and changes together. An entirely skipped keyed group also writes the head
to record the results, without a new content publication.

### Writer errors

Every non-SCIM route of the writer listener (`/v1/*`, `/admin/*` and unknown
paths) answers errors as `application/json` with `{"error":"<code>"}`
(`WWW-Authenticate: Bearer` on `401`, `Retry-After: 1` on retryable `503`).
Only `/scim/v2/*` answers RFC 7644 SCIM error bodies (`application/scim+json`,
`urn:ietf:params:scim:api:messages:2.0:Error`).

| Code | Status | When |
| --- | --- | --- |
| `unauthorized` | `401` | No API key or operator token, or a credential that does not match. |
| `forbidden` | `403` | The key lacks the `write` role or its `namespace_prefix` excludes the namespace, or the request sets `conditions`, `delete_where` or `patch_where` and the key lacks the `admin` role. |
| `not_found` | `404` | `{namespace}` is not a namespace name, the process has no `[namespace.write_api]`, an unknown path on the writer listener (for unknown paths under `/admin/*`, operator authentication and capacity are checked first, answering `401` or `503 busy`), or for a `PATCH` of a namespace, a namespace that does not exist. |
| `method_not_allowed` | `405` | A method that `/v1/namespaces/{namespace}` (`PATCH` and `DELETE`), `/admin/status` (`GET`, answering `Allow: GET`), or a write route (`POST`) does not serve. |
| `request_timeout` | `408` | A write exceeded 30 seconds of inactivity while reading the body or 5 minutes of total body read time. For `PATCH` and `DELETE` of a namespace, the whole body must arrive within 5 seconds. |
| `unsupported_media_type` | `415` | Not `application/json`, or a `Content-Encoding`. |
| `body_too_large`, `too_many_rows`, `row_too_large` (1 MiB), `settings_too_large` (64 KiB), `text_too_large`, `document_too_large`, `request_too_large` | `413` | A limit above. |
| `invalid_argument`, `schema_change_with_rows`, `body_invalid`, `empty_request`, `id_missing`, `duplicate_id`, `text_missing`, `readers_invalid`, `readers_not_enforced`, `vector_invalid`, `vector_not_patchable`, `text_not_patchable`, `embedding_not_configured`, `document_invalid`, `condition_invalid`, `filter_invalid`, `settings_invalid`, `attribute_name_invalid`, `attribute_name_reserved`, `attribute_limit_exceeded` (the name of an [inferred](tuning.md#inferred-attributes) attribute, or one too many), `attribute_undeclared` (a value that infers no type, or a namespace with no publication yet, [inference](tuning.md#inferred-attributes)) and the value codes of [tuning](tuning.md#namespaceattributes) (`attribute_type_mismatch`, `attribute_value_invalid`, `attribute_value_too_large`) | `400` | An `/admin/*` request exceeds its path (4096 bytes) or `If-Match`/`Idempotency-Key` (256 bytes) bound (`invalid_argument`), the body or a row is invalid (an object that names a member twice, at any depth, included: `body_invalid`), or the settings of a namespace to be created are (a schema that is too large or has a bad name, and a `rerank` where the process has no `[namespace.rerank]`, included: `settings_invalid`). `readers_invalid` is a `readers` that is not a list of strings, `null` included; a list with a token that is not a valid `usr:<id>` or `grp:<id>` is `document_invalid`. `readers_not_enforced` is a list of strings in an open namespace, also an empty one: every subject reads every row there, so leave `readers` out or create the namespace with `"write_api": {"open": false}`. |
| `idempotency_key_invalid` | `409` | Key expired, issued for another caller or namespace incarnation, or no longer verifiable. Do not retry under a fresh key without reconciling. |
| `idempotency_key_conflict` | `409` | A retained key committed different request bytes. |
| `idempotency_schema_change` | `409` | A keyed request included settings or would infer an attribute. |
| `namespace_read_only`, `namespace_settings_fixed`, `namespace_not_writable`, `namespace_not_empty`, `namespace_changed`, `rejected` | `409` | The namespace is [frozen](#freezing-a-namespace), has other settings, takes its documents from connectors, is to be created over objects that a deleted namespace left ([delete it](#deleting-a-namespace) again; while a deletion runs, the answer is `503 unavailable`), was replaced by another while the request was prepared, or the committer refused the request (nothing of it is applied). |
| `conditional_delete_unsupported`, `namespace_not_empty` | `409` | Of the `DELETE` of a namespace: the store has no conditional delete, and nothing is deleted; or a listed object is not removed by a delete ([failures](cli.md#namespace-deletion-failures)). |
| `conditional_put_unsupported` | `409` | Of a request that creates the namespace: the store does not honor `If-None-Match: *` or `If-Match` on PUT ([storage](configuration.md#storage)). No namespace is created; use another store. Not retried: no `Retry-After`. |
| `namespace_layout_old`, `storage_root_old` | `409` | The namespace or the local storage root was written under an older contract major; recreate it ([compatibility](operations.md#compatibility)). Not retried: no `Retry-After`. |
| `newer_release_required` | `503` | A newer release wrote the namespace, and this writer is older: it writes nothing until it is [upgraded](operations.md#compatibility). Not retried: no `Retry-After`. |
| `embedding_provider_refused` | `424` | The embedding provider answered `400`, `401`, `403`, `404` or `422` to the request's texts: the writer's `[embedding]` endpoint, model or key is wrong. Nothing is written. Not retried: no `Retry-After`. |
| `embedding_spend_limit_exceeded` | `503` | The embedding calls of the process's write requests reserved its `[embedding] spend` `limit_microusd` ([configuration](configuration.md#embedding)): a write whose texts need embedding is refused until the limit is raised or the process starts again; one that brings its vectors is not. Not retried: no `Retry-After`. |
| `attribute_type_change_refused`, `attribute_removal_refused`, `namespace_not_published` | `409` | The settings give an attribute of the namespace another type, or remove it, or change the schema of a namespace that has no publication yet. |
| `busy`, `unavailable`, `outcome_unknown` | `503` | The writer is busy, storage or the published keys cannot be read (or `/admin/status` finds no serving head yet, or the serving head or the policy of the namespace is damaged or of a newer major), or the answer did not come within 10 minutes: `busy` when the request was withdrawn, with nothing written, and `outcome_unknown` when its publication had begun, or is no longer in the kept history; `Retry-After` is 1. |
