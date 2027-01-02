# HTTP JSON API

> **In short**
>
> - Use this API to call fyrr from your own program. The **reader** answers searches,
>   fetches, aggregates and recall measurements. The **writer** takes documents and
>   freezes or deletes namespaces.
> - Every request carries an [API key](identity.md#identityapi_keys) with the role that
>   its [route](#routes) needs. A signed-in OIDC user can also read.
> - An error is an HTTP status and `{"error":"<code>"}`. Look the code up under
>   [reader errors](#errors) or [writer errors](http-write.md#writer-errors).
> - Two kinds of requests have pages of their own: [Search over HTTP](http-search.md) and
>   [Write documents over HTTP](http-write.md).

## Find what you need

| You want to | Read |
| --- | --- |
| Send a first request | [A first write and a first search](#a-first-write-and-a-first-search) |
| Know which key a route needs | [Routes](#routes) |
| Search, filter and sort | [Search over HTTP](http-search.md) |
| Add, change or delete documents | [Write documents over HTTP](http-write.md) |
| Skip older upserts after a delete | [Versioned deletes](http-write.md#versioned-deletes-needs-v030). Only an upsert can recreate the document. Patches stay skipped. |
| Know why a key gets `401` for a namespace | [Namespaces that do not exist](#namespaces-that-do-not-exist) |
| Load a namespace before its first search | [Prewarm](#prewarm) |
| See, list, freeze or delete namespaces | [Report](#namespace-report), [list](#listing-namespaces), [freeze](#freezing-a-namespace), [delete](#deleting-a-namespace) |
| Read out every document | [Export a namespace](#export-a-namespace) |
| Look up an error or a limit | [Reader errors](#errors), [writer errors](http-write.md#writer-errors), [reader limits](#limits), [write limits](http-write.md#request-limits) |

## A first write and a first search

You need:

- a running writer that takes documents ([setup](http-write.md#set-up-the-writer)),
- a running reader with [`[reader.http]`](reader-writer.md#readerhttp),
- two published API keys: one with the role `write`, and one with the role `read` and at
  least one [reader token](identity.md#reader-tokens) (such as `usr:ann` or
  `grp:engineering`).

To try it on your own machine, start the [local test setup](guides/testing.md). It sets the
four variables that these commands use.

**Write two documents.** The first write creates the namespace `company`. Here each
document names the people and groups that may read it:

```sh
curl -sS "$WRITER/v1/namespaces/company/documents" \
  -H "Authorization: Bearer $WRITE_KEY" -H "Content-Type: application/json" \
  -d '{"settings":{"write_api":{"open":false}},
       "upserts":[
         {"id":"backup","text":"To restore a backup, run the restore job.",
          "readers":["grp:engineering"]},
         {"id":"salaries","text":"The salary bands of the company.",
          "readers":["usr:bob"]}]}'
```

```json
{"upserted":2,"deleted":0}
```

**Search them.** `READ_KEY` acts as `usr:ann` and `grp:engineering`, so it finds `backup`
and never sees `salaries`:

```sh
curl -sS "$READER/v1/namespaces/company/query" \
  -H "Authorization: Bearer $READ_KEY" -H "Content-Type: application/json" \
  -d '{"query":"restore a backup","limit":5,"consistency":"strong"}' |
  jq -r '.hits[].root_id'
```

```text
backup
```

The whole answer is one object with `hits` and `metadata`. The `root_id` of a hit is the
`id` you wrote, and its `source_id` is `_api`. `"consistency":"strong"` makes the search
include every write that was answered before it.
[Search over HTTP](http-search.md) explains both.

**Handle an error.** With a key that lacks the role, the answer is `403` and

```json
{"error":"forbidden"}
```

Branch on the code, not on the status alone: `503 busy` and `503 outcome_unknown` need
[different reactions](http-write.md#retrying-a-write).

## Routes

`{namespace}` is a namespace name: lowercase letters, digits and `-`, at most 63
characters, not starting with `-`. The writer's routes are on its administration listener
(`[writer.serve.admin]`), which has its own address.

| Route | Served by | Roles the key needs | What it does |
| --- | --- | --- | --- |
| `POST /v1/namespaces/{namespace}/query` | reader | `read` | [Searches](http-search.md) |
| `POST /v1/namespaces/{namespace}/fetch` | reader | `read` | [Reads the text of documents](mcp-tools.md#fetch) |
| `POST /v1/namespaces/{namespace}/aggregate` | reader | `read` | [Counts and sums](http-search.md#aggregate) |
| `POST /v1/namespaces/{namespace}/recall` | reader | `admin` and `read` | [Measures the vector index](http-search.md#recall) |
| `POST /v1/namespaces/{namespace}/prewarm` | reader | `read` | [Loads a namespace](#prewarm) before its first query |
| `GET /v1/namespaces` | reader | `admin` or `list` | [Lists namespaces](#listing-namespaces) |
| `GET /v1/namespaces/{namespace}` | reader | `admin` or `list` | [Reports settings, size and indexes](#namespace-report) |
| `POST /v1/namespaces/{namespace}/documents` | writer | `write`, sometimes also `admin` | [Writes documents or changes the schema](http-write.md) |
| `POST /v1/namespaces/{namespace}/write-key` | writer | `write` | [Issues a key for a safe retry](http-write.md#retrying-a-write) |
| `PATCH /v1/namespaces/{namespace}` | writer | `admin` | [Freezes or thaws](#freezing-a-namespace) |
| `DELETE /v1/namespaces/{namespace}` | writer | `admin` | [Deletes the namespace](#deleting-a-namespace) |

The [API reference](api-reference.md) names the body and the answer of each route.
[`schemas/openapi.json`](../schemas/openapi.json) describes them as OpenAPI 3.1. A release
ships that file as `fyrr-openapi-<version>.json`. Lengths of strings in a request are
counted in UTF-8 bytes: see `x-maxUtf8Bytes` beside each `maxLength`.

`GET /metrics` is not on these listeners. The optional
[metrics listener](operations.md#metrics) serves it on its own address, without a
credential. The tool `list_filters` has no JSON route.

### Who may call

- **API keys.** You declare a key with its roles, its readers and an optional
  `namespace_prefix` in the [configuration](identity.md#identityapi_keys), and publish it
  with `fyrr writer keys`. A key without the role, or with a prefix that excludes the
  namespace, gets `403 forbidden`.
- **What a key reads.** The key reads the rows that its `readers` may read. Every namespace
  stores its own copy of these readers, which its writer publishes. So declare the key in
  the configuration of every writer whose namespaces it reads
  ([publish the keys](identity.md#publish-the-keys)).
- **OIDC users** hold `read` only, and only in the configured namespace
  (`namespace.name`). For any other namespace they get `503 authorization_unavailable`.
- **Diagnostics.** [Search diagnostics](http-search.md#executed-search-path) need `admin`
  and `read`.
- **Nobody signed in.** Only [`public_read`](reader-writer.md#public-queries) allows searches
  without a credential, and only in the configured namespace. Such a reader answers
  `403 forbidden` for every other namespace and for the list, also to a valid key.

### Private notes

With [private notes](configuration.md#private-notes) enabled (needs v0.3.0), connect
a separate MCP client to `POST /mcp` on the **writer** administration address. Use a
personal bearer API key. Missing or unknown keys get 401. The writer checks the
`write` role, namespace prefix, expiry and source scope on every request. It requires
exactly one configured reader token of the form `usr:<id>`. A failed permission check
returns 403. The writer refuses `documents` and `write-key` in this namespace to keep
ordinary writes from bypassing ownership.

Use stateless JSON-RPC over HTTP (MCP `2025-11-25`). `tools/list` reports the slot and
text limits. Send either of these `tools/call` requests, with a different request ID
for each call.

```json
{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"put_note","arguments":{"slot":1,"text":"Ship on Monday","client":"editor"}}}
```

```json
{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"remove_note","arguments":{"slot":1}}}
```

A slot belongs to one person across all their keys. Repeating a save replaces the same
document. Removing it frees that slot. The writer sets the only reader, the source
`_api`, the keyed owner hash `added_by` and the supplied `client` label (1–64 ASCII
letters, digits, dots, underscores or hyphens). Success returns `saved` or `removed`.
For `isError: true`, check the text result. Use a configured slot for `note_limit` and
shorten the text for `text_too_large`.

### Requests and answers of the reader

- **Body.** `query`, `fetch` and `aggregate` take the arguments of the
  [MCP tools](mcp-tools.md) as one JSON object, without a wrapper. Some take
  [more members](http-search.md) over HTTP. The body holds at most 1 MiB.
- **Nothing is clamped.** An argument outside the schema or a limit is
  `400 invalid_argument`. So is an object that names a member twice, at any depth, such as
  `{"limit": 1, "limit": 1000}`.
- **Answer.** A `200` body is the `structuredContent` of the tool, with the same
  [`metadata`](mcp-tools.md#response-metadata) as over MCP.
- **Deadline.** `deadline_ms` counts from the arrival of the request.
- **Cancelling.** Close the connection. fyrr cancels the request like a cancelled MCP call.

### Fetch by URI or ID

With [document metadata](http-write.md#document-metadata-needs-v030) (needs v0.3.0),
send `{"uri":"https://example.test/guide/backup"}` to `POST /v1/namespaces/company/fetch`.
Several documents can share a URI. Each reader gets only the documents they may read.
Follow `next_cursor` for more results. To fetch the same API document even after its
URI changes, send `{"source_id":"_api","root_id":"backup"}`.

A document written in [sections](http-write.md#sections-needs-v030) (needs v0.3.0)
returns its visible records in document order. Use the record ID and revision
from a search hit to fetch a window of that passage.

Use the same [filters](mcp-tools.md#filters) for API and connector documents. For example,
`{"field":"project","op":"eq","value":"Ops"}` selects documents in the Ops project.

### Namespaces that do not exist

The reader does not tell a caller without access whether a namespace exists. A namespace
that does not exist, or has no content yet, answers exactly like one whose identity does
not know the caller:

- An API key gets `401 unauthorized`.
- An OIDC user gets `503 authorization_unavailable`.

So check the name, and whether the key is declared for that namespace, before you replace
a key that gets `401`. A key whose prefix allows the name can still tell from the time the
answer takes. A name with characters that are not allowed is `404 invalid_argument`.

The reader checks a request in this order:

1. **Headers:** their size, `Origin` and `Host`
   ([HTTP boundary](http-users.md#http-boundary)). It also refuses a missing token, and one
   that it already knows to be wrong.
2. **Body:** its size and the time it takes to arrive ([limits](#limits)).
3. **Caller:** the token, then the role and prefix of the key.
4. **Request rate** of the caller. It counts per key or user, not per namespace.
5. **Namespace and arguments:** the name, whether the namespace knows the caller, then the
   arguments.
6. **The request itself:** a [free place](#requests-at-once), and the
   [permission checks](architecture.md#authorization).

It reads nothing of a namespace, and opens none, before steps 1 to 4 have passed.

### How many namespaces a reader keeps open

A reader serves every namespace under `<storage root>/namespaces/`, not only the
configured one. It opens a namespace on the first request, with the settings that the
namespace was published with. That request takes longer. [Prewarm](#prewarm) avoids the
wait.

**The configured namespace must have content first.** Until then the reader answers
`503 publication_unavailable` for every namespace, also for those that have content.

- **Eight places.** The reader keeps at most 8 namespaces open besides the configured
  one. For the next one it closes the namespace used least recently that serves no
  request, and waits up to 5 seconds until that one has stopped. When all of them are
  serving requests, the answer is `503 busy` at once.
- **Memory.** All of them share `reader.memory_max_bytes`. When memory is short, the
  reader closes idle namespaces, then serves with the memory that is left. It answers
  `503 busy` when that is not enough to open the namespace.
- **Memory for rights.** The configured namespace has an
  [authorization cache](performance.md#size-the-memory-of-a-reader) of 128 MiB, and each of
  the 8 others has 16 MiB. In a reader with API keys these caches also count toward
  `reader.memory_max_bytes`.
- **Disk.** All of them share the local copy of files at `reader.mirror_path`, up to
  `reader.mirror_max_bytes`. The default path is `$XDG_CACHE_HOME/fyrr/<namespace.name>`,
  or `$HOME/.cache/fyrr/<namespace.name>` when that variable is unset. The oldest files
  that no open namespace uses go first.
- **No room on disk.** The reader may close the idle namespace used least recently, and one
  more if that was not enough. Until there is room it reads from storage. That is slower,
  and the answers are as correct.
- **Idle namespaces cost no requests.** One that served nothing for
  `reader.version_check_interval` makes no storage request. The next request reads its
  current version first, so it takes a little longer.
- **Spend limits** for embedding and reranking count for the whole process, over all
  namespaces.

`/mcp`, `/readyz` and `/admin/refresh` serve the configured namespace alone.

## Write documents

`POST /v1/namespaces/{namespace}/documents` on the writer adds, changes and deletes
documents. [Write documents over HTTP](http-write.md) describes the request, its answer, its
limits and its errors, and [when you may send it again](http-write.md#retrying-a-write).

## Prewarm

`POST /v1/namespaces/{namespace}/prewarm` opens a namespace and copies its files to the
reader's disk, so that the first query does not wait for that.

```sh
curl -X POST https://fyrr.example.com/v1/namespaces/main/prewarm \
  -H "Authorization: Bearer $FYRR_KEY"
```

Send no body, or `{}`. The answer is `202` with an empty body, at once. It says that the
work has started, not that it will succeed. Queries are answered meanwhile.

To see the effect, send a typical query that has hits. `metadata.telemetry.cache` says where
[this one query](mcp-tools.md#telemetry) read from: `cold` means object storage. It says
nothing about files that the query did not need.

The route needs the `read` role and counts against the caller's request rate. It refuses a
caller [like `query`](#namespaces-that-do-not-exist): `401 unauthorized` for a namespace
that does not exist or does not know the key. It opens nothing for a refused caller.

- **No reserved place.** A prewarmed namespace takes one of the
  [8 places](#how-many-namespaces-a-reader-keeps-open), and only a namespace that serves no
  request is closed for it. It can itself be closed before its first query.
- **`503 busy`** means that every place is taken.
- **A later failure shows only in the reader's log:** `telemetry namespace=prewarm_failed`,
  or `generation_preparation=degraded` when memory or disk space ran out. The next query
  opens the namespace again, or reads from storage what is missing.
- **Repeating it is safe.** For a namespace that is loading or warm, it starts nothing new.
  Every request is authorized again, so a published revocation applies to it as to a query.
  That can read the namespace's current version from storage: when the namespace was idle,
  or when the version that the reader knows is two
  [`version_check_interval`](reader-writer.md#reader)s old (one minute by default).
- **`503 storage_unavailable`** means that the reader could not establish the current
  version, for example because the namespace was being replaced. Send the request again.
- **Time limit.** A prewarm ends after 15 minutes. An open or a copy that is still running
  then goes on to its end. After that, the namespace makes no storage request until somebody
  uses it.
- **Changes meanwhile.** The reader loads the newest version. It also loads a namespace that
  was deleted and created again under the name. A prewarm never returns documents, and
  every later request is authorized on its own.

## Namespace report

`GET /v1/namespaces/{namespace}` answers the settings, the size and the index state of the
version that the reader serves. It needs `admin` or `list`, because the numbers are not
filtered by who may read. With `read` alone, and for OIDC users, it is `403 forbidden`. A
key with only `admin` or `list` reads no documents.

```sh
curl -H "Authorization: Bearer $FYRR_KEY" \
  https://fyrr.example.com/v1/namespaces/acme
```

| Field | Meaning |
| --- | --- |
| `namespace`, `publication_id` | The namespace, and the published version that the answer describes. |
| `settings` | The namespace's [settings](configuration.md). |
| `settings.embedding` | The embedding profile or `null` for a [keyword-only namespace](upgrades.md#namespace-formats) (needs v0.3.0). |
| `settings.dense_metric`, `settings.dense_element` | How vectors are compared (`cosine`, `squared_l2` or `dot`) and stored (`f16` or `f32`). Both are fixed when the namespace is created. |
| `settings.attributes` | The typed [attributes](tuning.md#namespaceattributes), name to type. Absent when there are none. |
| `settings.vectors` | The named [vector attributes](tuning.md#namespacevectors). Absent when there are none. |
| `string_indexes` | The index of each string attribute, see below. |
| `read_only` | Whether the namespace is [frozen](#freezing-a-namespace). |
| `rows` | Approximate live rows. A document is one or more rows. |
| `logical_bytes` | Approximate bytes of the data files of those rows, without indexes. |
| `first_published_at` | When content was first published. |
| `last_write_at` | When the version was published. |
| `unindexed` | `rows` and `logical_bytes`, both always `0`: the required scalar and full-text indexes cover every row that is served. |

- **`string_indexes`** has three fields for each attribute. `requested` is the `index`
  setting. `actual` is `"bitmap"`, `"btree"`, or `null` for a scan. `pending` says whether
  the requested index still has to be built.
- **How current it is.** The numbers follow a write once the reader has checked its
  version. `read_only` can be newer than the rest, because a freeze publishes no new
  version.
- **Cost.** The report reads nothing from storage. A namespace that is not open yet is
  opened first.
- **Vector indexes** can leave rows out, and `unindexed` does not count them. The
  `unindexed_rows_scanned` of a search counts the rows that this one search scanned outside
  the vector index.

## Listing namespaces

`GET /v1/namespaces` answers the names under `<storage root>/namespaces/`, in name order. It
needs `admin` or `list`.

```sh
curl -H "Authorization: Bearer $FYRR_KEY" \
  "https://fyrr.example.com/v1/namespaces?prefix=acme"
```

```json
{"namespaces":["acme","acme-eu"]}
```

- **`prefix`** keeps the names that start with it: lowercase letters, digits and `-`, at
  most 63 characters. An unknown or repeated query parameter is `400 invalid_argument`.
- **A key with a `namespace_prefix`** sees only names that start with that prefix, whatever
  `prefix` asks for.
- **More than 10,000 names** are `400 too_many_namespaces`. Narrow `prefix`, or ask for
  [pages](#namespace-pages).
- **A listed name may hold no namespace.** A name stays while any object exists under it: an
  unfinished [deletion](cli.md#namespace-deletion-failures), a stray object, or on
  [local storage](configuration.md#local-storage) the empty directory of a deleted
  namespace.
- **On the command line,** `fyrr writer namespace list [--prefix P]` gives the same list. It
  needs no key, shows every name and has the same limit of 10,000.

**Cost and S3 rights.** The route reads no rows and opens no namespace. Each S3 page is
one LIST, also for an empty result, and holds up to 1,000 names and loose objects
together. When the key's prefix and `prefix` exclude each other, the list is empty without
a request. S3 gets the longer prefix right after `namespaces/`, so `acme` matches both
`acme` and `acme-west`. If your policy restricts `s3:ListBucket` by
[`s3:prefix`](https://docs.aws.amazon.com/AmazonS3/latest/userguide/amazon-s3-policy-keys.html),
allow these partial prefixes. A policy for the exact directory alone can refuse them.

### Namespace pages

1. Ask for `GET /v1/namespaces?prefix=acme&page_size=1000`. `page_size` is 1–1,000.
2. If the answer has a `next_cursor`, append `&cursor=<next_cursor>` to the **original** URL
   and ask again. Do so even when `namespaces` is empty.
3. Stop when `next_cursor` is absent.

- **A cursor lives 15 minutes** from the first page, also across a restart of the reader. It
  needs a `page_size`.
- **Change nothing between pages:** not the storage URI, the hashing key, the API key, its
  prefix, `prefix` or `page_size`. fyrr checks the key again for every page.
- **`409 stale_cursor`** means that the cursor expired or does not match. Discard what you
  have and start again.
- **`503 storage_unavailable`** leaves the cursor as it is. Ask for the same URL again. If
  that keeps failing, start from the first page.
- **Pages are no snapshot.** Namespaces created or deleted meanwhile can change later pages.
  For a complete list, keep the names unchanged until the last page. A name that was
  deleted and created again looks the same.
- **Order.** Pages follow the order of the storage. On S3, `acme-west` can come before
  `acme`, and a loose object can take a slot of a page. Local storage uses the order of the
  file system and reads up to 1,000 directory entries, and one more, for each page. A change
  of the directory makes the cursor stale.
- **Clients.** The page iterators of the Python and TypeScript clients follow the storage
  order. Their name iterators collect all names and sort them.
- **On the command line,** use `--page-size` and `--cursor`. Its cursors do not work over
  HTTP, and the other way round.

## Freezing a namespace

Freeze a namespace to stop writes while readers go on. Send this to the **writer**, with a
key that has the `admin` role:

```sh
curl -X PATCH https://writer.example.com/v1/namespaces/main \
  -H "Authorization: Bearer $FYRR_KEY" -H "Content-Type: application/json" \
  -d '{"read_only": true}'
```

```json
{"namespace":"main","read_only":true,"changed":true}
```

`{"read_only": false}` thaws it. `changed` is `false` when the namespace was already so. On
the command line, run `fyrr writer namespace read-only true` (or `false`). `503 busy` means
that the writer is publishing: send the request again. The
[other errors](http-write.md#writer-errors) are those of the writer.

While the namespace is frozen:

| What | Does it work? |
| --- | --- |
| Searches and fetches | Yes |
| Document writes | No: `409 namespace_read_only`, also for a write that was accepted but not published before the freeze |
| Connector syncs of content and listings | No: they fail with `namespace_read_only` |
| Connector syncs of permissions and members | Yes, and they are published. So **a revoked right still takes effect** |
| Maintenance, retiring and purging a source, restore, thawing | Yes |

**With the write API,** no document write is published once the freeze is answered.

**With connectors,** the namespace is not quiet yet at that moment. Batches that a sync had
already stored are still published. A sync that checked the namespace right before the freeze
can also store one more batch. Permissions, members and maintenance go on publishing. To
stop every change, stop the writers too.

**Before you copy a namespace** you do not have to freeze it.
[`fyrr writer namespace copy`](backup.md#backup-and-copy) copies the version that is current
when it starts. To make sure that this version holds everything that connectors read before
the freeze:

1. Freeze the namespace.
2. Wait one minute. A sync can hold its right to store a batch that long.
3. Wait until `fyrr writer status` shows `"pending_envelopes": 0`.
4. Copy.

## Deleting a namespace

**This removes the namespace and all its data.** Send the request to the **writer**, with a
key that has the `admin` role, and repeat the name in the body:

```sh
curl -X DELETE https://writer.example.com/v1/namespaces/main \
  -H "Authorization: Bearer $FYRR_KEY" -H "Content-Type: application/json" \
  -d '{"namespace":"main"}'
```

`{"deleted":true}` comes when every object is gone. The deletion waits twice for a
one-minute lease to expire, so **set the client timeout above two minutes**.
[`fyrr writer namespace delete`](cli.md#fyrr-writer) does the same on the command line and
lists what it removes.

### If a deletion does not finish

- **`503 busy`** comes at once, for example right after a write. Nothing was deleted. Send
  the request again.
- **A client timeout does not cancel the deletion.** It goes on in the writer.
- **A second delete takes the first one over,** also one from the command line, and waits the
  two minutes again. The first one then stops with `409 namespace_not_empty` or
  `503 unavailable` and removes nothing more. On the command line these are
  `namespace_deleting` and `storage_unavailable`.
- **`409 namespace_not_empty`** otherwise means that objects remain. Delete the namespace
  again before you create it anew. If the same object stays, see
  [deletion failures](cli.md#namespace-deletion-failures).
- **`409 conditional_delete_unsupported`** means that the storage cannot delete safely.
  Nothing was deleted.

## Export a namespace

This script writes every document that the token may read to `export.jsonl`, one hit for
each line. It needs `curl`, `jq` and `mktemp`. It asks for metadata only: read the text of a
document with [`fetch`](mcp-tools.md#fetch).

```sh
url=https://fyrr.example.com/v1/namespaces/main/query
output=$(mktemp ./export.jsonl.XXXXXX) || exit 1
trap 'rm -f "$output"' EXIT
last=null publication=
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
  seen=$(printf '%s\n' "$page" | jq -er '.metadata.publication_id') || exit 1
  [ "$seen" = "${publication:=$seen}" ] || { echo "The content changed. Start again." >&2; exit 1; }
  count=$(printf '%s\n' "$page" | jq -e '.hits | arrays | length') || exit 1
  [ "$count" -gt 0 ] || break
  printf '%s\n' "$page" | jq -c '.hits[]' || exit 1
  last=$(printf '%s\n' "$page" | jq -c '.hits[-1] | {source_id, root_id}') || exit 1
done > "$output" || exit 1
mv -f "$output" export.jsonl
```

- **One version.** The script stops when new content is published while it runs, because the
  export would mix two versions. Start it again. If the content never rests that long,
  [freeze the namespace](#freezing-a-namespace) first.
- **Rights.** Do not change what the caller may read while the script runs. It cannot notice
  that.
- **Order.** It reads pages of at most 1000 hits, sorted by the document key, and asks for
  the key after the last one it got ([how it works](mcp-tools.md#paging-and-scanning)). So
  it gets each document once, also when `reader.max_response_bytes` makes a page shorter.
- **On a failure** the script stops, and a previous `export.jsonl` stays as it was.
- **`503 busy`** can mean that one hit alone is larger than `reader.max_response_bytes`.
  Then a repeat or a lower `limit` does not help. Raise the setting. A search of your own
  can also ask for fewer [fields](http-search.md#returned-fields).

## Errors

These are the errors of the **reader**. The writer has [its
own](http-write.md#writer-errors). The body is `{"error":"<code>"}`, for example
`{"error":"rate_limited"}`.

Searches, fetches and the other reads change nothing, so you can always send them again.
Wait for the seconds in `Retry-After` first: 60 after `429` and 1 after `503`.

| Code | Status | What it means | What to do |
| --- | --- | --- | --- |
| `me_requires_linked_account` | `400` | [`me`](mcp-tools.md#find-your-own-documents-needs-v030) needs a linked person (needs v0.3.0). | Sign in with a linked account or omit `me`. |
| `namespace_has_no_vectors` | `400` | A [keyword-only namespace](upgrades.md#namespace-formats) has no vectors (needs v0.3.0). | Search with words and omit vector options. |
| `invalid_argument` | `400` | The body or an argument is invalid. | Correct the [member](#which-member-failed) that the answer names. |
| `invalid_argument` | `404` | `{namespace}` is not a [namespace name](#routes). | Correct the name. |
| `invalid_argument` | `413` | The body is over 1 MiB. | Send a smaller body. |
| `invalid_argument` | `403` | The request has an `Origin` header, as browsers send it. | Call the reader from a server, not from a web page. |
| `scan_limit_exceeded` | `400` | An [aggregate](http-search.md#aggregate) exceeds `reader.filter_count_max_rows`. | Narrow the filter, for example to one source. |
| `too_many_namespaces` | `400` | A [list](#listing-namespaces) without pages matches more than 10,000 names. | Narrow `prefix`, or use [pages](#namespace-pages). |
| `unauthorized` | `401` | The token is missing or not valid, or the namespace does not know the key. | Check the key and [the name](#namespaces-that-do-not-exist). `WWW-Authenticate` comes with it. |
| `forbidden` | `403` | The key lacks the role, or may not act in this namespace. | Use a key with the [role](#routes) and a prefix that fits. |
| `host_mismatch` | `403` | The `Host` header is not that of `public_url`. | Correct the proxy ([HTTP boundary](http-users.md#http-boundary)). |
| `deadline_exceeded` | `408` | The deadline passed, while waiting or while running. Or the body took longer than 5 s to arrive. | Raise `deadline_ms`, or ask for less. For a slow body `deadline_ms` does not help: send it faster. |
| `stale_cursor` | `409` | A cursor expired or no longer fits, see [below](#stale-cursors). | Start again without the cursor. |
| `embedding_provider_refused` | `424` | The provider refused the text of an `exact` or `retrieval: "vector"` query. | Correct the endpoint, model or key in the reader's `[embedding]`. The same request fails until then. |
| `rate_limited` | `429` | A user, group, key or reader used up its [requests per minute](#limits), or too many cancellation notices came. | Wait for `Retry-After`. |
| `cancelled` | `499` | The request was cancelled. The caller has normally gone. | Nothing. |
| `busy` | `503` | The reader is at a limit, see [below](#when-the-reader-is-busy). | Wait and send it again. |
| `authorization_unavailable` | `503` | The rights of the caller cannot be decided. | Send it again. If it stays, check the caller's account and the published identity. |
| `publication_unavailable` | `503` | Nothing has been published yet in the configured namespace, and the reader waits for it. `/readyz` also answers this when the last check for a new version failed. | Publish something in that namespace: `fyrr writer commit`, or a first write. The reader finds it by itself. |
| `storage_unavailable` | `503` | Storage cannot be read, or something inside failed that has no code here. With an API key also: no key was ever published. | Send it again. For an API key, check that [`fyrr writer keys`](identity.md#publish-the-keys) ran. The reader's log names the cause ([Monitoring](operations.md#monitoring)). |
| `incompatible_index` | `503` | The published index does not fit this reader. | Compare the releases of writer and reader ([compatibility](upgrades.md#compatibility)). |

- **A provider that refuses the text** of a default (hybrid) query is no error. The query
  answers from the text index, with `degraded: ["dense"]` in its metadata.
- **`storage_unavailable`** also comes when the version check of a
  [`strong`](http-search.md#consistency) request failed, or when an embedding provider is
  down and the query cannot do without it.
- **`504`** means that a request took longer than 301 seconds.
- **No body at all** comes with `404` for a route that the reader does not have, and `405`
  for a method that the route does not take. `431` for headers that are too large comes with
  or without one.

The [HTTP boundary](http-users.md#http-boundary) describes the checks before a route, and
[MCP tools](mcp-tools.md#errors) the same codes over MCP.

### When the reader is busy

`busy` means a limit on concurrency, queue length, cancellations or memory, or no room for
another rate counter. Most of these pass, so wait and try again. If a request fails with
`busy` on its own, on a quiet reader, a repeat does not help:

- One hit is larger than `reader.max_response_bytes`. Ask for less
  [output](http-search.md#returned-fields), or raise the setting.
- The scan needs more memory than `reader.dedup_max_bytes`, or an
  [aggregate](http-search.md#aggregate) more than its allowance. Narrow the request, or
  raise the setting.

### Which member failed

A `400 invalid_argument` for `query`, `fetch`, `aggregate` or `recall` also names the member
when it can, as a path in the request:

```json
{"error":"invalid_argument","member":"caps[1].max"}
```

It never holds a value from your request. With several mistakes, it names the first one
that the reader finds. Two details:

- **`boosts`.** It names the member, such as `boosts[0].weight`, `boosts[0].function` or
  `boosts[0].origin`. For a term with a wrong shape it names only `boosts[0]`, and for a
  wrong number of terms `boosts`.
- **Broken JSON** names nothing. [MCP tools](mcp-tools.md#errors) lists the other cases
  without a name.

### Stale cursors

- A cursor of the [namespace list](#namespace-pages) expired, or does not match the request
  or the directory.
- A cursor of [`fetch`](mcp-tools.md#fetch) expired, is malformed, belongs to another caller
  or namespace, or refers to content that has changed.
- A cursor of an [identifier search](http-search.md#every-use-of-a-name) is malformed or
  belongs to another caller or namespace, or the request, the publication or the caller's
  rights to the records before it changed.

## Request limits

**Writer uploads (needs v0.3.0).** One writer takes up to 16 uploads across all namespaces.
They share 256 MiB or `writer.commit.group_max_bytes`, whichever is smaller. Preparation
has the same amount of space separately. A complete write can wait for preparation space,
schema checks, embeddings, earlier complete writes and the namespace lease. It can pass
an unfinished upload. If both touch the same document, the late upload gets `503 busy`
with `Retry-After: 1`. See [write limits](http-write.md#request-limits) and
[order and waiting](http-write.md#order-and-waiting).

## Limits

These limits hold for every route of the **reader**, `/mcp` included. The writer has
[request limits](http-write.md#request-limits) of its own. [Limits](limits.md) lists the
bounds of single arguments.

| What | Limit | Beyond it |
| --- | --- | --- |
| Open connections | 256 | `503 busy` with `Retry-After: 1`, see [below](#connections). |
| Requests of one namespace | `reader.concurrency` and a queue, see [below](#requests-at-once) | `503 busy`, or `408 deadline_exceeded`. |
| Requests per minute | 120 per user or key, 1,200 per reader by default, optional [group limit](reader-writer.md#request-limits) (needs v0.3.0) | `429 rate_limited` |
| Deadline | `deadline_ms`, default 10 s, at most 300 s | `408 deadline_exceeded` |
| Body | 1 MiB | `413 invalid_argument` |
| Arrival of the whole body | 5 s | `408 deadline_exceeded` |
| Headers | 64 fields, 32 KiB | `431`, with an empty body or `invalid_argument` |
| Reading the headers, and each write of the answer | 5 s without progress | The connection is closed. A client that stops reading loses the answer. |
| Rest of a body after the answer | 30 s in all, 5 s without data | The connection is closed, see [below](#answers-before-the-body-has-arrived). |
| Cancellation notices to `/mcp` at once | 8 | `503 busy` |

When there is no room for more rate counters, callers that already have one go on within
their limits. Others get `503 busy`. A caller that has used up a limit gets `429` in any
case.

### Connections

A connection serves one request at a time (HTTP/1). The reader takes 256 connections, but
only 64 while it waits for the first publication. The listeners for administration and
metrics take 64 each.

An extra connection gets `503 busy`. The reader closes it without an answer in two cases:

- The refusal is not finished within 200 ms, for example because the client sends nothing.
- As many refusals are already in progress as the listener takes connections.

### Requests at once

[`reader.concurrency`](reader-writer.md#reader) is the number of requests that work at the
same time in one open namespace. The default is one for each CPU thread, from 8 to 32, or 8
with `embedding.reader_live`. The scheduler admits up to twice that number.

More HTTP requests wait for a place: four times `concurrency`, but at least 48 and at most
64. They wait for up to 800 ms or until their `deadline_ms`.

### Answers before the body has arrived

The reader can answer before it has read the whole body, for example with a refusal. It
sends the answer at once, then reads and drops the rest, so that a client that is still
sending gets the answer. A client that sends for longer than the limit can see a reset.

With `Expect: 100-continue`, the reader may answer without `100 Continue`, and then does not
wait for the body. So wait for the answer before you send the body.
