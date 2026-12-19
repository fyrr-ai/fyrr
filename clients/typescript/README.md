# fyrr-client

A TypeScript client of the [fyrr](https://github.com/fyrr-ai/fyrr) HTTP API.
It uses `node:http` and `node:https`, needs Node.js 22 or newer and has no
runtime dependencies.

**Server runtimes only.** The reader refuses requests with an `Origin`
header, which browsers add to cross-origin requests.

## Fetch a match at its original revision

Use a key with `read` and access to the documents. In the batch below,
`backup` in `📦 backup guide` spans Unicode codepoints `[2, 8)`. Pass the
highlight offsets straight back to the reader. JavaScript string indexes
count UTF-16 code units and would be off by one after the emoji.

```ts
import { Client } from "fyrr-client";

const client = new Client({ readerUrl: process.env.READER!, apiKey: process.env.FYRR_READ_KEY! });
const found = await client.query("notes", {
  query: "backup", fields: { highlights: true }, consistency: "strong",
});
for (const hit of found.hits) {
  const [start, end] = hit.excerpt?.highlights?.[0] ?? [];
  if (start === undefined || end === undefined) continue;
  const { source_id, root_id, record_id, revision } = hit;
  const page = await client.fetch("notes", {
    source_id, root_id, window: { record_id, revision, start, end }, consistency: "strong",
  });
  if (!page.document_changed) {
    const passage = page.documents[0]?.records[0]?.text;
  }
}
```

An edit sets `document_changed` and returns no passage. Query again to get a
new revision. A missing or denied document gives an empty `documents` array.
To continue a longer fetch, pass its non-null `next_cursor` as
`await client.fetch("notes", { cursor, consistency: "strong" })`.
On `FyrrError` with code `stale_cursor` (409), restart without the cursor.

## Write several ready rows

This first write creates a private namespace. Set `readers` to the intended
reader tokens (`usr:admin` in the guides) and use a key with `write`.

```ts
import { Client } from "fyrr-client";

const writer = new Client({
  readerUrl: process.env.READER!, writerUrl: process.env.WRITER!,
  apiKey: process.env.WRITE_KEY!, timeoutMs: 630_000,
});
const upserts = [
  { id: "a", text: "📦 backup guide", readers: ["usr:admin"] },
  { id: "b", text: "📦 backup plan", readers: ["usr:admin"] },
];
const counts = await writer.write("notes", { settings: { write_api: { open: false } }, upserts });
// counts.upserted === 2 and counts.deleted === 0
```

One request is atomic. If the response is lost, check what was applied
before deciding whether to retry. A blind retry can overwrite a later edit.
Stay within 50,000 rows and 256 MiB per body (less if
`writer.commit.group_max_bytes` is lower), 1 MiB per row and 16 KiB of
text per row. See the [write limits](https://github.com/fyrr-ai/fyrr/blob/main/docs/http-api.md#write-documents).

## Send a finite set of ready upserts

Use `upsertBatches` only when each request can commit independently.
Pass rows that are ready now. A live stream that waits for the next change
can hold up an earlier row. Keep changes that must be atomic in one `write`.
When readers must see one change before another, wait for the first
`write` to succeed before sending the next.

These edits target a private namespace with an integer `version` attribute.
Conditions need `admin` and `write`. Each request carries only the conditions
for its IDs. The second edit of `a` starts a new request and is skipped if
version 2 is already stored.

```ts
import { Client, upsertBatches } from "fyrr-client";

const writer = new Client({
  readerUrl: process.env.READER!, writerUrl: process.env.WRITER!,
  apiKey: process.env.ADMIN_KEY!, timeoutMs: 630_000,
});
const ready = [
  { id: "a", text: "new guide", version: 2, readers: ["usr:admin"] },
  { id: "b", text: "plan", version: 1, readers: ["usr:admin"] },
  { id: "a", text: "old guide", version: 1, readers: ["usr:admin"] },
];
let confirmed = 0;
for (const request of upsertBatches(ready, {
  maxRows: 1000, maxBytes: 8 * 1024 * 1024,
  conditions: { a: { field: "version", op: "lt", value: { row: "version" } } },
})) {
  const result = await writer.write("edits", request);
  const skipped = Number(result.skipped ?? 0);
  confirmed += Number(result.upserted) + skipped;
  console.log(confirmed, "processed,", skipped, "skipped in this request");
}
```

The limits shown are the defaults. Set positive whole numbers up to 50,000
rows and 256 MiB. The byte limit covers the UTF-8 JSON body with conditions.
Lower it if the writer has a smaller limit. If you add an `idempotency_key`
after batching, leave room for that field in each request.
A row over 1 MiB or one that cannot fit alone raises `RangeError`.
Earlier successful requests stay committed. If a response is lost or the
writer returns `outcome_unknown`, the loop stops. Check whether that request applied
before deciding where to resume.

## Methods

| Method | Route | Served by |
| --- | --- | --- |
| `listNamespaces(prefix?, { pageSize, cursor }?)` | `GET /v1/namespaces` | reader |
| `describeNamespace(namespace)` | `GET /v1/namespaces/{namespace}` | reader |
| `deleteNamespace(namespace)` | `DELETE /v1/namespaces/{namespace}` | writer |
| `query(namespace, request)` | `POST /v1/namespaces/{namespace}/query` | reader |
| `fetch(namespace, request)` | `POST /v1/namespaces/{namespace}/fetch` | reader |
| `aggregate(namespace, request)` | `POST /v1/namespaces/{namespace}/aggregate` | reader |
| `recall(namespace, request)` | `POST /v1/namespaces/{namespace}/recall` | reader |
| `prewarm(namespace)` | `POST /v1/namespaces/{namespace}/prewarm` | reader |
| `patchNamespace(namespace, request)` | `PATCH /v1/namespaces/{namespace}` | writer |
| `issueWriteKey(namespace)` | `POST /v1/namespaces/{namespace}/write-key` | writer |
| `write(namespace, request)` | `POST /v1/namespaces/{namespace}/documents` | writer |
| `iterNamespacePages(prefix = "", { pageSize = 1000 })` | `GET /v1/namespaces`, in storage order | reader |
| `iterNamespaces(prefix = "", { pageSize = 1000 })` | `GET /v1/namespaces`, sorted by name | reader |
| `iterDocuments(namespace, { filter, pageSize = 1000, consistency })` | `query`, by the document key | reader |

The key is stripped of surrounding whitespace, so one read from a file works;
a key with a space, a control character or a non-ASCII character is refused
with a `TypeError` that does not show it. The key is kept in a private field:
`console.log(client)`, `util.inspect` and `JSON.stringify` do not show it, and
no error carries it. A URL that is not a plain `http` or `https` base URL (one
with a user or password, a query or a fragment), and a timeout or retry count that
is not a number in range, are refused when the client is made.

`writerUrl` is optional: a client without it rejects the writer routes. The API
key (or OIDC access token) needs the role of each route
([API reference](https://github.com/fyrr-ai/fyrr/blob/main/docs/api-reference.md)).

`fetch`, `aggregate` and `prewarm` need `read`. The empty `202` from `prewarm`
returns `undefined` and means the reader accepted background work. Warming
can still fail. `recall` needs both `admin` and `read`. With `admin`, pass
`{"read_only": true}` to `patchNamespace` to freeze writes or
`{"read_only": false}` to thaw them. The response includes `read_only` and
`changed`, which is false if the state was already as requested.

## Types

Requests and responses are the interfaces of `src/models.ts`, exported from the
package and generated from
[`schemas/openapi.json`](https://github.com/fyrr-ai/fyrr/blob/main/schemas/openapi.json).
A request is a plain object and an answer is the decoded JSON, which is not
validated: a server newer than the package may add fields.

**Large integers.** An integer in an answer that a `number` cannot hold exactly
(beyond ±2^53 − 1) is a `bigint`; every other integer is a `number`. The 64-bit
fields are typed `number | bigint` for that reason. A `bigint` in a request is
written as the exact integer. A row of a write
(`WriteRow`) has `id`, `text` and any declared attribute. After a change of the
OpenAPI file, regenerate the models and review the diff:

```sh
cd clients/typescript && npm run generate
```

The workflow of the client fails when `src/models.ts` is stale
(`npm run check:models`).

## Connections and timeouts

The clients of a process share keep-alive agents of `node:http` and
`node:https`, so connections are reused and there is nothing to close. The
transport asks for `Accept-Encoding: identity` and refuses an answer with another
`Content-Encoding`, or a `101`, with an error. It sends each request once: it follows no redirect and repeats nothing,
a `421` included, so only the retry policy below ever sends a request again. Pass
your own `transport` (a function from a request to a response, which may wrap
the exported `nodeTransport`) to use a proxy. The default `timeoutMs` is **30,000**, above the 10 seconds that
the server gives a read before it answers `408 deadline_exceeded`
(`deadline_ms`), and it applies to each attempt. A request with a longer
`deadline_ms` (at most 300,000) needs a larger `timeoutMs`. With the default
transport it is a whole number of milliseconds from 1 to 2,147,483,647 (about
24.8 days), the longest delay a Node.js timer keeps; the constructor refuses any
other value with a `RangeError`, and so does `nodeTransport` before it sends
anything. Your own transport gets any `timeoutMs` of at least 1. A write is answered
when readers serve it, and the server may take up to 10 minutes for that before
it answers `503 busy` or `503 outcome_unknown`. A client that writes large batches should set
a larger `timeoutMs`. `deleteNamespace` is answered after the writer waited two
minutes
([deleting a namespace](https://github.com/fyrr-ai/fyrr/blob/main/docs/http-api.md#deleting-a-namespace)),
so its answer is waited for at least 150,000 milliseconds, or `timeoutMs` when that
is longer; its connection, TLS included, is waited for `timeoutMs` (a transport of
your own gets it as `connectTimeoutMs`). With
the default transport, a connection (TLS included) not made within the timeout fails
with `ETIMEDOUT` from `connect`, and a write is retried on it, as nothing was sent;
any other timeout of a write is raised (below).

## Retries

A **read** (`query`, `fetch`, `aggregate`, `recall`, `prewarm`,
`listNamespaces`, `describeNamespace` and the paging
helpers) is retried up to `maxRetries` times (default 3) on a connection error,
a timeout, and the statuses 408, 429 and 5xx. The wait is `backoffMs`
milliseconds (default 500) doubling with each attempt, at most 30 seconds, with
jitter. When the answer has `Retry-After`, the client waits that long instead
(at most 120 seconds; a longer `Retry-After` is raised with `retryAfterMs` set,
not waited for). A request that is wrong, such as a header with an invalid character, and
a TLS certificate error are not retried.

For `write`, `patchNamespace` and `deleteNamespace`, a lost answer does
not say whether the change applied. A repeat could overwrite a later change to the same ids,
evaluate `delete_where` against newer documents, or delete a namespace that was
created again ([guarantees](https://github.com/fyrr-ai/fyrr/blob/main/docs/guarantees.md)).
They are retried only when the request provably did not reach the server (the
connection could not be made: `ECONNREFUSED`, `ENOTFOUND`, `EAI_AGAIN`,
`EHOSTUNREACH`, `ENETUNREACH` or `ETIMEDOUT` from `connect` or `getaddrinfo`; the
same codes from `read` come after the request was written and do not count): no
answer, not even a `429` from a proxy, proves that it was not applied. A write that sets a non-empty `conditions` is **never** retried.
Every other failure, a timeout or `503 outcome_unknown` included, is raised for
the caller to decide.

For a [retryable write](https://github.com/fyrr-ai/fyrr/blob/main/docs/http-api.md#retrying-a-write),
call `issueWriteKey(namespace)` once and include the returned `idempotency_key`
in the request. Repeat the identical request explicitly within the retry
window. Key issuance retries only an unsent request. A key does not change
the automatic retry policy for writes.

The last answer is raised as `FyrrError` (`status`, `code`, `retryAfterMs`); a
connection error or a timeout is raised as the error of `node:http`, as the
connect timeout above, or as the `TimeoutError` of the timeout.

## Paging

`iterDocuments` scans a namespace by the document key in pages of `pageSize`
(at most 1000) and yields every document the key may read once, as the hits of
a `query` with `output: "metadata"`; read the text with `fetch`. Pages are not
a snapshot: documents written during the scan may or may not appear. `filter`
narrows the scan. The filter can have up to 58 nodes in 15 levels. The iterator
reserves six nodes and one level for the next page and rejects larger filters
before reading the first page.

`iterNamespacePages` streams matching namespaces in storage order. It yields
each page, even an empty one, and follows `next_cursor` until the server omits it.
For name order, `iterNamespaces` collects all matching names and sorts them
before yielding the first. Both iterators default to 1000 names per page.
Upgrade readers before using either iterator. Complete the export within
15 minutes of the first page. If the cursor becomes stale, discard the
partial export and restart. Keep namespace names stable during the export.

```ts
for await (const page of client.iterNamespacePages("team-", { pageSize: 100 })) {
  for (const name of page.namespaces) console.log(name);
}
```

For one page, call `listNamespaces` with a `pageSize` from 1 to 1000. To continue,
pass `next_cursor` as `cursor` with the same prefix and page size. Omit the prefix
or pass `""` to list all names. A stale cursor raises `FyrrError` with status 409
and code `stale_cursor`. Without a page size or cursor, `listNamespaces` returns
the sorted list in one request or raises `too_many_namespaces` above 10,000 names.

## Tests

The tests run with `node --test`. Those of `tests/deployment.test.ts` start a
local `file://` deployment with `examples/guides/start` and need the full
`fyrr` binary on `PATH` (`cargo build -p fyrr`, then `target/debug`); the others
need nothing. In a checkout:

```sh
cd clients/typescript
npm ci
npm run typecheck && npm run check:models && npm test
```

The [`typescript-client` workflow](https://github.com/fyrr-ai/fyrr/blob/main/.github/workflows/typescript-client.yml)
runs these on Node.js 24.21.0, the version of `.node-version`.
