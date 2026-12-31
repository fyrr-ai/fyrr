# fyrr client for TypeScript

> **In short**
>
> - `fyrr-client` calls the [fyrr HTTP API](../../docs/http-api.md) from Node.js: it
>   searches, reads, writes and deletes documents.
> - It reuses connections, repeats failed reads, and splits large loads into requests.
> - It does not start fyrr, check your requests or answers against the schema, or repeat a
>   write that may already have been applied. It does not work in a browser: the reader
>   refuses requests with an `Origin` header.

The [Python client](../python/README.md) has the same methods, and a page in the same order.

## Install

You need Node.js 22 or newer. To install from a checkout of the fyrr repository,
build the package once in the checkout:

```sh
cd /path/to/fyrr/clients/typescript
npm ci
npm run build
```

Then install it in the directory of your program:

```sh
npm install /path/to/fyrr/clients/typescript
```

npm links to the checkout, so keep it. For a copy, run `npm pack` in the checkout and install
the `.tgz` file. The client has no runtime dependencies.

## First write and search

This example needs [`fyrr` on `PATH`](../../docs/deployment.md#install-fyrr). In bash, from
the root of the checkout, start a private fyrr. The [testing
guide](../../docs/guides/testing.md) explains what runs:

```sh
source examples/guides/start
```

It sets `READER`, `WRITER` and `ADMIN_KEY`. The examples use a trusted administrator
with `read`, `write` and `admin` and no `sources` restriction. Keep this key out of
workers and loaders. Small writes need `write`. Filters and conditions also need `admin`.

In the same shell, change to the directory of your program. Save this as `first.mts`
and run it with `node first.mts`. Node.js runs TypeScript directly from version 22.18:

```ts
import { Client } from "fyrr-client";

const client = new Client({
  readerUrl: process.env.READER!,
  writerUrl: process.env.WRITER!,
  apiKey: process.env.ADMIN_KEY!,
  timeoutMs: 630_000, // a write can take over 10 minutes
});

const counts = await client.write("notes", {
  settings: { write_api: { open: false }, attributes: { version: "int" } },
  upserts: [
    { id: "a", text: "The backup job runs at night.", version: 1, readers: ["usr:admin"] },
    { id: "b", text: "The deploy needs two approvals.", version: 1, readers: ["usr:admin"] },
  ],
});
console.log(counts);

const first = await client.query("notes", { query: "backup", limit: 1, consistency: "strong" });
console.log(first.hits[0]?.root_id);
```

```text
{ upserted: 2, deleted: 0 }
a
```

- **The first write creates the namespace** `notes`, a separate set of documents.
  `settings` declares its attribute `version`.
- **`readers` decides who finds a document.** `ADMIN_KEY` acts as `usr:admin`. With
  `open: false`, the default outside this setup, nobody reads a document without `readers`.
- **`root_id`** in a hit is the `id` that you wrote.

The examples below continue this program. Add them to the end of `first.mts`. When you are
done, `fyrr_stop` ends fyrr and deletes its data.

## Search

`query` takes the body of [Search over HTTP](../../docs/http-search.md) as an object:

```ts
const found = await client.query("notes", {
  query: "backup",
  filter: { field: "version", op: "gte", value: 1 },
  fields: { highlights: true },
  consistency: "strong",
});
const hit = found.hits[0]!;
console.log(hit.root_id, hit.excerpt);
```

```text
a {
  text: 'The backup job runs at night.',
  start: 0,
  end: 29,
  highlights: [ [ 4, 10 ] ]
}
```

Highlight offsets count from the start of the record. To cut the excerpt's `text` by them,
subtract the excerpt's `start` first. They count Unicode codepoints, but a JavaScript string
counts UTF-16 units, so cut with `[...text].slice(from, to).join("")`.

To count or group documents, use `aggregate` ([fields](../../docs/http-search.md#aggregate)).

## Read documents

A hit holds an excerpt. `fetch` returns the text of a document:

```ts
const page = await client.fetch("notes", {
  source_id: hit.source_id, root_id: hit.root_id, consistency: "strong",
});
for (const document of page.documents) {
  for (const record of document.records) console.log(record.text);
}
```

```text
The backup job runs at night.
```

- **Nothing found.** `documents` is empty when the document does not exist or the key may
  not read it.
- **Long documents** come in pages. While `next_cursor` is not `null`, call `fetch` again
  with `{ cursor: page.next_cursor, consistency: "strong" }`. On `409 stale_cursor`, start
  again without the cursor.
- **Only the text around a match.** Send a
  [`window`](../../docs/mcp-tools.md#read-around-a-hit) with the `record_id` and `revision`
  of the hit. Highlight offsets fit its `start` and `end` as they are. If
  `document_changed` is true, the text changed since the search: search again.

## Write

`write` takes the body of [Write documents over HTTP](../../docs/http-write.md). An upsert
replaces the whole document, its `readers` included. A patch changes only what it names:

```ts
console.log(await client.write("notes", { patches: [{ id: "b", version: 2 }] }));
```

```text
{ upserted: 0, deleted: 0, patched: 1, skipped: 0 }
```

One request is applied whole or not at all. It holds at most 50,000 rows and 256 MiB
([request limits](../../docs/http-write.md#request-limits)).

## Delete

Name the IDs. An ID that does not exist is no error, and `deleted` counts it too:

```ts
console.log(await client.write("notes", { deletes: ["b"] }));
```

```text
{ upserted: 0, deleted: 1 }
```

- **By filter:** send [`delete_where`](../../docs/http-write.md#changes-by-filter). It needs
  a key with `admin` and `write`.
- **A whole namespace:** `await client.deleteNamespace("notes")` removes it with all its
  data. It needs `admin` and takes
  [over two minutes](../../docs/http-api.md#deleting-a-namespace).

## Load many rows

`upsertBatches` splits rows into requests, in order. You send each one:

```ts
import { upsertBatches } from "fyrr-client";

const rows = [
  { id: "a", text: "The backup job runs at noon.", version: 3, readers: ["usr:admin"] },
  { id: "c", text: "Restore takes an hour.", version: 1, readers: ["usr:admin"] },
  { id: "a", text: "The backup job is off.", version: 2, readers: ["usr:admin"] },
];

for (const request of upsertBatches(rows, {
  maxRows: 1000,
  conditions: { a: { field: "version", op: "lt", value: { row: "version" } } },
})) {
  console.log(await client.write("notes", request));
}
```

```text
{ upserted: 2, deleted: 0, skipped: 0 }
{ upserted: 0, deleted: 0, skipped: 1 }
```

The second `a` starts a new request, because an ID may occur once in each. It is skipped,
because the stored version is newer.

| Argument | Default | Meaning |
| --- | --- | --- |
| `maxRows` | `1000` | Rows in one request, at most 50,000. |
| `maxBytes` | `8 * 1024 * 1024` | Bytes of one JSON body, at most 256 MiB. Leave room if you add an `idempotency_key`. |
| `conditions` | None | A [condition](../../docs/http-write.md#conditions) for each ID that needs one. The key then needs `admin` and `write`. |

- **Each request stands alone.** When one fails, the earlier ones stay written. Put changes
  that belong together in one `write`.
- **Pass rows that are ready.** A batch waits until it is full or the rows end, so a live
  stream can hold a row back.
- **Keep each document in one row.** The helper counts up to 1 MiB of UTF-8 JSON
  per row, treating each `sections[].text` as `""`. Both quotes, separators, locations,
  readers and vectors count. Each section can have up to 16 KiB of decoded UTF-8 text.
- **The full request must fit `maxBytes`.** The helper raises `RangeError` if a row
  exceeds the row limit or cannot fit with its condition and the JSON wrapper.
  For rows over 1 MiB including text, it also rejects missing, non-string or empty
  section text, text containing NUL and text over 16 KiB after decoding.
  Raise `maxBytes` for bodies over 8 MiB. The writer separately limits the decoded
  text of one document to [`writer.document_max_bytes`](../../docs/reader-writer.md#document-size)
  (8 MiB by default). Writers that count the whole row toward 1 MiB reject larger
  rows with `413 row_too_large`.

### Send a large document (needs v0.3.0)

If any row exceeds 1 MiB including text, the batch needs an
[idempotency key](../../docs/http-write.md#use-an-idempotency-key) that records the
current publication. Without a key the writer returns `413 row_too_large`.
Only a trusted administrator with both `write` and `admin` and no `sources` restriction
can get such a key and submit a new large write. Any `namespace_prefix` still applies.
If the caller loses `admin` or gains a `sources` restriction but can still write,
a new large write returns `413 row_too_large` even with a previously issued key.

First declare the schema and publish a small document, as in
[First write and search](#first-write-and-search).
Settings alone do not count. Use only [existing attributes](../../docs/http-write.md#sections-needs-v030)
on every row, even small ones. Omit `settings` (even unchanged), `delete_where` and `patch_where`.

Use the same administrator API key to obtain an idempotency key and send the batch.
Get one idempotency key per batch before the first attempt.
This replaces `a` with 128 pages in one request. The helper measures the body before
you add the key. Reserve the comma, field name, colon and quoted key within 2 MiB.

```ts
const manual = {
  id: "a", version: 4, readers: ["usr:admin"],
  sections: Array.from({ length: 128 }, (_, i) => ({
    text: "Read this page. ".repeat(512), location: { kind: "page", index: i + 1 },
  })),
};
const bodyLimit = 2 * 1024 * 1024;
const key = (await client.issueWriteKey("notes")).idempotency_key;
const overhead = Buffer.byteLength(',"idempotency_key":' + JSON.stringify(key));
const [batch] = upsertBatches([manual], { maxBytes: bodyLimit - overhead });
const upload = { ...batch, idempotency_key: key };
console.log(await client.write("notes", upload));
```

Keep `upload` unchanged, including its key. On retry, repeat only the last line
with the same API key and identical bytes. A retained receipt returns the original
result while the caller can still write to the namespace. Conditions still need `admin`.

Without a receipt, the writer checks every ID in the batch at publication. If any
stored document or delete marker for those IDs changed since the key was issued,
the whole batch fails with `409 idempotency_key_invalid`. This includes
small rows and IDs a condition would skip. Changes to other IDs do not trigger
this check. Embedding may already have run.

A restore or removal of expired delete markers can erase that history.
[Reconcile pending batches](../../docs/http-write.md#use-an-idempotency-key) before
a restore or the end of delete retention. On a stale or expired key, check current
content and readers. Never replace the key automatically.

## See your write at once

You do not have to wait or poll. When `write` returns, the documents are published. A read
with `consistency: "strong"` includes them:

```ts
const fresh = await client.query("notes", { query: "restore", limit: 1, consistency: "strong" });
console.log(fresh.hits[0]?.root_id);
```

```text
c
```

Without it, a read can still answer from the version before
([consistency](../../docs/http-search.md#consistency)).

## Handle errors

```ts
import { FyrrError } from "fyrr-client";

try {
  await client.query("notes", { query: "backup", limit: -1 });
} catch (error) {
  if (!(error instanceof FyrrError)) throw error;
  console.log(error.status, error.code);
}
```

```text
400 invalid_argument
```

| Error | What it means | What to do |
| --- | --- | --- |
| `FyrrError` | The server answered with an error. It has `status`, `code` and `retryAfterMs`. | Look the code up: [reader](../../docs/http-api.md#errors), [writer](../../docs/http-write.md#writer-errors). |
| `TimeoutError`, or an error of `node:http` such as `ECONNRESET` | No complete answer came: a failed connection or a timeout. | Repeat a read. For a write, see [Repeat a write yourself](#repeat-a-write-yourself). |
| `TypeError`, `RangeError`, or an `Error` that says `this client has no writerUrl` | The client refused an option or an argument. Nothing was sent. | Correct the call. |

`code` and `retryAfterMs` are `undefined` when the answer has none, for example from a proxy.
The code `invalid_json` means that a successful answer was not JSON.

## Export

`iterDocuments` returns every document that the key may read, once, in pages that it asks
for by itself:

```ts
for await (const item of client.iterDocuments("notes", { consistency: "strong" })) {
  console.log(item.root_id);
}
```

```text
a
c
```

- **Metadata only.** Read the text of each document with `fetch`.
- **No snapshot.** A document that changes during the export may be missing or out of date.
- **`filter`** limits the export. It holds at most 58 nodes in 15 levels, because the client
  adds its own condition for the next page.

To list namespaces, use a key with `admin` or `list`:

| Method | What you get |
| --- | --- |
| `iterNamespaces("team-")` | Names in name order. It collects all of them first. |
| `iterNamespacePages("team-")` | Pages in storage order. A page can be empty. |
| `listNamespaces("team-")` | All names in one answer. Over 10,000 are `400 too_many_namespaces`. |

Finish reading the pages within 15 minutes, and do not create or delete namespaces
meanwhile. On `409 stale_cursor`, discard what you have and start again.

## All methods

Every method returns a promise, and every `iter` method an async iterator. The [API
reference](../../docs/api-reference.md) describes each request and answer.

| Method | Sent to | Role of the key |
| --- | --- | --- |
| `query(namespace, request)` | reader | `read` |
| `fetch(namespace, request)` | reader | `read` |
| `aggregate(namespace, request)` | reader | `read` |
| `recall(namespace, request)` | reader | `admin` and `read` |
| `prewarm(namespace)` | reader | `read` |
| `iterDocuments(namespace, { filter, pageSize = 1000, consistency })` | reader | `read` |
| `listNamespaces(prefix, { pageSize, cursor })` | reader | `admin` or `list` |
| `iterNamespaces(prefix = "", { pageSize = 1000 })` | reader | `admin` or `list` |
| `iterNamespacePages(prefix = "", { pageSize = 1000 })` | reader | `admin` or `list` |
| `describeNamespace(namespace)` | reader | `admin` or `list` |
| `write(namespace, request)` | writer | `write`. Filters and conditions also need `admin`. New writes with [large rows](#send-a-large-document-needs-v030) need both roles and no `sources` restriction. |
| `issueWriteKey(namespace)` | writer | `write`. A key that records the publication also requires `admin` and no `sources` restriction. |
| `patchNamespace(namespace, request)` | writer | `admin` |
| `deleteNamespace(namespace)` | writer | `admin` |

- **`pageSize`** is 1 to 1000. `listNamespaces` takes a `cursor` only with a `pageSize`.
- **`prewarm`** returns `undefined` once the reader has accepted the work. Loading can still
  [fail](../../docs/http-api.md#prewarm).
- **`patchNamespace`** with `{ read_only: true }`
  [freezes](../../docs/http-api.md#freezing-a-namespace) the namespace, and with `false`
  thaws it.

### Types

The package exports a type for every request and answer. At run time both are plain objects.
A newer server can send fields that the types do not know.

**Large integers.** An integer beyond ±2^53 − 1 arrives as a `bigint`, because a `number`
cannot hold it exactly. You can send a `bigint` too. 64-bit fields therefore have the type
`number | bigint`.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `readerUrl` | Required | Base URL of `fyrr reader serve`. |
| `writerUrl` | None | Base URL of the administration listener of `fyrr writer serve`. Without it, the writer's methods fail. |
| `apiKey` | Required | An [API key](../../docs/identity.md#identityapi_keys) or an OIDC access token. The client strips whitespace around it. |
| `timeoutMs` | `30_000` | Milliseconds for one whole attempt. A whole number from 1 to 2,147,483,647. |
| `maxRetries` | `3` | Repeats after the first attempt. `0` switches them off. |
| `backoffMs` | `500` | Milliseconds before the first repeat. It doubles each time, up to 30 seconds. |
| `transport` | `nodeTransport` | Your own function that sends one request, for example for a proxy or a test. |

A wrong value throws `TypeError` or `RangeError`, which never shows the key. Printing the
client does not show it either. The URLs may hold no user, password, query or fragment.

## Retries

| Request | The client repeats it after | It throws at once |
| --- | --- | --- |
| Reads: every method sent to the reader | A failed connection, a timeout, `408`, `429` and `5xx` | Any other error |
| Every method sent to the writer | A connection that could not be made, so nothing was sent | Every error answer, and a timeout after connecting |
| `write` with `conditions` | Nothing | Every error |

- **Waiting.** The client waits for `backoffMs`, shortened at random by up to half. If the
  answer has `Retry-After`, it waits that long instead. Over 120 seconds it throws the
  error.
- **Certificates.** A TLS certificate that does not verify is never tried again.

### Repeat a write yourself

| What you got | Was it written? | May you repeat it? |
| --- | --- | --- |
| `503 busy` | No | Wait for `Retry-After` and check for intervening changes first. |
| `503 outcome_unknown`, `503 unavailable`, a timeout, a lost connection | Unknown | Only with an idempotency key, or after you compared with the stored documents |
| Any other error | See [Retrying a write](../../docs/http-write.md#retrying-a-write) | Fix the cause first |

Without an idempotency key, a repeat can overwrite a newer change. **Get the key before
the first attempt**. This example retries a small write. For
[large rows](#send-a-large-document-needs-v030), check the retry limits above.

```ts
import { setTimeout as sleep } from "node:timers/promises";

const { idempotency_key } = await client.issueWriteKey("notes");
const request = {
  idempotency_key,
  upserts: [{ id: "d", text: "Call the owner.", version: 1, readers: ["usr:admin"] }],
};
for (let attempt = 0; ; attempt++) {
  try {
    console.log(await client.write("notes", request));
    break;
  } catch (error) {
    if (attempt === 4) throw error;
    if (error instanceof FyrrError &&
        error.code !== "outcome_unknown" && error.code !== "unavailable") throw error;
    await sleep(1000);
  }
}
```

```text
{ upserted: 1, deleted: 0 }
```

While the receipt lasts, a repeat returns the saved result. The namespace must already hold
documents, and the request may not change the schema.

A key [expires](../../docs/http-write.md#use-an-idempotency-key) after other keyed writes.
On `409 idempotency_key_invalid`, compare with the stored documents before you write again:
an earlier attempt may have been applied.

## Connections and timeouts

- **Nothing to close.** All clients of a process share their connections.
- **Reads.** The server gives up after 10 seconds, so the default `timeoutMs` is enough. If
  you send a longer `deadline_ms`, raise `timeoutMs` above it.
- **Writes.** The server can take [over 10
  minutes](../../docs/operations.md#set-client-timeouts) to answer. Set `timeoutMs: 630_000`
  or more. With the default of 30 seconds, you often do not know whether a slow write was
  applied.
- **`deleteNamespace`** waits at least 150 seconds for its answer, also with a shorter
  `timeoutMs`.
- **Proxies.** The client ignores `HTTP_PROXY` and similar variables. Pass a `transport`
  that uses your proxy. It must send each request once. It gets `timeoutMs`, and for
  `deleteNamespace` also `connectTimeoutMs`.
- **Answers it refuses.** `nodeTransport` follows no redirect and refuses a compressed
  answer. Switch compression off in a proxy that ignores `Accept-Encoding: identity`.

## Work on the client

`src/models.ts` is generated from `schemas/openapi.json`. After a change of that file, run
`npm run generate` in `clients/typescript`. With `fyrr` on `PATH`,
`npm run typecheck && npm run check:models && npm test` runs all checks and tests there.
