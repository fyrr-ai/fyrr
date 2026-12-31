# fyrr client for Python

> **In short**
>
> - `fyrr-client` calls the [fyrr HTTP API](../../docs/http-api.md) from Python: it
>   searches, reads, writes and deletes documents.
> - It reuses connections, repeats failed reads, and splits large loads into requests.
> - It does not start fyrr, check your requests or answers against the schema, or repeat a
>   write that may already have been applied.

The [TypeScript client](../typescript/README.md) has the same methods, and a page in the
same order.

## Install

You need Python 3.11 or newer. To install from a checkout of the fyrr repository,
run this in your program's virtual environment:

```sh
pip install /path/to/fyrr/clients/python
```

With uv, use `uv add /path/to/fyrr/clients/python`. The only direct dependency is `httpx`.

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

Save this program as `first.py` and run it with `python first.py` in the same shell,
with your virtual environment active:

```python
import os

from fyrr_client import Client

client = Client(
    os.environ["READER"],
    os.environ["WRITER"],
    api_key=os.environ["ADMIN_KEY"],
    timeout=630,  # seconds: a write can take over 10 minutes
)

counts = client.write(
    "notes",
    {
        "settings": {"write_api": {"open": False}, "attributes": {"version": "int"}},
        "upserts": [
            {
                "id": "a",
                "text": "The backup job runs at night.",
                "version": 1,
                "readers": ["usr:admin"],
            },
            {
                "id": "b",
                "text": "The deploy needs two approvals.",
                "version": 1,
                "readers": ["usr:admin"],
            },
        ],
    },
)
print(counts)

found = client.query("notes", {"query": "backup", "limit": 1, "consistency": "strong"})
print(found["hits"][0]["root_id"])
```

```text
{'upserted': 2, 'deleted': 0}
a
```

- **The first write creates the namespace** `notes`, a separate set of documents.
  `settings` declares its attribute `version`.
- **`readers` decides who finds a document.** `ADMIN_KEY` acts as `usr:admin`. With
  `"open": False`, the default outside this setup, nobody reads a document without
  `readers`.
- **`root_id`** in a hit is the `id` that you wrote.

The examples below continue this program. Add them to the end of `first.py`. When you are
done, `fyrr_stop` ends fyrr and deletes its data.

## Search

`query` takes the body of [Search over HTTP](../../docs/http-search.md) as a `dict`:

```python
found = client.query(
    "notes",
    {
        "query": "backup",
        "filter": {"field": "version", "op": "gte", "value": 1},
        "fields": {"highlights": True},
        "consistency": "strong",
    },
)
hit = found["hits"][0]
print(hit["root_id"], hit["excerpt"])
```

```text
a {'text': 'The backup job runs at night.', 'start': 0, 'end': 29, 'highlights': [[4, 10]]}
```

Highlight offsets count from the start of the record. To cut the excerpt's `text` by them,
subtract the excerpt's `start` first.

To count or group documents, use `aggregate` ([fields](../../docs/http-search.md#aggregate)).

## Read documents

A hit holds an excerpt. `fetch` returns the text of a document:

```python
page = client.fetch(
    "notes",
    {"source_id": hit["source_id"], "root_id": hit["root_id"], "consistency": "strong"},
)
for document in page["documents"]:
    for record in document["records"]:
        print(record["text"])
```

```text
The backup job runs at night.
```

- **Nothing found.** `documents` is empty when the document does not exist or the key may
  not read it.
- **Long documents** come in pages. While `next_cursor` is not `None`, call `fetch` again
  with `{"cursor": page["next_cursor"], "consistency": "strong"}`. On `409 stale_cursor`,
  start again without the cursor.
- **Only the text around a match.** Send a
  [`window`](../../docs/mcp-tools.md#read-around-a-hit) with the `record_id` and `revision`
  of the hit. Highlight offsets fit its `start` and `end` as they are. If
  `document_changed` is true, the text changed since the search: search again.

## Write

`write` takes the body of [Write documents over HTTP](../../docs/http-write.md). An upsert
replaces the whole document, its `readers` included. A patch changes only what it names:

```python
print(client.write("notes", {"patches": [{"id": "b", "version": 2}]}))
```

```text
{'upserted': 0, 'deleted': 0, 'patched': 1, 'skipped': 0}
```

One request is applied whole or not at all. It holds at most 50,000 rows and 256 MiB
([request limits](../../docs/http-write.md#request-limits)).

## Delete

Name the IDs. An ID that does not exist is no error, and `deleted` counts it too:

```python
print(client.write("notes", {"deletes": ["b"]}))
```

```text
{'upserted': 0, 'deleted': 1}
```

- **By filter:** send [`delete_where`](../../docs/http-write.md#changes-by-filter). It needs
  a key with `admin` and `write`.
- **A whole namespace:** `client.delete_namespace("notes")` removes it with all its data. It
  needs `admin` and takes [over two minutes](../../docs/http-api.md#deleting-a-namespace).

## Load many rows

`upsert_batches` splits rows into requests, in order. You send each one:

```python
from fyrr_client import upsert_batches

rows = [
    {"id": "a", "text": "The backup job runs at noon.", "version": 3, "readers": ["usr:admin"]},
    {"id": "c", "text": "Restore takes an hour.", "version": 1, "readers": ["usr:admin"]},
    {"id": "a", "text": "The backup job is off.", "version": 2, "readers": ["usr:admin"]},
]
only_newer = {"a": {"field": "version", "op": "lt", "value": {"row": "version"}}}

for request in upsert_batches(rows, max_rows=1000, conditions=only_newer):
    print(client.write("notes", request))
```

```text
{'upserted': 2, 'deleted': 0, 'skipped': 0}
{'upserted': 0, 'deleted': 0, 'skipped': 1}
```

The second `a` starts a new request, because an ID may occur once in each. It is skipped,
because the stored version is newer.

| Argument | Default | Meaning |
| --- | --- | --- |
| `max_rows` | `1000` | Rows in one request, at most 50,000. |
| `max_bytes` | `8 * 1024 * 1024` | Bytes of one JSON body, at most 256 MiB. Leave room if you add an `idempotency_key`. |
| `conditions` | `None` | A [condition](../../docs/http-write.md#conditions) for each ID that needs one. The key then needs `admin` and `write`. |

- **Each request stands alone.** When one fails, the earlier ones stay written. Put changes
  that belong together in one `write`.
- **Pass rows that are ready.** A batch waits until it is full or the rows end, so a live
  stream can hold a row back.
- **Keep each document in one row.** The helper counts up to 1 MiB of UTF-8 JSON
  per row, treating each `sections[].text` as `""`. Both quotes, separators, locations,
  readers and vectors count. Each section can have up to 16 KiB of decoded UTF-8 text.
- **The full request must fit `max_bytes`.** The helper raises `ValueError` if a row
  exceeds the row limit or cannot fit with its condition and the JSON wrapper.
  For rows over 1 MiB including text, it also rejects missing, non-string or empty
  section text, text containing NUL and text over 16 KiB after decoding.
  Raise `max_bytes` for bodies over 8 MiB. The writer separately limits the decoded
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

```python
import json

manual = {
    "id": "a",
    "version": 4,
    "readers": ["usr:admin"],
    "sections": [
        {"text": "Read this page. " * 512, "location": {"kind": "page", "index": i}}
        for i in range(1, 129)
    ],
}
body_limit = 2 * 1024 * 1024
key = client.issue_write_key("notes")["idempotency_key"]
overhead = len(b',"idempotency_key":') + len(json.dumps(key, ensure_ascii=False).encode())
(upload,) = upsert_batches([manual], max_bytes=body_limit - overhead)
upload["idempotency_key"] = key
print(client.write("notes", upload))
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
with `"consistency": "strong"` includes them:

```python
found = client.query("notes", {"query": "restore", "limit": 1, "consistency": "strong"})
print(found["hits"][0]["root_id"])
```

```text
c
```

Without it, a read can still answer from the version before
([consistency](../../docs/http-search.md#consistency)).

## Handle errors

```python
from fyrr_client import FyrrError

try:
    client.query("notes", {"query": "backup", "limit": -1})
except FyrrError as error:
    print(error.status, error.code)
```

```text
400 invalid_argument
```

| Exception | What it means | What to do |
| --- | --- | --- |
| `FyrrError` | The server answered with an error. It has `status`, `code` and `retry_after` in seconds. | Look the code up: [reader](../../docs/http-api.md#errors), [writer](../../docs/http-write.md#writer-errors). |
| `httpx.TransportError` | No complete answer came: a failed connection or a timeout. | Repeat a read. For a write, see [Repeat a write yourself](#repeat-a-write-yourself). |
| `ValueError` | The client refused an option or an argument. Nothing was sent. | Correct the call. |

`code` and `retry_after` are `None` when the answer has none, for example from a proxy. The
code `invalid_json` means that a successful answer was not JSON.

## Export

`iter_documents` returns every document that the key may read, once, in pages that it asks
for by itself:

```python
for hit in client.iter_documents("notes", consistency="strong"):
    print(hit["root_id"])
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
| `iter_namespaces("team-")` | Names in name order. It collects all of them first. |
| `iter_namespace_pages("team-")` | Pages in storage order. A page can be empty. |
| `list_namespaces("team-")` | All names in one answer. Over 10,000 are `400 too_many_namespaces`. |

Finish reading the pages within 15 minutes, and do not create or delete namespaces
meanwhile. On `409 stale_cursor`, discard what you have and start again.

## All methods

The [API reference](../../docs/api-reference.md) describes each request and answer.

| Method | Sent to | Role of the key |
| --- | --- | --- |
| `query(namespace, request)` | reader | `read` |
| `fetch(namespace, request)` | reader | `read` |
| `aggregate(namespace, request)` | reader | `read` |
| `recall(namespace, request)` | reader | `admin` and `read` |
| `prewarm(namespace)` | reader | `read` |
| `iter_documents(namespace, *, filter=None, page_size=1000, consistency=None)` | reader | `read` |
| `list_namespaces(prefix=None, *, page_size=None, cursor=None)` | reader | `admin` or `list` |
| `iter_namespaces(prefix="", *, page_size=1000)` | reader | `admin` or `list` |
| `iter_namespace_pages(prefix="", *, page_size=1000)` | reader | `admin` or `list` |
| `describe_namespace(namespace)` | reader | `admin` or `list` |
| `write(namespace, request)` | writer | `write`. Filters and conditions also need `admin`. New writes with [large rows](#send-a-large-document-needs-v030) need both roles and no `sources` restriction. |
| `issue_write_key(namespace)` | writer | `write`. A key that records the publication also requires `admin` and no `sources` restriction. |
| `patch_namespace(namespace, request)` | writer | `admin` |
| `delete_namespace(namespace)` | writer | `admin` |

- **`page_size`** is 1 to 1000. `list_namespaces` takes a `cursor` only with a `page_size`.
- **`prewarm`** returns `None` once the reader has accepted the work. Loading can still
  [fail](../../docs/http-api.md#prewarm).
- **`patch_namespace`** with `{"read_only": True}`
  [freezes](../../docs/http-api.md#freezing-a-namespace) the namespace, and with `False`
  thaws it.

### With asyncio

`AsyncClient` has the same options and methods. Await the methods, and use `async for` with
the iterators:

```python
import asyncio

from fyrr_client import AsyncClient


async def export() -> None:
    async with AsyncClient(os.environ["READER"], api_key=os.environ["ADMIN_KEY"]) as reader:
        async for hit in reader.iter_documents("notes", consistency="strong"):
            print(hit["root_id"])


asyncio.run(export())
```

```text
a
c
```

### Types

`fyrr_client.models` has a `TypedDict` for every request and answer, for your type checker.
At run time both are plain `dict`s. A newer server can send fields that the types do not
know.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `reader_url` | Required | Base URL of `fyrr reader serve`. |
| `writer_url` | `None` | Base URL of the administration listener of `fyrr writer serve`. Without it, the writer's methods raise `ValueError`. |
| `api_key` | Required | An [API key](../../docs/identity.md#identityapi_keys) or an OIDC access token. The client strips whitespace around it. |
| `timeout` | `30.0` | Seconds for each step of an attempt: connect, send, wait for data. Also an `httpx.Timeout`, or `None` for no limit. |
| `max_retries` | `3` | Repeats after the first attempt. `0` switches them off. |
| `backoff` | `0.5` | Seconds before the first repeat. It doubles each time, up to 30 seconds. |
| `transport` | `None` | Your own `httpx` transport, for example in a test. |

All options after `writer_url` are keyword arguments. A wrong value raises `ValueError`,
which never shows the key. The URLs may hold no user, password, query or fragment.

## Retries

| Request | The client repeats it after | It raises at once |
| --- | --- | --- |
| Reads: every method sent to the reader | A failed connection, a timeout, `408`, `429` and `5xx` | Any other error |
| Every method sent to the writer | A connection that could not be made, so nothing was sent | Every error answer, and a timeout after connecting |
| `write` with `conditions` | Nothing | Every error |

- **Waiting.** The client waits for `backoff`, shortened at random by up to half. If the
  answer has `Retry-After`, it waits that long instead. Over 120 seconds it raises the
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

```python
import time

import httpx

key = client.issue_write_key("notes")["idempotency_key"]
request = {
    "idempotency_key": key,
    "upserts": [{"id": "d", "text": "Call the owner.", "version": 1, "readers": ["usr:admin"]}],
}
for attempt in range(5):
    try:
        print(client.write("notes", request))
        break
    except (FyrrError, httpx.TransportError) as error:
        if attempt == 4 or (
            isinstance(error, FyrrError) and error.code not in ("outcome_unknown", "unavailable")
        ):
            raise
        time.sleep(1)
```

```text
{'upserted': 1, 'deleted': 0}
```

While the receipt lasts, a repeat returns the saved result. The namespace must already hold
documents, and the request may not change the schema.

A key [expires](../../docs/http-write.md#use-an-idempotency-key) after other keyed writes.
On `409 idempotency_key_invalid`, compare with the stored documents before you write again:
an earlier attempt may have been applied.

## Connections and timeouts

- **Close the client.** It keeps one connection pool. Call `client.close()`, or use
  `with Client(...) as client:`. For `AsyncClient` these are `await client.aclose()` and
  `async with`.
- **Reads.** The server gives up after 10 seconds, so the default `timeout` is enough. If
  you send a longer `deadline_ms`, raise `timeout` above it.
- **Writes.** The server can take [over 10
  minutes](../../docs/operations.md#set-client-timeouts) to answer. Set `timeout=630` or
  more. With the default of 30 seconds, you often do not know whether a slow write was
  applied.
- **`delete_namespace`** waits at least 150 seconds for its answer, also with a shorter
  `timeout`.
- **Proxies.** By default, the client connects directly to `http://` URLs with a loopback
  IP address. Other URLs, including `https://`, use the environment proxy settings
  (`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY`). A custom `transport` handles all requests.

## Work on the client

`src/fyrr_client/models.py` is generated from `schemas/openapi.json`. After a change of that
file, run `uv run python tools/generate_models.py` in `clients/python`. From the root of the
checkout, `scripts/ci --step="python client"` builds `fyrr` and runs all checks and tests.
