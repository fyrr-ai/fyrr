# fyrr-client

A Python client of the [fyrr](https://github.com/fyrr-ai/fyrr) HTTP API.
It needs Python 3.11 or newer and has one dependency, `httpx`.

## Fetch a match at its original revision

Use a key with `read` and access to the documents. In the batch below,
`backup` in `📦 backup guide` spans Unicode codepoints `[2, 8)`. Pass the
highlight offsets straight back to the reader.

```python
import os

from fyrr_client import Client

with Client(os.environ["READER"], api_key=os.environ["FYRR_READ_KEY"]) as client:
    found = client.query(
        "notes",
        {
            "query": "backup",
            "fields": {"highlights": True},
            "consistency": "strong",
        },
    )
    for hit in found["hits"]:
        excerpt = hit["excerpt"]
        if not excerpt or not excerpt.get("highlights"):
            continue
        start, end = excerpt["highlights"][0]
        page = client.fetch(
            "notes",
            {
                "source_id": hit["source_id"],
                "root_id": hit["root_id"],
                "window": {
                    "record_id": hit["record_id"],
                    "revision": hit["revision"],
                    "start": start,
                    "end": end,
                },
                "consistency": "strong",
            },
        )
        if not page["document_changed"] and page["documents"]:
            passage = page["documents"][0]["records"][0]["text"]
```

An edit sets `document_changed` and returns no passage. Query again to get a
new revision. A missing or denied document gives an empty `documents` array.
To continue a longer fetch, pass its non-null `next_cursor` as
`client.fetch("notes", {"cursor": cursor, "consistency": "strong"})`.
On `FyrrError` with code `stale_cursor` (409), restart without the cursor.

## Write several ready rows

This first write creates a private namespace. Set `readers` to the intended
reader tokens (`usr:admin` in the guides) and use a key with `write`.

```python
import os

from fyrr_client import Client
from fyrr_client.models import WriteRow

upserts: list[WriteRow] = [
    {"id": "a", "text": "📦 backup guide", "readers": ["usr:admin"]},
    {"id": "b", "text": "📦 backup plan", "readers": ["usr:admin"]},
]
with Client(
    os.environ["READER"], os.environ["WRITER"], api_key=os.environ["WRITE_KEY"], timeout=630
) as client:
    counts = client.write(
        "notes",
        {
            "settings": {"write_api": {"open": False}},
            "upserts": upserts,
        },
    )
    assert (counts["upserted"], counts["deleted"]) == (2, 0)
```

One request is atomic. If the response is lost, check what was applied
before deciding whether to retry. A blind retry can overwrite a later edit.
Stay within 50,000 rows and 256 MiB per body (less if
`writer.commit.group_max_bytes` is lower), 1 MiB per row and 16 KiB of
text per row. See the [write limits](https://github.com/fyrr-ai/fyrr/blob/main/docs/http-api.md#write-documents).

## Send a finite set of ready upserts

Use `upsert_batches` only when each request can commit independently.
Pass rows that are ready now. A live stream that waits for the next change
can hold up an earlier row. Keep changes that must be atomic in one `write`.
When readers must see one change before another, wait for the first
`write` to succeed before sending the next.

These edits target a private namespace with an integer `version` attribute.
Conditions need `admin` and `write`. Each request carries only the conditions
for its IDs. The second edit of `a` starts a new request and is skipped if
version 2 is already stored.

```python
import os

from fyrr_client import Client, upsert_batches
from fyrr_client.models import WriteRow

ready: list[WriteRow] = [
    {"id": "a", "text": "new guide", "version": 2, "readers": ["usr:admin"]},
    {"id": "b", "text": "plan", "version": 1, "readers": ["usr:admin"]},
    {"id": "a", "text": "old guide", "version": 1, "readers": ["usr:admin"]},
]
with Client(
    os.environ["READER"], os.environ["WRITER"], api_key=os.environ["ADMIN_KEY"], timeout=630
) as client:
    confirmed = 0
    for request in upsert_batches(
        ready,
        max_rows=1000,
        max_bytes=8 * 1024 * 1024,
        conditions={"a": {"field": "version", "op": "lt", "value": {"row": "version"}}},
    ):
        result = client.write("edits", request)
        skipped = result.get("skipped") or 0
        confirmed += result["upserted"] + skipped
        print(confirmed, "processed,", skipped, "skipped in this request")
```

With `AsyncClient`, use the same `for` loop and `await client.write(...)`.

The limits shown are the defaults. Set positive whole numbers up to 50,000
rows and 256 MiB. The byte limit covers the UTF-8 JSON body with conditions.
Lower it if the writer has a smaller limit. If you add an `idempotency_key`
after batching, leave room for that field in each request.
A row over 1 MiB or one that cannot fit alone raises `ValueError`.
Earlier successful requests stay committed. If a response is lost or the
writer returns `outcome_unknown`, the loop stops. Check whether that request applied
before deciding where to resume.

## Methods

`AsyncClient` provides `iter_namespace_pages`, `iter_namespaces` and `iter_documents`
as async iterators. Its other methods are coroutines.

```python
async with AsyncClient(reader_url, writer_url, api_key=key) as client:
    async for hit in client.iter_documents("notes"):
        ...
```

| Method | Route | Served by |
| --- | --- | --- |
| `list_namespaces(prefix=None, *, page_size=None, cursor=None)` | `GET /v1/namespaces` | reader |
| `describe_namespace(namespace)` | `GET /v1/namespaces/{namespace}` | reader |
| `delete_namespace(namespace)` | `DELETE /v1/namespaces/{namespace}` | writer |
| `query(namespace, request)` | `POST /v1/namespaces/{namespace}/query` | reader |
| `fetch(namespace, request)` | `POST /v1/namespaces/{namespace}/fetch` | reader |
| `aggregate(namespace, request)` | `POST /v1/namespaces/{namespace}/aggregate` | reader |
| `recall(namespace, request)` | `POST /v1/namespaces/{namespace}/recall` | reader |
| `prewarm(namespace)` | `POST /v1/namespaces/{namespace}/prewarm` | reader |
| `patch_namespace(namespace, request)` | `PATCH /v1/namespaces/{namespace}` | writer |
| `issue_write_key(namespace)` | `POST /v1/namespaces/{namespace}/write-key` | writer |
| `write(namespace, request)` | `POST /v1/namespaces/{namespace}/documents` | writer |
| `iter_namespace_pages(prefix="", *, page_size=1000)` | `GET /v1/namespaces`, in storage order | reader |
| `iter_namespaces(prefix="", *, page_size=1000)` | `GET /v1/namespaces`, sorted by name | reader |
| `iter_documents(namespace, *, filter=None, page_size=1000, consistency=None)` | `query`, by the document key | reader |

The key is stripped of surrounding whitespace, so one read from a file works;
a key with a space, a control character or a non-ASCII character is refused
with a `ValueError` that does not show it. `timeout` is seconds, an
`httpx.Timeout`, or `None` for none; a number of seconds that is not finite and above
0, and a `max_retries` or `backoff` that is not a finite number of at least 0
(`max_retries` a whole one), are refused with a `ValueError` when the client is made.

`writer_url` is optional: a client without it refuses the writer routes with a
`ValueError`. The API key (or OIDC access token) needs the role of each route
([API reference](https://github.com/fyrr-ai/fyrr/blob/main/docs/api-reference.md)).

`fetch`, `aggregate` and `prewarm` need `read`. The empty `202` from `prewarm`
returns `None` and means the reader accepted background work. Warming
can still fail. `recall` needs both `admin` and `read`. With `admin`, pass
`{"read_only": True}` to `patch_namespace` to freeze writes or
`{"read_only": False}` to thaw them. The response includes `read_only` and
`changed`, which is false if the state was already as requested.

## Types

Requests and responses are the `TypedDict` classes of `fyrr_client.models`,
generated from [`schemas/openapi.json`](https://github.com/fyrr-ai/fyrr/blob/main/schemas/openapi.json).
A request is a plain `dict` and an answer is the decoded JSON, which is not
validated: a server newer than the package may add fields. A row of a write is
a `dict[str, Any]` (`WriteRow`): `id`, `text` and any declared attribute.
After a change of the OpenAPI file, regenerate the models and review the diff:

```sh
cd clients/python && uv run python tools/generate_models.py
```

`scripts/ci` fails when `models.py` is stale (`--check`).

## Connections and timeouts

A client keeps one connection pool for the reader and the writer; close it, or
use it in a `with` block. The default `timeout` is **30 seconds**, above the
10 seconds that the server gives a read before it answers
`408 deadline_exceeded` (`deadline_ms`). A request with a longer `deadline_ms`
(at most 300,000) needs a larger `timeout`. A write is answered when readers
serve it, and the server may take up to 10 minutes for that before it answers
`503 busy` or `503 outcome_unknown`. A client that writes large batches should set a
larger `timeout`. `delete_namespace` is answered after the writer waited two minutes
([deleting a namespace](https://github.com/fyrr-ai/fyrr/blob/main/docs/http-api.md#deleting-a-namespace)),
so its answer is waited for at least 150 seconds, or the read timeout when that is
longer; its connection takes the client's connect timeout. A connect timeout
of a write is retried, as nothing was sent; any other timeout of a write is raised
(below).

## Retries

A **read** (`query`, `fetch`, `aggregate`, `recall`, `prewarm`,
`list_namespaces`, `describe_namespace` and the paging
helpers) is retried up to `max_retries` times (default 3) on a connection
error, a timeout, and the statuses 408, 429 and 5xx. The wait is `backoff`
seconds (default 0.5) doubling with each attempt, at most 30 seconds, with
jitter. When the answer has `Retry-After`, the client waits that long instead
(at most 120 seconds; a longer `Retry-After` is raised with `retry_after` set,
not waited for). A request that is wrong, such as an unsupported URL
scheme, and a TLS certificate that does not verify are not retried.

For `write`, `patch_namespace` and `delete_namespace`, a lost answer does
not say whether the change applied. A repeat could overwrite a later change to the same ids,
evaluate `delete_where` against newer documents, or delete a namespace that was
created again ([guarantees](https://github.com/fyrr-ai/fyrr/blob/main/docs/guarantees.md)).
They are retried only when the request provably did not reach the server (the
connection, TLS included, could not be made: `httpx.ConnectError` or
`httpx.ConnectTimeout`, except a certificate that does not verify): no answer, not
even a `429` from a proxy, proves that it was not applied. A write
that sets a non-empty `conditions` is **never** retried. Every other failure, a timeout or
`503 outcome_unknown` included, is raised for the caller to decide.

For a [retryable write](https://github.com/fyrr-ai/fyrr/blob/main/docs/http-api.md#retrying-a-write),
call `issue_write_key(namespace)` once and include the returned `idempotency_key`
in the request. Repeat the identical request explicitly within the retry
window. Key issuance retries only an unsent request. A key does not change
the automatic retry policy for writes.

The last answer is raised as `FyrrError` (`status`, `code`, `retry_after`); a
connection error or a timeout is raised as the `httpx` error.

## Paging

`iter_documents` scans a namespace by the document key in pages of `page_size`
(at most 1000) and yields every document the key may read once, as the hits of
a `query` with `output: "metadata"`; read the text with `fetch`. Pages are not
a snapshot: documents written during the scan may or may not appear. `filter`
narrows the scan. The filter can have up to 58 nodes in 15 levels. The iterator
reserves six nodes and one level for the next page and rejects larger filters
before reading the first page.

`iter_namespace_pages` streams matching namespaces in storage order. It yields
each page, even an empty one, and follows `next_cursor` until the server omits it.
For name order, `iter_namespaces` collects all matching names and sorts them
before yielding the first. Both iterators default to 1000 names per page.
Upgrade readers before using either iterator. Complete the export within
15 minutes of the first page. If the cursor becomes stale, discard the
partial export and restart. Keep namespace names stable during the export.

```python
for page in client.iter_namespace_pages("team-", page_size=100):
    for name in page["namespaces"]:
        print(name)
```

For one page, call `list_namespaces` with a `page_size` from 1 to 1000. To continue,
pass `next_cursor` as `cursor` with the same prefix and page size. Omit the prefix
or pass `""` to list all names. A stale cursor raises `FyrrError` with status 409
and code `stale_cursor`. Without a page size or cursor, `list_namespaces` returns
the sorted list in one request or raises `too_many_namespaces` above 10,000 names.

## Tests

The tests start a local `file://` deployment with `examples/guides/start` and
need the `fyrr` binary on `PATH`. From a checkout, `scripts/ci --step="python client"`
builds it, then runs the type check, the lint, the drift check of the models
and the tests.
